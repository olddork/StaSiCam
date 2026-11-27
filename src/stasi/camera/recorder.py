"""Low-CPU ffmpeg (-c copy) snapshot, RAM pre-buffer ring, clip, and 24/7 continuous recorder."""

from __future__ import annotations

import asyncio
import datetime
import logging
import math
import os
import random
import shutil
import signal
import tempfile
import time
from pathlib import Path
from typing import Awaitable, Callable, Optional

from stasi.config import CameraConfig, RecordingMode, RecordingSettings

logger = logging.getLogger(__name__)

# Socket I/O timeout for RTSP connections in microseconds (20s rides out brief Wi-Fi reassociations without stranding TCP slots)
RTSP_SOCKET_TIMEOUT_US = "20000000"
# Restart background ffmpeg if no segment / temp file activity occurs within this window
STALL_TIMEOUT_SECONDS = 25.0
# Maximum age of the newest completed segment for the ring buffer to be considered live
MAX_RING_STALE_SECONDS = 20.0
# UDP socket buffer (2 MB) + reorder queue to absorb Wi-Fi jitter cleanly
UDP_BUFFER_SIZE = "2097152"
UDP_REORDER_QUEUE_SIZE = "1024"
UDP_MAX_DELAY_US = "500000"


def build_rtsp_input_args(transport: str = "udp", timeout_us: str = RTSP_SOCKET_TIMEOUT_US) -> list[str]:
    """Builds ffmpeg RTSP input flags tuned for the chosen transport ('udp' or 'tcp')."""
    mode = (transport or "udp").strip().lower()
    if mode == "tcp":
        return [
            "-rtsp_transport",
            "tcp",
            "-timeout",
            timeout_us,
        ]
    return [
        "-rtsp_transport",
        "udp",
        "-buffer_size",
        UDP_BUFFER_SIZE,
        "-reorder_queue_size",
        UDP_REORDER_QUEUE_SIZE,
        "-max_delay",
        UDP_MAX_DELAY_US,
        "-timeout",
        timeout_us,
    ]


async def stop_ffmpeg_process(proc: Optional[asyncio.subprocess.Process], timeout: float = 3.0) -> None:
    """
    Stops an ffmpeg subprocess cleanly via SIGINT first so it sends RTSP TEARDOWN
    and frees the camera's session slot immediately, escalating only if needed.
    """
    if not proc:
        return
    if proc.returncode is not None:
        return
    try:
        if os.name == "posix":
            proc.send_signal(signal.SIGINT)
        else:
            proc.terminate()
    except ProcessLookupError:
        return
    except Exception:
        pass

    try:
        await asyncio.wait_for(proc.wait(), timeout=timeout)
        return
    except asyncio.TimeoutError:
        pass
    except Exception:
        return

    if proc.returncode is None:
        try:
            proc.terminate()
            await asyncio.wait_for(proc.wait(), timeout=1.5)
            return
        except Exception:
            pass
    if proc.returncode is None:
        try:
            proc.kill()
            await proc.wait()
        except Exception:
            pass


async def _stop_ffmpeg_gracefully(proc: Optional[asyncio.subprocess.Process], timeout: float = 6.0) -> None:
    """
    Requests a clean MP4 finalization (+faststart moov write + RTSP TEARDOWN) by sending 'q'
    to ffmpeg's stdin, falling back to SIGINT/SIGTERM only if stdin does not close it in time.
    """
    if not proc or proc.returncode is not None:
        return
    if proc.stdin is not None:
        try:
            proc.stdin.write(b"q\n")
            await proc.stdin.drain()
            proc.stdin.close()
        except Exception:
            pass
        try:
            await asyncio.wait_for(proc.wait(), timeout=timeout)
            return
        except asyncio.TimeoutError:
            pass
        except Exception:
            if proc.returncode is not None:
                return
    await stop_ffmpeg_process(proc, timeout=3.0)


def _is_valid_mp4(path: Path) -> bool:
    """Verifies an MP4 file exists, is non-trivial, and contains a finalized 'moov' atom."""
    try:
        if not path.exists():
            return False
        size = path.stat().st_size
        if size <= 1024:
            return False
        with path.open("rb") as fh:
            head = fh.read(min(size, 65536))
            if b"moov" in head:
                return True
            if size > 65536:
                fh.seek(max(0, size - 65536))
                tail = fh.read(65536)
                if b"moov" in tail:
                    return True
    except OSError:
        return False
    return False


def _is_rtsp_server_rejection(err: str) -> bool:
    """True when the camera's RTSP server (:554) rejected or timed out the connection itself."""
    low = err.lower()
    return any(
        needle in low
        for needle in (
            "invalid data found",
            "connection timed out",
            "connection refused",
            "connection reset",
            "server returned 5",
            "timed out after",
        )
    )


async def _run_ffmpeg(cmd: list[str], timeout: float) -> tuple[int, str]:
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        _, stderr = await asyncio.wait_for(proc.communicate(), timeout=timeout)
        return proc.returncode or 0, stderr.decode("utf-8", errors="replace")
    except asyncio.TimeoutError:
        # Send SIGINT first so ffmpeg transmits RTSP TEARDOWN instead of stranding a camera slot
        await stop_ffmpeg_process(proc, timeout=2.5)
        return -1, f"ffmpeg timed out after {timeout:.1f}s"


class CameraRecorder:
    """
    Handles all video/photo capture for a single camera using ffmpeg -c:v copy (zero video re-encoding).
    Supports live switching between:
      - RecordingMode.PRE_POST   (rolling HLS .ts ring in /dev/shm RAM + lossless concat)
      - RecordingMode.POST_ONLY  (on-demand HD snapshot + post-motion clip only)
      - RecordingMode.CONTINUOUS (shared /dev/shm HLS ring flushed every N min to SSD MP4s + Pre+Post clips)
    """

    def __init__(
        self,
        cam: CameraConfig,
        rec_settings: RecordingSettings,
        ffmpeg_bin: str,
        ram_dir: Path,
        continuous_dir: Path,
        rtsp_transport: str = "udp",
    ) -> None:
        self.cam = cam
        self.settings = rec_settings
        self.ffmpeg_bin = ffmpeg_bin
        self.rtsp_transport = (cam.rtsp_transport or rtsp_transport or "udp").strip().lower()
        self.ring_dir = ram_dir / cam.id
        self.continuous_dir = continuous_dir / cam.id

        self._mode: RecordingMode = cam.recording_mode or rec_settings.default_mode
        self._bg_task: Optional[asyncio.Task[None]] = None
        self._bg_proc: Optional[asyncio.subprocess.Process] = None
        self._stop_bg = asyncio.Event()
        self._mode_lock = asyncio.Lock()
        self._archived_segments: set[str] = set()
        self._last_continuous_flush_ts: float = 0.0
        self._last_direct_rtsp_close_ts: float = 0.0
        self.last_error: str = ""

    @property
    def mode(self) -> RecordingMode:
        return self._mode

    def is_ring_fresh(self, max_age_seconds: float = MAX_RING_STALE_SECONDS) -> bool:
        """Returns True if the RAM ring has written segment activity within max_age_seconds."""
        latest = self._latest_ring_activity_ts()
        return latest > 0.0 and (time.time() - latest) <= max_age_seconds

    async def start(self, mode: Optional[RecordingMode] = None) -> None:
        async with self._mode_lock:
            if mode is not None:
                self._mode = mode
            await self._stop_background_locked()
            if self._mode in (RecordingMode.PRE_POST, RecordingMode.CONTINUOUS):
                self._stop_bg.clear()
                self._last_continuous_flush_ts = time.time()
                self._bg_task = asyncio.create_task(
                    self._background_loop(self._mode),
                    name=f"recorder-{self.cam.id}-{self._mode.value}",
                )

    async def set_mode(self, mode: RecordingMode) -> None:
        if mode == self._mode and (
            mode == RecordingMode.POST_ONLY
            or (self._bg_task is not None and not self._bg_task.done())
        ):
            return
        logger.info("[%s] Switching recording mode: %s -> %s", self.cam.id, self._mode.value, mode.value)
        await self.start(mode)

    async def set_rtsp_transport(self, transport: str) -> None:
        mode = transport.strip().lower()
        if mode not in ("udp", "tcp"):
            raise ValueError(f"Unsupported RTSP transport: {transport!r} (expected 'udp' or 'tcp')")
        if mode == self.rtsp_transport:
            return
        logger.info("[%s] Switching recorder RTSP transport: %s -> %s", self.cam.id, self.rtsp_transport, mode)
        self.rtsp_transport = mode
        if self._mode in (RecordingMode.PRE_POST, RecordingMode.CONTINUOUS) and (
            self._bg_task is not None and not self._bg_task.done()
        ):
            await self.start(self._mode)

    async def stop(self) -> None:
        async with self._mode_lock:
            await self._stop_background_locked()

    async def _terminate_proc(self, proc: Optional[asyncio.subprocess.Process]) -> None:
        await stop_ffmpeg_process(proc, timeout=3.0)

    async def _stop_background_locked(self) -> None:
        was_continuous = self._mode == RecordingMode.CONTINUOUS
        self._stop_bg.set()
        await self._terminate_proc(self._bg_proc)
        self._bg_proc = None
        if self._bg_task:
            self._bg_task.cancel()
            try:
                await self._bg_task
            except asyncio.CancelledError:
                pass
            self._bg_task = None
        if was_continuous:
            try:
                await self._flush_continuous_batch(force=True)
            except Exception:
                logger.exception("[%s] Error flushing final continuous segments", self.cam.id)

    def _clear_ring_dir(self) -> None:
        self.ring_dir.mkdir(parents=True, exist_ok=True)
        for old in self.ring_dir.glob("*"):
            if old.is_file():
                try:
                    old.unlink()
                except OSError:
                    pass
        self._archived_segments.clear()

    def _latest_ring_activity_ts(self) -> float:
        latest = 0.0
        if not self.ring_dir.exists():
            return latest
        for p in self.ring_dir.iterdir():
            try:
                mt = p.stat().st_mtime
                if mt > latest:
                    latest = mt
            except OSError:
                continue
        return latest

    def _sorted_completed_segments(self) -> list[tuple[float, Path]]:
        """
        Returns completed .ts segments ordered chronologically by filename (seg_<run_ts>_<idx>.ts).
        Because ffmpeg writes with `-hls_flags temp_file`, in-flight segments end with `.tmp`
        and only appear as `.ts` once atomically finalized.
        """
        if not self.ring_dir.exists():
            return []
        items: list[tuple[str, float, Path]] = []
        for p in self.ring_dir.glob("seg_*.ts"):
            try:
                st = p.stat()
                if st.st_size > 0:
                    items.append((p.name, st.st_mtime, p))
            except OSError:
                continue
        items.sort(key=lambda x: x[0])
        return [(mtime, path) for _name, mtime, path in items]

    def _prune_ring_segments(self, mode: RecordingMode, now: Optional[float] = None) -> None:
        now_ts = time.time() if now is None else now
        keep_window = max(60.0, float(self.settings.pre_seconds + self.settings.post_seconds + 30))
        completed = self._sorted_completed_segments()
        # Safety cap on RAM ring in case continuous archival ever falls behind
        max_unarchived = max(120, math.ceil((self.settings.continuous_segment_seconds * 2) / 2))

        for idx, (mtime, path) in enumerate(completed):
            age = now_ts - mtime
            if age <= keep_window:
                continue
            if mode == RecordingMode.CONTINUOUS and path.name not in self._archived_segments:
                if (len(completed) - idx) <= max_unarchived:
                    continue
            try:
                path.unlink()
                self._archived_segments.discard(path.name)
            except OSError:
                pass

    async def _flush_continuous_batch(self, force: bool = False) -> Optional[Path]:
        """Losslessly muxes unarchived .ts ring segments into a timestamped MP4 on local SSD."""
        now_ts = time.time()
        if not force and (now_ts - self._last_continuous_flush_ts) < self.settings.continuous_segment_seconds:
            return None

        unarchived = [
            (mtime, p)
            for mtime, p in self._sorted_completed_segments()
            if p.name not in self._archived_segments
        ]
        if not unarchived:
            self._last_continuous_flush_ts = now_ts
            return None

        span = unarchived[-1][0] - unarchived[0][0]
        if not force and len(unarchived) < 2 and span < 10.0:
            return None

        start_dt = datetime.datetime.fromtimestamp(unarchived[0][0])
        self.continuous_dir.mkdir(parents=True, exist_ok=True)
        out_path = self.continuous_dir / f"{start_dt.strftime('%Y-%m-%d_%H-%M-%S')}.mp4"
        if out_path.exists():
            out_path = self.continuous_dir / f"{start_dt.strftime('%Y-%m-%d_%H-%M-%S')}_{int(now_ts) % 1000}.mp4"

        ok = await self._concat_ts_files([p for _m, p in unarchived], out_path)
        self._last_continuous_flush_ts = now_ts
        if ok:
            for _m, p in unarchived:
                self._archived_segments.add(p.name)
            logger.debug("[%s] Flushed %d segment(s) -> %s", self.cam.id, len(unarchived), out_path.name)
            return out_path
        return None

    async def _background_loop(self, mode: RecordingMode) -> None:
        self._clear_ring_dir()
        backoff = 2.0

        while not self._stop_bg.is_set():
            run_tag = int(time.time() * 1000)
            cmd = self._build_ring_cmd(run_tag)
            started_at = time.time()
            logger.info("[%s] Starting %s background stream recorder", self.cam.id, mode.value)

            try:
                self._bg_proc = await asyncio.create_subprocess_exec(
                    *cmd,
                    stdin=asyncio.subprocess.DEVNULL,
                    stdout=asyncio.subprocess.DEVNULL,
                    stderr=asyncio.subprocess.PIPE,
                )

                stalled = False
                while not self._stop_bg.is_set() and self._bg_proc.returncode is None:
                    try:
                        await asyncio.wait_for(self._bg_proc.wait(), timeout=3.0)
                        break
                    except asyncio.TimeoutError:
                        pass

                    now_ts = time.time()
                    last_act = max(started_at, self._latest_ring_activity_ts())
                    if (now_ts - last_act) > STALL_TIMEOUT_SECONDS:
                        stalled = True
                        logger.warning(
                            "[%s] %s stream stalled for >%.0fs; restarting ffmpeg",
                            self.cam.id,
                            mode.value,
                            STALL_TIMEOUT_SECONDS,
                        )
                        await self._terminate_proc(self._bg_proc)
                        break

                    if mode == RecordingMode.CONTINUOUS:
                        await self._flush_continuous_batch(force=False)
                    self._prune_ring_segments(mode, now=now_ts)

                stderr_bytes = b""
                if self._bg_proc.stderr:
                    try:
                        stderr_bytes = await asyncio.wait_for(self._bg_proc.stderr.read(), timeout=1.0)
                    except Exception:
                        pass

                ran_for = time.time() - started_at
                if ran_for > 30.0 and not stalled:
                    backoff = 2.0
                    self.last_error = ""

                if not self._stop_bg.is_set() and not stalled:
                    err_txt = stderr_bytes.decode("utf-8", errors="replace").strip()
                    if err_txt:
                        self.last_error = err_txt[-240:]
                    logger.warning(
                        "[%s] %s recorder exited (rc=%s, ran=%.1fs): %s",
                        self.cam.id,
                        mode.value,
                        self._bg_proc.returncode,
                        ran_for,
                        err_txt[-240:],
                    )
                    # Back off more gently if the camera's RTSP server is rejecting connections
                    if ran_for < 10.0 and ("Invalid data" in err_txt or self._bg_proc.returncode == 183):
                        backoff = max(backoff, 10.0)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.last_error = str(exc)
                logger.warning("[%s] Background recorder error: %s", self.cam.id, exc)
            finally:
                await self._terminate_proc(self._bg_proc)
                self._bg_proc = None

            if not self._stop_bg.is_set():
                jittered = backoff * random.uniform(0.85, 1.15)
                try:
                    await asyncio.wait_for(self._stop_bg.wait(), timeout=jittered)
                except asyncio.TimeoutError:
                    pass
                backoff = min(60.0, backoff * 1.6)

    def _build_ring_cmd(self, run_tag: int) -> list[str]:
        self.ring_dir.mkdir(parents=True, exist_ok=True)
        seg_sec = self.settings.ring_segment_seconds
        seg_pattern = str(self.ring_dir / f"seg_{run_tag}_%06d.ts")
        playlist_path = str(self.ring_dir / "ring.m3u8")

        return [
            self.ffmpeg_bin,
            "-nostdin",
            "-hide_banner",
            "-loglevel",
            "error",
            *build_rtsp_input_args(self.rtsp_transport, RTSP_SOCKET_TIMEOUT_US),
            "-fflags",
            "+genpts+discardcorrupt",
            "-i",
            self.cam.main_rtsp,
            "-map",
            "0:v:0",
            "-map",
            "0:a:0?",
            "-c:v",
            "copy",
            "-c:a",
            "aac",
            "-b:a",
            "64k",
            "-f",
            "hls",
            "-hls_time",
            str(seg_sec),
            "-hls_list_size",
            "10",
            "-hls_flags",
            "temp_file+omit_endlist",
            "-hls_segment_filename",
            seg_pattern,
            playlist_path,
        ]

    async def _concat_ts_files(self, ts_files: list[Path], output_path: Path) -> bool:
        if not ts_files:
            return False
        output_path.parent.mkdir(parents=True, exist_ok=True)
        concat_spec = "concat:" + "|".join(str(p) for p in ts_files)
        cmd = [
            self.ffmpeg_bin,
            "-nostdin",
            "-hide_banner",
            "-loglevel",
            "error",
            "-fflags",
            "+genpts",
            "-i",
            concat_spec,
            "-map",
            "0:v:0",
            "-map",
            "0:a:0?",
            "-c:v",
            "copy",
            "-c:a",
            "copy",
            "-shortest",
            "-movflags",
            "+faststart",
            "-y",
            str(output_path),
        ]
        rc, err = await _run_ffmpeg(cmd, timeout=60.0)
        if rc == 0 and output_path.exists() and output_path.stat().st_size > 1024:
            return True
        logger.warning("[%s] TS concat failed (rc=%s): %s", self.cam.id, rc, err[-240:])
        return False

    async def _capture_snapshot_from_ring(self, output_path: Path) -> Optional[Path]:
        """Extracts an HD JPEG frame from the live /dev/shm ring (avoids a 3rd RTSP session)."""
        if not self.ring_dir.exists():
            return None
        now_ts = time.time()
        candidates: list[tuple[float, Path]] = []
        for p in self.ring_dir.glob("seg_*.ts*"):
            try:
                st = p.stat()
                if st.st_size >= 32768 and (now_ts - st.st_mtime) <= 15.0:
                    candidates.append((st.st_mtime, p))
            except OSError:
                continue
        if not candidates:
            return None

        candidates.sort(key=lambda item: item[0], reverse=True)
        output_path.parent.mkdir(parents=True, exist_ok=True)

        with tempfile.TemporaryDirectory(prefix=f"stasi_snap_{self.cam.id}_") as tmp:
            tmp_src = Path(tmp) / "frame_src.ts"
            for _mtime, src in candidates[:2]:
                try:
                    shutil.copy2(src, tmp_src)
                except OSError:
                    continue
                cmd = [
                    self.ffmpeg_bin,
                    "-nostdin",
                    "-hide_banner",
                    "-loglevel",
                    "error",
                    "-i",
                    str(tmp_src),
                    "-frames:v",
                    "1",
                    "-q:v",
                    "3",
                    "-y",
                    str(output_path),
                ]
                rc, _ = await _run_ffmpeg(cmd, timeout=6.0)
                if rc == 0 and output_path.exists() and output_path.stat().st_size > 0:
                    return output_path
        return None

    async def capture_snapshot(self, output_path: Path, prefer_ring: bool = True) -> Path:
        """Grab a single HD JPEG frame (uses live RAM ring first to avoid opening a 3rd RTSP session)."""
        output_path.parent.mkdir(parents=True, exist_ok=True)

        if prefer_ring and self._mode in (RecordingMode.PRE_POST, RecordingMode.CONTINUOUS):
            snap = await self._capture_snapshot_from_ring(output_path)
            if snap is not None:
                return snap

        urls = [self.cam.main_rtsp]
        if self.cam.sub_rtsp != self.cam.main_rtsp:
            urls.append(self.cam.sub_rtsp)

        last_err = ""
        for url in urls:
            cmd = [
                self.ffmpeg_bin,
                "-nostdin",
                "-hide_banner",
                "-loglevel",
                "error",
                *build_rtsp_input_args(self.rtsp_transport, RTSP_SOCKET_TIMEOUT_US),
                "-i",
                url,
                "-frames:v",
                "1",
                "-q:v",
                "3",
                "-y",
                str(output_path),
            ]
            rc, err = await _run_ffmpeg(cmd, timeout=12.0)
            self._last_direct_rtsp_close_ts = time.monotonic()
            if rc == 0 and output_path.exists() and output_path.stat().st_size > 0:
                return output_path
            last_err = err
            if _is_rtsp_server_rejection(err):
                break

        # Fallback to live /dev/shm ring when camera caps concurrent RTSP connections at 2
        if not prefer_ring and self._mode in (RecordingMode.PRE_POST, RecordingMode.CONTINUOUS):
            snap = await self._capture_snapshot_from_ring(output_path)
            if snap is not None:
                return snap

        raise RuntimeError(f"[{self.cam.id}] Snapshot failed: {last_err}")

    async def start_post_only_event(
        self,
        snap_path: Path,
        clip_path: Path,
        duration_seconds: Optional[int] = None,
        max_duration_seconds: Optional[int] = None,
        last_motion_ts_fn: Optional[Callable[[], float]] = None,
    ) -> Callable[[], Awaitable[Path]]:
        """
        Captures BOTH the instant HD JPEG snapshot and the post-motion MP4 clip over ONE single
        RTSP connection (`ffmpeg` dual-output). When `last_motion_ts_fn` is supplied, keeps
        recording until `duration_seconds` of quiet after the latest motion (up to
        `max_duration_seconds`) and stops `ffmpeg` cleanly via `'q'` on stdin.
        """
        tail_dur = self.settings.post_seconds if duration_seconds is None else duration_seconds
        use_dynamic_stop = last_motion_ts_fn is not None
        if use_dynamic_stop or max_duration_seconds is not None:
            raw_max = self.settings.max_clip_seconds if max_duration_seconds is None else max_duration_seconds
            max_dur = max(tail_dur, raw_max)
        else:
            max_dur = tail_dur

        if self._last_direct_rtsp_close_ts > 0.0:
            since_close = time.monotonic() - self._last_direct_rtsp_close_ts
            if 0.0 <= since_close < 1.5:
                await asyncio.sleep(1.5 - since_close)

        snap_path.parent.mkdir(parents=True, exist_ok=True)
        clip_path.parent.mkdir(parents=True, exist_ok=True)
        snap_tmp = snap_path.with_suffix(".part.jpg")
        try:
            snap_tmp.unlink(missing_ok=True)
        except OSError:
            pass

        stdin_flags = [] if use_dynamic_stop else ["-nostdin"]
        cmd = [
            self.ffmpeg_bin,
            *stdin_flags,
            "-hide_banner",
            "-loglevel",
            "error",
            *build_rtsp_input_args(self.rtsp_transport, RTSP_SOCKET_TIMEOUT_US),
            "-fflags",
            "+genpts+discardcorrupt",
            "-i",
            self.cam.main_rtsp,
            "-map",
            "0:v:0",
            "-frames:v",
            "1",
            "-update",
            "1",
            "-q:v",
            "3",
            "-y",
            str(snap_tmp),
            "-t",
            str(max_dur),
            "-map",
            "0:v:0",
            "-map",
            "0:a:0?",
            "-c:v",
            "copy",
            "-c:a",
            "aac",
            "-b:a",
            "64k",
            "-movflags",
            "+faststart",
            "-y",
            str(clip_path),
        ]

        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdin=asyncio.subprocess.PIPE if use_dynamic_stop else asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.PIPE,
        )

        def _promote_complete_jpeg() -> bool:
            try:
                if not snap_tmp.exists():
                    return False
                data = snap_tmp.read_bytes()
                if len(data) > 256 and data.startswith(b"\xff\xd8") and data.endswith(b"\xff\xd9"):
                    snap_tmp.replace(snap_path)
                    return True
            except OSError:
                pass
            return False

        snap_deadline = time.monotonic() + 12.0
        snap_ready = False
        while time.monotonic() < snap_deadline:
            if _promote_complete_jpeg():
                snap_ready = True
                break
            if proc.returncode is not None:
                snap_ready = _promote_complete_jpeg()
                break
            await asyncio.sleep(0.08)

        if not snap_ready:
            err_txt = ""
            if proc.returncode is None:
                await _stop_ffmpeg_gracefully(proc, timeout=2.5)
                err_txt = "ffmpeg timed out after 12.0s waiting for initial keyframe"
            elif proc.stderr:
                try:
                    raw_err = await asyncio.wait_for(proc.stderr.read(), timeout=1.0)
                    err_txt = raw_err.decode("utf-8", errors="replace").strip()
                except Exception:
                    pass
            self._last_direct_rtsp_close_ts = time.monotonic()
            try:
                snap_tmp.unlink(missing_ok=True)
                clip_path.unlink(missing_ok=True)
            except OSError:
                pass
            raise RuntimeError(f"[{self.cam.id}] Snapshot failed: {err_txt or f'rc={proc.returncode}'}")

        clip_start_ts = time.time()

        async def _finish_clip() -> Path:
            stopped_dynamically = False
            try:
                if last_motion_ts_fn is not None:
                    hard_stop_ts = clip_start_ts + max_dur
                    safety_deadline_ts = hard_stop_ts + 20.0
                    while proc.returncode is None:
                        now = time.time()
                        if now >= safety_deadline_ts:
                            await stop_ffmpeg_process(proc, timeout=2.5)
                            return_err = f"ffmpeg clip timed out after {max_dur + 20.0:.1f}s"
                            raise RuntimeError(f"[{self.cam.id}] Direct clip recording failed: {return_err}")
                        latest_motion = max(clip_start_ts, last_motion_ts_fn())
                        quiet_target_ts = min(
                            hard_stop_ts,
                            max(clip_start_ts + tail_dur, latest_motion + tail_dur),
                        )
                        if now >= quiet_target_ts:
                            stopped_dynamically = True
                            await _stop_ffmpeg_gracefully(proc, timeout=6.0)
                            break
                        wait_sec = min(0.5, max(0.05, quiet_target_ts - now))
                        try:
                            await asyncio.wait_for(proc.wait(), timeout=wait_sec)
                            break
                        except asyncio.TimeoutError:
                            pass

                    stderr_bytes = b""
                    if proc.stderr is not None:
                        try:
                            stderr_bytes = await asyncio.wait_for(proc.stderr.read(), timeout=2.0)
                        except Exception:
                            pass
                    rc = 0 if proc.returncode == 0 else (proc.returncode if proc.returncode is not None else -1)
                    err = stderr_bytes.decode("utf-8", errors="replace").strip()
                else:
                    _, stderr_bytes = await asyncio.wait_for(proc.communicate(), timeout=max_dur + 20.0)
                    rc = proc.returncode or 0
                    err = stderr_bytes.decode("utf-8", errors="replace").strip()
            except asyncio.TimeoutError:
                await stop_ffmpeg_process(proc, timeout=2.5)
                rc = -1
                err = f"ffmpeg clip timed out after {max_dur + 20.0:.1f}s"
            except asyncio.CancelledError:
                await _stop_ffmpeg_gracefully(proc, timeout=2.5)
                raise
            finally:
                self._last_direct_rtsp_close_ts = time.monotonic()
                try:
                    snap_tmp.unlink(missing_ok=True)
                except OSError:
                    pass

            clip_ok = (
                rc == 0 and clip_path.exists() and clip_path.stat().st_size > 1024
            ) or (stopped_dynamically and rc == 255 and _is_valid_mp4(clip_path))
            if clip_ok:
                elapsed = max(0.0, time.time() - clip_start_ts)
                logger.info(
                    "[%s] Motion clip finalized (%.1fs, post_only -> %s)",
                    self.cam.id,
                    elapsed,
                    clip_path.name,
                )
                return clip_path
            raise RuntimeError(f"[{self.cam.id}] Direct clip recording failed: {err or f'rc={rc}'}")

        return _finish_clip

    async def record_direct_clip(
        self,
        output_path: Path,
        duration_seconds: int,
        max_duration_seconds: Optional[int] = None,
        last_motion_ts_fn: Optional[Callable[[], float]] = None,
    ) -> Path:
        """Record an HD MP4 clip directly via -c:v copy (zero video re-encoding)."""
        output_path.parent.mkdir(parents=True, exist_ok=True)
        # If a direct RTSP session (e.g. cold-ring snapshot) just closed <1.5s ago, let LIVE555 finish freeing Slot 2
        if self._last_direct_rtsp_close_ts > 0.0:
            since_close = time.monotonic() - self._last_direct_rtsp_close_ts
            if 0.0 <= since_close < 1.5:
                await asyncio.sleep(1.5 - since_close)
        urls = [self.cam.main_rtsp]
        if self.cam.sub_rtsp != self.cam.main_rtsp:
            urls.append(self.cam.sub_rtsp)

        use_dynamic_stop = last_motion_ts_fn is not None
        max_dur = (
            max(duration_seconds, self.settings.max_clip_seconds if max_duration_seconds is None else max_duration_seconds)
            if (use_dynamic_stop or max_duration_seconds is not None)
            else duration_seconds
        )

        last_err = ""
        for url in urls:
            stdin_flags = [] if use_dynamic_stop else ["-nostdin"]
            cmd = [
                self.ffmpeg_bin,
                *stdin_flags,
                "-hide_banner",
                "-loglevel",
                "error",
                *build_rtsp_input_args(self.rtsp_transport, RTSP_SOCKET_TIMEOUT_US),
                "-fflags",
                "+genpts+discardcorrupt",
                "-i",
                url,
                "-t",
                str(max_dur),
                "-map",
                "0:v:0",
                "-map",
                "0:a:0?",
                "-c:v",
                "copy",
                "-c:a",
                "aac",
                "-b:a",
                "64k",
                "-movflags",
                "+faststart",
                "-y",
                str(output_path),
            ]
            if not use_dynamic_stop:
                rc, err = await _run_ffmpeg(cmd, timeout=max_dur + 20.0)
                self._last_direct_rtsp_close_ts = time.monotonic()
                if rc == 0 and output_path.exists() and output_path.stat().st_size > 1024:
                    return output_path
            else:
                clip_start_ts = time.time()
                proc = await asyncio.create_subprocess_exec(
                    *cmd,
                    stdin=asyncio.subprocess.PIPE,
                    stdout=asyncio.subprocess.DEVNULL,
                    stderr=asyncio.subprocess.PIPE,
                )
                stopped_dynamically = False
                try:
                    hard_stop_ts = clip_start_ts + max_dur
                    safety_deadline_ts = hard_stop_ts + 20.0
                    while proc.returncode is None:
                        now = time.time()
                        if now >= safety_deadline_ts:
                            await stop_ffmpeg_process(proc, timeout=2.5)
                            break
                        assert last_motion_ts_fn is not None
                        latest_motion = max(clip_start_ts, last_motion_ts_fn())
                        quiet_target_ts = min(
                            hard_stop_ts,
                            max(clip_start_ts + duration_seconds, latest_motion + duration_seconds),
                        )
                        if now >= quiet_target_ts:
                            stopped_dynamically = True
                            await _stop_ffmpeg_gracefully(proc, timeout=6.0)
                            break
                        wait_sec = min(0.5, max(0.05, quiet_target_ts - now))
                        try:
                            await asyncio.wait_for(proc.wait(), timeout=wait_sec)
                            break
                        except asyncio.TimeoutError:
                            pass
                    stderr_bytes = b""
                    if proc.stderr is not None:
                        try:
                            stderr_bytes = await asyncio.wait_for(proc.stderr.read(), timeout=2.0)
                        except Exception:
                            pass
                    rc = 0 if proc.returncode == 0 else (proc.returncode if proc.returncode is not None else -1)
                    err = stderr_bytes.decode("utf-8", errors="replace").strip()
                except asyncio.CancelledError:
                    await _stop_ffmpeg_gracefully(proc, timeout=2.5)
                    raise
                finally:
                    self._last_direct_rtsp_close_ts = time.monotonic()

                if (rc == 0 and output_path.exists() and output_path.stat().st_size > 1024) or (
                    stopped_dynamically and rc == 255 and _is_valid_mp4(output_path)
                ):
                    return output_path

            last_err = err
            if _is_rtsp_server_rejection(err):
                break
        raise RuntimeError(f"[{self.cam.id}] Direct clip recording failed: {last_err}")

    async def record_manual_or_direct_clip(self, output_path: Path, duration_seconds: int) -> Path:
        """Records an on-demand clip using the RAM ring when active (avoids 3rd RTSP stream), else direct."""
        if self._mode in (RecordingMode.PRE_POST, RecordingMode.CONTINUOUS):
            clip = await self._capture_pre_post_clip(
                output_path,
                pre_seconds_override=2,
                post_seconds_override=max(2, duration_seconds - 2),
            )
            if clip is not None:
                return clip
        return await self.record_direct_clip(output_path, duration_seconds)

    async def record_motion_clip(
        self,
        output_path: Path,
        last_motion_ts_fn: Optional[Callable[[], float]] = None,
    ) -> Path:
        """Record a motion event clip according to the active recording mode."""
        if self._mode in (RecordingMode.PRE_POST, RecordingMode.CONTINUOUS):
            clip = (
                await self._capture_pre_post_clip(output_path, last_motion_ts_fn=last_motion_ts_fn)
                if last_motion_ts_fn is not None
                else await self._capture_pre_post_clip(output_path)
            )
            if clip is not None:
                return clip
            logger.info("[%s] Ring buffer not warm/live; falling back to direct post-clip", self.cam.id)

        if last_motion_ts_fn is not None:
            return await self.record_direct_clip(
                output_path,
                self.settings.post_seconds,
                last_motion_ts_fn=last_motion_ts_fn,
            )
        return await self.record_direct_clip(output_path, self.settings.post_seconds)

    def _select_pre_segments(
        self,
        completed: list[tuple[float, Path]],
        trigger_ts: float,
        pre_seconds: Optional[int] = None,
    ) -> list[tuple[float, Path]]:
        """Picks fresh completed segments covering ~pre_seconds before trigger_ts."""
        if not completed:
            return []
        pre_sec = self.settings.pre_seconds if pre_seconds is None else pre_seconds
        newest_mtime = completed[-1][0]
        if (trigger_ts - newest_mtime) > MAX_RING_STALE_SECONDS:
            logger.warning(
                "[%s] Ring segments are stale (age=%.1fs > %.1fs); ignoring stale ring",
                self.cam.id,
                trigger_ts - newest_mtime,
                MAX_RING_STALE_SECONDS,
            )
            return []

        max_count = max(2, math.ceil(pre_sec / self.settings.ring_segment_seconds) + 1)
        selected: list[tuple[float, Path]] = []
        covered_sec = 0.0

        for idx in range(len(completed) - 1, -1, -1):
            mtime, path = completed[idx]
            if (trigger_ts - mtime) > (pre_sec + MAX_RING_STALE_SECONDS + 10.0):
                break
            est_dur = (
                max(1.0, mtime - completed[idx - 1][0])
                if idx > 0
                else float(self.settings.ring_segment_seconds)
            )
            selected.append((mtime, path))
            covered_sec += est_dur
            if covered_sec >= pre_sec or len(selected) >= max_count:
                break

        selected.reverse()
        return selected

    async def _capture_pre_post_clip(
        self,
        output_path: Path,
        pre_seconds_override: Optional[int] = None,
        post_seconds_override: Optional[int] = None,
        max_post_seconds_override: Optional[int] = None,
        last_motion_ts_fn: Optional[Callable[[], float]] = None,
    ) -> Optional[Path]:
        if not self.ring_dir.exists():
            return None

        pre_sec = self.settings.pre_seconds if pre_seconds_override is None else pre_seconds_override
        post_sec = self.settings.post_seconds if post_seconds_override is None else post_seconds_override
        if last_motion_ts_fn is not None or max_post_seconds_override is not None:
            raw_max = (
                self.settings.max_clip_seconds
                if max_post_seconds_override is None
                else max_post_seconds_override
            )
            max_post_sec = max(post_sec, raw_max)
        else:
            max_post_sec = post_sec

        trigger_ts = time.time()
        pre_segments = self._select_pre_segments(
            self._sorted_completed_segments(), trigger_ts, pre_seconds=pre_sec
        )
        if not pre_segments:
            return None

        with tempfile.TemporaryDirectory(prefix=f"stasi_clip_{self.cam.id}_") as tmp:
            tmp_dir = Path(tmp)
            copied_files: list[Path] = []
            seen_names: set[str] = set()

            for _mtime, src in pre_segments:
                dst = tmp_dir / f"part_{len(copied_files):04d}.ts"
                try:
                    shutil.copy2(src, dst)
                    copied_files.append(dst)
                    seen_names.add(src.name)
                except OSError:
                    continue

            last_pre_name = pre_segments[-1][1].name
            post_copied = 0
            max_copied_mtime = 0.0
            last_seg_arrival_ts = trigger_ts

            while True:
                latest_motion = (
                    trigger_ts
                    if last_motion_ts_fn is None
                    else max(trigger_ts, last_motion_ts_fn())
                )
                target_end_ts = min(
                    trigger_ts + max_post_sec,
                    max(trigger_ts + post_sec, latest_motion + post_sec),
                )
                # Allow up to one full camera GOP (~8.5s) past target_end_ts so the final keyframe closes
                if time.time() >= (target_end_ts + 8.5):
                    break

                await asyncio.sleep(0.5)
                now = time.time()
                candidates = self._sorted_completed_segments()
                for mtime, src in candidates:
                    if src.name in seen_names:
                        continue
                    if src.name <= last_pre_name and mtime < trigger_ts:
                        continue
                    if mtime < trigger_ts - 1.0:
                        continue
                    dst = tmp_dir / f"part_{len(copied_files):04d}.ts"
                    try:
                        shutil.copy2(src, dst)
                        copied_files.append(dst)
                        seen_names.add(src.name)
                        post_copied += 1
                        max_copied_mtime = max(max_copied_mtime, mtime)
                        last_seg_arrival_ts = now
                    except OSError:
                        continue

                # Re-evaluate target_end_ts in case motion arrived during sleep
                latest_motion = (
                    trigger_ts
                    if last_motion_ts_fn is None
                    else max(trigger_ts, last_motion_ts_fn())
                )
                target_end_ts = min(
                    trigger_ts + max_post_sec,
                    max(trigger_ts + post_sec, latest_motion + post_sec),
                )
                if max_copied_mtime >= target_end_ts and (
                    last_motion_ts_fn is None or now >= target_end_ts
                ):
                    break
                # Fast-fail if ring stalled right at trigger even though substream still sees motion
                if post_copied == 0 and (now - last_seg_arrival_ts) >= (post_sec + 8.5):
                    break

            if post_copied == 0:
                logger.warning(
                    "[%s] No new ring segments arrived after motion trigger; falling back to direct clip",
                    self.cam.id,
                )
                return None

            if await self._concat_ts_files(copied_files, output_path):
                logger.info(
                    "[%s] Motion clip finalized (%d segments, ring -> %s)",
                    self.cam.id,
                    len(copied_files),
                    output_path.name,
                )
                return output_path
            return None


def prune_continuous_recordings(continuous_root: Path, max_gb: float) -> int:
    """Deletes oldest 24/7 continuous segments if total size exceeds max_gb."""
    if not continuous_root.exists() or max_gb <= 0:
        return 0

    max_bytes = int(max_gb * (1024**3))
    files: list[tuple[float, int, Path]] = []
    total_bytes = 0
    for path in continuous_root.rglob("*.mp4"):
        try:
            st = path.stat()
            files.append((st.st_mtime, st.st_size, path))
            total_bytes += st.st_size
        except OSError:
            continue

    if total_bytes <= max_bytes:
        return 0

    files.sort(key=lambda item: item[0])
    removed = 0
    newest_per_dir: dict[Path, Path] = {}
    for _mtime, _size, path in files:
        newest_per_dir[path.parent] = path

    for _mtime, size, path in files:
        if total_bytes <= max_bytes:
            break
        if newest_per_dir.get(path.parent) == path:
            continue
        try:
            path.unlink()
            total_bytes -= size
            removed += 1
        except OSError:
            continue

    if removed:
        logger.info(
            "Pruned %d old continuous segments (remaining %.2f GB)",
            removed,
            total_bytes / (1024**3),
        )
    return removed
