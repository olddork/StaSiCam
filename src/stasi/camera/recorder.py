"""Low-CPU ffmpeg (-c copy) snapshot, RAM pre-buffer ring, clip, and 24/7 continuous recorder."""

from __future__ import annotations

import asyncio
from collections import deque
import datetime
import logging
import math
import os
import random
import re
import shutil
import signal
import tempfile
import time
from pathlib import Path
from typing import Awaitable, Callable, Optional

from stasi.camera.mediamtx import MediaMTXClient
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
# Cap on-demand TCP main-stream clips below camera's 60.0s hardcoded TCP liveness reset (52s + 1s connect + 2s close = 55s < 60s)
PROXY_ON_DEMAND_TCP_MAX_CLIP_SECONDS = 52
# Repairs budget IPC firmware that transmits every 640-byte 16 kHz G.711 A-law packet twice back-to-back
# AND restores true 16 kHz after MediaMTX's RFC 3551 rewrite (static PT 8 -> PCMA/8000)
AUDIO_DEDUP_PCMA_16K_FILTER = "aselect='not(mod(n,2))',asetrate=16000,asetpts=N/SR/TB"
CREDENTIAL_URL_RE = re.compile(r"://[^/\s?#'\"]+@")


def redact_credentials(text: str) -> str:
    """Redacts URL credentials (`://user:pass@`) before logging or storing error text."""
    if not text:
        return ""
    return CREDENTIAL_URL_RE.sub("://***:***@", text)


def build_rtsp_input_args(transport: str = "udp", timeout_us: str = RTSP_SOCKET_TIMEOUT_US) -> list[str]:
    """Builds ffmpeg RTSP input flags tuned for the chosen transport ('udp', 'tcp', or 'proxy')."""
    mode = (transport or "udp").strip().lower()
    if mode in ("tcp", "proxy"):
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


async def _stop_ffmpeg_gracefully(proc: Optional[asyncio.subprocess.Process], timeout: float = 10.0) -> None:
    """
    Stops a live ffmpeg recording cleanly using a SINGLE SIGINT (never combining stdin 'q' + SIGINT,
    which triggers 'Immediate exit requested' in ffmpeg and skips MP4 trailer / RTSP TEARDOWN).
    """
    await stop_ffmpeg_process(proc, timeout=timeout)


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
    """True when the camera's RTSP server (:554) or upstream proxy confirmed the camera is unavailable."""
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
            "upstream stream not available",
        )
    )


def _is_benign_decode_stderr(err: str) -> bool:
    """True if stderr only contains non-fatal RTP/H.264 packet-loss decode warnings from an otherwise live session."""
    lines = [ln.strip().lower() for ln in (err or "").splitlines() if ln.strip()]
    if not lines:
        return True
    fatal_markers = (
        "error opening",
        "404 not found",
        "400 bad request",
        "connection ",
        "timed out",
        "invalid argument",
        "invalid data found",
        "permission denied",
        "no space left",
        "method describe failed",
        "method setup failed",
    )
    benign_markers = (
        "error while decoding mb",
        "bytestream",
        "concealing",
        "corrupt decoded frame",
        "cabac decode",
        "missing picture",
        "non-existing pps",
        "non-existing sps",
        "rtp: missed",
        "max delay reached",
        "co located pocs unavailable",
        "reference picture missing",
    )
    for ln in lines:
        if any(bad in ln for bad in fatal_markers):
            return False
        if not any(ok in ln for ok in benign_markers):
            return False
    return True


async def _run_ffmpeg(cmd: list[str], timeout: float) -> tuple[int, str]:
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        _, stderr = await asyncio.wait_for(proc.communicate(), timeout=timeout)
        return proc.returncode or 0, redact_credentials(stderr.decode("utf-8", errors="replace"))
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
        on_error: Optional[Callable[[str], None]] = None,
        main_rtsp: Optional[str] = None,
        sub_rtsp: Optional[str] = None,
        mediamtx: Optional[MediaMTXClient] = None,
        on_upstream_drop: Optional[Callable[[str], None]] = None,
    ) -> None:
        self.cam = cam
        self.settings = rec_settings
        self.ffmpeg_bin = ffmpeg_bin
        self.rtsp_transport = (cam.rtsp_transport or rtsp_transport or "udp").strip().lower()
        self.main_rtsp: str = main_rtsp or cam.main_rtsp
        self.sub_rtsp: str = sub_rtsp or cam.sub_rtsp
        self.on_error = on_error
        self.mediamtx = mediamtx
        self.on_upstream_drop = on_upstream_drop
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
        self.last_clip_truncated: bool = False
        self._bg_refresh_timestamps: deque[float] = deque()
        self._last_bg_refresh_warn_ts: float = 0.0

    def _notify_error(self, detail: str) -> None:
        if self.on_error:
            try:
                self.on_error(redact_credentials(detail))
            except Exception:
                pass

    async def _wait_proxy_ready_for_capture(self, target: str = "main", max_wait: float = 6.0) -> None:
        if self.rtsp_transport != "proxy" or not self.mediamtx or not self.mediamtx.enabled:
            return
        distinct_sub = bool(self.cam.sub_rtsp and self.cam.sub_rtsp != self.cam.main_rtsp)
        main_on_demand = (self._mode == RecordingMode.POST_ONLY) and distinct_sub
        if target == "main" and main_on_demand:
            # On-demand TCP main path only opens upstream when ffmpeg connects; just ensure config exists
            await self.mediamtx.ensure_path_configured(
                self.cam.id,
                "main",
                self.cam.main_rtsp,
                self.cam.sub_rtsp,
                main_on_demand=True,
            )
            return

        state, _waited, _rereg = await self.mediamtx.wait_until_path_ready(
            self.cam.id,
            target,
            self.cam.main_rtsp,
            self.cam.sub_rtsp,
            stop_event=None,
            max_wait_seconds=max_wait,
            poll_interval=0.4,
            main_on_demand=main_on_demand,
        )
        if state == "not_ready":
            raise RuntimeError(
                f"MediaMTX upstream stream not available for {self.cam.id}_{target} (camera offline or reconnecting)"
            )

    @property
    def mode(self) -> RecordingMode:
        return self._mode

    def is_ring_fresh(self, max_age_seconds: float = MAX_RING_STALE_SECONDS) -> bool:
        """Returns True if the RAM ring has written segment activity within max_age_seconds."""
        latest = self._latest_ring_activity_ts()
        return latest > 0.0 and (time.time() - latest) <= max_age_seconds

    async def start(self, mode: Optional[RecordingMode] = None) -> None:
        async with self._mode_lock:
            prev_mode = self._mode
            if mode is not None:
                self._mode = mode
            await self._stop_background_locked(prev_mode)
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
        if mode not in ("udp", "tcp", "proxy"):
            raise ValueError(f"Unsupported RTSP transport: {transport!r} (expected 'udp', 'tcp', or 'proxy')")
        if mode == self.rtsp_transport:
            return
        logger.info("[%s] Switching recorder RTSP transport: %s -> %s", self.cam.id, self.rtsp_transport, mode)
        self.rtsp_transport = mode
        if self._mode in (RecordingMode.PRE_POST, RecordingMode.CONTINUOUS) and (
            self._bg_task is not None and not self._bg_task.done()
        ):
            await self.start(self._mode)

    async def reconfigure_endpoint(self, main_rtsp: str, sub_rtsp: str, transport: str) -> None:
        mode = transport.strip().lower()
        if mode not in ("udp", "tcp", "proxy"):
            raise ValueError(f"Unsupported RTSP transport: {transport!r}")
        was_running = self._mode in (RecordingMode.PRE_POST, RecordingMode.CONTINUOUS) and (
            self._bg_task is not None and not self._bg_task.done()
        )
        await self.stop()
        self.main_rtsp = main_rtsp
        self.sub_rtsp = sub_rtsp
        self.rtsp_transport = mode
        if was_running:
            await self.start(self._mode)

    async def stop(self) -> None:
        async with self._mode_lock:
            await self._stop_background_locked()

    async def _terminate_proc(self, proc: Optional[asyncio.subprocess.Process]) -> None:
        await stop_ffmpeg_process(proc, timeout=3.0)

    async def _stop_background_locked(self, prev_mode: Optional[RecordingMode] = None) -> None:
        effective_mode = self._mode if prev_mode is None else prev_mode
        was_continuous = effective_mode == RecordingMode.CONTINUOUS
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
        seg_sec = max(1, self.settings.ring_segment_seconds)
        max_unarchived = max(120, math.ceil(self.settings.continuous_segment_seconds / seg_sec) * 2)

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
            if self.rtsp_transport == "proxy" and self.mediamtx and self.mediamtx.enabled:
                waiting_logged = False
                wait_started = time.monotonic()
                distinct_sub = bool(self.cam.sub_rtsp and self.cam.sub_rtsp != self.cam.main_rtsp)
                upstream_reason = (
                    "TCP reconnect / stale camera slot or Wi-Fi drop"
                    if distinct_sub
                    else "UDP timeout / Wi-Fi drop"
                )
                while not self._stop_bg.is_set():
                    state, _chunk_wait, _rereg = await self.mediamtx.wait_until_path_ready(
                        self.cam.id,
                        "main",
                        self.cam.main_rtsp,
                        self.cam.sub_rtsp,
                        stop_event=self._stop_bg,
                        max_wait_seconds=20.0,
                        poll_interval=1.0,
                    )
                    total_wait = time.monotonic() - wait_started
                    if state in ("ready", "unreachable", "stopped"):
                        if state == "ready" and waiting_logged:
                            backoff = 2.0
                            logger.info(
                                "[%s] MediaMTX main stream ready after %.1fs upstream wait",
                                self.cam.id,
                                total_wait,
                            )
                        elif state == "ready" and total_wait >= 1.5:
                            backoff = 2.0
                            logger.debug(
                                "[%s] MediaMTX main stream reconnected after %.1fs wait",
                                self.cam.id,
                                total_wait,
                            )
                        break

                    drop_msg = f"MediaMTX upstream {self.cam.id}_main waiting for camera stream"
                    self.last_error = drop_msg
                    if not waiting_logged:
                        waiting_logged = True
                        logger.warning(
                            "[%s] MediaMTX main stream not ready after %.0fs (%s); waiting for upstream recovery",
                            self.cam.id,
                            total_wait,
                            upstream_reason,
                        )
                        if self.on_upstream_drop:
                            try:
                                self.on_upstream_drop(
                                    f"Camera main stream lost in MediaMTX ({upstream_reason})"
                                )
                            except Exception:
                                pass
                    self._prune_ring_segments(mode)
                if self._stop_bg.is_set():
                    break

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
                        stall_msg = f"{mode.value} stream stalled for >{STALL_TIMEOUT_SECONDS:.0f}s (transport={self.rtsp_transport})"
                        self.last_error = stall_msg
                        logger.warning(
                            "[%s] %s stream stalled for >%.0fs (transport=%s); restarting ffmpeg",
                            self.cam.id,
                            mode.value,
                            STALL_TIMEOUT_SECONDS,
                            self.rtsp_transport,
                        )
                        self._notify_error(stall_msg)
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

                now_end = time.time()
                ran_for = now_end - started_at
                if ran_for > 30.0 and not stalled:
                    backoff = 2.0
                    self.last_error = ""

                if not self._stop_bg.is_set() and not stalled:
                    err_txt = redact_credentials(stderr_bytes.decode("utf-8", errors="replace").strip())
                    benign_err = _is_benign_decode_stderr(err_txt)
                    if err_txt and not (rc_val := self._bg_proc.returncode) == 0:
                        self.last_error = err_txt[-240:]
                    else:
                        rc_val = self._bg_proc.returncode
                        if err_txt and not benign_err:
                            self.last_error = err_txt[-240:]
                    if rc_val == 0 and ran_for >= 45.0 and benign_err:
                        self._bg_refresh_timestamps.append(now_end)
                        cutoff_1h = now_end - 3600.0
                        while self._bg_refresh_timestamps and self._bg_refresh_timestamps[0] < cutoff_1h:
                            self._bg_refresh_timestamps.popleft()
                        refreshes_1h = len(self._bg_refresh_timestamps)
                        decode_note = " (had minor RTP/H.264 packet-loss glitch)" if err_txt else ""
                        logger.info(
                            "[%s] %s recorder session closed by camera after %.1fs (rc=0, transport=%s, %d in last 1h)%s — ~3s+keyframe gap",
                            self.cam.id,
                            mode.value,
                            ran_for,
                            self.rtsp_transport,
                            refreshes_1h,
                            decode_note,
                        )
                        if refreshes_1h >= 5 and (now_end - self._last_bg_refresh_warn_ts) >= 900.0:
                            self._last_bg_refresh_warn_ts = now_end
                            logger.warning(
                                "[%s] %d %s recorder reconnects in the last hour (transport=%s) — losing ~3-5s per reconnect",
                                self.cam.id,
                                refreshes_1h,
                                mode.value,
                                self.rtsp_transport,
                            )
                    else:
                        logger.warning(
                            "[%s] %s recorder exited (rc=%s, ran=%.1fs, transport=%s): %s",
                            self.cam.id,
                            mode.value,
                            rc_val,
                            ran_for,
                            self.rtsp_transport,
                            err_txt[-240:],
                        )
                        self._notify_error(
                            err_txt[-240:] or f"{mode.value} recorder exited (rc={rc_val}, ran={ran_for:.1f}s)"
                        )
                    # Back off more gently if the camera's RTSP server is rejecting connections
                    if ran_for < 10.0 and ("Invalid data" in err_txt or rc_val == 183):
                        backoff = max(backoff, 10.0)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                safe_exc = redact_credentials(str(exc))
                self.last_error = safe_exc
                logger.warning("[%s] Background recorder error: %s", self.cam.id, safe_exc)
                self._notify_error(safe_exc)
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

    def _build_audio_output_args(self) -> list[str]:
        """Builds ffmpeg audio mapping/encoding/filter args according to camera/global audio_fix."""
        mode = (self.cam.audio_fix or self.settings.audio_fix or "dedup_pcma_16k").strip().lower()
        if mode == "mute":
            return ["-an"]
        if mode == "none":
            return ["-map", "0:a:0?", "-c:a", "aac", "-b:a", "64k"]
        return [
            "-map",
            "0:a:0?",
            "-c:a",
            "aac",
            "-b:a",
            "64k",
            "-af",
            AUDIO_DEDUP_PCMA_16K_FILTER,
        ]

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
            self.main_rtsp,
            "-map",
            "0:v:0",
            "-c:v",
            "copy",
            *self._build_audio_output_args(),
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

    async def _concat_ts_files(
        self,
        ts_files: list[Path],
        output_path: Path,
        max_duration_seconds: Optional[float] = None,
    ) -> bool:
        if not ts_files:
            return False
        output_path.parent.mkdir(parents=True, exist_ok=True)
        concat_spec = "concat:" + "|".join(str(p) for p in ts_files)
        trim_args = (
            ["-t", f"{max_duration_seconds:.2f}"]
            if max_duration_seconds is not None and max_duration_seconds > 0
            else []
        )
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
            *trim_args,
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

        urls = [self.main_rtsp]
        if self.sub_rtsp != self.main_rtsp:
            urls.append(self.sub_rtsp)

        last_err = ""
        for idx, url in enumerate(urls):
            try:
                await self._wait_proxy_ready_for_capture("main" if idx == 0 else "sub", max_wait=6.0)
            except RuntimeError as exc:
                last_err = redact_credentials(str(exc))
                break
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

        raise RuntimeError(f"[{self.cam.id}] Snapshot failed: {redact_credentials(last_err)}")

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
        if self.rtsp_transport == "proxy":
            max_dur = min(max_dur, PROXY_ON_DEMAND_TCP_MAX_CLIP_SECONDS)

        if self.rtsp_transport != "proxy" and self._last_direct_rtsp_close_ts > 0.0:
            since_close = time.monotonic() - self._last_direct_rtsp_close_ts
            if 0.0 <= since_close < 1.5:
                await asyncio.sleep(1.5 - since_close)
        await self._wait_proxy_ready_for_capture("main", max_wait=6.0)

        snap_path.parent.mkdir(parents=True, exist_ok=True)
        clip_path.parent.mkdir(parents=True, exist_ok=True)
        snap_tmp = snap_path.with_suffix(".part.jpg")
        try:
            snap_tmp.unlink(missing_ok=True)
        except OSError:
            pass

        cmd = [
            self.ffmpeg_bin,
            "-nostdin",
            "-hide_banner",
            "-loglevel",
            "error",
            *build_rtsp_input_args(self.rtsp_transport, RTSP_SOCKET_TIMEOUT_US),
            "-use_wallclock_as_timestamps",
            "1",
            "-fflags",
            "+genpts+discardcorrupt",
            "-i",
            self.main_rtsp,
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
            "-c:v",
            "copy",
            "-video_track_timescale",
            "90000",
            *self._build_audio_output_args(),
            "-movflags",
            "+faststart",
            "-y",
            str(clip_path),
        ]

        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdin=asyncio.subprocess.DEVNULL,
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
                    err_txt = redact_credentials(raw_err.decode("utf-8", errors="replace").strip())
                except Exception:
                    pass
            self._last_direct_rtsp_close_ts = time.monotonic()
            try:
                snap_tmp.unlink(missing_ok=True)
                clip_path.unlink(missing_ok=True)
            except OSError:
                pass
            raise RuntimeError(
                f"[{self.cam.id}] Snapshot failed: {redact_credentials(err_txt) or f'rc={proc.returncode}'}"
            )

        clip_start_ts = time.time()
        self.last_clip_truncated = False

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
                            await _stop_ffmpeg_gracefully(proc, timeout=10.0)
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
                    err = redact_credentials(stderr_bytes.decode("utf-8", errors="replace").strip())
                else:
                    _, stderr_bytes = await asyncio.wait_for(proc.communicate(), timeout=max_dur + 20.0)
                    rc = proc.returncode or 0
                    err = redact_credentials(stderr_bytes.decode("utf-8", errors="replace").strip())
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
            ) or (stopped_dynamically and rc in (0, 255, -2) and _is_valid_mp4(clip_path))
            if clip_ok:
                elapsed = max(0.0, time.time() - clip_start_ts)
                expected_min = min(float(tail_dur), float(max_dur)) * 0.8
                if last_motion_ts_fn is not None and not stopped_dynamically and elapsed < expected_min:
                    if not _is_valid_mp4(clip_path):
                        raise RuntimeError(
                            f"[{self.cam.id}] Direct clip recording failed: premature stream EOF after {elapsed:.1f}s"
                        )
                    self.last_clip_truncated = True
                    trunc_msg = (
                        f"Motion clip cut short by camera stream EOF after {elapsed:.1f}s "
                        f"(expected >={tail_dur}s, transport={self.rtsp_transport})"
                    )
                    self.last_error = trunc_msg
                    logger.warning("[%s] %s -> %s", self.cam.id, trunc_msg, clip_path.name)
                    self._notify_error(trunc_msg)
                else:
                    logger.info(
                        "[%s] Motion clip finalized (%.1fs, post_only -> %s)",
                        self.cam.id,
                        elapsed,
                        clip_path.name,
                    )
                return clip_path
            raise RuntimeError(
                f"[{self.cam.id}] Direct clip recording failed: {redact_credentials(err) or f'rc={rc}'}"
            )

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
        if self.rtsp_transport != "proxy" and self._last_direct_rtsp_close_ts > 0.0:
            since_close = time.monotonic() - self._last_direct_rtsp_close_ts
            if 0.0 <= since_close < 1.5:
                await asyncio.sleep(1.5 - since_close)
        urls = [self.main_rtsp]
        if self.sub_rtsp != self.main_rtsp:
            urls.append(self.sub_rtsp)

        use_dynamic_stop = last_motion_ts_fn is not None
        max_dur = (
            max(duration_seconds, self.settings.max_clip_seconds if max_duration_seconds is None else max_duration_seconds)
            if (use_dynamic_stop or max_duration_seconds is not None)
            else duration_seconds
        )
        if self.rtsp_transport == "proxy" and self._mode == RecordingMode.POST_ONLY:
            max_dur = min(max_dur, PROXY_ON_DEMAND_TCP_MAX_CLIP_SECONDS)

        last_err = ""
        for idx, url in enumerate(urls):
            try:
                await self._wait_proxy_ready_for_capture("main" if idx == 0 else "sub", max_wait=6.0)
            except RuntimeError as exc:
                last_err = redact_credentials(str(exc))
                break
            cmd = [
                self.ffmpeg_bin,
                "-nostdin",
                "-hide_banner",
                "-loglevel",
                "error",
                *build_rtsp_input_args(self.rtsp_transport, RTSP_SOCKET_TIMEOUT_US),
                "-use_wallclock_as_timestamps",
                "1",
                "-fflags",
                "+genpts+discardcorrupt",
                "-i",
                url,
                "-t",
                str(max_dur),
                "-map",
                "0:v:0",
                "-c:v",
                "copy",
                "-video_track_timescale",
                "90000",
                *self._build_audio_output_args(),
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
                    stdin=asyncio.subprocess.DEVNULL,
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
                            await _stop_ffmpeg_gracefully(proc, timeout=10.0)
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
                    err = redact_credentials(stderr_bytes.decode("utf-8", errors="replace").strip())
                except asyncio.CancelledError:
                    await _stop_ffmpeg_gracefully(proc, timeout=2.5)
                    raise
                finally:
                    self._last_direct_rtsp_close_ts = time.monotonic()

                if (rc == 0 and output_path.exists() and output_path.stat().st_size > 1024) or (
                    stopped_dynamically and rc in (0, 255, -2) and _is_valid_mp4(output_path)
                ):
                    return output_path

            last_err = err
            if _is_rtsp_server_rejection(err):
                break
        raise RuntimeError(f"[{self.cam.id}] Direct clip recording failed: {redact_credentials(last_err)}")

    async def record_manual_or_direct_clip(self, output_path: Path, duration_seconds: int) -> Path:
        """Records an on-demand clip using the RAM ring when active (avoids 3rd RTSP stream), else direct."""
        if self._mode in (RecordingMode.PRE_POST, RecordingMode.CONTINUOUS):
            clip = await self._capture_pre_post_clip(
                output_path,
                pre_seconds_override=0,
                post_seconds_override=max(2, duration_seconds),
                trim_duration_seconds=float(duration_seconds),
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
        trim_duration_seconds: Optional[float] = None,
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
        completed_now = self._sorted_completed_segments()
        if pre_sec > 0:
            pre_segments = self._select_pre_segments(
                completed_now, trigger_ts, pre_seconds=pre_sec
            )
            if not pre_segments:
                return None
            last_pre_name = pre_segments[-1][1].name
            clip_origin_ts = trigger_ts
        else:
            if not completed_now or (trigger_ts - completed_now[-1][0]) > MAX_RING_STALE_SECONDS:
                return None
            pre_segments = []
            last_pre_mtime, last_pre_path = completed_now[-1]
            last_pre_name = last_pre_path.name
            # The currently recording .tmp segment started right after last_pre_mtime (bounded by ~1 GOP)
            clip_origin_ts = max(trigger_ts - 6.5, min(trigger_ts, last_pre_mtime))

        def _compute_target_end_ts() -> float:
            if pre_sec <= 0 and last_motion_ts_fn is None:
                return max(trigger_ts + 1.0, clip_origin_ts + post_sec)
            latest_motion = (
                trigger_ts
                if last_motion_ts_fn is None
                else max(trigger_ts, last_motion_ts_fn())
            )
            return min(
                trigger_ts + max_post_sec,
                max(trigger_ts + post_sec, latest_motion + post_sec),
            )

        with tempfile.TemporaryDirectory(prefix=f"stasi_clip_{self.cam.id}_") as tmp:
            tmp_dir = Path(tmp)
            copied_files: list[Path] = []
            seen_names: set[str] = set()
            if not pre_segments:
                seen_names.add(last_pre_name)

            for _mtime, src in pre_segments:
                dst = tmp_dir / f"part_{len(copied_files):04d}.ts"
                try:
                    shutil.copy2(src, dst)
                    copied_files.append(dst)
                    seen_names.add(src.name)
                except OSError:
                    continue

            post_copied = 0
            max_copied_mtime = 0.0
            last_seg_arrival_ts = trigger_ts

            while True:
                target_end_ts = _compute_target_end_ts()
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
                target_end_ts = _compute_target_end_ts()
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

            concat_ok = (
                await self._concat_ts_files(
                    copied_files, output_path, max_duration_seconds=trim_duration_seconds
                )
                if trim_duration_seconds is not None
                else await self._concat_ts_files(copied_files, output_path)
            )
            if concat_ok:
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
