"""Ultra-lightweight motion detection using ffmpeg grayscale pipe + Pillow."""

from __future__ import annotations

import asyncio
from collections import deque
import logging
import random
import time
from dataclasses import dataclass
from typing import Awaitable, Callable, Optional

from PIL import Image, ImageChops, ImageDraw, ImageFilter

from stasi.camera.mediamtx import MediaMTXClient
from stasi.camera.recorder import (
    RTSP_SOCKET_TIMEOUT_US,
    build_rtsp_input_args,
    redact_credentials,
    stop_ffmpeg_process,
)
from stasi.config import MotionConfig, Sensitivity

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class MotionResult:
    triggered: bool
    changed_percent: float
    timestamp: float
    sustained: bool = False


class FrameMotionDetector:
    """
    Adaptive background-blending grayscale motion detector using only Pillow.
    Safe on older x86-64 CPUs without AVX/SSE4.2 (e.g., Intel Pentium SU4100).
    """

    def __init__(
        self,
        width: int,
        height: int,
        sensitivity: Sensitivity = Sensitivity.MEDIUM,
        exclude_zones: Optional[list[list[float]]] = None,
        bg_alpha: float = 0.12,
        warmup_frames: int = 4,
    ) -> None:
        self.width = width
        self.height = height
        self.sensitivity = sensitivity
        self.bg_alpha = bg_alpha
        self.warmup_frames = warmup_frames
        self._bg: Optional[Image.Image] = None
        self._frames_seen = 0
        self._mask: Optional[Image.Image] = self._build_mask(exclude_zones or [])
        self._active_pixels = self._count_active_pixels()

    def _build_mask(self, exclude_zones: list[list[float]]) -> Optional[Image.Image]:
        if not exclude_zones:
            return None
        mask = Image.new("L", (self.width, self.height), 255)
        draw = ImageDraw.Draw(mask)
        for zone in exclude_zones:
            x1 = max(0, min(self.width, int(zone[0] * self.width)))
            y1 = max(0, min(self.height, int(zone[1] * self.height)))
            x2 = max(0, min(self.width, int(zone[2] * self.width)))
            y2 = max(0, min(self.height, int(zone[3] * self.height)))
            if x2 > x1 and y2 > y1:
                draw.rectangle([x1, y1, x2, y2], fill=0)
        return mask

    def _count_active_pixels(self) -> int:
        if self._mask is None:
            return self.width * self.height
        hist = self._mask.histogram()
        return max(1, hist[255])

    def reset(self) -> None:
        self._bg = None
        self._frames_seen = 0

    def process_raw_frame(self, raw_bytes: bytes, now: Optional[float] = None) -> MotionResult:
        expected = self.width * self.height
        if len(raw_bytes) != expected:
            raise ValueError(f"Expected {expected} bytes, got {len(raw_bytes)}")

        ts = time.time() if now is None else now
        frame = Image.frombytes("L", (self.width, self.height), raw_bytes)
        blurred = frame.filter(ImageFilter.BoxBlur(1))

        self._frames_seen += 1
        if self._bg is None:
            self._bg = blurred
            return MotionResult(triggered=False, changed_percent=0.0, timestamp=ts)

        diff = ImageChops.difference(self._bg, blurred)
        if self._mask is not None:
            diff = ImageChops.multiply(diff, self._mask)

        pixel_thresh, area_thresh_pct = self.sensitivity.thresholds
        sustain_pixel_thresh, sustain_area_pct = self.sensitivity.sustain_thresholds
        hist = diff.histogram()
        changed_pixels = sum(hist[pixel_thresh + 1 :])
        changed_pct = (changed_pixels / self._active_pixels) * 100.0

        sustain_pixels = sum(hist[sustain_pixel_thresh + 1 :])
        sustain_pct = (sustain_pixels / self._active_pixels) * 100.0

        # Slowly adapt background to lighting shifts
        self._bg = Image.blend(self._bg, blurred, self.bg_alpha)

        if self._frames_seen <= self.warmup_frames:
            return MotionResult(
                triggered=False, changed_percent=changed_pct, timestamp=ts, sustained=False
            )

        triggered = changed_pct >= area_thresh_pct
        sustained = triggered or (sustain_pct >= sustain_area_pct)
        return MotionResult(
            triggered=triggered,
            changed_percent=changed_pct,
            timestamp=ts,
            sustained=sustained,
        )


class MotionStreamRunner:
    """Streams low-res grayscale frames from a camera substream via ffmpeg and invokes callback on motion."""

    def __init__(
        self,
        cam_id: str,
        rtsp_url: str,
        motion_cfg: MotionConfig,
        ffmpeg_bin: str,
        on_motion: Callable[[MotionResult], Awaitable[None]],
        on_status_change: Optional[Callable[[bool], None]] = None,
        rtsp_transport: str = "udp",
        on_error: Optional[Callable[[str], None]] = None,
        mediamtx: Optional[MediaMTXClient] = None,
        raw_main_rtsp: str = "",
        raw_sub_rtsp: str = "",
        on_upstream_drop: Optional[Callable[[str], None]] = None,
        is_main_on_demand_fn: Optional[Callable[[], bool]] = None,
    ) -> None:
        self.cam_id = cam_id
        self.rtsp_url = rtsp_url
        self.cfg = motion_cfg
        self.ffmpeg_bin = ffmpeg_bin
        self.rtsp_transport = (rtsp_transport or "udp").strip().lower()
        self.on_motion = on_motion
        self.on_status_change = on_status_change
        self.on_error = on_error
        self.mediamtx = mediamtx
        self.raw_main_rtsp = raw_main_rtsp
        self.raw_sub_rtsp = raw_sub_rtsp
        self.on_upstream_drop = on_upstream_drop
        self.is_main_on_demand_fn = is_main_on_demand_fn

        self.detector = FrameMotionDetector(
            width=motion_cfg.width,
            height=motion_cfg.height,
            sensitivity=motion_cfg.sensitivity,
            exclude_zones=motion_cfg.exclude_zones,
        )
        self._task: Optional[asyncio.Task[None]] = None
        self._proc: Optional[asyncio.subprocess.Process] = None
        self._stop_event = asyncio.Event()
        self._wake_event = asyncio.Event()
        self._motion_tasks: set[asyncio.Task[None]] = set()
        self._dispatching_motion: bool = False
        self.online = False
        self.last_frame_ts: float = 0.0
        self.last_error: str = ""
        self._suppress_until_ts: float = 0.0
        self._refresh_timestamps: deque[float] = deque()
        self._last_refresh_warn_ts: float = 0.0

    def session_refreshes_last_hour(self, now: Optional[float] = None) -> int:
        now_ts = time.time() if now is None else now
        cutoff = now_ts - 3600.0
        while self._refresh_timestamps and self._refresh_timestamps[0] < cutoff:
            self._refresh_timestamps.popleft()
        return len(self._refresh_timestamps)

    def wake_reconnect(self) -> None:
        """Immediately wakes the substream reconnect sleep (e.g. after an on-demand snapshot succeeds)."""
        self._wake_event.set()

    def set_sensitivity(self, sensitivity: Sensitivity) -> None:
        self.detector.sensitivity = sensitivity

    async def set_rtsp_transport(self, transport: str) -> None:
        mode = transport.strip().lower()
        if mode not in ("udp", "tcp", "proxy"):
            raise ValueError(f"Unsupported RTSP transport: {transport!r} (expected 'udp', 'tcp', or 'proxy')")
        if mode == self.rtsp_transport:
            return
        logger.info("[%s] Switching motion RTSP transport: %s -> %s", self.cam_id, self.rtsp_transport, mode)
        was_running = self._task is not None and not self._task.done()
        self.rtsp_transport = mode
        if was_running:
            await self.stop()
            self.start()

    async def reconfigure_endpoint(self, rtsp_url: str, transport: str) -> None:
        mode = transport.strip().lower()
        if mode not in ("udp", "tcp", "proxy"):
            raise ValueError(f"Unsupported RTSP transport: {transport!r}")
        was_running = self._task is not None and not self._task.done()
        if was_running:
            await self.stop()
        self.rtsp_url = rtsp_url
        self.rtsp_transport = mode
        if was_running:
            self.start()

    def reset_background(self) -> None:
        self.detector.reset()

    def suppress_for(self, seconds: float) -> None:
        """Pause detection and continuously re-seed background until `seconds` from now."""
        self._suppress_until_ts = time.time() + max(0.0, seconds)
        self.detector.reset()

    def start(self) -> None:
        if self._task is None or self._task.done():
            self._stop_event.clear()
            self._task = asyncio.create_task(self._run_loop(), name=f"motion-{self.cam_id}")

    def _on_motion_task_done(self, task: asyncio.Task[None]) -> None:
        self._motion_tasks.discard(task)
        self._dispatching_motion = False

    async def _dispatch_motion(self, result: MotionResult) -> None:
        try:
            await self.on_motion(result)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("[%s] Error in motion callback", self.cam_id)
        finally:
            self._dispatching_motion = False

    async def stop(self) -> None:
        self._stop_event.set()
        await stop_ffmpeg_process(self._proc, timeout=3.0)
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
        if self._motion_tasks:
            pending = list(self._motion_tasks)
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            self._motion_tasks.clear()
        self._dispatching_motion = False
        self._set_online(False)

    def _set_online(self, state: bool) -> None:
        if self.online != state:
            self.online = state
            if self.on_status_change:
                self.on_status_change(state)

    async def _run_loop(self) -> None:
        frame_size = self.cfg.width * self.cfg.height
        backoff = 2.0

        while not self._stop_event.is_set():
            if self.rtsp_transport == "proxy" and self.mediamtx and self.mediamtx.enabled:
                waiting_logged = False
                wait_started = time.monotonic()
                while not self._stop_event.is_set():
                    state, _chunk_wait, _rereg = await self.mediamtx.wait_until_path_ready(
                        self.cam_id,
                        "sub",
                        self.raw_main_rtsp or self.rtsp_url,
                        self.raw_sub_rtsp or self.rtsp_url,
                        stop_event=self._stop_event,
                        wake_event=self._wake_event,
                        max_wait_seconds=12.0,
                        poll_interval=1.0,
                        main_on_demand=(
                            bool(self.is_main_on_demand_fn()) if self.is_main_on_demand_fn else False
                        ),
                    )
                    total_wait = time.monotonic() - wait_started
                    if state in ("ready", "unreachable", "stopped"):
                        if state == "ready" and (waiting_logged or total_wait >= 1.5):
                            backoff = 2.0
                            logger.info(
                                "[%s] MediaMTX substream ready after %.1fs upstream wait",
                                self.cam_id,
                                total_wait,
                            )
                            if not waiting_logged and self.on_upstream_drop:
                                try:
                                    self.on_upstream_drop(
                                        f"Camera upstream stream dropped briefly (MediaMTX recovered in {total_wait:.1f}s)"
                                    )
                                except Exception:
                                    pass
                        break

                    # Upstream camera is still unreachable/reconnecting inside MediaMTX
                    if (time.time() - self.last_frame_ts) > 12.0:
                        self._set_online(False)
                    drop_msg = f"MediaMTX upstream {self.cam_id}_sub waiting for camera stream"
                    self.last_error = drop_msg
                    if not waiting_logged:
                        waiting_logged = True
                        logger.warning(
                            "[%s] MediaMTX substream not ready (camera/Wi-Fi drop); waiting for upstream recovery",
                            self.cam_id,
                        )
                        if self.on_upstream_drop:
                            try:
                                self.on_upstream_drop(
                                    "Camera upstream stream lost in MediaMTX (UDP timeout / Wi-Fi drop)"
                                )
                            except Exception:
                                pass
                if self._stop_event.is_set():
                    break

            cmd = [
                self.ffmpeg_bin,
                "-nostdin",
                "-hide_banner",
                "-loglevel",
                "error",
                *build_rtsp_input_args(self.rtsp_transport, RTSP_SOCKET_TIMEOUT_US),
                "-fflags",
                "+discardcorrupt",
                "-analyzeduration",
                "12000000",
                "-probesize",
                "5000000",
                "-i",
                self.rtsp_url,
                "-an",
                "-vf",
                f"fps={self.cfg.fps},scale={self.cfg.width}:{self.cfg.height},format=gray",
                "-f",
                "rawvideo",
                "-pix_fmt",
                "gray",
                "pipe:1",
            ]
            logger.debug(
                "[%s] Starting motion substream pipeline (%dx%d @ %dfps, transport=%s)",
                self.cam_id,
                self.cfg.width,
                self.cfg.height,
                self.cfg.fps,
                self.rtsp_transport,
            )
            self.detector.reset()
            got_frames = False
            eof_reached = False
            started_ts = time.time()
            err_txt = ""
            self._wake_event.clear()
            try:
                self._proc = await asyncio.create_subprocess_exec(
                    *cmd,
                    stdin=asyncio.subprocess.DEVNULL,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
                assert self._proc.stdout is not None
                # Allow 22s so TCP can ride out a 10-15s Wi-Fi beacon-loss blip on the existing
                # camera slot instead of killing ffmpeg mid-blip and burning the 2nd RTSP slot.
                read_timeout = max(22.0, 10.0 / max(1, self.cfg.fps))

                while not self._stop_event.is_set():
                    try:
                        raw = await asyncio.wait_for(
                            self._proc.stdout.readexactly(frame_size),
                            timeout=read_timeout,
                        )
                    except asyncio.IncompleteReadError:
                        eof_reached = True
                        break
                    except asyncio.TimeoutError:
                        break

                    got_frames = True
                    self.last_error = ""
                    self._set_online(True)
                    backoff = 2.0
                    self.last_frame_ts = time.time()

                    if self.last_frame_ts < self._suppress_until_ts:
                        # Keep resetting until PTZ + RTSP latency + auto-exposure have settled
                        self.detector.reset()
                        continue

                    result = self.detector.process_raw_frame(raw, now=self.last_frame_ts)
                    if (result.triggered or result.sustained) and not self._dispatching_motion:
                        self._dispatching_motion = True
                        motion_task = asyncio.create_task(
                            self._dispatch_motion(result),
                            name=f"motion-cb-{self.cam_id}",
                        )
                        self._motion_tasks.add(motion_task)
                        motion_task.add_done_callback(self._on_motion_task_done)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                err_txt = redact_credentials(str(exc))
                self.last_error = err_txt
                logger.warning("[%s] Motion stream error: %s", self.cam_id, err_txt)
            finally:
                if self._stop_event.is_set() or (time.time() - self.last_frame_ts) > 12.0:
                    self._set_online(False)
                if self._proc:
                    # When stdout hit EOF, ffmpeg is already exiting; let asyncio's PidfdChildWatcher
                    # reap it naturally first so Popen.send_signal() doesn't steal waitpid (returncode 255).
                    if eof_reached and self._proc.returncode is None and not self._stop_event.is_set():
                        try:
                            await asyncio.wait_for(self._proc.wait(), timeout=1.5)
                        except Exception:
                            pass
                    if self._proc.returncode is None:
                        await stop_ffmpeg_process(self._proc, timeout=2.5)
                    else:
                        try:
                            await asyncio.wait_for(self._proc.wait(), timeout=1.0)
                        except Exception:
                            pass
                    if self._proc.stderr:
                        try:
                            stderr_bytes = await asyncio.wait_for(self._proc.stderr.read(), timeout=0.5)
                            decoded = redact_credentials(
                                stderr_bytes.decode("utf-8", errors="replace").strip()
                            )
                            if decoded:
                                err_txt = decoded[-240:]
                                self.last_error = err_txt
                        except Exception:
                            pass
                self._proc = None

            if not self._stop_event.is_set():
                now_end = time.time()
                ran_for = now_end - started_ts
                if got_frames and ran_for >= 45.0:
                    delay = 3.0
                    self._refresh_timestamps.append(now_end)
                    refreshes_1h = self.session_refreshes_last_hour(now=now_end)
                    logger.info(
                        "[%s] Substream session refreshed after %.1fs (transport=%s, %d in last 1h); reconnecting in %.1fs",
                        self.cam_id,
                        ran_for,
                        self.rtsp_transport,
                        refreshes_1h,
                        delay,
                    )
                    if refreshes_1h >= 5 and (now_end - self._last_refresh_warn_ts) >= 900.0:
                        self._last_refresh_warn_ts = now_end
                        logger.warning(
                            "[%s] %d substream session refreshes in the last hour (transport=%s) — periodic reconnects cause ~3s detection blind spots",
                            self.cam_id,
                            refreshes_1h,
                            self.rtsp_transport,
                        )
                else:
                    if ran_for < 10.0 and "Invalid data" in err_txt:
                        backoff = max(backoff, 20.0)
                    else:
                        backoff = max(backoff, 8.0)
                    delay = max(6.0, backoff * random.uniform(0.9, 1.15))
                    if (now_end - self.last_frame_ts) > 12.0:
                        self._set_online(False)
                    suffix = f" ({err_txt})" if err_txt else ""
                    logger.warning(
                        "[%s] Substream disconnected; reconnecting in %.1fs%s",
                        self.cam_id,
                        delay,
                        suffix,
                    )
                    if self.on_error:
                        try:
                            self.on_error(err_txt or f"Substream disconnected after {ran_for:.1f}s")
                        except Exception:
                            pass
                    backoff = min(75.0, backoff * 1.6)
                stop_wait = asyncio.create_task(self._stop_event.wait())
                wake_wait = asyncio.create_task(self._wake_event.wait())
                try:
                    done, _ = await asyncio.wait(
                        {stop_wait, wake_wait},
                        timeout=delay,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    if wake_wait in done and not self._stop_event.is_set():
                        self._wake_event.clear()
                        backoff = 2.0
                        logger.info("[%s] Waking motion substream reconnect immediately", self.cam_id)
                finally:
                    stop_wait.cancel()
                    wake_wait.cancel()
                    await asyncio.gather(stop_wait, wake_wait, return_exceptions=True)
