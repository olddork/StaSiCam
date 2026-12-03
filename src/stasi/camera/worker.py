"""Per-camera orchestrator: motion detection, recording, PTZ control, and event dispatch."""

from __future__ import annotations

import asyncio
from collections import deque
import datetime
import logging
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Awaitable, Callable, Optional

from stasi.camera.mediamtx import MediaMTXClient
from stasi.camera.motion import MotionResult, MotionStreamRunner
from stasi.camera.recorder import CameraRecorder, redact_credentials
from stasi.config import (
    MIN_PTZ_SETTLE_SECONDS,
    RESERVED_SHORT_IDS,
    VALID_RTSP_TRANSPORTS,
    CameraConfig,
    RecordingMode,
    RecordingSettings,
    RuntimeStateStore,
    Sensitivity,
    normalize_short_id,
)
from stasi.ptz import PTZController, PTZDirection, PTZPreset, create_ptz_controller

logger = logging.getLogger(__name__)

CLOCK_SYNC_INTERVAL_SECONDS = 86400.0
CLOCK_DRIFT_THRESHOLD_SECONDS = 10.0


@dataclass
class MotionAlertEvent:
    cam_id: str
    cam_name: str
    timestamp: datetime.datetime
    changed_percent: float
    snapshot_path: Path
    clip_task: asyncio.Task[Optional[Path]]
    short_id: str = ""


class CameraWorker:
    """Manages one camera's lifecycle, live settings, PTZ, and motion alert pipeline."""

    def __init__(
        self,
        cam_cfg: CameraConfig,
        rec_settings: RecordingSettings,
        ffmpeg_bin: str,
        spool_dir: Path,
        ram_dir: Path,
        continuous_dir: Path,
        state_store: RuntimeStateStore,
        on_motion_alert: Callable[[MotionAlertEvent], Awaitable[None]],
        rtsp_transport: str = "udp",
        mediamtx: Optional[MediaMTXClient] = None,
    ) -> None:
        self.cfg = cam_cfg
        self.rec_settings = rec_settings
        self.spool_dir = spool_dir
        self.state_store = state_store
        self.on_motion_alert = on_motion_alert
        self.mediamtx = mediamtx
        self.rtsp_transport = (cam_cfg.rtsp_transport or rtsp_transport or "udp").strip().lower()

        # Apply persisted runtime overrides on top of cameras.yaml defaults
        saved = state_store.get_camera_state(cam_cfg.id)
        saved_transport = str(saved.get("rtsp_transport") or "").strip().lower()
        if saved_transport in VALID_RTSP_TRANSPORTS:
            self.rtsp_transport = saved_transport
        self.armed: bool = bool(saved.get("armed", cam_cfg.armed))
        raw_short = saved.get("short_id") or cam_cfg.short_id or cam_cfg.id
        self.short_id: str = normalize_short_id(str(raw_short)) or cam_cfg.id.lower()

        default_mode = cam_cfg.recording_mode or rec_settings.default_mode
        saved_mode = saved.get("recording_mode")
        if saved_mode:
            try:
                initial_mode = RecordingMode(saved_mode)
            except (ValueError, TypeError):
                logger.warning(
                    "[%s] Ignoring invalid saved recording_mode %r in state.json; falling back to %s",
                    cam_cfg.id,
                    saved_mode,
                    default_mode.value,
                )
                initial_mode = default_mode
        else:
            initial_mode = default_mode

        saved_sens = saved.get("sensitivity")
        if saved_sens:
            try:
                cam_cfg.motion.sensitivity = Sensitivity(saved_sens)
            except (ValueError, TypeError):
                logger.warning(
                    "[%s] Ignoring invalid saved sensitivity %r in state.json; falling back to %s",
                    cam_cfg.id,
                    saved_sens,
                    cam_cfg.motion.sensitivity.value,
                )

        try:
            saved_mute = float(saved.get("muted_until_ts", 0.0) or 0.0)
        except (ValueError, TypeError):
            logger.warning(
                "[%s] Ignoring invalid saved muted_until_ts %r in state.json",
                cam_cfg.id,
                saved.get("muted_until_ts"),
            )
            saved_mute = 0.0

        self._error_events: deque[tuple[float, str]] = deque(maxlen=200)
        self._last_upstream_drop_ts: float = 0.0
        self._upstream_drop_active: bool = False

        direct_sub = self._direct_motion_rtsp
        self.ptz: PTZController = create_ptz_controller(cam_cfg.ptz)
        self.recorder = CameraRecorder(
            cam=cam_cfg,
            rec_settings=rec_settings,
            ffmpeg_bin=ffmpeg_bin,
            ram_dir=ram_dir,
            continuous_dir=continuous_dir,
            rtsp_transport=self.rtsp_transport,
            on_error=self.record_rtsp_error,
            main_rtsp=cam_cfg.main_rtsp,
            sub_rtsp=direct_sub,
            mediamtx=self.mediamtx,
            on_upstream_drop=self.record_proxy_upstream_drop,
        )
        self._initial_mode = initial_mode
        self.recorder._mode = initial_mode

        self.motion_runner = MotionStreamRunner(
            cam_id=cam_cfg.id,
            rtsp_url=direct_sub,
            motion_cfg=cam_cfg.motion,
            ffmpeg_bin=ffmpeg_bin,
            on_motion=self._handle_motion_frame,
            on_status_change=self._on_stream_status,
            rtsp_transport=self.rtsp_transport,
            on_error=self.record_rtsp_error,
            mediamtx=self.mediamtx,
            raw_main_rtsp=cam_cfg.main_rtsp,
            raw_sub_rtsp=direct_sub,
            on_upstream_drop=self.record_proxy_upstream_drop,
            is_main_on_demand_fn=lambda: self.cfg.has_substream
            and self.recording_mode == RecordingMode.POST_ONLY,
        )

        self._last_alert_ts: float = 0.0
        self._active_motion_ts: float = 0.0
        self._consecutive_clip_failures: int = 0
        self._failure_backoff_until_ts: float = 0.0
        self._muted_until_ts: float = saved_mute if saved_mute > time.time() else 0.0
        self._ptz_suppress_until_ts: float = 0.0
        self._handling_event = False
        self._last_clock_sync_ts: Optional[float] = None
        self._bg_tasks: set[asyncio.Task[Any]] = set()
        self.last_motion_dt: Optional[datetime.datetime] = None
        self.offline_since_ts: Optional[float] = time.time()

    @property
    def id(self) -> str:
        return self.cfg.id

    @property
    def _direct_motion_rtsp(self) -> str:
        """Direct RTSP URL for motion/fallback when not using MediaMTX proxy."""
        return self.cfg.sub_rtsp if self.cfg.has_substream else self.cfg.main_rtsp

    @property
    def name(self) -> str:
        return self.cfg.name

    @property
    def online(self) -> bool:
        return self.motion_runner.online

    @property
    def is_healthy(self) -> bool:
        """True if this camera is actively delivering frames on its monitored stream(s)."""
        ring_required = self.recording_mode in (RecordingMode.PRE_POST, RecordingMode.CONTINUOUS)
        if self.cfg.motion.enabled and ring_required:
            return self.motion_runner.online and self.recorder.is_ring_fresh()
        if self.cfg.motion.enabled:
            return self.motion_runner.online
        if ring_required:
            return self.recorder.is_ring_fresh()
        return True

    @property
    def last_error(self) -> str:
        return redact_credentials(self.motion_runner.last_error or self.recorder.last_error)

    def offline_duration_seconds(self) -> Optional[float]:
        if self.is_healthy or self.offline_since_ts is None:
            return None
        return max(0.0, time.time() - self.offline_since_ts)

    @property
    def recording_mode(self) -> RecordingMode:
        return self.recorder.mode

    @property
    def sensitivity(self) -> Sensitivity:
        return self.motion_runner.detector.sensitivity

    @property
    def is_muted(self) -> bool:
        return time.time() < self._muted_until_ts

    def mute_remaining_seconds(self) -> int:
        return max(0, int(self._muted_until_ts - time.time()))

    async def start(self) -> None:
        if self.rtsp_transport == "proxy":
            if self.mediamtx and self.mediamtx.enabled:
                try:
                    p_main, p_sub = await self.mediamtx.ensure_camera_paths(
                        self.id,
                        self.cfg.main_rtsp,
                        self.cfg.sub_rtsp if self.cfg.has_substream else "",
                        main_on_demand=(
                            self.cfg.has_substream and self._initial_mode == RecordingMode.POST_ONLY
                        ),
                        has_substream=self.cfg.has_substream,
                    )
                    self.recorder.main_rtsp = p_main
                    self.recorder.sub_rtsp = p_sub
                    self.motion_runner.rtsp_url = p_sub
                except Exception as exc:
                    logger.warning(
                        "[%s] MediaMTX proxy unavailable (%s); falling back to direct UDP",
                        self.id,
                        redact_credentials(str(exc)),
                    )
                    direct_sub = self._direct_motion_rtsp
                    self.rtsp_transport = "udp"
                    self.recorder.main_rtsp = self.cfg.main_rtsp
                    self.recorder.sub_rtsp = direct_sub
                    self.recorder.rtsp_transport = "udp"
                    self.motion_runner.rtsp_url = direct_sub
                    self.motion_runner.rtsp_transport = "udp"
            else:
                direct_sub = self._direct_motion_rtsp
                self.rtsp_transport = "udp"
                self.recorder.main_rtsp = self.cfg.main_rtsp
                self.recorder.sub_rtsp = direct_sub
                self.recorder.rtsp_transport = "udp"
                self.motion_runner.rtsp_url = direct_sub
                self.motion_runner.rtsp_transport = "udp"
        elif self.mediamtx and self.mediamtx.enabled:
            # Ensure MediaMTX is not holding slots on a camera configured for direct UDP/TCP
            await self.mediamtx.remove_camera_paths(self.id)

        await self.recorder.start(self._initial_mode)
        if self.cfg.motion.enabled:
            self.motion_runner.start()
        logger.info(
            "[%s/%s] CameraWorker started (%s, mode=%s, transport=%s, armed=%s, ptz=%s)",
            self.id,
            self.short_id,
            self.name,
            self.recording_mode.value,
            self.rtsp_transport,
            self.armed,
            self.ptz.supported,
        )

    async def stop(self) -> None:
        if self._bg_tasks:
            pending = list(self._bg_tasks)
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            self._bg_tasks.clear()
        await self.motion_runner.stop()
        await self.recorder.stop()

    def set_short_id(self, new_short_id: str) -> str:
        cleaned = normalize_short_id(new_short_id)
        if not cleaned or cleaned in RESERVED_SHORT_IDS:
            raise ValueError(
                f"Invalid short ID {new_short_id!r} (use 1-16 letters/digits, not reserved words)."
            )
        self.short_id = cleaned
        self.state_store.update_camera_state(self.id, short_id=cleaned)
        logger.info("[%s] Short ID updated to %r", self.id, cleaned)
        return cleaned

    def set_armed(self, armed: bool) -> None:
        self.armed = armed
        if armed:
            self._muted_until_ts = 0.0
            self.state_store.update_camera_state(self.id, armed=armed, muted_until_ts=0.0)
        else:
            self.state_store.update_camera_state(self.id, armed=armed)
        logger.info("[%s] Armed set to %s", self.id, armed)

    def mute_for(self, minutes: int) -> None:
        if minutes <= 0:
            self.unmute()
            return
        self._muted_until_ts = time.time() + minutes * 60
        self.state_store.update_camera_state(self.id, muted_until_ts=self._muted_until_ts)
        logger.info("[%s] Muted alerts for %d minutes", self.id, minutes)

    def unmute(self) -> None:
        self._muted_until_ts = 0.0
        self.state_store.update_camera_state(self.id, muted_until_ts=0.0)
        logger.info("[%s] Unmuted alerts", self.id)

    async def set_recording_mode(self, mode: RecordingMode) -> None:
        if self.rtsp_transport == "proxy" and self.mediamtx and self.mediamtx.enabled:
            proxy_sub = self.cfg.sub_rtsp if self.cfg.has_substream else ""
            if mode == RecordingMode.POST_ONLY:
                # Stop continuous/pre_post reader first, then switch MediaMTX main path to on-demand TCP (dual-stream)
                await self.recorder.set_mode(mode)
                try:
                    await self.mediamtx.ensure_camera_paths(
                        self.id,
                        self.cfg.main_rtsp,
                        proxy_sub,
                        main_on_demand=self.cfg.has_substream,
                        has_substream=self.cfg.has_substream,
                    )
                except Exception as exc:
                    logger.warning("[%s] Failed updating MediaMTX path for post_only: %s", self.id, exc)
            else:
                # Switch MediaMTX main path to persistent 24/7 TCP (sub stays 24/7 UDP if present) before starting ring recorder
                try:
                    await self.mediamtx.ensure_camera_paths(
                        self.id,
                        self.cfg.main_rtsp,
                        proxy_sub,
                        main_on_demand=False,
                        has_substream=self.cfg.has_substream,
                    )
                except Exception as exc:
                    logger.warning("[%s] Failed updating MediaMTX path for %s: %s", self.id, mode.value, exc)
                await self.recorder.set_mode(mode)
        else:
            await self.recorder.set_mode(mode)
        self.state_store.update_camera_state(self.id, recording_mode=mode)

    async def set_rtsp_transport(self, transport: str) -> str:
        mode = transport.strip().lower()
        if mode not in VALID_RTSP_TRANSPORTS:
            raise ValueError(
                f"Unsupported RTSP transport: {transport!r} (expected one of {VALID_RTSP_TRANSPORTS})"
            )
        if mode == self.rtsp_transport:
            return mode

        prev_mode = self.rtsp_transport
        prev_main = self.recorder.main_rtsp
        prev_sub = self.recorder.sub_rtsp
        motion_was_running = self.motion_runner._task is not None and not self.motion_runner._task.done()
        rec_mode = self.recorder.mode
        rec_was_running = rec_mode in (RecordingMode.PRE_POST, RecordingMode.CONTINUOUS) and (
            self.recorder._bg_task is not None and not self.recorder._bg_task.done()
        )

        if mode == "proxy":
            if not self.mediamtx or not self.mediamtx.enabled:
                raise RuntimeError("MediaMTX proxy is not enabled in config.yaml")
            # Stop direct streams first so the camera's 2 RTSP slots are free for MediaMTX
            if motion_was_running:
                await self.motion_runner.stop()
            if rec_was_running:
                await self.recorder.stop()
            try:
                p_main, p_sub = await self.mediamtx.ensure_camera_paths(
                    self.id,
                    self.cfg.main_rtsp,
                    self.cfg.sub_rtsp if self.cfg.has_substream else "",
                    main_on_demand=(self.cfg.has_substream and rec_mode == RecordingMode.POST_ONLY),
                    has_substream=self.cfg.has_substream,
                )
            except Exception:
                # Roll back cleanly to previous direct streams
                await self.recorder.reconfigure_endpoint(prev_main, prev_sub, prev_mode)
                if rec_was_running:
                    await self.recorder.start(rec_mode)
                if motion_was_running:
                    self.motion_runner.start()
                raise

            self.rtsp_transport = "proxy"
            self.state_store.update_camera_state(self.id, rtsp_transport="proxy")
            await self.recorder.reconfigure_endpoint(p_main, p_sub, "proxy")
            if rec_was_running:
                await self.recorder.start(rec_mode)
            self.motion_runner.rtsp_url = p_sub
            self.motion_runner.rtsp_transport = "proxy"
            if motion_was_running:
                self.motion_runner.start()
        else:
            # Switching to Direct UDP or Direct TCP -> take MediaMTX completely out of the picture
            if motion_was_running:
                await self.motion_runner.stop()
            if rec_was_running:
                await self.recorder.stop()
            if self.mediamtx and self.mediamtx.enabled:
                await self.mediamtx.remove_camera_paths(self.id)

            direct_sub = self._direct_motion_rtsp
            self.rtsp_transport = mode
            self.state_store.update_camera_state(self.id, rtsp_transport=mode)
            await self.recorder.reconfigure_endpoint(self.cfg.main_rtsp, direct_sub, mode)
            if rec_was_running:
                await self.recorder.start(rec_mode)
            self.motion_runner.rtsp_url = direct_sub
            self.motion_runner.rtsp_transport = mode
            if motion_was_running:
                self.motion_runner.start()

        logger.info("[%s] RTSP transport set to %s", self.id, mode)
        return mode

    def set_sensitivity(self, sensitivity: Sensitivity) -> None:
        self.motion_runner.set_sensitivity(sensitivity)
        self.state_store.update_camera_state(self.id, sensitivity=sensitivity)
        logger.info("[%s] Motion sensitivity set to %s", self.id, sensitivity.value)

    async def move_ptz(self, direction: PTZDirection, duration_scale: float = 1.0) -> None:
        if not self.ptz.supported:
            raise RuntimeError(f"Camera {self.name} does not support PTZ.")
        # Suppress motion & keep re-seeding background until PTZ + RTSP latency settle
        settle = max(MIN_PTZ_SETTLE_SECONDS, self.cfg.motion.ptz_settle_seconds)
        self._ptz_suppress_until_ts = time.time() + settle + 5.0
        self.motion_runner.suppress_for(settle + 5.0)
        try:
            await self.ptz.move(direction, duration_scale=duration_scale)
        finally:
            self._ptz_suppress_until_ts = time.time() + settle
            self.motion_runner.suppress_for(settle)

    async def list_presets(self) -> list[PTZPreset]:
        if not self.ptz.supported:
            return []
        return await self.ptz.list_presets()

    async def goto_preset(self, token: str) -> None:
        if not self.ptz.supported:
            raise RuntimeError(f"Camera {self.name} does not support PTZ.")
        settle = max(MIN_PTZ_SETTLE_SECONDS + 1, self.cfg.motion.ptz_settle_seconds + 2)
        self._ptz_suppress_until_ts = time.time() + settle + 5.0
        self.motion_runner.suppress_for(settle + 5.0)
        try:
            await self.ptz.goto_preset(token)
        finally:
            self._ptz_suppress_until_ts = time.time() + settle
            self.motion_runner.suppress_for(settle)

    def _event_file_path(self, kind: str, ext: str, now: Optional[datetime.datetime] = None) -> Path:
        dt = now or datetime.datetime.now()
        date_dir = dt.strftime("%Y-%m-%d")
        ts = dt.strftime("%H-%M-%S")
        return self.spool_dir / self.id / date_dir / f"{self.id}_{ts}_{kind}.{ext}"

    async def take_snapshot(self, kind: str = "manual") -> Path:
        path = self._event_file_path(kind=kind, ext="jpg")
        snap = await self.recorder.capture_snapshot(path)
        if not self.motion_runner.online:
            self.motion_runner.wake_reconnect()
        return snap

    async def record_manual_clip(self, duration_seconds: Optional[int] = None) -> Path:
        dur = duration_seconds or self.rec_settings.manual_clip_seconds
        path = self._event_file_path(kind="manual", ext="mp4")
        clip = await self.recorder.record_manual_or_direct_clip(path, dur)
        if not self.motion_runner.online:
            self.motion_runner.wake_reconnect()
        return clip

    async def _sync_clock_background(self) -> None:
        try:
            if await self.ptz.sync_clock():
                logger.info("[%s] Synced camera ONVIF clock to host local time", self.id)
        except Exception as exc:
            logger.debug("[%s] Camera ONVIF clock sync skipped: %s", self.id, exc)

    def _on_stream_status(self, online: bool) -> None:
        if online:
            self.offline_since_ts = None
            self._upstream_drop_active = False
            now_mono = time.monotonic()
            drift = abs(getattr(self.ptz, "_clock_offset", 0.0) or 0.0)
            should_sync = (
                self._last_clock_sync_ts is None
                or (now_mono - self._last_clock_sync_ts) >= CLOCK_SYNC_INTERVAL_SECONDS
                or drift >= CLOCK_DRIFT_THRESHOLD_SECONDS
            )
            if self.ptz.supported and should_sync:
                self._last_clock_sync_ts = now_mono
                try:
                    task = asyncio.get_running_loop().create_task(
                        self._sync_clock_background(), name=f"clock-sync-{self.id}"
                    )
                    self._bg_tasks.add(task)
                    task.add_done_callback(self._bg_tasks.discard)
                except RuntimeError:
                    pass
        elif self.offline_since_ts is None:
            self.offline_since_ts = time.time()
        logger.info("[%s] Stream status -> %s", self.id, "ONLINE" if online else "OFFLINE")

    def record_rtsp_error(self, detail: str, now: Optional[float] = None) -> None:
        ts = time.time() if now is None else now
        clean_detail = redact_credentials(detail or "")
        lines = [ln.strip() for ln in clean_detail.splitlines() if ln.strip()]
        summary = lines[0] if lines else "RTSP stream error"
        if len(summary) > 180:
            summary = summary[:177] + "..."
        self._error_events.append((ts, summary))

    def record_proxy_upstream_drop(self, detail: str, now: Optional[float] = None) -> None:
        """
        Records at most ONE error per actual MediaMTX upstream camera dropout (deduplicating
        simultaneous main+sub notices and repeated wait cycles while the camera stays offline).
        """
        ts = time.time() if now is None else now
        if self._upstream_drop_active or (
            self._last_upstream_drop_ts > 0.0 and (ts - self._last_upstream_drop_ts) < 25.0
        ):
            return
        self._last_upstream_drop_ts = ts
        if not self.online:
            self._upstream_drop_active = True
        self.record_rtsp_error(detail, now=ts)

    def recent_error_summary(
        self, window_seconds: float, now: Optional[float] = None
    ) -> tuple[int, str, float]:
        """Returns (count_in_window, latest_detail, latest_ts) for errors within window_seconds."""
        now_ts = time.time() if now is None else now
        cutoff = now_ts - max(1.0, window_seconds)
        recent = [(ts, msg) for ts, msg in self._error_events if ts >= cutoff]
        if not recent:
            return 0, "", 0.0
        return len(recent), recent[-1][1], recent[-1][0]

    def _record_capture_failure(self, detail: str = "") -> None:
        self._consecutive_clip_failures += 1
        backoff_sec = min(300.0, 60.0 * (2 ** (self._consecutive_clip_failures - 1)))
        self._failure_backoff_until_ts = time.time() + backoff_sec
        if detail:
            self.record_rtsp_error(redact_credentials(detail))
        logger.warning(
            "[%s] Backing off motion capture for %.0fs after RTSP failure (#%d)",
            self.id,
            backoff_sec,
            self._consecutive_clip_failures,
        )

    def _record_capture_success(self) -> None:
        self._consecutive_clip_failures = 0
        self._failure_backoff_until_ts = 0.0

    async def _handle_motion_frame(self, result: MotionResult) -> None:
        now_ts = result.timestamp
        if not self.armed:
            return
        if now_ts < self._muted_until_ts:
            return
        if now_ts < self._ptz_suppress_until_ts:
            return
        if self._handling_event:
            if result.triggered or result.sustained:
                self._active_motion_ts = max(self._active_motion_ts, now_ts)
            return
        if not result.triggered:
            return
        if now_ts < self._failure_backoff_until_ts:
            return
        if (now_ts - self._last_alert_ts) < self.cfg.motion.cooldown_seconds:
            return

        self._handling_event = True
        self._active_motion_ts = now_ts
        self._last_alert_ts = now_ts
        dt = datetime.datetime.now()
        self.last_motion_dt = dt
        logger.info(
            "[%s] Motion detected! changed=%.2f%% (mode=%s)",
            self.id,
            result.changed_percent,
            self.recording_mode.value,
        )

        finish_clip: Optional[Callable[[], Awaitable[Path]]] = None
        clip_started = False

        try:
            snap_path = self._event_file_path(kind="motion", ext="jpg", now=dt)
            clip_path = self._event_file_path(kind="motion", ext="mp4", now=dt)

            def motion_ts_fn() -> float:
                return self._active_motion_ts

            if self.recording_mode == RecordingMode.POST_ONLY:
                finish_clip = await self.recorder.start_post_only_event(
                    snap_path,
                    clip_path,
                    last_motion_ts_fn=motion_ts_fn,
                )

                async def _record_clip_safe() -> Optional[Path]:
                    nonlocal clip_started
                    clip_started = True
                    try:
                        assert finish_clip is not None
                        clip_res = await finish_clip()
                        if clip_res is not None:
                            if not self.recorder.last_clip_truncated:
                                self._record_capture_success()
                        else:
                            self._record_capture_failure("Post-only clip returned empty result")
                        return clip_res
                    except Exception as exc:
                        self._record_capture_failure(redact_credentials(str(exc)))
                        logger.exception("[%s] Failed recording motion clip", self.id)
                        return None
                    finally:
                        self._last_alert_ts = time.time()
                        self._handling_event = False
            else:
                await self.recorder.capture_snapshot(snap_path, prefer_ring=True)

                async def _record_clip_safe() -> Optional[Path]:
                    nonlocal clip_started
                    clip_started = True
                    try:
                        clip_res = await self.recorder.record_motion_clip(
                            clip_path,
                            last_motion_ts_fn=motion_ts_fn,
                        )
                        if clip_res is not None:
                            self._record_capture_success()
                        else:
                            self._record_capture_failure("Motion clip returned empty result")
                        return clip_res
                    except Exception as exc:
                        self._record_capture_failure(redact_credentials(str(exc)))
                        logger.exception("[%s] Failed recording motion clip", self.id)
                        return None
                    finally:
                        self._last_alert_ts = time.time()
                        self._handling_event = False
        except Exception as exc:
            self._record_capture_failure(redact_credentials(str(exc)))
            self._last_alert_ts = time.time()
            self._handling_event = False
            logger.exception("[%s] Failed handling motion event", self.id)
            return

        clip_task = asyncio.create_task(
            _record_clip_safe(), name=f"motion-clip-{self.id}"
        )
        self._bg_tasks.add(clip_task)
        clip_task.add_done_callback(self._bg_tasks.discard)
        event = MotionAlertEvent(
            cam_id=self.id,
            cam_name=self.name,
            short_id=self.short_id,
            timestamp=dt,
            changed_percent=result.changed_percent,
            snapshot_path=snap_path,
            clip_task=clip_task,
        )
        try:
            await self.on_motion_alert(event)
        except Exception:
            logger.exception("[%s] Failed delivering motion alert", self.id)
            clip_task.cancel()
            try:
                await clip_task
            except asyncio.CancelledError:
                pass
            except Exception:
                logger.debug("[%s] Error awaiting cancelled clip_task", self.id, exc_info=True)
            if finish_clip is not None and not clip_started:
                cleanup_task = asyncio.create_task(
                    finish_clip(), name=f"motion-clip-cleanup-{self.id}"
                )
                await asyncio.sleep(0)
                if not cleanup_task.done():
                    cleanup_task.cancel()
                try:
                    await cleanup_task
                except (asyncio.CancelledError, Exception):
                    pass
            self._last_alert_ts = time.time()
            self._handling_event = False
