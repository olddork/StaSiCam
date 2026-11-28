"""Per-camera orchestrator: motion detection, recording, PTZ control, and event dispatch."""

from __future__ import annotations

import asyncio
import datetime
import logging
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Awaitable, Callable, Optional

from stasi.camera.motion import MotionResult, MotionStreamRunner
from stasi.camera.recorder import CameraRecorder
from stasi.config import (
    CameraConfig,
    RecordingMode,
    RecordingSettings,
    RuntimeStateStore,
    Sensitivity,
    normalize_short_id,
)
from stasi.ptz import PTZController, PTZDirection, PTZPreset, create_ptz_controller

logger = logging.getLogger(__name__)

RESERVED_SHORT_IDS = {"all", "none", "help", "status", "menu"}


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
    ) -> None:
        self.cfg = cam_cfg
        self.rec_settings = rec_settings
        self.spool_dir = spool_dir
        self.state_store = state_store
        self.on_motion_alert = on_motion_alert
        self.rtsp_transport = (cam_cfg.rtsp_transport or rtsp_transport or "udp").strip().lower()

        # Apply persisted runtime overrides on top of cameras.yaml defaults
        saved = state_store.get_camera_state(cam_cfg.id)
        saved_transport = str(saved.get("rtsp_transport") or "").strip().lower()
        if saved_transport in ("udp", "tcp"):
            self.rtsp_transport = saved_transport
        self.armed: bool = bool(saved.get("armed", cam_cfg.armed))
        raw_short = saved.get("short_id") or cam_cfg.short_id or cam_cfg.id
        self.short_id: str = normalize_short_id(str(raw_short)) or cam_cfg.id.lower()

        saved_mode = saved.get("recording_mode")
        initial_mode = (
            RecordingMode(saved_mode)
            if saved_mode
            else (cam_cfg.recording_mode or rec_settings.default_mode)
        )
        saved_sens = saved.get("sensitivity")
        if saved_sens:
            cam_cfg.motion.sensitivity = Sensitivity(saved_sens)

        saved_mute = float(saved.get("muted_until_ts", 0.0) or 0.0)

        self.ptz: PTZController = create_ptz_controller(cam_cfg.ptz)
        self.recorder = CameraRecorder(
            cam=cam_cfg,
            rec_settings=rec_settings,
            ffmpeg_bin=ffmpeg_bin,
            ram_dir=ram_dir,
            continuous_dir=continuous_dir,
            rtsp_transport=self.rtsp_transport,
        )
        self._initial_mode = initial_mode

        self.motion_runner = MotionStreamRunner(
            cam_id=cam_cfg.id,
            rtsp_url=cam_cfg.sub_rtsp,
            motion_cfg=cam_cfg.motion,
            ffmpeg_bin=ffmpeg_bin,
            on_motion=self._handle_motion_frame,
            on_status_change=self._on_stream_status,
            rtsp_transport=self.rtsp_transport,
        )

        self._last_alert_ts: float = 0.0
        self._active_motion_ts: float = 0.0
        self._consecutive_clip_failures: int = 0
        self._failure_backoff_until_ts: float = 0.0
        self._muted_until_ts: float = saved_mute if saved_mute > time.time() else 0.0
        self._ptz_suppress_until_ts: float = 0.0
        self._handling_event = False
        self._last_clock_sync_ts: float = 0.0
        self.last_motion_dt: Optional[datetime.datetime] = None
        self.offline_since_ts: Optional[float] = time.time()

    @property
    def id(self) -> str:
        return self.cfg.id

    @property
    def name(self) -> str:
        return self.cfg.name

    @property
    def online(self) -> bool:
        return self.motion_runner.online

    @property
    def is_healthy(self) -> bool:
        """True if this camera is actively delivering frames on its monitored stream(s)."""
        if self.cfg.motion.enabled:
            return self.motion_runner.online
        if self.recording_mode in (RecordingMode.PRE_POST, RecordingMode.CONTINUOUS):
            return self.recorder.is_ring_fresh()
        return True

    @property
    def last_error(self) -> str:
        return self.motion_runner.last_error or self.recorder.last_error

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
        await self.recorder.set_mode(mode)
        self.state_store.update_camera_state(self.id, recording_mode=mode)

    async def set_rtsp_transport(self, transport: str) -> str:
        mode = transport.strip().lower()
        if mode not in ("udp", "tcp"):
            raise ValueError(f"Unsupported RTSP transport: {transport!r} (expected 'udp' or 'tcp')")
        self.rtsp_transport = mode
        self.state_store.update_camera_state(self.id, rtsp_transport=mode)
        await self.recorder.set_rtsp_transport(mode)
        await self.motion_runner.set_rtsp_transport(mode)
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
        settle = max(6, self.cfg.motion.ptz_settle_seconds)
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
        settle = max(7, self.cfg.motion.ptz_settle_seconds + 2)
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
            now_mono = time.monotonic()
            if self.ptz.supported and (now_mono - self._last_clock_sync_ts) >= 60.0:
                self._last_clock_sync_ts = now_mono
                try:
                    asyncio.get_running_loop().create_task(
                        self._sync_clock_background(), name=f"clock-sync-{self.id}"
                    )
                except RuntimeError:
                    pass
        elif self.offline_since_ts is None:
            self.offline_since_ts = time.time()
        logger.info("[%s] Stream status -> %s", self.id, "ONLINE" if online else "OFFLINE")

    def _record_capture_failure(self) -> None:
        self._consecutive_clip_failures += 1
        backoff_sec = min(300.0, 60.0 * (2 ** (self._consecutive_clip_failures - 1)))
        self._failure_backoff_until_ts = time.time() + backoff_sec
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

        try:
            snap_path = self._event_file_path(kind="motion", ext="jpg", now=dt)
            clip_path = self._event_file_path(kind="motion", ext="mp4", now=dt)
            motion_ts_fn = lambda: self._active_motion_ts

            if self.recording_mode == RecordingMode.POST_ONLY:
                finish_clip = await self.recorder.start_post_only_event(
                    snap_path,
                    clip_path,
                    last_motion_ts_fn=motion_ts_fn,
                )

                async def _record_clip_safe() -> Optional[Path]:
                    try:
                        clip_res = await finish_clip()
                        if clip_res is not None:
                            self._record_capture_success()
                        else:
                            self._record_capture_failure()
                        return clip_res
                    except Exception:
                        self._record_capture_failure()
                        logger.exception("[%s] Failed recording motion clip", self.id)
                        return None
                    finally:
                        self._last_alert_ts = time.time()
                        self._handling_event = False
            else:
                await self.recorder.capture_snapshot(snap_path, prefer_ring=True)

                async def _record_clip_safe() -> Optional[Path]:
                    try:
                        clip_res = await self.recorder.record_motion_clip(
                            clip_path,
                            last_motion_ts_fn=motion_ts_fn,
                        )
                        if clip_res is not None:
                            self._record_capture_success()
                        else:
                            self._record_capture_failure()
                        return clip_res
                    except Exception:
                        self._record_capture_failure()
                        logger.exception("[%s] Failed recording motion clip", self.id)
                        return None
                    finally:
                        self._last_alert_ts = time.time()
                        self._handling_event = False

            clip_task = asyncio.create_task(
                _record_clip_safe(), name=f"motion-clip-{self.id}"
            )
            event = MotionAlertEvent(
                cam_id=self.id,
                cam_name=self.name,
                short_id=self.short_id,
                timestamp=dt,
                changed_percent=result.changed_percent,
                snapshot_path=snap_path,
                clip_task=clip_task,
            )
            await self.on_motion_alert(event)
        except Exception:
            self._record_capture_failure()
            self._last_alert_ts = time.time()
            self._handling_event = False
            logger.exception("[%s] Failed handling motion event", self.id)
