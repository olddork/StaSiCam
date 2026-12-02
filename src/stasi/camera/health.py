"""Periodic camera health monitor with debounced Telegram offline/recovery alerts."""

from __future__ import annotations

import asyncio
import datetime
import logging
import socket
import time
from dataclasses import dataclass
from typing import Awaitable, Callable, Optional
from urllib.parse import urlparse

from stasi.camera.worker import CameraWorker
from stasi.config import HealthSettings

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class CameraHealthEvent:
    cam_id: str
    cam_name: str
    short_id: str
    online: bool
    offline_seconds: float
    diagnosis: str
    timestamp: datetime.datetime
    event_type: str = "health"  # "health" (offline/online) or "warning" (repeated RTSP errors)
    error_count: int = 0
    window_seconds: float = 0.0


def _extract_rtsp_host_port(rtsp_url: str) -> tuple[Optional[str], int]:
    parsed = urlparse(rtsp_url)
    return parsed.hostname, parsed.port or 554


def probe_camera_endpoint(cam: CameraWorker, timeout: float = 3.0) -> str:
    """
    Lightweight non-destructive network probe to distinguish a dead/powered-off camera
    from a camera that is still on the LAN with a wedged RTSP server.
    Probes the configured PTZ host/port when PTZ is configured, otherwise falls back
    to the RTSP host/port extracted from main_rtsp.
    """
    rtsp_host, rtsp_port = _extract_rtsp_host_port(cam.cfg.main_rtsp)
    ptz_host = cam.cfg.ptz.host.strip()
    if ptz_host:
        probe_host = ptz_host
        probe_port = cam.cfg.ptz.port or 80
    elif rtsp_host:
        probe_host = rtsp_host
        probe_port = rtsp_port
    else:
        return cam.last_error or "Stream offline."
    lan_tcp_ok = False
    lan_err = ""
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(timeout)
    try:
        sock.connect((probe_host, probe_port))
        lan_tcp_ok = True
    except Exception as exc:
        lan_err = str(exc)
    finally:
        try:
            sock.close()
        except OSError:
            pass

    last_err = (cam.last_error or "").strip()
    if lan_tcp_ok:
        if "invalid data" in last_err.lower():
            return (
                f"Camera is reachable on LAN ({probe_host}, port {probe_port} open), but its RTSP server "
                "rejected new sessions — RTSP daemon may be wedged or clearing stale slots "
                "(power-cycle camera if it does not recover)."
            )
        detail = f" Last stream error: {last_err}" if last_err else ""
        return f"Camera is reachable on LAN ({probe_host}, port {probe_port} open), but RTSP stream is down.{detail}"

    return f"Camera {probe_host} is unreachable on the network ({lan_err or 'timed out'} — check power or Wi-Fi)."


@dataclass
class _CameraWatchState:
    ever_online: bool = False
    offline_since: Optional[float] = None
    alerted_offline: bool = False
    last_error_alert_ts: Optional[float] = None


class CameraHealthMonitor:
    """
    Regularly checks whether each enabled camera is receiving frames and notifies
    once a camera has been continuously offline past the configured grace period.
    """

    def __init__(
        self,
        cameras: dict[str, CameraWorker],
        settings: HealthSettings,
        on_health_event: Callable[[CameraHealthEvent], Awaitable[None]],
        probe_fn: Optional[Callable[[CameraWorker], str]] = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.cameras = cameras
        self.settings = settings
        self.on_health_event = on_health_event
        self._probe_fn = probe_fn or probe_camera_endpoint
        self._clock = clock

        now = self._clock()
        self._started_at = now
        self._states: dict[str, _CameraWatchState] = {
            cam_id: _CameraWatchState(ever_online=False, offline_since=now, alerted_offline=False)
            for cam_id in cameras
        }
        self._stop_event = asyncio.Event()
        self._task: Optional[asyncio.Task[None]] = None

    def offline_duration_seconds(self, cam_id: str) -> Optional[float]:
        st = self._states.get(cam_id)
        if st is None or st.offline_since is None:
            return None
        return max(0.0, self._clock() - st.offline_since)

    def start(self) -> None:
        if not self.settings.enabled:
            logger.info("Camera health monitor disabled in config")
            return
        if self._task is None or self._task.done():
            self._stop_event.clear()
            self._task = asyncio.create_task(self._loop(), name="camera-health-monitor")
            logger.info(
                "Camera health monitor started (interval=%ds, offline_grace=%ds, startup_grace=%ds)",
                self.settings.check_interval_seconds,
                self.settings.offline_grace_seconds,
                self.settings.startup_grace_seconds,
            )

    async def stop(self) -> None:
        self._stop_event.set()
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    async def check_once(self) -> list[CameraHealthEvent]:
        """Evaluates all cameras once and emits offline/recovery events as needed."""
        now = self._clock()
        emitted: list[CameraHealthEvent] = []

        for cam_id, cam in self.cameras.items():
            st = self._states.setdefault(
                cam_id, _CameraWatchState(ever_online=False, offline_since=now, alerted_offline=False)
            )
            if cam.is_healthy:
                if st.alerted_offline and self.settings.notify_recovery:
                    downtime = max(0.0, now - (st.offline_since or now))
                    ev = CameraHealthEvent(
                        cam_id=cam.id,
                        cam_name=cam.name,
                        short_id=cam.short_id,
                        online=True,
                        offline_seconds=downtime,
                        diagnosis="Camera stream restored.",
                        timestamp=datetime.datetime.now(),
                    )
                    emitted.append(ev)
                    logger.info(
                        "[%s] Camera recovered after %.0fs offline; notifying Telegram",
                        cam.id,
                        downtime,
                    )
                    try:
                        await self.on_health_event(ev)
                    except Exception:
                        logger.exception("[%s] Failed sending camera recovery alert", cam.id)
                st.ever_online = True
                st.offline_since = None
                st.alerted_offline = False
            else:
                # Camera is currently offline
                if st.offline_since is None:
                    st.offline_since = now

                offline_for = max(0.0, now - st.offline_since)
                grace = (
                    self.settings.offline_grace_seconds
                    if st.ever_online
                    else self.settings.startup_grace_seconds
                )
                if not st.alerted_offline and offline_for >= grace:
                    try:
                        diagnosis = await asyncio.to_thread(self._probe_fn, cam)
                    except Exception as exc:
                        diagnosis = f"Probe error: {exc}"
                    ev = CameraHealthEvent(
                        cam_id=cam.id,
                        cam_name=cam.name,
                        short_id=cam.short_id,
                        online=False,
                        offline_seconds=offline_for,
                        diagnosis=diagnosis,
                        timestamp=datetime.datetime.now(),
                    )
                    logger.warning(
                        "[%s] Camera offline for %.0fs (>= %ds); sending Telegram alert: %s",
                        cam.id,
                        offline_for,
                        grace,
                        diagnosis,
                    )
                    try:
                        await self.on_health_event(ev)
                    except Exception:
                        logger.exception("[%s] Failed sending camera offline alert", cam.id)
                    else:
                        st.alerted_offline = True
                        emitted.append(ev)

            # Check repeated RTSP/capture error bursts (while not already alerted as continuously offline)
            threshold = self.settings.error_burst_threshold
            if threshold > 0 and not st.alerted_offline:
                window = float(self.settings.error_burst_window_seconds)
                err_count, last_detail, latest_err_ts = cam.recent_error_summary(window, now=now)
                cooldown_ok = (
                    st.last_error_alert_ts is None
                    or (now - st.last_error_alert_ts) >= self.settings.error_alert_cooldown_seconds
                )
                has_fresh_error = latest_err_ts > (st.last_error_alert_ts or 0.0)
                if err_count >= threshold and cooldown_ok and has_fresh_error:
                    warn_ev = CameraHealthEvent(
                        cam_id=cam.id,
                        cam_name=cam.name,
                        short_id=cam.short_id,
                        online=cam.is_healthy,
                        offline_seconds=0.0,
                        diagnosis=last_detail or "Repeated RTSP stream/capture errors.",
                        timestamp=datetime.datetime.now(),
                        event_type="warning",
                        error_count=err_count,
                        window_seconds=window,
                    )
                    st.last_error_alert_ts = now
                    emitted.append(warn_ev)
                    logger.warning(
                        "[%s] %d RTSP/capture errors in %.0fs; sending Telegram warning: %s",
                        cam.id,
                        err_count,
                        window,
                        warn_ev.diagnosis,
                    )
                    try:
                        await self.on_health_event(warn_ev)
                    except Exception:
                        logger.exception("[%s] Failed sending camera RTSP warning alert", cam.id)

        return emitted

    async def _loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await asyncio.wait_for(
                    self._stop_event.wait(),
                    timeout=float(self.settings.check_interval_seconds),
                )
                break
            except asyncio.TimeoutError:
                pass

            try:
                await self.check_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Unhandled error in camera health monitor loop")
