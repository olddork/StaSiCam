"""Main StaSi application orchestrator."""

from __future__ import annotations

import asyncio
import logging
import signal
from typing import Optional

from stasi.bot import StaSiTelegramBot
from stasi.camera import (
    CameraHealthEvent,
    CameraHealthMonitor,
    CameraWorker,
    MotionAlertEvent,
    prune_continuous_recordings,
)
from stasi.camera.mediamtx import MediaMTXClient
from stasi.config import RuntimeStateStore, StaSiConfig
from stasi.storage import (
    GoogleDriveStorage,
    LocalCopyStorage,
    NullStorageBackend,
    StorageBackend,
    UploadQueueManager,
)

logger = logging.getLogger(__name__)


class StaSiApp:
    """Wires cameras, durable upload spool, continuous pruner, and Telegram bot."""

    def __init__(self, config: StaSiConfig) -> None:
        self.config = config
        self.data_dir = config.resolve_path(config.app.data_dir)
        self.spool_dir = self.data_dir / "spool"
        self.continuous_dir = self.data_dir / "continuous"
        self.ram_dir = config.resolve_path(config.app.resolved_ram_buffer_dir())

        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.spool_dir.mkdir(parents=True, exist_ok=True)
        self.continuous_dir.mkdir(parents=True, exist_ok=True)
        self.ram_dir.mkdir(parents=True, exist_ok=True)

        self.state_store = RuntimeStateStore(self.data_dir / "state.json")

        backend = self._build_primary_backend()
        mirror: Optional[StorageBackend] = None
        if config.storage.mirror_dir and config.storage.backend != "local_copy":
            mirror = LocalCopyStorage(config.resolve_path(config.storage.mirror_dir))

        self.upload_queue = UploadQueueManager(
            db_path=self.data_dir / "queue.db",
            spool_dir=self.spool_dir,
            backend=backend,
            settings=config.storage.spool,
            mirror_backend=mirror,
        )

        self.mediamtx = MediaMTXClient(
            api_url=config.app.mediamtx_api_url,
            rtsp_base=config.app.mediamtx_rtsp_base,
            upstream_transport=config.app.mediamtx_upstream_transport,
        )

        self.cameras: dict[str, CameraWorker] = {}
        for cam_cfg in config.cameras:
            if not cam_cfg.enabled:
                logger.info("[%s] Camera disabled in config; skipping", cam_cfg.id)
                continue
            self.cameras[cam_cfg.id] = CameraWorker(
                cam_cfg=cam_cfg,
                rec_settings=config.recording,
                ffmpeg_bin=config.app.ffmpeg_bin,
                spool_dir=self.spool_dir,
                ram_dir=self.ram_dir,
                continuous_dir=self.continuous_dir,
                state_store=self.state_store,
                on_motion_alert=self._on_motion_alert,
                rtsp_transport=config.app.rtsp_transport,
                mediamtx=self.mediamtx,
            )

        self.bot = StaSiTelegramBot(
            config=config,
            cameras=self.cameras,
            upload_queue=self.upload_queue,
            state_store=self.state_store,
        )
        self.upload_queue.on_upload_complete = self.bot.on_upload_complete

        self.health_monitor = CameraHealthMonitor(
            cameras=self.cameras,
            settings=config.health,
            on_health_event=self._on_health_event,
        )

        self._stop_event = asyncio.Event()
        self._pruner_task: Optional[asyncio.Task[None]] = None

    def _build_primary_backend(self) -> StorageBackend:
        kind = self.config.storage.backend
        if kind == "gdrive":
            return GoogleDriveStorage(self.config.storage.gdrive, self.config.base_dir)
        if kind == "local_copy":
            if not self.config.storage.mirror_dir:
                raise ValueError("storage.mirror_dir must be set when backend is 'local_copy'")
            return LocalCopyStorage(self.config.resolve_path(self.config.storage.mirror_dir))
        if kind == "none":
            return NullStorageBackend()
        raise ValueError(f"Unsupported storage backend: {kind!r}")

    async def _on_motion_alert(self, event: MotionAlertEvent) -> None:
        await self.bot.send_motion_alert(event)

    async def _on_health_event(self, event: CameraHealthEvent) -> None:
        await self.bot.send_camera_health_alert(event)

    async def _continuous_pruner_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await asyncio.to_thread(
                    prune_continuous_recordings,
                    self.continuous_dir,
                    self.config.recording.max_continuous_gb,
                )
            except Exception:
                logger.exception("Error pruning continuous recordings")
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=300.0)
            except asyncio.TimeoutError:
                pass

    async def run(self) -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, self._stop_event.set)
            except NotImplementedError:
                # Windows event loop does not implement add_signal_handler
                pass

        logger.info("Starting StaSi with %d enabled camera(s)", len(self.cameras))
        try:
            self.upload_queue.start()
            self._pruner_task = asyncio.create_task(
                self._continuous_pruner_loop(), name="continuous-pruner"
            )
            for cam in self.cameras.values():
                await cam.start()

            await self.bot.start()
            self.health_monitor.start()

            try:
                await self._stop_event.wait()
            except (KeyboardInterrupt, asyncio.CancelledError):
                pass
        finally:
            await self.shutdown()

    async def shutdown(self) -> None:
        logger.info("Shutting down StaSi...")
        self._stop_event.set()
        await self.health_monitor.stop()
        await self.bot.stop()
        for cam in self.cameras.values():
            await cam.stop()
        if self._pruner_task:
            self._pruner_task.cancel()
            try:
                await self._pruner_task
            except asyncio.CancelledError:
                pass
        await self.upload_queue.stop()
        logger.info("StaSi stopped cleanly.")
