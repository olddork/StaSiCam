"""Unit tests for periodic camera health monitoring and Telegram offline/recovery alerts."""

from __future__ import annotations

import datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from stasi.bot.telegram_bot import StaSiTelegramBot
from stasi.camera.health import CameraHealthEvent, CameraHealthMonitor
from stasi.camera.worker import CameraWorker, MotionAlertEvent
from stasi.config import (
    AppSettings,
    CameraConfig,
    HealthSettings,
    RecordingSettings,
    RuntimeStateStore,
    SpoolSettings,
    StaSiConfig,
    StorageSettings,
    TelegramSettings,
)
from stasi.storage.base import StorageBackend, UploadResult
from stasi.storage.queue import UploadQueueManager


class _DummyBackend(StorageBackend):
    @property
    def name(self) -> str:
        return "Dummy"

    def upload_file(self, local_path: Path, folder_parts: list[str]) -> UploadResult:
        return UploadResult(remote_id="1", web_link="https://example.com/1")


class _FakeBotAPI:
    def __init__(self) -> None:
        self.sent_messages: list[dict[str, Any]] = []

    async def send_message(self, **kwargs: Any) -> Any:
        self.sent_messages.append(kwargs)
        return SimpleNamespace(message_id=len(self.sent_messages))


def _make_worker(tmp_path: Path, cam_id: str = "cam1", name: str = "Wintergarten") -> CameraWorker:
    cam_cfg = CameraConfig(
        id=cam_id,
        short_id="wg" if cam_id == "cam1" else "off",
        name=name,
        main_rtsp="rtsp://127.0.0.1:554/live/ch00_0",
        sub_rtsp="rtsp://127.0.0.1:554/live/ch00_1",
    )

    async def noop(_ev: MotionAlertEvent) -> None:
        pass

    return CameraWorker(
        cam_cfg=cam_cfg,
        rec_settings=RecordingSettings(),
        ffmpeg_bin="ffmpeg",
        spool_dir=tmp_path / "spool",
        ram_dir=tmp_path / "ram",
        continuous_dir=tmp_path / "cont",
        state_store=RuntimeStateStore(tmp_path / "state.json"),
        on_motion_alert=noop,
    )


@pytest.mark.asyncio
async def test_health_monitor_alerts_once_after_grace_and_on_recovery(tmp_path: Path) -> None:
    cam = _make_worker(tmp_path)
    now = [1000.0]
    events: list[CameraHealthEvent] = []

    async def on_event(ev: CameraHealthEvent) -> None:
        events.append(ev)

    monitor = CameraHealthMonitor(
        cameras={cam.id: cam},
        settings=HealthSettings(
            enabled=True,
            check_interval_seconds=30,
            offline_grace_seconds=120,
            startup_grace_seconds=90,
            notify_recovery=True,
        ),
        on_health_event=on_event,
        probe_fn=lambda _c: "RTSP daemon wedged",
        clock=lambda: now[0],
    )

    # 1. Camera starts online -> no alert
    cam.motion_runner.online = True
    await monitor.check_once()
    assert events == []

    # 2. Brief blip (60s < 120s grace) -> no alert
    cam.motion_runner.online = False
    now[0] += 10.0
    await monitor.check_once()
    now[0] += 60.0
    await monitor.check_once()
    assert events == []

    # 3. Recovers before grace expires -> still no alert
    cam.motion_runner.online = True
    now[0] += 10.0
    await monitor.check_once()
    assert events == []

    # 4. Goes offline and stays down >= 120s -> sends ONE offline alert
    cam.motion_runner.online = False
    now[0] += 10.0
    await monitor.check_once()  # records offline_since
    now[0] += 125.0
    await monitor.check_once()
    assert len(events) == 1
    assert events[0].online is False
    assert events[0].diagnosis == "RTSP daemon wedged"
    assert events[0].offline_seconds == pytest.approx(125.0)

    # 5. Stays offline longer -> does NOT spam duplicate alerts
    now[0] += 300.0
    await monitor.check_once()
    assert len(events) == 1

    # 6. Comes back online -> sends ONE recovery alert, and re-arms for future outages
    cam.motion_runner.online = True
    now[0] += 60.0
    await monitor.check_once()
    assert len(events) == 2
    assert events[1].online is True
    assert events[1].offline_seconds == pytest.approx(485.0)


@pytest.mark.asyncio
async def test_health_monitor_alerts_camera_already_offline_at_startup(tmp_path: Path) -> None:
    cam = _make_worker(tmp_path)
    now = [2000.0]
    events: list[CameraHealthEvent] = []

    async def on_event(ev: CameraHealthEvent) -> None:
        events.append(ev)

    monitor = CameraHealthMonitor(
        cameras={cam.id: cam},
        settings=HealthSettings(startup_grace_seconds=90, offline_grace_seconds=120),
        on_health_event=on_event,
        probe_fn=lambda _c: "Camera unreachable",
        clock=lambda: now[0],
    )

    now[0] += 60.0
    await monitor.check_once()
    assert events == []

    now[0] += 35.0
    await monitor.check_once()
    assert len(events) == 1
    assert events[0].online is False
    assert events[0].diagnosis == "Camera unreachable"


@pytest.mark.asyncio
async def test_telegram_bot_sends_formatted_offline_and_recovery_messages(tmp_path: Path) -> None:
    cam = _make_worker(tmp_path)
    cfg = StaSiConfig(
        app=AppSettings(data_dir=tmp_path / "data", ram_buffer_dir=tmp_path / "ram"),
        telegram=TelegramSettings(bot_token="123:TEST", allowed_chat_ids=[777]),
        recording=RecordingSettings(),
        storage=StorageSettings(),
        cameras=[cam.cfg],
        base_dir=tmp_path,
    )
    queue = UploadQueueManager(
        db_path=tmp_path / "q.db",
        spool_dir=tmp_path / "spool",
        backend=_DummyBackend(),
        settings=SpoolSettings(),
    )
    bot = StaSiTelegramBot(config=cfg, cameras={cam.id: cam}, upload_queue=queue)
    fake_api = _FakeBotAPI()
    bot._app = SimpleNamespace(bot=fake_api)  # type: ignore[assignment]

    await bot.send_camera_health_alert(
        CameraHealthEvent(
            cam_id=cam.id,
            cam_name=cam.name,
            short_id=cam.short_id,
            online=False,
            offline_seconds=185.0,
            diagnosis="RTSP daemon wedged",
            timestamp=datetime.datetime(2026, 11, 27, 11, 40, 0),
        )
    )
    await bot.send_camera_health_alert(
        CameraHealthEvent(
            cam_id=cam.id,
            cam_name=cam.name,
            short_id=cam.short_id,
            online=True,
            offline_seconds=610.0,
            diagnosis="Camera stream restored.",
            timestamp=datetime.datetime(2026, 11, 27, 11, 50, 10),
        )
    )

    assert len(fake_api.sent_messages) == 2
    assert "Camera Offline" in fake_api.sent_messages[0]["text"]
    assert "Wintergarten" in fake_api.sent_messages[0]["text"]
    assert "RTSP daemon wedged" in fake_api.sent_messages[0]["text"]
    assert "Camera Back Online" in fake_api.sent_messages[1]["text"]
    assert "10m" in fake_api.sent_messages[1]["text"]
