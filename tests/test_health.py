"""Unit tests for periodic camera health monitoring and Telegram offline/recovery alerts."""

from __future__ import annotations

import datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from stasi.bot.telegram_bot import StaSiTelegramBot
from stasi.camera.health import CameraHealthEvent, CameraHealthMonitor, probe_camera_endpoint
from stasi.camera.worker import CameraWorker, MotionAlertEvent
from stasi.config import (
    AppSettings,
    CameraConfig,
    HealthSettings,
    PTZConfig,
    RecordingMode,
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


def _make_worker(
    tmp_path: Path,
    cam_id: str = "cam1",
    name: str = "Wintergarten",
    recording_mode: RecordingMode = RecordingMode.POST_ONLY,
    main_rtsp: str = "rtsp://127.0.0.1:554/live/ch00_0",
    ptz: PTZConfig | None = None,
) -> CameraWorker:
    cam_cfg = CameraConfig(
        id=cam_id,
        short_id="wg" if cam_id == "cam1" else "off",
        name=name,
        main_rtsp=main_rtsp,
        sub_rtsp="rtsp://127.0.0.1:554/live/ch00_1",
        recording_mode=recording_mode,
        ptz=ptz or PTZConfig(),
    )

    async def noop(_ev: MotionAlertEvent) -> None:
        pass

    return CameraWorker(
        cam_cfg=cam_cfg,
        rec_settings=RecordingSettings(default_mode=recording_mode),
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


@pytest.mark.asyncio
async def test_health_monitor_emits_debounced_rtsp_warning_and_logs_filter(tmp_path: Path) -> None:
    cam = _make_worker(tmp_path)
    cam.motion_runner.online = True
    now = [5000.0]
    events: list[CameraHealthEvent] = []

    async def on_event(ev: CameraHealthEvent) -> None:
        events.append(ev)

    monitor = CameraHealthMonitor(
        cameras={cam.id: cam},
        settings=HealthSettings(
            enabled=True,
            error_burst_threshold=3,
            error_burst_window_seconds=600,
            error_alert_cooldown_seconds=900,
        ),
        on_health_event=on_event,
        clock=lambda: now[0],
    )

    # 2 errors < threshold 3 -> no warning
    cam.record_rtsp_error("Error opening input: Invalid data found", now=5010.0)
    cam.record_rtsp_error("Error opening input: Invalid data found", now=5030.0)
    now[0] = 5040.0
    await monitor.check_once()
    assert events == []

    # 3rd error within 600s -> emits ONE warning event
    cam.record_rtsp_error("Motion clip cut short by camera stream EOF after 0.4s", now=5060.0)
    now[0] = 5070.0
    await monitor.check_once()
    assert len(events) == 1
    assert events[0].event_type == "warning"
    assert events[0].error_count == 3
    assert "cut short" in events[0].diagnosis

    # Within 900s cooldown -> does NOT spam even if another error arrives
    cam.record_rtsp_error("Another transient error", now=5200.0)
    now[0] = 5210.0
    await monitor.check_once()
    assert len(events) == 1

    # Past 900s cooldown without new errors -> still does NOT re-alert on stale errors
    now[0] = 6000.0
    await monitor.check_once()
    assert len(events) == 1

    # Fresh burst after cooldown -> alerts again
    cam.record_rtsp_error("Burst 2 err 1", now=6010.0)
    cam.record_rtsp_error("Burst 2 err 2", now=6020.0)
    cam.record_rtsp_error("Burst 2 err 3", now=6030.0)
    now[0] = 6040.0
    await monitor.check_once()
    assert len(events) == 2
    assert events[1].event_type == "warning"
    assert events[1].error_count == 3

    # Verify Telegram warning formatting + /logs file filtering
    log_dir = tmp_path / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    (log_dir / "stasi.log").write_text(
        "2026-11-28 20:00:01 [INFO] stasi.camera.worker: [cam1] Stream status -> ONLINE\n"
        "2026-11-28 20:00:15 [WARNING] stasi.camera.recorder: [cam1] Motion clip cut short\n"
        "2026-11-28 20:00:20 [INFO] stasi.camera.worker: [cam2] Stream status -> ONLINE\n",
        encoding="utf-8",
    )
    cfg = StaSiConfig(
        app=AppSettings(data_dir=tmp_path / "data", log_dir=log_dir, ram_buffer_dir=tmp_path / "ram"),
        telegram=TelegramSettings(bot_token="123:TEST", allowed_chat_ids=[777]),
        recording=RecordingSettings(),
        storage=StorageSettings(),
        cameras=[cam.cfg],
        base_dir=tmp_path,
    )
    queue = UploadQueueManager(
        db_path=tmp_path / "q2.db",
        spool_dir=tmp_path / "spool",
        backend=_DummyBackend(),
        settings=SpoolSettings(),
    )
    bot = StaSiTelegramBot(config=cfg, cameras={cam.id: cam}, upload_queue=queue)
    fake_api = _FakeBotAPI()
    bot._app = SimpleNamespace(bot=fake_api)  # type: ignore[assignment]

    await bot.send_camera_health_alert(events[0])
    assert len(fake_api.sent_messages) == 1
    assert "Camera RTSP Warning" in fake_api.sent_messages[0]["text"]
    assert "3 errors" in fake_api.sent_messages[0]["text"]

    err_msg = bot._format_logs_message(filter_key="err", limit=20)
    assert "Motion clip cut short" in err_msg
    assert "[cam2]" not in err_msg

    cam_msg = bot._format_logs_message(filter_key="cam1", limit=20)
    assert "[cam1]" in cam_msg
    assert "[cam2]" not in cam_msg


def test_probe_camera_endpoint_uses_rtsp_host_port_when_ptz_host_unset(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    probed: list[tuple[str, int]] = []

    class FakeSocket:
        def settimeout(self, _timeout: float) -> None:
            pass

        def connect(self, addr: tuple[str, int]) -> None:
            probed.append(addr)

        def close(self) -> None:
            pass

    monkeypatch.setattr("stasi.camera.health.socket.socket", lambda *_args, **_kwargs: FakeSocket())

    # 1. Fixed camera with default PTZConfig(host="", port=8899) must NOT probe port 8899
    cam_fixed = _make_worker(
        tmp_path,
        cam_id="cam_fixed",
        main_rtsp="rtsp://192.168.1.60:8554/live/ch00_0",
        ptz=PTZConfig(type="none", host="", port=8899),
    )
    diag_fixed = probe_camera_endpoint(cam_fixed)
    assert probed[-1] == ("192.168.1.60", 8554)
    assert "reachable on LAN (192.168.1.60, port 8554 open)" in diag_fixed

    # 2. PTZ camera with ptz.host set probes ptz.host and ptz.port
    cam_ptz = _make_worker(
        tmp_path,
        cam_id="cam_ptz",
        main_rtsp="rtsp://192.168.1.50:554/live/ch00_0",
        ptz=PTZConfig(type="onvif_soap", host="192.168.1.51", port=8899),
    )
    diag_ptz = probe_camera_endpoint(cam_ptz)
    assert probed[-1] == ("192.168.1.51", 8899)
    assert "reachable on LAN (192.168.1.51, port 8899 open)" in diag_ptz


@pytest.mark.asyncio
async def test_health_monitor_retries_offline_alert_if_telegram_fails(tmp_path: Path) -> None:
    cam = _make_worker(tmp_path)
    now = [3000.0]
    should_fail = [True]
    delivered: list[CameraHealthEvent] = []

    async def flaky_on_event(ev: CameraHealthEvent) -> None:
        if should_fail[0]:
            raise RuntimeError("Telegram temporary outage")
        delivered.append(ev)

    monitor = CameraHealthMonitor(
        cameras={cam.id: cam},
        settings=HealthSettings(startup_grace_seconds=60, offline_grace_seconds=60),
        on_health_event=flaky_on_event,
        probe_fn=lambda _c: "Camera unreachable",
        clock=lambda: now[0],
    )

    # First check past grace fails to deliver -> alerted_offline must remain False
    now[0] += 65.0
    emitted1 = await monitor.check_once()
    assert emitted1 == []
    assert delivered == []
    assert monitor._states[cam.id].alerted_offline is False

    # Next check succeeds -> alerted_offline becomes True and alert is delivered once
    should_fail[0] = False
    now[0] += 30.0
    emitted2 = await monitor.check_once()
    assert len(emitted2) == 1
    assert len(delivered) == 1
    assert monitor._states[cam.id].alerted_offline is True

    # Subsequent check while still offline does not duplicate
    now[0] += 30.0
    emitted3 = await monitor.check_once()
    assert emitted3 == []
    assert len(delivered) == 1
