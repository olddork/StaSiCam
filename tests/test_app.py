"""Unit tests for StaSiApp initialization and startup/shutdown lifecycle."""

from __future__ import annotations

from pathlib import Path

import pytest

from stasi.app import StaSiApp
from stasi.config import (
    AppSettings,
    CameraConfig,
    HealthSettings,
    RecordingSettings,
    StaSiConfig,
    StorageSettings,
    TelegramSettings,
)
from stasi.storage import LocalCopyStorage, NullStorageBackend


def _make_app_config(
    base_dir: Path,
    *,
    backend: str = "none",
    mirror_dir: Path | None = None,
    cameras: list[CameraConfig] | None = None,
) -> StaSiConfig:
    return StaSiConfig(
        app=AppSettings(
            data_dir=Path("./data"),
            ram_buffer_dir=Path("/nonexistent_ram_root/stasi"),
        ),
        telegram=TelegramSettings(bot_token="123:TEST", allowed_chat_ids=[1]),
        recording=RecordingSettings(),
        storage=StorageSettings(backend=backend, mirror_dir=mirror_dir),
        cameras=cameras or [],
        base_dir=base_dir,
        health=HealthSettings(enabled=True),
    )


def test_app_init_skips_duplicate_mirror_for_local_copy_and_resolves_ram_dir(
    tmp_path: Path,
) -> None:
    proj_dir = tmp_path / "proj"
    proj_dir.mkdir()

    cfg_local = _make_app_config(
        proj_dir,
        backend="local_copy",
        mirror_dir=Path("./mirror"),
    )
    app_local = StaSiApp(cfg_local)
    assert isinstance(app_local.upload_queue.backend, LocalCopyStorage)
    assert app_local.upload_queue.mirror_backend is None
    assert app_local.ram_dir == (proj_dir / "data" / "ram_buffer").resolve()

    cfg_none = _make_app_config(
        proj_dir,
        backend="none",
        mirror_dir=Path("./mirror"),
    )
    app_none = StaSiApp(cfg_none)
    assert isinstance(app_none.upload_queue.backend, NullStorageBackend)
    assert isinstance(app_none.upload_queue.mirror_backend, LocalCopyStorage)


@pytest.mark.asyncio
async def test_app_run_calls_shutdown_when_startup_fails(tmp_path: Path) -> None:
    cams = [
        CameraConfig(
            id="cam1",
            name="Front",
            main_rtsp="rtsp://127.0.0.1/main1",
            sub_rtsp="rtsp://127.0.0.1/sub1",
        ),
        CameraConfig(
            id="cam2",
            name="Back",
            main_rtsp="rtsp://127.0.0.1/main2",
            sub_rtsp="rtsp://127.0.0.1/sub2",
        ),
    ]
    app = StaSiApp(_make_app_config(tmp_path, backend="none", cameras=cams))
    events: list[str] = []

    def fake_uq_start() -> None:
        events.append("uq_start")

    async def fake_uq_stop() -> None:
        events.append("uq_stop")

    async def fake_cam1_start() -> None:
        events.append("cam1_start")

    async def fake_cam2_start() -> None:
        events.append("cam2_start")

    async def fake_cam1_stop() -> None:
        events.append("cam1_stop")

    async def fake_cam2_stop() -> None:
        events.append("cam2_stop")

    async def fake_bot_start() -> None:
        events.append("bot_start")
        raise RuntimeError("telegram boot failure")

    async def fake_bot_stop() -> None:
        events.append("bot_stop")

    async def fake_hm_stop() -> None:
        events.append("hm_stop")

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(app.upload_queue, "start", fake_uq_start)
        mp.setattr(app.upload_queue, "stop", fake_uq_stop)
        mp.setattr(app.cameras["cam1"], "start", fake_cam1_start)
        mp.setattr(app.cameras["cam2"], "start", fake_cam2_start)
        mp.setattr(app.cameras["cam1"], "stop", fake_cam1_stop)
        mp.setattr(app.cameras["cam2"], "stop", fake_cam2_stop)
        mp.setattr(app.bot, "start", fake_bot_start)
        mp.setattr(app.bot, "stop", fake_bot_stop)
        mp.setattr(app.health_monitor, "stop", fake_hm_stop)

        with pytest.raises(RuntimeError, match="telegram boot failure"):
            await app.run()

    assert "cam1_start" in events
    assert "cam2_start" in events
    assert "bot_start" in events
    assert "hm_stop" in events
    assert "bot_stop" in events
    assert "cam1_stop" in events
    assert "cam2_stop" in events
    assert "uq_stop" in events
    assert app._pruner_task is not None and app._pruner_task.cancelled()
