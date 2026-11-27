"""Unit tests for Telegram command parsing, camera short IDs, and single-message alert merging."""

from __future__ import annotations

import asyncio
import datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from PIL import Image

from stasi.bot.retention import (
    TELEGRAM_48H_SAFE_SECONDS,
    MessageRetentionStore,
    normalize_auto_delete_hours,
)
from stasi.bot.telegram_bot import BOT_COMMANDS, StaSiTelegramBot, parse_duration_minutes
from stasi.camera.worker import CameraWorker, MotionAlertEvent
from stasi.config import (
    AppSettings,
    CameraConfig,
    RecordingSettings,
    RuntimeStateStore,
    SpoolSettings,
    StaSiConfig,
    StorageSettings,
    TelegramSettings,
)
from stasi.storage.base import StorageBackend, UploadResult
from stasi.storage.queue import UploadQueueManager


class DummyDriveBackend(StorageBackend):
    @property
    def name(self) -> str:
        return "Google Drive"

    def upload_file(self, local_path: Path, folder_parts: list[str]) -> UploadResult:
        return UploadResult(
            remote_id=f"id_{local_path.name}",
            web_link=f"https://drive.google.com/file/d/id_{local_path.name}/view",
        )


class FakeTelegramAPIBot:
    def __init__(self) -> None:
        self.sent_photos: list[dict[str, Any]] = []
        self.edited_media: list[dict[str, Any]] = []
        self.edited_captions: list[dict[str, Any]] = []
        self.sent_messages: list[dict[str, Any]] = []
        self.deleted_messages: list[tuple[int, int]] = []
        self._next_msg_id = 100

    async def send_photo(self, **kwargs: Any) -> Any:
        self._next_msg_id += 1
        msg_id = self._next_msg_id
        self.sent_photos.append({"message_id": msg_id, **kwargs})
        return SimpleNamespace(message_id=msg_id)

    async def edit_message_media(self, **kwargs: Any) -> Any:
        self.edited_media.append(kwargs)
        return SimpleNamespace(message_id=kwargs["message_id"])

    async def edit_message_caption(self, **kwargs: Any) -> Any:
        self.edited_captions.append(kwargs)
        return SimpleNamespace(message_id=kwargs["message_id"])

    async def send_message(self, **kwargs: Any) -> Any:
        self._next_msg_id += 1
        self.sent_messages.append(kwargs)
        return SimpleNamespace(message_id=self._next_msg_id)

    async def delete_message(self, chat_id: int, message_id: int) -> bool:
        self.deleted_messages.append((chat_id, message_id))
        return True

    async def edit_message_reply_markup(self, **kwargs: Any) -> Any:
        self.edited_captions.append(kwargs)
        return SimpleNamespace(message_id=kwargs["message_id"])


def _build_env(tmp_path: Path) -> tuple[StaSiTelegramBot, dict[str, CameraWorker], UploadQueueManager, FakeTelegramAPIBot]:
    cfg = StaSiConfig(
        app=AppSettings(data_dir=tmp_path / "data", ram_buffer_dir=tmp_path / "ram"),
        telegram=TelegramSettings(bot_token="123:TEST", allowed_chat_ids=[777], send_clip_in_telegram=True),
        recording=RecordingSettings(),
        storage=StorageSettings(),
        cameras=[
            CameraConfig(
                id="cam1",
                short_id="wg",
                name="Wintergarten",
                main_rtsp="rtsp://127.0.0.1/0",
                sub_rtsp="rtsp://127.0.0.1/1",
            ),
            CameraConfig(
                id="cam2",
                short_id="off",
                name="Office",
                main_rtsp="rtsp://127.0.0.1/2",
                sub_rtsp="rtsp://127.0.0.1/3",
            ),
        ],
        base_dir=tmp_path,
    )
    state_store = RuntimeStateStore(tmp_path / "state.json")
    spool_dir = tmp_path / "spool"
    queue = UploadQueueManager(
        db_path=tmp_path / "queue.db",
        spool_dir=spool_dir,
        backend=DummyDriveBackend(),
        settings=SpoolSettings(),
    )

    async def noop_alert(_ev: MotionAlertEvent) -> None:
        pass

    cams = {
        c.id: CameraWorker(
            cam_cfg=c,
            rec_settings=cfg.recording,
            ffmpeg_bin="ffmpeg",
            spool_dir=spool_dir,
            ram_dir=tmp_path / "ram",
            continuous_dir=tmp_path / "cont",
            state_store=state_store,
            on_motion_alert=noop_alert,
        )
        for c in cfg.cameras
    }
    tg_bot = StaSiTelegramBot(
        config=cfg,
        cameras=cams,
        upload_queue=queue,
        state_store=state_store,
    )
    queue.on_upload_complete = tg_bot.on_upload_complete

    fake_api = FakeTelegramAPIBot()
    tg_bot._app = SimpleNamespace(bot=fake_api)  # type: ignore[assignment]
    return tg_bot, cams, queue, fake_api


def test_parse_duration_minutes() -> None:
    assert parse_duration_minutes("30") == 30
    assert parse_duration_minutes("45m") == 45
    assert parse_duration_minutes("2h") == 120
    assert parse_duration_minutes("1.5h") == 90
    assert parse_duration_minutes("0") == 0
    assert parse_duration_minutes("unmute") == 0
    assert parse_duration_minutes("wg") is None


def test_bot_commands_and_short_id_resolution(tmp_path: Path) -> None:
    tg_bot, cams, _queue, _api = _build_env(tmp_path)
    cmd_names = {c.command for c in BOT_COMMANDS}
    assert {"menu", "help", "mute", "unmute", "camid", "snap", "clip", "status"} <= cmd_names

    assert tg_bot.resolve_camera("wg") is cams["cam1"]
    assert tg_bot.resolve_camera("winter") is cams["cam1"]
    assert tg_bot.resolve_camera("cam2") is cams["cam2"]
    assert tg_bot.resolve_camera("off") is cams["cam2"]

    # Adjust short_id live and verify persistence in state.json
    cams["cam1"].set_short_id("garden")
    assert tg_bot.resolve_camera("garden") is cams["cam1"]
    reloaded = RuntimeStateStore(tmp_path / "state.json")
    assert reloaded.get_camera_state("cam1")["short_id"] == "garden"


@pytest.mark.asyncio
async def test_single_message_motion_alert_merges_photo_clip_and_drive_links(tmp_path: Path) -> None:
    tg_bot, _cams, queue, fake_api = _build_env(tmp_path)

    snap_path = tmp_path / "spool" / "cam1_motion.jpg"
    snap_path.parent.mkdir(parents=True, exist_ok=True)
    Image.new("RGB", (640, 360), color=(40, 80, 120)).save(snap_path, format="JPEG")

    clip_path = tmp_path / "spool" / "cam1_motion.mp4"
    clip_path.write_bytes(b"0" * 8192)

    clip_ready = asyncio.Event()

    async def make_clip() -> Path:
        await clip_ready.wait()
        return clip_path

    event = MotionAlertEvent(
        cam_id="cam1",
        cam_name="Wintergarten",
        short_id="wg",
        timestamp=datetime.datetime(2026, 11, 26, 20, 5, 0),
        changed_percent=14.2,
        snapshot_path=snap_path,
        clip_task=asyncio.create_task(make_clip()),
    )

    # 1. Initial motion alert sends ONE photo (1 ding)
    await tg_bot.send_motion_alert(event)
    assert len(fake_api.sent_photos) == 1
    assert len(fake_api.sent_messages) == 0
    alert_msg_id = fake_api.sent_photos[0]["message_id"]

    # 2. Snapshot uploads to Google Drive while clip is still recording -> silent caption/button edit
    assert await queue.process_one_now() is True
    assert len(fake_api.sent_messages) == 0
    assert len(fake_api.edited_captions) == 1
    assert fake_api.edited_captions[-1]["message_id"] == alert_msg_id

    # 3. Motion clip finishes -> upgrades that EXACT same message via edit_message_media (0 extra dings)
    clip_ready.set()
    await asyncio.sleep(0.05)
    for task in list(asyncio.all_tasks()):
        if task.get_name().startswith("finalize-clip-"):
            await task

    assert len(fake_api.edited_media) == 1
    assert fake_api.edited_media[0]["message_id"] == alert_msg_id
    assert len(fake_api.sent_messages) == 0

    # 4. Clip uploads to Google Drive -> attaches both Drive links on that same message (0 extra dings)
    assert await queue.process_one_now() is True
    assert len(fake_api.sent_messages) == 0
    final_edit = fake_api.edited_captions[-1]
    assert final_edit["message_id"] == alert_msg_id
    assert "Saved to Google Drive" in final_edit["caption"]
    drive_buttons = final_edit["reply_markup"].inline_keyboard[0]
    labels = [b.text for b in drive_buttons]
    assert "☁️ Clip (Drive)" in labels
    assert "🖼️ Still (Drive)" in labels


def test_normalize_auto_delete_hours() -> None:
    assert normalize_auto_delete_hours("off") == 0
    assert normalize_auto_delete_hours("0") == 0
    assert normalize_auto_delete_hours("24h") == 24
    assert normalize_auto_delete_hours("24") == 24
    assert normalize_auto_delete_hours("48h") == 48
    assert normalize_auto_delete_hours("2d") == 48
    assert normalize_auto_delete_hours("72h") is None


@pytest.mark.asyncio
async def test_auto_delete_24h_48h_and_persistence(tmp_path: Path) -> None:
    tg_bot, _cams, _queue, fake_api = _build_env(tmp_path)
    assert any(c.command == "autodelete" for c in BOT_COMMANDS)
    assert tg_bot.auto_delete_hours == 0

    now = 1_800_000_000.0
    tg_bot.retention_store.record(chat_id=777, message_id=10, kind="motion_alert", sent_at=now - 1000)
    tg_bot.retention_store.record(chat_id=777, message_id=11, kind="motion_alert", sent_at=now - (25 * 3600))
    tg_bot.retention_store.record(
        chat_id=777, message_id=12, kind="motion_alert", sent_at=now - TELEGRAM_48H_SAFE_SECONDS - 60
    )

    # Policy Off -> nothing deleted
    assert await tg_bot.sweep_expired_messages(now=now) == 0
    assert fake_api.deleted_messages == []

    # Switch to 48h -> persists in state.json and deletes only msg #12 (>= 47h 45m)
    tg_bot.set_auto_delete_hours(48)
    reloaded_state = RuntimeStateStore(tmp_path / "state.json")
    assert reloaded_state.get_app_setting("auto_delete_hours") == 48

    assert await tg_bot.sweep_expired_messages(now=now) == 1
    assert fake_api.deleted_messages == [(777, 12)]

    # Switch to 24h -> deletes msg #11 (25h old) while keeping msg #10 (16m old)
    tg_bot.set_auto_delete_hours(24)
    assert await tg_bot.sweep_expired_messages(now=now) == 1
    assert fake_api.deleted_messages == [(777, 12), (777, 11)]
    assert tg_bot.retention_store.count() == 1

    # Verify a fresh MessageRetentionStore on the same DB still tracks msg #10 across restarts
    reopened = MessageRetentionStore(tg_bot.retention_store.db_path)
    assert reopened.count() == 1


@pytest.mark.asyncio
async def test_live_rtsp_transport_switch_and_panel_buttons(tmp_path: Path) -> None:
    tg_bot, cams, _queue, _api = _build_env(tmp_path)
    cam = cams["cam1"]
    assert cam.rtsp_transport == "udp"

    # Switch to TCP live and verify both recorder, motion runner, and state.json update
    await cam.set_rtsp_transport("tcp")
    assert cam.rtsp_transport == "tcp"
    assert cam.recorder.rtsp_transport == "tcp"
    assert cam.motion_runner.rtsp_transport == "tcp"

    reloaded = RuntimeStateStore(tmp_path / "state.json")
    assert reloaded.get_camera_state("cam1")["rtsp_transport"] == "tcp"

    # Camera panel markup exposes live TCP/UDP toggle buttons with active checkmark
    markup = tg_bot._camera_panel_markup(cam, chat_id=777)
    all_btns = [btn for row in markup.inline_keyboard for btn in row]
    rtsp_btns = {btn.callback_data: btn.text for btn in all_btns if (btn.callback_data or "").startswith("rtsp:")}
    assert rtsp_btns == {
        "rtsp:cam1:tcp": "✅ 📡 RTSP: TCP",
        "rtsp:cam1:udp": "📡 RTSP: UDP",
    }
    assert "RTSP: <b>TCP</b>" in tg_bot._camera_status_text(cam)


@pytest.mark.asyncio
async def test_startup_banner_waits_for_online_badges_and_refreshes_late_camera(tmp_path: Path) -> None:
    tg_bot, cams, _queue, fake_api = _build_env(tmp_path)
    cams["cam1"].motion_runner.online = True
    cams["cam2"].motion_runner.online = False

    async def delayed_cam2() -> None:
        await asyncio.sleep(1.2)
        cams["cam2"].motion_runner.online = True

    helper = asyncio.create_task(delayed_cam2())
    await tg_bot._send_startup_banners(warmup_timeout=0.3, followup_timeout=2.5)
    await helper

    assert len(fake_api.sent_messages) == 1
    first_btns = [b.text for r in fake_api.sent_messages[0]["reply_markup"].inline_keyboard for b in r]
    assert any("🟢🛡️ Wintergarten" in t for t in first_btns)

    # Once cam2 came online slightly later, the startup keyboard markup refreshed to 🟢 in-place
    assert len(fake_api.edited_captions) >= 1
    updated_btns = [b.text for r in fake_api.edited_captions[-1]["reply_markup"].inline_keyboard for b in r]
    assert any("🟢🛡️ Office" in t for t in updated_btns)
