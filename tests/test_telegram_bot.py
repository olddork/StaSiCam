"""Unit tests for Telegram command parsing, camera short IDs, and single-message alert merging."""

from __future__ import annotations

import asyncio
import datetime
import sqlite3
import threading
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest
from PIL import Image

from stasi.bot import retention as retention_mod
from stasi.bot.retention import (
    TELEGRAM_48H_SAFE_SECONDS,
    MessageRetentionStore,
    normalize_auto_delete_hours,
)
from stasi.bot.telegram_bot import BOT_COMMANDS, StaSiTelegramBot, parse_duration_minutes
from stasi.camera.worker import CameraWorker, MotionAlertEvent
from stasi.config import (
    ALLOWED_AUTO_DELETE_HOURS,
    AppSettings,
    CameraConfig,
    RecordingSettings,
    RuntimeStateStore,
    SpoolSettings,
    StaSiConfig,
    StorageSettings,
    TelegramSettings,
)
from stasi.ptz.base import PTZPreset
from stasi.storage.base import NullStorageBackend, StorageBackend, UploadResult
from stasi.storage.queue import UploadJob, UploadQueueManager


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


_MSG_SEQ = iter(range(500, 10_000))


def _make_update(chat_id: int = 777, user_id: int = 777) -> tuple[Any, list[dict[str, Any]]]:
    replies: list[dict[str, Any]] = []

    async def reply_text(text: str, **kwargs: Any) -> Any:
        msg_id = next(_MSG_SEQ)
        replies.append({"message_id": msg_id, "text": text, **kwargs})
        return SimpleNamespace(message_id=msg_id, chat_id=chat_id, text=text)

    msg = SimpleNamespace(message_id=1, chat_id=chat_id, text="/cmd", reply_text=reply_text)
    update = SimpleNamespace(
        effective_chat=SimpleNamespace(id=chat_id),
        effective_user=SimpleNamespace(id=user_id),
        effective_message=msg,
    )
    return update, replies


def _make_callback_update(
    data: str, chat_id: int = 777, message_text: str = "Panel"
) -> tuple[Any, list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    answers: list[dict[str, Any]] = []
    edits: list[dict[str, Any]] = []
    replies: list[dict[str, Any]] = []
    next_id = [900]

    async def answer(text: str | None = None, show_alert: bool = False) -> None:
        answers.append({"text": text, "show_alert": show_alert})

    async def edit_message_text(text: str, **kwargs: Any) -> Any:
        edits.append({"text": text, **kwargs})
        return SimpleNamespace(message_id=10, chat_id=chat_id, text=text)

    async def reply_text(text: str, **kwargs: Any) -> Any:
        next_id[0] += 1
        replies.append({"message_id": next_id[0], "text": text, **kwargs})
        return SimpleNamespace(message_id=next_id[0], chat_id=chat_id, text=text)

    msg = SimpleNamespace(
        message_id=10, chat_id=chat_id, text=message_text, reply_text=reply_text
    )
    query = SimpleNamespace(
        data=data,
        message=msg,
        answer=answer,
        edit_message_text=edit_message_text,
    )
    update = SimpleNamespace(
        effective_chat=SimpleNamespace(id=chat_id),
        effective_user=SimpleNamespace(id=chat_id),
        callback_query=query,
    )
    return update, answers, edits, replies


@pytest.mark.asyncio
async def test_status_and_logs_offload_to_thread_and_tail_large_log_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    tg_bot, _cams, queue, _api = _build_env(tmp_path)
    log_dir = tmp_path / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    tg_bot.config.app.log_dir = log_dir

    # Write a >5 MB log file and verify tail reader only returns the last lines
    log_file = log_dir / "stasi.log"
    line_block = "".join(
        f"2026-12-01 12:00:00 [INFO] stasi: padding line {i:06d} " + ("x" * 60) + "\n"
        for i in range(60_000)
    )
    log_file.write_text(line_block, encoding="utf-8")
    assert log_file.stat().st_size > 4 * 1024 * 1024

    tail = tg_bot._read_raw_log_lines(max_scan_lines=10)
    assert len(tail) == 10
    assert "059999" in tail[-1]
    assert "000000" not in "\n".join(tail)

    # Verify status offloads psutil.cpu_percent & queue.get_stats via asyncio.to_thread
    main_tid = threading.get_ident()
    stats_tids: list[int] = []
    cpu_tids: list[int] = []
    orig_get_stats = queue.get_stats

    def wrapped_get_stats():
        stats_tids.append(threading.get_ident())
        return orig_get_stats()

    def fake_cpu_percent(interval=None):
        cpu_tids.append(threading.get_ident())
        assert interval == 0.1
        return 12.5

    monkeypatch.setattr(queue, "get_stats", wrapped_get_stats)
    monkeypatch.setattr("stasi.bot.telegram_bot.psutil.cpu_percent", fake_cpu_percent)

    update, replies = _make_update()
    await tg_bot._cmd_status(update, SimpleNamespace(args=[]))
    assert len(replies) == 1
    assert "12%" in replies[0]["text"] or "13%" in replies[0]["text"]
    assert stats_tids and stats_tids[0] != main_tid
    assert cpu_tids and cpu_tids[0] != main_tid

    # Verify journalctl fallback runs on a worker thread via asyncio.to_thread
    log_file.unlink()
    journal_tids: list[int] = []

    def fake_run(cmd, **_kwargs):
        journal_tids.append(threading.get_ident())
        assert cmd[0] == "journalctl"
        return SimpleNamespace(stdout="2026-12-01 12:01:00 [INFO] stasi: from journalctl\n")

    monkeypatch.setattr("stasi.bot.telegram_bot.os.name", "posix")
    monkeypatch.setattr("stasi.bot.telegram_bot.subprocess.run", fake_run)

    update2, replies2 = _make_update()
    await tg_bot._cmd_logs(update2, SimpleNamespace(args=[]))
    assert len(replies2) == 1
    assert "from journalctl" in replies2[0]["text"]
    assert journal_tids and journal_tids[0] != main_tid


@pytest.mark.asyncio
async def test_bg_tasks_tracked_cancelled_on_stop_and_finalize_clip_handles_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    tg_bot, _cams, _queue, fake_api = _build_env(tmp_path)
    tg_bot._app = SimpleNamespace(  # type: ignore[assignment]
        bot=fake_api, updater=None, stop=AsyncMock(), shutdown=AsyncMock()
    )

    started = asyncio.Event()
    cancelled = [False]

    async def slow_manual_clip(_chat_id: int, _cam: Any, duration_seconds: int | None = None) -> None:
        started.set()
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            cancelled[0] = True
            raise

    monkeypatch.setattr(tg_bot, "_record_and_send_manual_clip", slow_manual_clip)
    update, _replies = _make_update()
    await tg_bot._cmd_clip(update, SimpleNamespace(args=["wg"]))
    await started.wait()
    assert len(tg_bot._bg_tasks) == 1

    await tg_bot.stop()
    assert cancelled[0] is True
    assert len(tg_bot._bg_tasks) == 0

    # Re-attach fake bot for _finalize_motion_clip error handling test
    tg_bot._app = SimpleNamespace(bot=fake_api)  # type: ignore[assignment]
    snap_path = tmp_path / "snap.jpg"
    Image.new("RGB", (320, 180), color=(10, 20, 30)).save(snap_path, format="JPEG")

    async def failing_clip() -> Path:
        raise RuntimeError("ffmpeg crashed")

    event = MotionAlertEvent(
        cam_id="cam1",
        cam_name="Wintergarten",
        short_id="wg",
        timestamp=datetime.datetime(2026, 12, 1, 15, 0, 0),
        changed_percent=10.0,
        snapshot_path=snap_path,
        clip_task=asyncio.create_task(failing_clip()),
    )
    await tg_bot.send_motion_alert(event)
    await asyncio.gather(*list(tg_bot._bg_tasks), return_exceptions=True)
    assert len(tg_bot._bg_tasks) == 0
    assert any("Clip capture failed" in e["caption"] for e in fake_api.edited_captions)


@pytest.mark.asyncio
async def test_callback_single_answer_presets_and_error_surfacing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    tg_bot, cams, _queue, _api = _build_env(tmp_path)
    cam = cams["cam1"]
    monkeypatch.setattr(type(cam.ptz), "supported", property(lambda _self: True))

    # 1. Empty presets -> answered once with alert
    monkeypatch.setattr(cam, "list_presets", AsyncMock(return_value=[]))
    upd1, ans1, _edits1, _rep1 = _make_callback_update("presets:cam1")
    await tg_bot._on_callback(upd1, SimpleNamespace())
    assert len(ans1) == 1
    assert ans1[0]["show_alert"] is True

    # 2. Non-empty presets -> answered once without alert
    monkeypatch.setattr(cam, "list_presets", AsyncMock(return_value=[PTZPreset(token="1", name="Door")]))
    upd2, ans2, edits2, _rep2 = _make_callback_update("presets:cam1")
    await tg_bot._on_callback(upd2, SimpleNamespace())
    assert len(ans2) == 1
    assert ans2[0]["show_alert"] is False
    assert len(edits2) == 1

    # 3. Post-answer failure -> does NOT call query.answer twice; surfaces error via tracked reply
    monkeypatch.setattr(cam, "goto_preset", AsyncMock(side_effect=RuntimeError("ONVIF timeout")))
    upd3, ans3, _edits3, rep3 = _make_callback_update("preset:cam1:1")
    before_count = tg_bot.retention_store.count()
    await tg_bot._on_callback(upd3, SimpleNamespace())
    assert len(ans3) == 1
    assert len(rep3) == 1
    assert "ONVIF timeout" in rep3[0]["text"]
    assert tg_bot.retention_store.count() == before_count + 1

    # 4. Pre-answer failure -> answers once with show_alert=True
    upd4, ans4, _edits4, rep4 = _make_callback_update("ptz:cam1:not_a_dir")
    await tg_bot._on_callback(upd4, SimpleNamespace())
    assert len(ans4) == 1
    assert ans4[0]["show_alert"] is True
    assert rep4 == []


@pytest.mark.asyncio
async def test_on_upload_complete_local_only_updates_motion_and_manual_clip(tmp_path: Path) -> None:
    tg_bot, _cams, queue, fake_api = _build_env(tmp_path)
    queue.backend = NullStorageBackend()

    snap_path = tmp_path / "spool" / "cam1_local.jpg"
    snap_path.parent.mkdir(parents=True, exist_ok=True)
    Image.new("RGB", (320, 180), color=(20, 40, 60)).save(snap_path, format="JPEG")
    clip_path = tmp_path / "spool" / "cam1_local.mp4"
    clip_path.write_bytes(b"0" * 4096)

    async def ready_clip() -> Path:
        return clip_path

    event = MotionAlertEvent(
        cam_id="cam1",
        cam_name="Wintergarten",
        short_id="wg",
        timestamp=datetime.datetime(2026, 12, 1, 16, 0, 0),
        changed_percent=9.0,
        snapshot_path=snap_path,
        clip_task=asyncio.create_task(ready_clip()),
    )
    await tg_bot.send_motion_alert(event)
    await asyncio.gather(*list(tg_bot._bg_tasks), return_exceptions=True)

    # Snapshot + clip process via NullStorageBackend (web_link=None)
    assert await queue.process_one_now() is True
    assert await queue.process_one_now() is True
    assert "Saved locally" in fake_api.edited_captions[-1]["caption"]
    assert "Uploading to Drive" not in fake_api.edited_captions[-1]["caption"]

    # Manual clip with web_link=None
    edited_texts: list[dict[str, Any]] = []

    async def edit_message_text(**kwargs: Any) -> Any:
        edited_texts.append(kwargs)
        return SimpleNamespace(message_id=kwargs["message_id"])

    fake_api.edit_message_text = edit_message_text  # type: ignore[attr-defined]
    await tg_bot.on_upload_complete(
        UploadJob(
            id=99,
            local_path=clip_path,
            cam_id="cam1",
            cam_name="Wintergarten",
            date_folder="2026-12-01",
            kind="manual_clip_text",
            status="uploaded",
            attempts=1,
            web_link=None,
            notify_chat_id=777,
            notify_message_id=555,
        )
    )
    assert len(edited_texts) == 1
    assert "Saved locally" in edited_texts[0]["text"]
    assert edited_texts[0]["reply_markup"] is None
    assert fake_api.sent_messages == []


@pytest.mark.asyncio
async def test_commands_and_fallback_upload_track_messages(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    tg_bot, _cams, _queue, fake_api = _build_env(tmp_path)
    monkeypatch.setattr(tg_bot, "_record_and_send_manual_clip", AsyncMock())

    cmds = [
        (tg_bot._cmd_whoami, []),
        (tg_bot._cmd_arm, ["wg"]),
        (tg_bot._cmd_disarm, ["wg"]),
        (tg_bot._cmd_mute, ["wg", "15"]),
        (tg_bot._cmd_unmute, ["wg"]),
        (tg_bot._cmd_camid, ["wg", "win"]),
        (tg_bot._cmd_clip, ["win"]),
    ]
    for idx, (handler, args) in enumerate(cmds, start=1):
        upd, _replies = _make_update()
        await handler(upd, SimpleNamespace(args=args))
        assert tg_bot.retention_store.count() == idx
    await asyncio.gather(*list(tg_bot._bg_tasks), return_exceptions=True)

    # Fallback send_message in on_upload_complete also tracks message
    async def fail_edit(**_kwargs: Any) -> Any:
        raise RuntimeError("message deleted")

    fake_api.edit_message_caption = fail_edit  # type: ignore[assignment]
    before = tg_bot.retention_store.count()
    await tg_bot.on_upload_complete(
        UploadJob(
            id=100,
            local_path=tmp_path / "clip.mp4",
            cam_id="cam1",
            cam_name="Wintergarten",
            date_folder="2026-12-01",
            kind="manual_clip_media",
            status="uploaded",
            attempts=1,
            web_link="https://drive.google.com/file/d/abc/view",
            notify_chat_id=777,
            notify_message_id=999,
        )
    )
    assert len(fake_api.sent_messages) == 1
    assert tg_bot.retention_store.count() == before + 1


@pytest.mark.asyncio
async def test_callback_data_guards_for_logs_filters_and_presets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    tg_bot, cams, _queue, _api = _build_env(tmp_path)
    cam = cams["cam1"]
    log_dir = tmp_path / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    tg_bot.config.app.log_dir = log_dir
    long_filter = "err:colon:" + ("z" * 80)
    (log_dir / "stasi.log").write_text(
        f"2026-12-01 12:00:00 [INFO] {long_filter} matched\n", encoding="utf-8"
    )

    upd, replies = _make_update()
    await tg_bot._cmd_logs(upd, SimpleNamespace(args=[long_filter]))
    markup = replies[0]["reply_markup"]
    all_cbs = [btn.callback_data for row in markup.inline_keyboard for btn in row if btn.callback_data]
    assert all(len(cb.encode("utf-8")) <= 64 for cb in all_cbs)
    refresh_cb = next(cb for cb in all_cbs if cb.startswith("logs:view:~"))

    cb_upd, _ans, cb_edits, _cb_rep = _make_callback_update(refresh_cb)
    await tg_bot._on_callback(cb_upd, SimpleNamespace())
    assert "matched" in cb_edits[0]["text"]

    # ONVIF preset with colons and >64-byte token
    long_token = "ptz:token:with:colons:" + ("p" * 80)
    monkeypatch.setattr(type(cam.ptz), "supported", property(lambda _self: True))
    monkeypatch.setattr(
        cam, "list_presets", AsyncMock(return_value=[PTZPreset(token=long_token, name="Gate")])
    )
    goto_mock = AsyncMock()
    monkeypatch.setattr(cam, "goto_preset", goto_mock)
    monkeypatch.setattr(tg_bot, "_send_snapshot", AsyncMock())

    p_upd, _p_ans, p_edits, _p_rep = _make_callback_update("presets:cam1")
    await tg_bot._on_callback(p_upd, SimpleNamespace())
    preset_cb = p_edits[0]["reply_markup"].inline_keyboard[0][0].callback_data
    assert len(preset_cb.encode("utf-8")) <= 64

    # Simulate restart by clearing in-memory _preset_tokens before clicking
    tg_bot._preset_tokens.clear()
    g_upd, _g_ans, _g_edits, _g_rep = _make_callback_update(preset_cb)
    await tg_bot._on_callback(g_upd, SimpleNamespace())
    goto_mock.assert_awaited_once_with(long_token)


def test_retention_closes_sqlite_connections_and_shares_allowed_hours(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert retention_mod.ALLOWED_AUTO_DELETE_HOURS is ALLOWED_AUTO_DELETE_HOURS

    closed_flags: list[bool] = []
    real_connect = sqlite3.connect

    class TrackedConn:
        def __init__(self, inner: sqlite3.Connection) -> None:
            self._inner = inner

        def __getattr__(self, name: str) -> Any:
            return getattr(self._inner, name)

        def __enter__(self) -> Any:
            return self._inner.__enter__()

        def __exit__(self, *args: object) -> Any:
            return self._inner.__exit__(*args)

        def close(self) -> None:
            closed_flags.append(True)
            self._inner.close()

    monkeypatch.setattr(
        retention_mod.sqlite3,
        "connect",
        lambda *args, **kwargs: TrackedConn(real_connect(*args, **kwargs)),
    )

    store = MessageRetentionStore(tmp_path / "ret.db")
    store.record(chat_id=1, message_id=10, sent_at=100.0)
    assert len(store.get_due_messages(24, now=100.0 + 30 * 3600)) == 1
    assert store.count() == 1
    store.remove(1, 10)
    assert store.prune_unremovable(now=200_000.0) == 0
    assert len(closed_flags) == 6
    assert all(closed_flags)
