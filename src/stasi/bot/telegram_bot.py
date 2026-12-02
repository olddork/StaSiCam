"""Interactive Telegram bot for camera control, PTZ steering, mode switching, and single-message alerts."""

from __future__ import annotations

import asyncio
import datetime
import hashlib
import html
import io
import logging
import os
import re
import shutil
import subprocess
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Awaitable, Callable, Coroutine, Optional, TypeVar

import psutil
from PIL import Image
from telegram import (
    BotCommand,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    InputMediaVideo,
    Update,
)
from telegram.constants import ParseMode
from telegram.error import BadRequest, NetworkError, TimedOut
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
)

from stasi.bot.retention import (
    MessageRetentionStore,
    format_auto_delete_label,
    normalize_auto_delete_hours,
)
from stasi.camera.health import CameraHealthEvent
from stasi.camera.worker import CameraWorker, MotionAlertEvent
from stasi.config import (
    ALLOWED_AUTO_DELETE_HOURS,
    VALID_RTSP_TRANSPORTS,
    RecordingMode,
    RuntimeStateStore,
    Sensitivity,
    StaSiConfig,
    normalize_short_id,
)
from stasi.ptz import PTZDirection
from stasi.storage.queue import UploadJob, UploadQueueManager

logger = logging.getLogger(__name__)
_T = TypeVar("_T")

STEP_PRESETS = [
    ("short", "Short", 0.5),
    ("med", "Med", 1.0),
    ("long", "Long", 2.0),
]

DEFAULT_MUTE_MINUTES = 15
MAX_MUTE_MINUTES = 7 * 24 * 60
MAX_TRACKED_ALERTS = 200

DURATION_RE = re.compile(r"^(\d+(?:\.\d+)?)\s*(m|min|mins|minute|minutes|h|hr|hrs|hour|hours)?$", re.IGNORECASE)


def parse_duration_minutes(raw: str) -> Optional[int]:
    """
    Parses a duration token into minutes.
    Examples: '30' -> 30, '45m' -> 45, '1.5h' -> 90, '0'/'off'/'unmute' -> 0.
    Returns None if the token is not a duration.
    """
    s = raw.strip().lower()
    if s in {"0", "0m", "0h", "off", "unmute"}:
        return 0
    m = DURATION_RE.match(s)
    if not m:
        return None
    val = float(m.group(1))
    unit = (m.group(2) or "m").lower()
    mins = int(round(val * 60.0)) if unit.startswith("h") else int(round(val))
    return max(0, min(MAX_MUTE_MINUTES, mins))


def format_minutes(mins: int) -> str:
    if mins <= 0:
        return "0m"
    hours, rem = divmod(mins, 60)
    if hours and rem:
        return f"{hours}h {rem}m"
    if hours:
        return f"{hours}h"
    return f"{mins}m"


def _format_duration_seconds(seconds: float) -> str:
    total = max(0, int(round(seconds)))
    if total < 60:
        return f"{total}s"
    days, rem = divmod(total, 86400)
    hours, rem = divmod(rem, 3600)
    mins, secs = divmod(rem, 60)
    if days:
        return f"{days}d {hours}h"
    if hours:
        return f"{hours}h {mins}m" if mins else f"{hours}h"
    return f"{mins}m {secs}s" if secs and mins < 5 else f"{mins}m"


def _format_uptime(boot_ts: float) -> str:
    delta = int(max(0, time.time() - boot_ts))
    days, rem = divmod(delta, 86400)
    hours, rem = divmod(rem, 3600)
    mins, _ = divmod(rem, 60)
    if days:
        return f"{days}d {hours}h {mins}m"
    return f"{hours}h {mins}m"


def _build_jpeg_thumbnail(snapshot_path: Path) -> Optional[bytes]:
    """Creates a <=320px JPEG thumbnail (<40 KB) so Telegram video previews show the trigger still."""
    try:
        with Image.open(snapshot_path) as img:
            rgb = img.convert("RGB")
            rgb.thumbnail((320, 320))
            buf = io.BytesIO()
            rgb.save(buf, format="JPEG", quality=78, optimize=True)
            data = buf.getvalue()
            return data if len(data) < 200_000 else None
    except Exception:
        return None


def _read_tail_lines(path: Path, max_lines: int, chunk_size: int = 65536) -> list[str]:
    """Reads up to the last `max_lines` lines from `path` without loading multi-MB files."""
    if max_lines <= 0 or not path.exists():
        return []
    max_bytes = max(262_144, max_lines * 512)
    try:
        with path.open("rb") as fh:
            fh.seek(0, os.SEEK_END)
            file_size = fh.tell()
            if file_size <= 0:
                return []
            offset = file_size
            chunks: list[bytes] = []
            bytes_read = 0
            newline_count = 0
            while offset > 0 and bytes_read < max_bytes and newline_count <= max_lines:
                step = min(chunk_size, offset, max_bytes - bytes_read)
                offset -= step
                fh.seek(offset, os.SEEK_SET)
                data = fh.read(step)
                chunks.append(data)
                bytes_read += len(data)
                newline_count += data.count(b"\n")
        raw = b"".join(reversed(chunks))
        lines = raw.decode("utf-8", errors="replace").splitlines()
        if offset > 0 and len(lines) > 1:
            lines = lines[1:]
        return lines[-max_lines:]
    except OSError:
        return []


@dataclass
class MergedAlertState:
    """Tracks a single per-event Telegram notification across photo -> video -> Drive links."""

    event_key: str
    cam_id: str
    cam_name: str
    short_id: str
    time_str: str
    changed_percent: float
    chat_messages: dict[int, int] = field(default_factory=dict)  # chat_id -> message_id
    status_note: str = "⏳ <i>Recording clip...</i>"
    snap_drive_url: Optional[str] = None
    clip_drive_url: Optional[str] = None
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)


BOT_COMMANDS: list[BotCommand] = [
    BotCommand("menu", "Open interactive camera control panel"),
    BotCommand("help", "Show all commands, examples & camera IDs"),
    BotCommand("mute", "Mute camera(s): /mute <cam|all> [minutes]"),
    BotCommand("unmute", "Unmute camera(s): /unmute [cam|all]"),
    BotCommand("snap", "HD snapshot: /snap [cam|all]"),
    BotCommand("clip", "Record clip: /clip <cam> [seconds]"),
    BotCommand("status", "System health, modes & upload queue"),
    BotCommand("logs", "View or live-tail logs: /logs [N|cam|err|live|file]"),
    BotCommand("arm", "Arm camera(s): /arm [cam|all]"),
    BotCommand("disarm", "Disarm camera(s): /disarm [cam|all]"),
    BotCommand("camid", "View or rename a camera's short ID"),
    BotCommand("autodelete", "Auto-delete bot messages: /autodelete [off|24h|48h]"),
    BotCommand("whoami", "Show your Telegram Chat ID"),
]


class StaSiTelegramBot:
    """Async Telegram interface for StaSi."""

    def __init__(
        self,
        config: StaSiConfig,
        cameras: dict[str, CameraWorker],
        upload_queue: UploadQueueManager,
        state_store: Optional[RuntimeStateStore] = None,
        retention_store: Optional[MessageRetentionStore] = None,
    ) -> None:
        self.config = config
        self.cameras = cameras
        self.upload_queue = upload_queue
        self.state_store = state_store
        data_dir = config.resolve_path(config.app.data_dir)
        self.retention_store = retention_store or MessageRetentionStore(
            data_dir / "telegram_messages.db"
        )
        saved_autodel = (
            state_store.get_app_setting("auto_delete_hours", None)
            if state_store is not None
            else None
        )
        initial_autodel = (
            saved_autodel
            if saved_autodel in ALLOWED_AUTO_DELETE_HOURS
            else config.telegram.auto_delete_hours
        )
        self.auto_delete_hours: int = (
            initial_autodel if initial_autodel in ALLOWED_AUTO_DELETE_HOURS else 0
        )
        self.allowed_ids: set[int] = set(config.telegram.allowed_chat_ids)
        self._step_index_by_chat: dict[int, int] = {}
        self._alerts: OrderedDict[str, MergedAlertState] = OrderedDict()
        self._app: Optional[Application] = None
        self._started_at = time.time()
        self._retention_stop = asyncio.Event()
        self._retention_task: Optional[asyncio.Task[None]] = None
        self._startup_task: Optional[asyncio.Task[None]] = None
        self._live_log_tasks: dict[int, asyncio.Task[None]] = {}
        self._bg_tasks: set[asyncio.Task[Any]] = set()
        self._log_filter_tokens: OrderedDict[str, str] = OrderedDict()
        self._preset_tokens: OrderedDict[str, str] = OrderedDict()
        self._answered_queries: OrderedDict[int | str, None] = OrderedDict()

    def _spawn_bg_task(
        self, coro: Coroutine[Any, Any, Any], *, name: Optional[str] = None
    ) -> asyncio.Task[Any]:
        task = asyncio.create_task(coro, name=name)
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)
        return task

    def _encode_log_cb(self, sub: str, filter_key: str) -> str:
        fk = filter_key or "all"
        raw = f"logs:{sub}:{fk}"
        if ":" not in fk and not fk.startswith("~") and len(raw.encode("utf-8")) <= 64:
            return raw
        digest = "~" + hashlib.sha1(fk.encode("utf-8")).hexdigest()[:10]
        self._log_filter_tokens[digest] = fk
        self._log_filter_tokens.move_to_end(digest)
        while len(self._log_filter_tokens) > 64:
            self._log_filter_tokens.popitem(last=False)
        return f"logs:{sub}:{digest}"

    def _decode_log_filter(self, token: str) -> str:
        if token.startswith("~"):
            return self._log_filter_tokens.get(token, "all")
        return token or "all"

    def _encode_preset_cb(self, cam_id: str, preset_token: str) -> str:
        raw = f"preset:{cam_id}:{preset_token}"
        if ":" not in preset_token and not preset_token.startswith("~") and len(raw.encode("utf-8")) <= 64:
            return raw
        digest = "~" + hashlib.sha1(preset_token.encode("utf-8")).hexdigest()[:10]
        cache_key = f"{cam_id}:{digest}"
        self._preset_tokens[cache_key] = preset_token
        self._preset_tokens.move_to_end(cache_key)
        while len(self._preset_tokens) > 128:
            self._preset_tokens.popitem(last=False)
        return f"preset:{cam_id}:{digest}"

    async def _resolve_preset_token(self, cam: CameraWorker, token_arg: str) -> Optional[str]:
        if not token_arg.startswith("~"):
            return token_arg
        cache_key = f"{cam.id}:{token_arg}"
        cached = self._preset_tokens.get(cache_key)
        if cached is not None:
            return cached
        for preset in await cam.list_presets():
            digest = "~" + hashlib.sha1(preset.token.encode("utf-8")).hexdigest()[:10]
            if digest == token_arg:
                self._preset_tokens[cache_key] = preset.token
                return preset.token
        return None

    def set_auto_delete_hours(self, hours: int) -> int:
        if hours not in ALLOWED_AUTO_DELETE_HOURS:
            raise ValueError(f"Unsupported auto_delete_hours: {hours!r} (use 0, 24, or 48)")
        self.auto_delete_hours = hours
        if self.state_store is not None:
            self.state_store.set_app_setting("auto_delete_hours", hours)
        logger.info("Telegram auto-delete set to %s", format_auto_delete_label(hours))
        return hours

    def _track_message(self, chat_id: int, message_id: Optional[int], kind: str = "bot") -> None:
        if not message_id:
            return
        try:
            self.retention_store.record(chat_id=chat_id, message_id=message_id, kind=kind)
        except Exception:
            logger.debug("Failed recording Telegram message %s/%s for retention", chat_id, message_id)

    async def _reply_tracked(self, update: Update, text: str, kind: str = "reply", **kwargs) -> None:
        if not update.effective_message:
            return
        msg = await update.effective_message.reply_text(text, **kwargs)
        chat = update.effective_chat
        if chat and msg:
            self._track_message(chat.id, msg.message_id, kind=kind)

    async def sweep_expired_messages(self, now: Optional[float] = None) -> int:
        """
        Deletes bot messages in Telegram that have aged past auto_delete_hours.
        Only deletes Telegram chat messages — never touches Google Drive or local files.
        """
        deleted = 0
        try:
            self.retention_store.prune_unremovable(now=now)
        except Exception:
            logger.debug("Error pruning old message retention rows", exc_info=True)

        if not self._app or self.auto_delete_hours <= 0:
            return 0

        due = self.retention_store.get_due_messages(self.auto_delete_hours, now=now, limit=50)
        for item in due:
            try:
                await self._app.bot.delete_message(
                    chat_id=item.chat_id,
                    message_id=item.message_id,
                )
                self.retention_store.remove(item.chat_id, item.message_id)
                deleted += 1
            except BadRequest as exc:
                # Already deleted manually or past Telegram's 48h window -> stop retrying
                logger.debug(
                    "Dropping un-deletable message %s/%s from retention DB: %s",
                    item.chat_id,
                    item.message_id,
                    exc,
                )
                self.retention_store.remove(item.chat_id, item.message_id)
            except (NetworkError, TimedOut):
                # Transient network blip -> keep in DB and retry next sweep
                logger.debug(
                    "Transient network error deleting message %s/%s; will retry",
                    item.chat_id,
                    item.message_id,
                )
                break
            except Exception:
                logger.exception(
                    "Unexpected error deleting Telegram message %s/%s",
                    item.chat_id,
                    item.message_id,
                )
                self.retention_store.remove(item.chat_id, item.message_id)

        if deleted:
            logger.info(
                "Auto-deleted %d expired Telegram message(s) (policy=%s)",
                deleted,
                format_auto_delete_label(self.auto_delete_hours),
            )
        return deleted

    async def _retention_loop(self) -> None:
        while not self._retention_stop.is_set():
            try:
                await asyncio.wait_for(self._retention_stop.wait(), timeout=60.0)
                break
            except asyncio.TimeoutError:
                pass
            try:
                await self.sweep_expired_messages()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Unhandled error in Telegram auto-delete sweep")

    def _is_authorized(self, update: Update) -> bool:
        chat = update.effective_chat
        user = update.effective_user
        chat_id = chat.id if chat else None
        user_id = user.id if user else None
        if chat_id in self.allowed_ids or user_id in self.allowed_ids:
            return True
        logger.warning("Unauthorized Telegram access attempt from chat_id=%s user_id=%s", chat_id, user_id)
        return False

    def resolve_camera(self, token: str) -> Optional[CameraWorker]:
        """Resolves a camera by short_id ('wg'), internal id ('cam1'), or unambiguous name prefix."""
        q = token.strip().lower()
        if not q:
            return None

        for cam in self.cameras.values():
            if cam.short_id.lower() == q:
                return cam
        for cam in self.cameras.values():
            if cam.id.lower() == q:
                return cam
        for cam in self.cameras.values():
            if cam.name.lower() == q:
                return cam

        if len(q) >= 2:
            prefix_matches = [
                cam
                for cam in self.cameras.values()
                if cam.name.lower().startswith(q) or cam.short_id.lower().startswith(q)
            ]
            if len(prefix_matches) == 1:
                return prefix_matches[0]
        return None

    def _camera_list_hint(self) -> str:
        parts = [
            f"<code>{html.escape(cam.short_id)}</code> ({html.escape(cam.name)})"
            for cam in self.cameras.values()
        ]
        return ", ".join(parts) if parts else "none"

    def _get_step(self, chat_id: int) -> tuple[str, str, float]:
        idx = self._step_index_by_chat.get(chat_id, 1) % len(STEP_PRESETS)
        return STEP_PRESETS[idx]

    def _cycle_step(self, chat_id: int) -> tuple[str, str, float]:
        idx = (self._step_index_by_chat.get(chat_id, 1) + 1) % len(STEP_PRESETS)
        self._step_index_by_chat[chat_id] = idx
        return STEP_PRESETS[idx]

    def _cam_badge(self, cam: CameraWorker) -> str:
        dot = "🟢" if cam.online else "🔴"
        if not cam.armed:
            arm = "💤"
        elif cam.is_muted:
            arm = "🔇"
        else:
            arm = "🛡️"
        return f"{dot}{arm}"

    def _main_menu_markup(self) -> InlineKeyboardMarkup:
        rows: list[list[InlineKeyboardButton]] = []
        cam_list = list(self.cameras.values())
        for i in range(0, len(cam_list), 2):
            row: list[InlineKeyboardButton] = []
            for cam in cam_list[i : i + 2]:
                row.append(
                    InlineKeyboardButton(
                        f"{self._cam_badge(cam)} {cam.name} ({cam.short_id})",
                        callback_data=f"cam:{cam.id}",
                    )
                )
            rows.append(row)

        rows.append(
            [
                InlineKeyboardButton("📸 All Snapshots", callback_data="all:snap"),
                InlineKeyboardButton("📊 Status", callback_data="sys:status"),
                InlineKeyboardButton("📜 Logs", callback_data="logs:view:all"),
            ]
        )
        rows.append(
            [
                InlineKeyboardButton("🛡️ Arm All", callback_data="all:arm"),
                InlineKeyboardButton("💤 Disarm All", callback_data="all:disarm"),
            ]
        )
        rows.append(
            [
                InlineKeyboardButton(
                    f"🧹 Auto-Del: {format_auto_delete_label(self.auto_delete_hours)}",
                    callback_data="autodel:menu",
                ),
                InlineKeyboardButton("❓ Help", callback_data="sys:help"),
            ]
        )
        return InlineKeyboardMarkup(rows)

    def _build_autodelete_text(self) -> str:
        lbl = format_auto_delete_label(self.auto_delete_hours)
        return (
            "<b>🧹 Telegram Message Auto-Delete</b>\n\n"
            f"Current setting: <b>{lbl}</b>\n\n"
            "• Deletes <b>only bot messages in this Telegram chat</b> once they reach the selected age.\n"
            "• <b>Google Drive uploads &amp; local recordings are never deleted.</b>\n"
            "• <i>Note:</i> Telegram limits bot deletion to 48h, so <code>48h</code> cleans up at ~47h 45m."
        )

    def _autodelete_markup(self) -> InlineKeyboardMarkup:
        btns: list[InlineKeyboardButton] = []
        for hrs in ALLOWED_AUTO_DELETE_HOURS:
            lbl = format_auto_delete_label(hrs)
            prefix = "✅ " if self.auto_delete_hours == hrs else ""
            btns.append(InlineKeyboardButton(f"{prefix}{lbl}", callback_data=f"autodel:set:{hrs}"))
        return InlineKeyboardMarkup(
            [
                btns,
                [InlineKeyboardButton("⬅️ All Cameras", callback_data="menu:main")],
            ]
        )

    def _camera_status_text(self, cam: CameraWorker) -> str:
        if cam.online:
            dot = "🟢 Online"
        else:
            off_sec = cam.offline_duration_seconds()
            dot = (
                f"🔴 Offline ({_format_duration_seconds(off_sec)})"
                if off_sec is not None and off_sec >= 60
                else "🔴 Offline"
            )
        if not cam.armed:
            arm_str = "💤 Disarmed"
        elif cam.is_muted:
            rem_mins = max(1, (cam.mute_remaining_seconds() + 59) // 60)
            arm_str = f"🔇 Muted ({format_minutes(rem_mins)} left)"
        else:
            arm_str = "🛡️ Armed"

        last_mot = (
            cam.last_motion_dt.strftime("%Y-%m-%d %H:%M:%S")
            if cam.last_motion_dt
            else "None yet"
        )
        return (
            f"<b>📹 {html.escape(cam.name)}</b> — ID: <code>{html.escape(cam.short_id)}</code>\n"
            f"Status: {dot} | {arm_str}\n"
            f"Mode: <b>{html.escape(cam.recording_mode.label)}</b> | RTSP: <b>{cam.rtsp_transport.upper()}</b>\n"
            f"Sensitivity: <b>{cam.sensitivity.value.capitalize()}</b>\n"
            f"Last Motion: {last_mot}"
        )

    def _camera_panel_markup(self, cam: CameraWorker, chat_id: int) -> InlineKeyboardMarkup:
        rows: list[list[InlineKeyboardButton]] = [
            [
                InlineKeyboardButton("📸 Snapshot", callback_data=f"snap:{cam.id}"),
                InlineKeyboardButton(
                    f"🎥 Clip ({self.config.recording.manual_clip_seconds}s)",
                    callback_data=f"clip:{cam.id}",
                ),
            ]
        ]

        if cam.ptz.supported:
            _, step_label, _ = self._get_step(chat_id)
            rows.append([InlineKeyboardButton("⬆️", callback_data=f"ptz:{cam.id}:up")])
            rows.append(
                [
                    InlineKeyboardButton("⬅️", callback_data=f"ptz:{cam.id}:left"),
                    InlineKeyboardButton(f"Step: {step_label}", callback_data=f"step:{cam.id}"),
                    InlineKeyboardButton("➡️", callback_data=f"ptz:{cam.id}:right"),
                ]
            )
            rows.append(
                [
                    InlineKeyboardButton("⬇️", callback_data=f"ptz:{cam.id}:down"),
                    InlineKeyboardButton("📍 Presets", callback_data=f"presets:{cam.id}"),
                ]
            )

        arm_btn = (
            InlineKeyboardButton("💤 Disarm", callback_data=f"arm:{cam.id}:0")
            if cam.armed
            else InlineKeyboardButton("🛡️ Arm", callback_data=f"arm:{cam.id}:1")
        )
        if cam.is_muted:
            rows.append(
                [
                    arm_btn,
                    InlineKeyboardButton("🔊 Unmute", callback_data=f"mute:{cam.id}:0"),
                    InlineKeyboardButton("🔇 +1h", callback_data=f"mute:{cam.id}:60"),
                ]
            )
        else:
            rows.append(
                [
                    arm_btn,
                    InlineKeyboardButton("🔇 15m", callback_data=f"mute:{cam.id}:15"),
                    InlineKeyboardButton("🔇 1h", callback_data=f"mute:{cam.id}:60"),
                ]
            )

        # Recording mode selector (live switchable!)
        mode_buttons: list[InlineKeyboardButton] = []
        for mode, short_lbl in (
            (RecordingMode.PRE_POST, "Pre+Post"),
            (RecordingMode.POST_ONLY, "Post-Only"),
            (RecordingMode.CONTINUOUS, "24/7 Loop"),
        ):
            prefix = "✅ " if cam.recording_mode == mode else ""
            mode_buttons.append(
                InlineKeyboardButton(
                    f"{prefix}{short_lbl}",
                    callback_data=f"mode:{cam.id}:{mode.value}",
                )
            )
        rows.append(mode_buttons)

        # Sensitivity selector
        sens_buttons: list[InlineKeyboardButton] = []
        for sens in (Sensitivity.LOW, Sensitivity.MEDIUM, Sensitivity.HIGH):
            prefix = "✅ " if cam.sensitivity == sens else ""
            sens_buttons.append(
                InlineKeyboardButton(
                    f"{prefix}{sens.value.capitalize()}",
                    callback_data=f"sens:{cam.id}:{sens.value}",
                )
            )
        rows.append(sens_buttons)

        # RTSP transport selector (live switchable per camera: Proxy vs Direct UDP/TCP!)
        rtsp_buttons: list[InlineKeyboardButton] = []
        transport_choices: list[tuple[str, str]] = (
            [("proxy", "🛡️ Proxy"), ("udp", "📡 UDP"), ("tcp", "📡 TCP")]
            if self.config.app.mediamtx_rtsp_base
            else [("tcp", "📡 RTSP: TCP"), ("udp", "📡 RTSP: UDP")]
        )
        for tr, lbl in transport_choices:
            prefix = "✅ " if cam.rtsp_transport == tr else ""
            rtsp_buttons.append(
                InlineKeyboardButton(
                    f"{prefix}{lbl}",
                    callback_data=f"rtsp:{cam.id}:{tr}",
                )
            )
        rows.append(rtsp_buttons)

        rows.append(
            [
                InlineKeyboardButton("🔄 Refresh", callback_data=f"cam:{cam.id}"),
                InlineKeyboardButton("⬅️ All Cameras", callback_data="menu:main"),
            ]
        )
        return InlineKeyboardMarkup(rows)

    async def _build_status_text(self) -> str:
        lines = ["<b>📊 StaSi System Status</b>\n"]
        for cam in self.cameras.values():
            rem_mins = max(1, (cam.mute_remaining_seconds() + 59) // 60) if cam.is_muted else 0
            mute = f" (muted {format_minutes(rem_mins)})" if cam.is_muted else ""
            off_sec = cam.offline_duration_seconds()
            offline_note = (
                f" — <i>offline {_format_duration_seconds(off_sec)}</i>"
                if not cam.online and off_sec is not None and off_sec >= 60
                else ""
            )
            lines.append(
                f"{self._cam_badge(cam)} <b>{html.escape(cam.name)}</b> (<code>{html.escape(cam.short_id)}</code>) — "
                f"<code>{cam.recording_mode.value}</code> / <code>{cam.rtsp_transport}</code> / {cam.sensitivity.value}{mute}{offline_note}"
            )

        data_dir = self.config.resolve_path(self.config.app.data_dir)

        def _collect_stats() -> tuple[Any, Any, float, Any]:
            q_stats = self.upload_queue.get_stats()
            vm_info = psutil.virtual_memory()
            cpu_pct = psutil.cpu_percent(interval=0.1)
            disk_info = shutil.disk_usage(data_dir if data_dir.exists() else Path("."))
            return q_stats, vm_info, cpu_pct, disk_info

        q, vm, cpu, disk = await asyncio.to_thread(_collect_stats)
        lines.append("")
        lines.append(f"<b>☁️ Upload Queue ({html.escape(self.upload_queue.backend.name)})</b>")
        lines.append(
            f"Pending: <b>{q.pending}</b> | Retrying: <b>{q.retrying}</b> | "
            f"Uploaded (24h): <b>{q.uploaded_24h}</b> (total {q.uploaded_total})"
        )
        lines.append(f"Local Spool: <b>{q.spool_size_mb:.1f} MB</b>")
        if q.last_error:
            lines.append(f"Last Error: <code>{html.escape(q.last_error[:140])}</code>")

        lines.append("")
        lines.append("<b>💻 Host Health</b>")
        lines.append(
            f"CPU: <b>{cpu:.0f}%</b> | RAM: <b>{vm.used / (1024**3):.1f}/{vm.total / (1024**3):.1f} GB</b> ({vm.percent:.0f}%)"
        )
        lines.append(
            f"SSD Free: <b>{disk.free / (1024**3):.1f} GB</b> / {disk.total / (1024**3):.0f} GB"
        )
        lines.append(f"Service Uptime: <b>{_format_uptime(self._started_at)}</b>")
        lines.append(
            f"Telegram Auto-Delete: <b>{format_auto_delete_label(self.auto_delete_hours)}</b> (chat only)"
        )
        return "\n".join(lines)

    def _build_help_text(self) -> str:
        cam_list = list(self.cameras.values())
        ex_id = html.escape(cam_list[0].short_id) if cam_list else "wg"
        cam_lines = [
            f"• <code>{html.escape(c.short_id)}</code> — <b>{html.escape(c.name)}</b>"
            for c in cam_list
        ]
        cams_block = "\n".join(cam_lines) if cam_lines else "• None configured"

        return (
            "<b>📖 StaSi Command Guide</b>\n\n"
            "<b>🎥 Cameras (Short IDs):</b>\n"
            f"{cams_block}\n\n"
            "<b>⚡ Slash Commands:</b>\n"
            "• <code>/menu</code> — Interactive camera &amp; PTZ control panel\n"
            "• <code>/status</code> — System health, camera states &amp; Drive queue\n"
            f"• <code>/logs</code> — Recent logs (<code>/logs err</code>, <code>/logs {ex_id}</code>, <code>/logs live</code>, <code>/logs file</code>)\n"
            f"• <code>/mute {ex_id} 30</code> — Mute one camera for 30 min (supports <code>45m</code>, <code>2h</code>)\n"
            "• <code>/mute 30</code> or <code>/mute all 1h</code> — Mute all cameras\n"
            f"• <code>/unmute {ex_id}</code> or <code>/unmute</code> — Resume motion alerts\n"
            f"• <code>/snap</code> or <code>/snap {ex_id}</code> — Grab HD snapshot(s)\n"
            f"• <code>/clip {ex_id} [sec]</code> — Record an on-demand HD video clip\n"
            f"• <code>/arm [all|{ex_id}]</code> / <code>/disarm [all|{ex_id}]</code> — Arm or disarm\n"
            f"• <code>/camid {ex_id} newid</code> — Rename a camera's short ID live\n"
            "• <code>/autodelete [off|24h|48h]</code> — Auto-delete bot messages in chat (Drive untouched)\n"
            "• <code>/help</code> — Show this help overview\n\n"
            "<b>🎞️ Recording Modes (switchable in /menu):</b>\n"
            "• <b>Pre+Post</b> — RAM ring buffer in <code>/dev/shm</code>; captures before + after motion\n"
            "• <b>Post-Only</b> — Zero idle HD stream; records right after motion trigger\n"
            "• <b>24/7 Loop</b> — Continuous SSD loop + Pre+Post motion clips to Drive"
        )

    def _mute_menu_markup(self) -> InlineKeyboardMarkup:
        rows: list[list[InlineKeyboardButton]] = []
        for cam in self.cameras.values():
            btn_row = [
                InlineKeyboardButton(f"🔇 {cam.short_id} 15m", callback_data=f"mute:{cam.id}:15"),
                InlineKeyboardButton(f"🔇 {cam.short_id} 1h", callback_data=f"mute:{cam.id}:60"),
            ]
            if cam.is_muted:
                btn_row.append(
                    InlineKeyboardButton(f"🔊 {cam.short_id}", callback_data=f"mute:{cam.id}:0")
                )
            else:
                btn_row.append(
                    InlineKeyboardButton(f"🔇 {cam.short_id} 2h", callback_data=f"mute:{cam.id}:120")
                )
            rows.append(btn_row)
        rows.append(
            [
                InlineKeyboardButton("🔇 All 30m", callback_data="all:mute:30"),
                InlineKeyboardButton("🔇 All 2h", callback_data="all:mute:120"),
                InlineKeyboardButton("🔊 Unmute All", callback_data="all:mute:0"),
            ]
        )
        return InlineKeyboardMarkup(rows)

    def _build_mute_overview_text(self) -> str:
        cam_list = list(self.cameras.values())
        ex_id = html.escape(cam_list[0].short_id) if cam_list else "wg"
        lines = ["<b>🔇 Camera Mute Status</b>\n"]
        for cam in cam_list:
            if cam.is_muted:
                rem = max(1, (cam.mute_remaining_seconds() + 59) // 60)
                until_dt = datetime.datetime.now() + datetime.timedelta(seconds=cam.mute_remaining_seconds())
                lines.append(
                    f"• <b>{html.escape(cam.name)}</b> (<code>{html.escape(cam.short_id)}</code>): "
                    f"🔇 Muted for <b>{format_minutes(rem)}</b> (until {until_dt.strftime('%H:%M')})"
                )
            else:
                lines.append(
                    f"• <b>{html.escape(cam.name)}</b> (<code>{html.escape(cam.short_id)}</code>): 🛡️ Active"
                )
        lines.append("")
        lines.append(
            f"Usage: <code>/mute {ex_id} 30</code>, <code>/mute {ex_id} 2h</code>, "
            f"<code>/mute all 45</code>, or <code>/unmute {ex_id}</code>"
        )
        return "\n".join(lines)

    # ---- Command Handlers ----

    async def _cmd_whoami(self, update: Update, _context: ContextTypes.DEFAULT_TYPE) -> None:
        if not update.effective_message or not update.effective_chat:
            return
        chat_id = update.effective_chat.id
        if self.allowed_ids and not self._is_authorized(update):
            return
        await self._reply_tracked(
            update,
            f"Your Telegram Chat ID is: <code>{chat_id}</code>",
            kind="whoami",
            parse_mode=ParseMode.HTML,
        )

    async def _cmd_menu(self, update: Update, _context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self._is_authorized(update) or not update.effective_message:
            return
        await self._reply_tracked(
            update,
            "<b>📷 StaSi Camera Control</b>\nSelect a camera or action (or type /help):",
            kind="menu",
            reply_markup=self._main_menu_markup(),
            parse_mode=ParseMode.HTML,
        )

    async def _cmd_help(self, update: Update, _context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self._is_authorized(update) or not update.effective_message:
            return
        await self._reply_tracked(
            update,
            self._build_help_text(),
            kind="help",
            reply_markup=self._main_menu_markup(),
            parse_mode=ParseMode.HTML,
        )

    async def _cmd_status(self, update: Update, _context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self._is_authorized(update) or not update.effective_message:
            return
        status_text = await self._build_status_text()
        await self._reply_tracked(
            update,
            status_text,
            kind="status",
            reply_markup=self._main_menu_markup(),
            parse_mode=ParseMode.HTML,
        )

    async def _cmd_autodelete(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self._is_authorized(update) or not update.effective_message:
            return
        args = context.args or []
        if not args:
            await self._reply_tracked(
                update,
                self._build_autodelete_text(),
                kind="autodelete",
                reply_markup=self._autodelete_markup(),
                parse_mode=ParseMode.HTML,
            )
            return

        parsed = normalize_auto_delete_hours(args[0])
        if parsed is None:
            await self._reply_tracked(
                update,
                "⚠️ Usage: <code>/autodelete off</code>, <code>/autodelete 24h</code>, or <code>/autodelete 48h</code>",
                kind="autodelete",
                reply_markup=self._autodelete_markup(),
                parse_mode=ParseMode.HTML,
            )
            return

        self.set_auto_delete_hours(parsed)
        if parsed > 0:
            self._spawn_bg_task(self.sweep_expired_messages(), name="autodelete-sweep-now")
        await self._reply_tracked(
            update,
            self._build_autodelete_text(),
            kind="autodelete",
            reply_markup=self._autodelete_markup(),
            parse_mode=ParseMode.HTML,
        )

    def _resolve_target_list(self, arg: Optional[str]) -> Optional[list[CameraWorker]]:
        if not arg or arg.strip().lower() in {"all", "*"}:
            return list(self.cameras.values())
        cam = self.resolve_camera(arg)
        return [cam] if cam else None

    def _format_targets_label(
        self, targets: list[CameraWorker], *, all_label: str = "all cameras"
    ) -> str:
        if len(targets) == len(self.cameras):
            return all_label
        return f"<b>{html.escape(targets[0].name)}</b> (<code>{html.escape(targets[0].short_id)}</code>)"

    async def _reply_unknown_camera(self, update: Update, kind: str) -> None:
        await self._reply_tracked(
            update,
            f"⚠️ Unknown camera. Available IDs: {self._camera_list_hint()}",
            kind=kind,
            parse_mode=ParseMode.HTML,
        )

    async def _cmd_arm(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self._is_authorized(update) or not update.effective_message:
            return
        targets = self._resolve_target_list(context.args[0] if context.args else None)
        if not targets:
            await self._reply_unknown_camera(update, kind="arm")
            return
        for cam in targets:
            cam.set_armed(True)
        label = self._format_targets_label(targets, all_label="All cameras")
        await self._reply_tracked(
            update,
            f"🛡️ {label} <b>ARMED</b>.",
            kind="arm",
            reply_markup=self._main_menu_markup(),
            parse_mode=ParseMode.HTML,
        )

    async def _cmd_disarm(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self._is_authorized(update) or not update.effective_message:
            return
        targets = self._resolve_target_list(context.args[0] if context.args else None)
        if not targets:
            await self._reply_unknown_camera(update, kind="disarm")
            return
        for cam in targets:
            cam.set_armed(False)
        label = self._format_targets_label(targets, all_label="All cameras")
        await self._reply_tracked(
            update,
            f"💤 {label} <b>DISARMED</b>.",
            kind="disarm",
            reply_markup=self._main_menu_markup(),
            parse_mode=ParseMode.HTML,
        )

    async def _cmd_mute(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self._is_authorized(update) or not update.effective_message:
            return
        args = context.args or []
        if not args:
            await self._reply_tracked(
                update,
                self._build_mute_overview_text(),
                kind="mute",
                reply_markup=self._mute_menu_markup(),
                parse_mode=ParseMode.HTML,
            )
            return

        targets: Optional[list[CameraWorker]] = None
        minutes: Optional[int] = None

        if len(args) == 1:
            parsed_mins = parse_duration_minutes(args[0])
            if parsed_mins is not None:
                targets = list(self.cameras.values())
                minutes = parsed_mins
            else:
                targets = self._resolve_target_list(args[0])
                minutes = DEFAULT_MUTE_MINUTES
        else:
            # Support both `/mute wg 30` and `/mute 30 wg`
            m1 = parse_duration_minutes(args[1])
            m0 = parse_duration_minutes(args[0])
            if m1 is not None:
                targets = self._resolve_target_list(args[0])
                minutes = m1
            elif m0 is not None:
                targets = self._resolve_target_list(args[1])
                minutes = m0

        if not targets or minutes is None:
            ex_id = next(iter(self.cameras.values())).short_id if self.cameras else "wg"
            await self._reply_tracked(
                update,
                f"⚠️ Usage: <code>/mute &lt;camera|all&gt; &lt;minutes&gt;</code> (e.g. <code>/mute {html.escape(ex_id)} 30</code> or <code>/mute {html.escape(ex_id)} 2h</code>)\n"
                f"Cameras: {self._camera_list_hint()}",
                kind="mute",
                parse_mode=ParseMode.HTML,
            )
            return

        if minutes <= 0:
            for cam in targets:
                cam.unmute()
            label = self._format_targets_label(targets)
            await self._reply_tracked(
                update,
                f"🔊 Unmuted {label}.",
                kind="mute",
                parse_mode=ParseMode.HTML,
            )
            return

        for cam in targets:
            cam.mute_for(minutes)

        until_str = (datetime.datetime.now() + datetime.timedelta(minutes=minutes)).strftime("%H:%M")
        if len(targets) == len(self.cameras) and len(targets) > 1:
            unmute_cb = "all:mute:0"
            target_desc = "all cameras"
        else:
            unmute_cb = f"mute:{targets[0].id}:0"
            target_desc = self._format_targets_label([targets[0]])

        await self._reply_tracked(
            update,
            f"🔇 Muted {target_desc} for <b>{format_minutes(minutes)}</b> (until {until_str}).",
            kind="mute",
            reply_markup=InlineKeyboardMarkup(
                [[InlineKeyboardButton("🔊 Unmute Now", callback_data=unmute_cb)]]
            ),
            parse_mode=ParseMode.HTML,
        )

    async def _cmd_unmute(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self._is_authorized(update) or not update.effective_message:
            return
        targets = self._resolve_target_list(context.args[0] if context.args else None)
        if not targets:
            await self._reply_unknown_camera(update, kind="unmute")
            return
        for cam in targets:
            cam.unmute()
        label = self._format_targets_label(targets)
        await self._reply_tracked(
            update,
            f"🔊 Unmuted {label}.",
            kind="unmute",
            parse_mode=ParseMode.HTML,
        )

    async def _cmd_camid(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self._is_authorized(update) or not update.effective_message:
            return
        args = context.args or []
        if len(args) < 2:
            lines = ["<b>🏷️ Camera Short IDs</b>\n"]
            for cam in self.cameras.values():
                lines.append(
                    f"• <code>{html.escape(cam.short_id)}</code> → <b>{html.escape(cam.name)}</b> "
                    f"(internal: <code>{html.escape(cam.id)}</code>)"
                )
            ex = next(iter(self.cameras.values())).short_id if self.cameras else "wg"
            lines.append("")
            lines.append(
                f"To adjust live: <code>/camid {html.escape(ex)} newid</code>\n"
                "(Also configurable via <code>short_id:</code> in <code>config/cameras.yaml</code>.)"
            )
            await self._reply_tracked(
                update, "\n".join(lines), kind="camid", parse_mode=ParseMode.HTML
            )
            return

        cam = self.resolve_camera(args[0])
        if not cam:
            await self._reply_tracked(
                update,
                f"⚠️ Camera <code>{html.escape(args[0])}</code> not found. Current IDs: {self._camera_list_hint()}",
                kind="camid",
                parse_mode=ParseMode.HTML,
            )
            return

        candidate = normalize_short_id(args[1])
        for other in self.cameras.values():
            if other.id != cam.id and (other.short_id == candidate or other.id.lower() == candidate):
                await self._reply_tracked(
                    update,
                    f"⚠️ ID <code>{html.escape(candidate)}</code> is already used by <b>{html.escape(other.name)}</b>.",
                    kind="camid",
                    parse_mode=ParseMode.HTML,
                )
                return

        try:
            updated = cam.set_short_id(args[1])
        except ValueError as exc:
            await self._reply_tracked(
                update, f"⚠️ {html.escape(str(exc))}", kind="camid", parse_mode=ParseMode.HTML
            )
            return

        await self._reply_tracked(
            update,
            f"✅ Short ID for <b>{html.escape(cam.name)}</b> set to <code>{html.escape(updated)}</code> "
            f"(e.g. <code>/mute {html.escape(updated)} 30</code>).",
            kind="camid",
            parse_mode=ParseMode.HTML,
        )

    async def _cmd_snap(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self._is_authorized(update) or not update.effective_message or not update.effective_chat:
            return
        chat_id = update.effective_chat.id
        targets = self._resolve_target_list(context.args[0] if context.args else None)
        if not targets:
            await self._reply_unknown_camera(update, kind="snap")
            return
        for cam in targets:
            await self._send_snapshot(chat_id, cam)

    async def _cmd_clip(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self._is_authorized(update) or not update.effective_message or not update.effective_chat:
            return
        chat_id = update.effective_chat.id
        args = context.args or []
        if not args:
            if len(self.cameras) == 1:
                cam = next(iter(self.cameras.values()))
                dur = self.config.recording.manual_clip_seconds
            else:
                rows = [
                    [
                        InlineKeyboardButton(
                            f"🎥 {c.name} ({c.short_id}) — {self.config.recording.manual_clip_seconds}s",
                            callback_data=f"clip:{c.id}",
                        )
                    ]
                    for c in self.cameras.values()
                ]
                ex = next(iter(self.cameras.values())).short_id if self.cameras else "wg"
                await self._reply_tracked(
                    update,
                    f"Select a camera to record, or run <code>/clip {html.escape(ex)} 15</code>:",
                    kind="clip",
                    reply_markup=InlineKeyboardMarkup(rows),
                    parse_mode=ParseMode.HTML,
                )
                return
        else:
            cam = self.resolve_camera(args[0])
            if not cam:
                await self._reply_unknown_camera(update, kind="clip")
                return
            dur = self.config.recording.manual_clip_seconds
            if len(args) >= 2 and args[1].isdigit():
                dur = max(3, min(60, int(args[1])))

        await self._reply_tracked(
            update,
            f"🎥 Recording {dur}s HD clip from <b>{html.escape(cam.name)}</b>...",
            kind="clip",
            parse_mode=ParseMode.HTML,
        )
        self._spawn_bg_task(
            self._record_and_send_manual_clip(chat_id, cam, duration_seconds=dur),
            name=f"manual-clip-{cam.id}",
        )

    # ---- Log Viewer & Live Tail ----

    def _log_file_path(self) -> Path:
        return self.config.resolve_path(self.config.app.log_dir) / "stasi.log"

    def _read_raw_log_lines(self, max_scan_lines: int = 800) -> list[str]:
        log_path = self._log_file_path()
        prev_path = log_path.with_name(f"{log_path.name}.1")
        collected = _read_tail_lines(log_path, max_scan_lines)
        if len(collected) < max_scan_lines and prev_path.exists():
            older = _read_tail_lines(prev_path, max_scan_lines - len(collected))
            collected = older + collected
        if not collected and os.name == "posix":
            try:
                res = subprocess.run(
                    ["journalctl", "-u", "stasi.service", "-n", str(max_scan_lines), "--no-pager", "-o", "cat"],
                    capture_output=True,
                    text=True,
                    timeout=3.0,
                    check=False,
                )
                if res.stdout:
                    collected.extend(res.stdout.splitlines())
            except Exception:
                pass
        return collected[-max_scan_lines:]

    def _filter_log_lines(self, lines: list[str], filter_key: str, limit: int = 30) -> list[str]:
        fk = (filter_key or "all").strip().lower()
        if fk == "all":
            matched = lines
        elif fk in ("err", "warn", "error", "errors"):
            needles = ("[warning]", "[error]", "[critical]", "runtimeerror", "traceback", "failed")
            matched = [ln for ln in lines if any(n in ln.lower() for n in needles)]
        elif fk in self.cameras:
            cam = self.cameras[fk]
            tokens = (f"[{cam.id.lower()}", f"{cam.id.lower()}_", cam.name.lower())
            matched = [ln for ln in lines if any(t in ln.lower() for t in tokens)]
        else:
            matched = [ln for ln in lines if fk in ln.lower()]
        return matched[-max(1, min(120, limit)) :]

    def _format_logs_message(
        self,
        filter_key: str = "all",
        limit: int = 30,
        live_remaining_sec: Optional[int] = None,
        raw_lines: Optional[list[str]] = None,
    ) -> str:
        fk_low = (filter_key or "all").strip().lower()
        if fk_low in ("mtx", "mediamtx", "proxy"):
            mtx_path = self.config.resolve_path(self.config.app.log_dir) / "mediamtx.log"
            capped = max(1, min(120, limit))
            raw_mtx = raw_lines if raw_lines is not None else _read_tail_lines(mtx_path, capped)
            selected = raw_mtx[-capped:]
            scope_lbl = "MediaMTX Proxy"
        else:
            loaded_lines = raw_lines if raw_lines is not None else self._read_raw_log_lines()
            selected = self._filter_log_lines(loaded_lines, filter_key=filter_key, limit=limit)
            if filter_key == "all":
                scope_lbl = "All"
            elif filter_key in ("err", "warn", "error", "errors"):
                scope_lbl = "Warnings & Errors"
            elif filter_key in self.cameras:
                c = self.cameras[filter_key]
                scope_lbl = f"{c.name} ({c.short_id})"
            else:
                scope_lbl = filter_key

        now_str = datetime.datetime.now().strftime("%H:%M:%S")
        if live_remaining_sec is not None and live_remaining_sec > 0:
            header = (
                f"🟢 <b>Live Logs — {html.escape(scope_lbl)}</b> "
                f"(updating, {live_remaining_sec}s left | {now_str})"
            )
        elif live_remaining_sec == 0:
            header = f"⏹ <b>Live Logs Ended — {html.escape(scope_lbl)}</b> ({now_str})"
        else:
            header = f"📜 <b>StaSi Logs — {html.escape(scope_lbl)}</b> ({now_str})"

        if not selected:
            return f"{header}\n\n<i>No matching log entries found.</i>"

        compact: list[str] = []
        for ln in selected:
            # Strip leading YYYY-MM-DD for compact mobile width
            s = re.sub(r"^\d{4}-\d{2}-\d{2}\s+", "", ln.strip())
            compact.append(html.escape(s))

        # Trim oldest lines so total HTML stays safely within Telegram's 4096-char limit
        max_body_chars = 3550
        while len(compact) > 1 and sum(len(x) + 1 for x in compact) > max_body_chars:
            compact.pop(0)
        body = "\n".join(compact)
        if len(body) > max_body_chars:
            body = body[-max_body_chars:]
        return f"{header}\n<pre>{body}</pre>"

    async def _render_logs_message(
        self,
        filter_key: str = "all",
        limit: int = 30,
        live_remaining_sec: Optional[int] = None,
    ) -> str:
        fk_low = (filter_key or "all").strip().lower()
        if fk_low in ("mtx", "mediamtx", "proxy"):
            mtx_path = self.config.resolve_path(self.config.app.log_dir) / "mediamtx.log"
            raw_lines = await asyncio.to_thread(_read_tail_lines, mtx_path, max(1, min(120, limit)))
        else:
            raw_lines = await asyncio.to_thread(self._read_raw_log_lines)
        return self._format_logs_message(
            filter_key=filter_key,
            limit=limit,
            live_remaining_sec=live_remaining_sec,
            raw_lines=raw_lines,
        )

    def _logs_markup(self, filter_key: str = "all", is_live: bool = False) -> InlineKeyboardMarkup:
        fk = filter_key or "all"
        if is_live:
            return InlineKeyboardMarkup(
                [
                    [
                        InlineKeyboardButton("⏹ Stop Live", callback_data=self._encode_log_cb("stop", fk)),
                        InlineKeyboardButton("📎 Full .txt", callback_data="logs:file"),
                    ]
                ]
            )

        filter_row: list[InlineKeyboardButton] = [
            InlineKeyboardButton(
                f"{'✅ ' if fk == 'all' else ''}All", callback_data="logs:view:all"
            ),
            InlineKeyboardButton(
                f"{'✅ ' if fk == 'err' else ''}⚠️ Errors", callback_data="logs:view:err"
            ),
        ]
        if self.config.app.mediamtx_rtsp_base:
            filter_row.append(
                InlineKeyboardButton(
                    f"{'✅ ' if fk == 'mtx' else ''}🛡️ MTX", callback_data="logs:view:mtx"
                )
            )

        cam_rows: list[list[InlineKeyboardButton]] = []
        cam_btns = [
            InlineKeyboardButton(
                f"{'✅ ' if fk == cam.id else ''}📹 {cam.short_id}",
                callback_data=self._encode_log_cb("view", cam.id),
            )
            for cam in self.cameras.values()
        ]
        for idx in range(0, len(cam_btns), 4):
            cam_rows.append(cam_btns[idx : idx + 4])

        action_row = [
            InlineKeyboardButton("🔄 Refresh", callback_data=self._encode_log_cb("view", fk)),
            InlineKeyboardButton("🟢 Live 60s", callback_data=self._encode_log_cb("live", fk)),
            InlineKeyboardButton("📎 Full .txt", callback_data="logs:file"),
        ]
        return InlineKeyboardMarkup(
            [
                filter_row,
                *cam_rows,
                action_row,
                [InlineKeyboardButton("⬅️ Main Menu", callback_data="menu:main")],
            ]
        )

    def _cancel_live_log_task(self, chat_id: int) -> None:
        existing = self._live_log_tasks.pop(chat_id, None)
        if existing and not existing.done():
            existing.cancel()

    async def _send_log_file(self, chat_id: int) -> None:
        if not self._app:
            return
        lines = await asyncio.to_thread(self._read_raw_log_lines, 3000)
        content = ("\n".join(lines) + "\n").encode("utf-8") if lines else b"No log entries yet.\n"
        ts = datetime.datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
        buf = io.BytesIO(content)
        buf.name = f"stasi_logs_{ts}.txt"
        msg = await self._app.bot.send_document(
            chat_id=chat_id,
            document=buf,
            filename=buf.name,
            caption=f"📎 StaSi log dump ({len(lines)} lines)",
        )
        if msg:
            self._track_message(chat_id, msg.message_id, kind="logs")

    async def _run_live_log_tail(
        self,
        chat_id: int,
        message_id: int,
        filter_key: str = "all",
        limit: int = 25,
        duration_sec: int = 60,
        interval_sec: int = 5,
    ) -> None:
        if not self._app:
            return
        deadline = time.monotonic() + duration_sec
        last_rendered = ""
        try:
            while self._app:
                rem = max(0, int(round(deadline - time.monotonic())))
                if rem <= 0:
                    break
                await asyncio.sleep(min(interval_sec, rem))
                rem = max(0, int(round(deadline - time.monotonic())))
                if rem <= 0:
                    break
                text = await self._render_logs_message(
                    filter_key=filter_key, limit=limit, live_remaining_sec=rem
                )
                if text != last_rendered:
                    last_rendered = text
                    try:
                        await self._app.bot.edit_message_text(
                            chat_id=chat_id,
                            message_id=message_id,
                            text=text,
                            reply_markup=self._logs_markup(filter_key, is_live=True),
                            parse_mode=ParseMode.HTML,
                        )
                    except BadRequest as exc:
                        if "not modified" not in str(exc).lower():
                            break
                    except (NetworkError, TimedOut):
                        pass

            final_text = await self._render_logs_message(
                filter_key=filter_key, limit=limit, live_remaining_sec=0
            )
            try:
                await self._app.bot.edit_message_text(
                    chat_id=chat_id,
                    message_id=message_id,
                    text=final_text,
                    reply_markup=self._logs_markup(filter_key, is_live=False),
                    parse_mode=ParseMode.HTML,
                )
            except Exception:
                pass
        except asyncio.CancelledError:
            raise
        finally:
            if self._live_log_tasks.get(chat_id) is asyncio.current_task():
                self._live_log_tasks.pop(chat_id, None)

    async def _cmd_logs(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self._is_authorized(update) or not update.effective_message or not update.effective_chat:
            return
        chat_id = update.effective_chat.id
        args = [a.strip() for a in (context.args or []) if a.strip()]

        limit = 30
        filter_key = "all"
        want_file = False
        want_live = False

        for tok in args:
            low = tok.lower()
            if low.isdigit():
                limit = max(5, min(100, int(low)))
            elif low in ("file", "full", "txt", "download"):
                want_file = True
            elif low in ("live", "tail", "follow"):
                want_live = True
            elif low in ("err", "warn", "error", "errors", "warnings"):
                filter_key = "err"
            elif low == "all":
                filter_key = "all"
            else:
                cam = self.resolve_camera(low)
                filter_key = cam.id if cam else low

        if want_file:
            await self._send_log_file(chat_id)
            return

        self._cancel_live_log_task(chat_id)
        if want_live:
            text = await self._render_logs_message(
                filter_key=filter_key, limit=min(limit, 25), live_remaining_sec=60
            )
            msg = await update.effective_message.reply_text(
                text,
                reply_markup=self._logs_markup(filter_key, is_live=True),
                parse_mode=ParseMode.HTML,
            )
            if msg:
                self._track_message(chat_id, msg.message_id, kind="logs")
                self._live_log_tasks[chat_id] = asyncio.create_task(
                    self._run_live_log_tail(
                        chat_id=chat_id,
                        message_id=msg.message_id,
                        filter_key=filter_key,
                        limit=min(limit, 25),
                    ),
                    name=f"live-logs-{chat_id}",
                )
            return

        text = await self._render_logs_message(filter_key=filter_key, limit=limit)
        await self._reply_tracked(
            update,
            text,
            kind="logs",
            reply_markup=self._logs_markup(filter_key, is_live=False),
            parse_mode=ParseMode.HTML,
        )

    def _query_key(self, query: Any) -> int | str:
        qid = getattr(query, "id", None)
        return qid if qid is not None else id(query)

    def _mark_query_answered(self, query: Any) -> None:
        key = self._query_key(query)
        self._answered_queries[key] = None
        self._answered_queries.move_to_end(key)
        while len(self._answered_queries) > 256:
            self._answered_queries.popitem(last=False)

    async def _safe_answer(self, query, text: Optional[str] = None, show_alert: bool = False) -> bool:
        """Answers a Telegram callback query at most once with one retry on transient network drops."""
        if self._query_key(query) in self._answered_queries:
            return False
        for attempt in range(2):
            try:
                await query.answer(text=text, show_alert=show_alert)
                self._mark_query_answered(query)
                return True
            except (NetworkError, TimedOut) as exc:
                if attempt == 0:
                    await asyncio.sleep(0.5)
                    continue
                logger.warning("Transient error answering callback %r: %s", query.data, exc)
                return False
            except Exception as exc:
                self._mark_query_answered(query)
                logger.debug("Ignoring callback answer error for %r: %s", query.data, exc)
                return False
        return False

    async def _retry_telegram_call(
        self,
        fn: Callable[[], Awaitable[_T]],
        attempts: int = 3,
    ) -> _T:
        """Retries a Telegram Bot API call on transient httpx/network drops."""
        for attempt in range(attempts):
            try:
                return await fn()
            except (NetworkError, TimedOut):
                if attempt < attempts - 1:
                    await asyncio.sleep(0.8 * (attempt + 1))
                    continue
                raise
        raise AssertionError("unreachable")

    async def _send_message_retry(self, **kwargs):
        """Sends a Telegram message with automatic retry on transient httpx/network resets."""
        assert self._app is not None
        return await self._retry_telegram_call(lambda: self._app.bot.send_message(**kwargs))

    # ---- Callback Button Handler ----

    async def _on_callback(self, update: Update, _context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self._is_authorized(update):
            return
        query = update.callback_query
        if not query or not query.data or not update.effective_chat:
            return

        chat_id = update.effective_chat.id
        parts = query.data.split(":")
        action = parts[0]

        try:
            if action == "menu":
                await self._safe_answer(query)
                await self._edit_or_send(
                    query,
                    "<b>📷 StaSi Camera Control</b>\nSelect a camera or action:",
                    self._main_menu_markup(),
                )
                return

            if action == "sys" and len(parts) > 1:
                await self._safe_answer(query)
                if parts[1] == "status":
                    await self._edit_or_send(query, await self._build_status_text(), self._main_menu_markup())
                elif parts[1] == "help":
                    await self._edit_or_send(query, self._build_help_text(), self._main_menu_markup())
                return

            if action == "logs" and len(parts) > 1:
                sub = parts[1]
                fk = self._decode_log_filter(parts[2] if len(parts) >= 3 else "all")
                if sub == "file":
                    await self._safe_answer(query, "Uploading log file...")
                    await self._send_log_file(chat_id)
                elif sub == "stop":
                    self._cancel_live_log_task(chat_id)
                    await self._safe_answer(query, "Stopped live tail")
                    await self._edit_or_send(
                        query,
                        await self._render_logs_message(filter_key=fk, limit=30, live_remaining_sec=0),
                        self._logs_markup(fk, is_live=False),
                    )
                elif sub == "live":
                    self._cancel_live_log_task(chat_id)
                    await self._safe_answer(query, "Starting 60s live log tail...")
                    text = await self._render_logs_message(filter_key=fk, limit=25, live_remaining_sec=60)
                    if query.message and query.message.text:
                        try:
                            await query.edit_message_text(
                                text,
                                reply_markup=self._logs_markup(fk, is_live=True),
                                parse_mode=ParseMode.HTML,
                            )
                            msg_id = query.message.message_id
                        except Exception:
                            sent = await self._send_message_retry(
                                chat_id=chat_id,
                                text=text,
                                reply_markup=self._logs_markup(fk, is_live=True),
                                parse_mode=ParseMode.HTML,
                            )
                            msg_id = sent.message_id if sent else 0
                    else:
                        sent = await self._send_message_retry(
                            chat_id=chat_id,
                            text=text,
                            reply_markup=self._logs_markup(fk, is_live=True),
                            parse_mode=ParseMode.HTML,
                        )
                        msg_id = sent.message_id if sent else 0
                    if msg_id:
                        self._track_message(chat_id, msg_id, kind="logs")
                        self._live_log_tasks[chat_id] = asyncio.create_task(
                            self._run_live_log_tail(chat_id=chat_id, message_id=msg_id, filter_key=fk),
                            name=f"live-logs-{chat_id}",
                        )
                else:
                    self._cancel_live_log_task(chat_id)
                    await self._safe_answer(query)
                    await self._edit_or_send(
                        query,
                        await self._render_logs_message(filter_key=fk, limit=30),
                        self._logs_markup(fk, is_live=False),
                    )
                return

            if action == "autodel" and len(parts) > 1:
                if parts[1] == "menu":
                    await self._safe_answer(query)
                    await self._edit_or_send(
                        query, self._build_autodelete_text(), self._autodelete_markup()
                    )
                elif parts[1] == "set" and len(parts) == 3:
                    parsed = normalize_auto_delete_hours(parts[2])
                    if parsed is None:
                        await self._safe_answer(query, "Invalid duration", show_alert=True)
                        return
                    self.set_auto_delete_hours(parsed)
                    if parsed > 0:
                        self._spawn_bg_task(
                            self.sweep_expired_messages(), name="autodelete-sweep-now"
                        )
                    await self._safe_answer(
                        query, f"Auto-delete: {format_auto_delete_label(parsed)}"
                    )
                    await self._edit_or_send(
                        query, self._build_autodelete_text(), self._autodelete_markup()
                    )
                return

            if action == "all" and len(parts) > 1:
                sub = parts[1]
                if sub == "arm":
                    for cam in self.cameras.values():
                        cam.set_armed(True)
                    await self._safe_answer(query, "All cameras armed")
                    await self._edit_or_send(
                        query, "🛡️ All cameras <b>ARMED</b>.", self._main_menu_markup()
                    )
                elif sub == "disarm":
                    for cam in self.cameras.values():
                        cam.set_armed(False)
                    await self._safe_answer(query, "All cameras disarmed")
                    await self._edit_or_send(
                        query, "💤 All cameras <b>DISARMED</b>.", self._main_menu_markup()
                    )
                elif sub == "snap":
                    await self._safe_answer(query, "Capturing snapshots...")
                    for cam in self.cameras.values():
                        await self._send_snapshot(chat_id, cam)
                elif sub == "mute" and len(parts) == 3:
                    mins = int(parts[2])
                    for cam in self.cameras.values():
                        cam.mute_for(mins)
                    toast = "Unmuted all cameras" if mins <= 0 else f"Muted all cameras for {format_minutes(mins)}"
                    await self._safe_answer(query, toast)
                    if query.message and query.message.text:
                        await self._edit_or_send(
                            query, self._build_mute_overview_text(), self._mute_menu_markup()
                        )
                return

            if len(parts) < 2 or parts[1] not in self.cameras:
                await self._safe_answer(query, "Unknown camera", show_alert=True)
                return

            cam = self.cameras[parts[1]]

            if action == "cam":
                await self._safe_answer(query)
                await self._edit_or_send(
                    query, self._camera_status_text(cam), self._camera_panel_markup(cam, chat_id)
                )
            elif action == "snap":
                await self._safe_answer(query, "Grabbing HD snapshot...")
                await self._send_snapshot(chat_id, cam)
            elif action == "clip":
                await self._safe_answer(query, f"Recording {self.config.recording.manual_clip_seconds}s clip...")
                self._spawn_bg_task(
                    self._record_and_send_manual_clip(chat_id, cam),
                    name=f"manual-clip-{cam.id}",
                )
            elif action == "step":
                _, lbl, _ = self._cycle_step(chat_id)
                await self._safe_answer(query, f"PTZ step: {lbl}")
                await self._edit_or_send(
                    query, self._camera_status_text(cam), self._camera_panel_markup(cam, chat_id)
                )
            elif action == "ptz" and len(parts) == 3:
                direction = PTZDirection(parts[2])
                _, lbl, scale = self._get_step(chat_id)
                await self._safe_answer(query, f"Moving {direction.value} ({lbl})...")
                await cam.move_ptz(direction, duration_scale=scale)
                await asyncio.sleep(0.5)
                await self._send_snapshot(
                    chat_id,
                    cam,
                    caption=f"🎮 <b>{html.escape(cam.name)}</b> — moved {direction.value}",
                    markup=self._camera_panel_markup(cam, chat_id),
                )
            elif action == "presets":
                presets = await cam.list_presets()
                if not presets:
                    await self._safe_answer(query, "No ONVIF presets found on this camera.", show_alert=True)
                    return
                await self._safe_answer(query)
                rows = [
                    [
                        InlineKeyboardButton(
                            f"📍 {p.name}", callback_data=self._encode_preset_cb(cam.id, p.token)
                        )
                    ]
                    for p in presets[:8]
                ]
                rows.append([InlineKeyboardButton("⬅️ Back", callback_data=f"cam:{cam.id}")])
                await self._edit_or_send(
                    query,
                    f"<b>📍 Presets — {html.escape(cam.name)}</b>",
                    InlineKeyboardMarkup(rows),
                )
            elif action == "preset" and len(parts) == 3:
                token = await self._resolve_preset_token(cam, parts[2])
                if token is None:
                    await self._safe_answer(query, "Preset expired. Please reopen Presets.", show_alert=True)
                    return
                await self._safe_answer(query, "Moving to preset...")
                await cam.goto_preset(token)
                await asyncio.sleep(1.5)
                await self._send_snapshot(
                    chat_id,
                    cam,
                    caption=f"📍 <b>{html.escape(cam.name)}</b> — preset moved",
                    markup=self._camera_panel_markup(cam, chat_id),
                )
            elif action == "arm" and len(parts) == 3:
                cam.set_armed(parts[2] == "1")
                await self._safe_answer(query, "Armed" if cam.armed else "Disarmed")
                await self._edit_or_send(
                    query, self._camera_status_text(cam), self._camera_panel_markup(cam, chat_id)
                )
            elif action == "mute" and len(parts) == 3:
                mins = int(parts[2])
                cam.mute_for(mins)
                toast = (
                    f"Unmuted {cam.name}"
                    if mins <= 0
                    else f"Muted {cam.name} for {format_minutes(mins)}"
                )
                await self._safe_answer(query, toast)
                if query.message and query.message.text:
                    if "Camera Mute Status" in query.message.text:
                        await self._edit_or_send(
                            query, self._build_mute_overview_text(), self._mute_menu_markup()
                        )
                    else:
                        await self._edit_or_send(
                            query, self._camera_status_text(cam), self._camera_panel_markup(cam, chat_id)
                        )
            elif action == "mode" and len(parts) == 3:
                new_mode = RecordingMode(parts[2])
                await self._safe_answer(query, f"Switching mode to {new_mode.label}...")
                await cam.set_recording_mode(new_mode)
                await self._edit_or_send(
                    query, self._camera_status_text(cam), self._camera_panel_markup(cam, chat_id)
                )
            elif action == "sens" and len(parts) == 3:
                new_sens = Sensitivity(parts[2])
                cam.set_sensitivity(new_sens)
                await self._safe_answer(query, f"Sensitivity: {new_sens.value}")
                await self._edit_or_send(
                    query, self._camera_status_text(cam), self._camera_panel_markup(cam, chat_id)
                )
            elif action == "rtsp" and len(parts) == 3:
                new_tr = parts[2].lower()
                if new_tr not in VALID_RTSP_TRANSPORTS:
                    await self._safe_answer(query, "Invalid transport", show_alert=True)
                    return
                await self._safe_answer(query, f"Switching RTSP to {new_tr.upper()}...")
                await cam.set_rtsp_transport(new_tr)
                await self._edit_or_send(
                    query, self._camera_status_text(cam), self._camera_panel_markup(cam, chat_id)
                )
            else:
                await self._safe_answer(query, "Unsupported action")
        except Exception as exc:
            logger.exception("Error handling callback %r", query.data)
            err_summary = str(exc)[:180]
            if self._query_key(query) not in self._answered_queries:
                await self._safe_answer(query, f"Error: {err_summary}", show_alert=True)
                return
            err_html = f"⚠️ Error: <code>{html.escape(err_summary)}</code>"
            if query.message:
                try:
                    msg = await query.message.reply_text(err_html, parse_mode=ParseMode.HTML)
                    if msg and query.message.chat_id:
                        self._track_message(query.message.chat_id, msg.message_id, kind="error")
                    return
                except Exception:
                    pass
                if query.message.text:
                    try:
                        await query.edit_message_text(err_html, parse_mode=ParseMode.HTML)
                        return
                    except Exception:
                        pass
            if self._app:
                try:
                    msg = await self._send_message_retry(
                        chat_id=chat_id, text=err_html, parse_mode=ParseMode.HTML
                    )
                    if msg:
                        self._track_message(chat_id, msg.message_id, kind="error")
                except Exception:
                    pass

    async def _edit_or_send(
        self,
        query,
        text: str,
        markup: InlineKeyboardMarkup,
    ) -> None:
        if query.message and query.message.text:
            try:
                await query.edit_message_text(
                    text, reply_markup=markup, parse_mode=ParseMode.HTML
                )
                return
            except BadRequest as exc:
                if "not modified" in str(exc).lower():
                    return
            except Exception:
                pass
        if query.message:
            msg = await query.message.reply_text(
                text, reply_markup=markup, parse_mode=ParseMode.HTML
            )
            if msg and query.message.chat_id:
                self._track_message(query.message.chat_id, msg.message_id, kind="panel")

    async def _send_snapshot(
        self,
        chat_id: int,
        cam: CameraWorker,
        caption: Optional[str] = None,
        markup: Optional[InlineKeyboardMarkup] = None,
    ) -> None:
        assert self._app is not None
        try:
            snap_path = await cam.take_snapshot(kind="manual")
            cap = caption or (
                f"📸 <b>{html.escape(cam.name)}</b> (<code>{html.escape(cam.short_id)}</code>) — "
                f"{datetime.datetime.now().strftime('%H:%M:%S')}"
            )

            async def _send_photo() -> Any:
                with snap_path.open("rb") as fh:
                    return await self._app.bot.send_photo(  # type: ignore[union-attr]
                        chat_id=chat_id,
                        photo=fh,
                        caption=cap,
                        reply_markup=markup,
                        parse_mode=ParseMode.HTML,
                    )

            msg = await self._retry_telegram_call(_send_photo)
            assert msg is not None
            self._track_message(chat_id, msg.message_id, kind="snapshot")
            try:
                snap_path.unlink(missing_ok=True)
            except OSError:
                pass
        except Exception as exc:
            logger.exception("[%s] Snapshot send failed", cam.id)
            err_msg = await self._send_message_retry(
                chat_id=chat_id,
                text=f"⚠️ Failed to grab snapshot from <b>{html.escape(cam.name)}</b>: <code>{html.escape(str(exc)[:200])}</code>",
                parse_mode=ParseMode.HTML,
            )
            if err_msg:
                self._track_message(chat_id, err_msg.message_id, kind="error")

    async def _record_and_send_manual_clip(
        self, chat_id: int, cam: CameraWorker, duration_seconds: Optional[int] = None
    ) -> None:
        assert self._app is not None
        try:
            clip_path = await cam.record_manual_clip(duration_seconds=duration_seconds)
            msg_id, is_media = await self._send_video_if_small(
                chat_id,
                clip_path,
                caption=f"🎥 <b>{html.escape(cam.name)}</b> — Manual clip\n☁️ <i>Uploading to Drive...</i>",
            )
            self.upload_queue.enqueue(
                local_path=clip_path,
                cam_id=cam.id,
                cam_name=cam.name,
                date_folder=datetime.datetime.now().strftime("%Y-%m-%d"),
                kind="manual_clip_media" if is_media else "manual_clip_text",
                notify_chat_id=chat_id,
                notify_message_id=msg_id,
            )
        except Exception as exc:
            logger.exception("[%s] Manual clip failed", cam.id)
            err_msg = await self._send_message_retry(
                chat_id=chat_id,
                text=f"⚠️ Failed to record clip on <b>{html.escape(cam.name)}</b>: <code>{html.escape(str(exc)[:200])}</code>",
                parse_mode=ParseMode.HTML,
            )
            if err_msg:
                self._track_message(chat_id, err_msg.message_id, kind="error")

    async def _send_video_if_small(
        self, chat_id: int, clip_path: Path, caption: str
    ) -> tuple[Optional[int], bool]:
        assert self._app is not None
        size_mb = clip_path.stat().st_size / (1024 * 1024)
        if self.config.telegram.send_clip_in_telegram and size_mb <= self.config.telegram.max_telegram_video_mb:
            with clip_path.open("rb") as fh:
                msg = await self._app.bot.send_video(
                    chat_id=chat_id,
                    video=fh,
                    caption=caption,
                    supports_streaming=True,
                    parse_mode=ParseMode.HTML,
                )
                self._track_message(chat_id, msg.message_id, kind="manual_clip")
                return msg.message_id, True
        msg = await self._send_message_retry(
            chat_id=chat_id,
            text=f"{caption}\n(Clip is {size_mb:.1f} MB — link will attach here after upload.)",
            parse_mode=ParseMode.HTML,
        )
        self._track_message(chat_id, msg.message_id, kind="manual_clip")
        return msg.message_id, False

    # ---- Merged Single-Message Motion Alerts & In-Place Drive Link Updates ----

    def _build_alert_caption(self, state: MergedAlertState) -> str:
        header = (
            f"🚨 <b>Motion — {html.escape(state.cam_name)}</b> "
            f"(<code>{html.escape(state.short_id)}</code>)\n"
            f"🕒 {state.time_str} | Δ {state.changed_percent:.1f}%"
        )
        if state.status_note:
            return f"{header}\n{state.status_note}"
        return header

    def _build_alert_markup(self, state: MergedAlertState) -> InlineKeyboardMarkup:
        rows: list[list[InlineKeyboardButton]] = []
        drive_row: list[InlineKeyboardButton] = []
        if state.clip_drive_url:
            drive_row.append(InlineKeyboardButton("☁️ Clip (Drive)", url=state.clip_drive_url))
        if state.snap_drive_url:
            drive_row.append(InlineKeyboardButton("🖼️ Still (Drive)", url=state.snap_drive_url))
        if drive_row:
            rows.append(drive_row)

        rows.append(
            [
                InlineKeyboardButton("🔇 15m", callback_data=f"mute:{state.cam_id}:15"),
                InlineKeyboardButton("🔇 1h", callback_data=f"mute:{state.cam_id}:60"),
                InlineKeyboardButton("🎮 Control", callback_data=f"cam:{state.cam_id}"),
            ]
        )
        return InlineKeyboardMarkup(rows)

    def _register_alert_state(self, state: MergedAlertState) -> None:
        self._alerts[state.event_key] = state
        while len(self._alerts) > MAX_TRACKED_ALERTS:
            self._alerts.popitem(last=False)

    async def _refresh_alert_caption_locked(self, state: MergedAlertState) -> None:
        """Silently edits the existing alert message caption & buttons in place (zero extra dings)."""
        if not self._app:
            return
        caption = self._build_alert_caption(state)
        markup = self._build_alert_markup(state)
        for chat_id, msg_id in list(state.chat_messages.items()):
            try:
                await self._retry_telegram_call(
                    lambda cid=chat_id, mid=msg_id: self._app.bot.edit_message_caption(  # type: ignore[union-attr]
                        chat_id=cid,
                        message_id=mid,
                        caption=caption,
                        reply_markup=markup,
                        parse_mode=ParseMode.HTML,
                    )
                )
            except BadRequest as exc:
                if "not modified" not in str(exc).lower():
                    logger.warning("Could not edit alert caption in chat %s: %s", chat_id, exc)
            except (NetworkError, TimedOut):
                logger.warning("Transient network error updating alert caption in chat %s", chat_id)
            except Exception:
                logger.exception("Failed updating alert caption in chat %s", chat_id)

    async def send_camera_health_alert(self, event: CameraHealthEvent) -> None:
        """Sends a Telegram notification when a camera goes offline, recovers, or hits repeated RTSP errors."""
        if not self._app or not self.allowed_ids:
            return

        dur_str = _format_duration_seconds(event.offline_seconds)
        time_str = event.timestamp.strftime("%H:%M:%S")
        if event.event_type == "warning":
            win_str = _format_duration_seconds(event.window_seconds or 600.0)
            text = (
                f"⚠️ <b>Camera RTSP Warning — {html.escape(event.cam_name)}</b> "
                f"(<code>{html.escape(event.short_id)}</code>)\n"
                f"🕒 {time_str} | <b>{event.error_count} errors</b> in last <b>{win_str}</b>\n"
                f"ℹ️ <code>{html.escape(event.diagnosis)}</code>"
            )
        elif event.online:
            text = (
                f"🟢 <b>Camera Back Online — {html.escape(event.cam_name)}</b> "
                f"(<code>{html.escape(event.short_id)}</code>)\n"
                f"🕒 {time_str} | Was offline for <b>{dur_str}</b>"
            )
        else:
            text = (
                f"🔴 <b>Camera Offline — {html.escape(event.cam_name)}</b> "
                f"(<code>{html.escape(event.short_id)}</code>)\n"
                f"🕒 {time_str} | Offline for <b>{dur_str}</b>\n"
                f"ℹ️ {html.escape(event.diagnosis)}"
            )

        markup = InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton("🎮 Control", callback_data=f"cam:{event.cam_id}"),
                    InlineKeyboardButton("📜 Logs", callback_data=f"logs:view:{event.cam_id}"),
                    InlineKeyboardButton("📊 Status", callback_data="sys:status"),
                ]
            ]
        )
        for chat_id in self.allowed_ids:
            try:
                msg = await self._send_message_retry(
                    chat_id=chat_id,
                    text=text,
                    reply_markup=markup,
                    parse_mode=ParseMode.HTML,
                )
                if msg:
                    self._track_message(chat_id, msg.message_id, kind="health")
            except Exception:
                logger.exception("Failed sending camera health alert to chat %s", chat_id)

    async def send_motion_alert(self, event: MotionAlertEvent) -> None:
        """
        Sends ONE Telegram notification (detection still photo), then upgrades that same message
        in place with the playable HD clip + Google Drive buttons as they finish (zero extra dings).
        """
        if not self._app or not self.allowed_ids:
            return

        date_folder = event.timestamp.strftime("%Y-%m-%d")
        time_str = event.timestamp.strftime("%H:%M:%S")
        short_id = event.short_id or (
            self.cameras[event.cam_id].short_id if event.cam_id in self.cameras else event.cam_id
        )
        event_key = f"{event.cam_id}:{int(event.timestamp.timestamp() * 1000)}"

        state = MergedAlertState(
            event_key=event_key,
            cam_id=event.cam_id,
            cam_name=event.cam_name,
            short_id=short_id,
            time_str=time_str,
            changed_percent=event.changed_percent,
        )
        self._register_alert_state(state)

        caption = self._build_alert_caption(state)
        markup = self._build_alert_markup(state)

        async with state.lock:
            for chat_id in self.allowed_ids:
                try:
                    with event.snapshot_path.open("rb") as fh:
                        msg = await self._app.bot.send_photo(
                            chat_id=chat_id,
                            photo=fh,
                            caption=caption,
                            reply_markup=markup,
                            parse_mode=ParseMode.HTML,
                        )
                    state.chat_messages[chat_id] = msg.message_id
                    self._track_message(chat_id, msg.message_id, kind="motion_alert")
                except Exception:
                    logger.exception("Failed sending motion snapshot to chat %s", chat_id)

        # Enqueue still snapshot for Google Drive archival (attaches Still Drive button silently when done)
        self.upload_queue.enqueue(
            local_path=event.snapshot_path,
            cam_id=event.cam_id,
            cam_name=event.cam_name,
            date_folder=date_folder,
            kind="motion_snapshot",
            event_key=event_key,
        )

        # Upgrade the message with the HD clip once recording finishes
        self._spawn_bg_task(
            self._finalize_motion_clip(event, date_folder, state),
            name=f"finalize-clip-{event.cam_id}",
        )

    async def _finalize_motion_clip(
        self,
        event: MotionAlertEvent,
        date_folder: str,
        state: MergedAlertState,
    ) -> None:
        try:
            clip_path = await event.clip_task
            if clip_path is None or not clip_path.exists():
                async with state.lock:
                    state.status_note = (
                        "☁️ <i>Still saved to Drive (clip failed)</i>"
                        if state.snap_drive_url
                        else "⚠️ <i>Clip capture failed</i>"
                    )
                    await self._refresh_alert_caption_locked(state)
                return

            size_mb = clip_path.stat().st_size / (1024 * 1024)
            can_embed_video = (
                self._app is not None
                and self.config.telegram.send_clip_in_telegram
                and size_mb <= self.config.telegram.max_telegram_video_mb
            )
            thumb_bytes = (
                await asyncio.to_thread(_build_jpeg_thumbnail, event.snapshot_path)
                if can_embed_video
                else None
            )

            async with state.lock:
                if can_embed_video and self._app is not None:
                    state.status_note = "☁️ <i>Uploading to Drive...</i>"
                    caption = self._build_alert_caption(state)
                    markup = self._build_alert_markup(state)

                    for chat_id, msg_id in list(state.chat_messages.items()):
                        try:
                            with clip_path.open("rb") as fh:
                                media = InputMediaVideo(
                                    media=fh,
                                    thumbnail=thumb_bytes,
                                    caption=caption,
                                    parse_mode=ParseMode.HTML,
                                    supports_streaming=True,
                                )
                                await self._app.bot.edit_message_media(
                                    chat_id=chat_id,
                                    message_id=msg_id,
                                    media=media,
                                    reply_markup=markup,
                                )
                        except Exception:
                            logger.exception(
                                "Failed replacing alert photo with clip in chat %s; keeping photo",
                                chat_id,
                            )
                else:
                    state.status_note = f"☁️ <i>Uploading {size_mb:.1f} MB clip to Drive...</i>"
                    await self._refresh_alert_caption_locked(state)

            self.upload_queue.enqueue(
                local_path=clip_path,
                cam_id=event.cam_id,
                cam_name=event.cam_name,
                date_folder=date_folder,
                kind="motion_clip",
                event_key=state.event_key,
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("[%s] Failed finalizing motion clip", event.cam_id)
            try:
                async with state.lock:
                    state.status_note = (
                        "☁️ <i>Still saved to Drive (clip failed)</i>"
                        if state.snap_drive_url
                        else "⚠️ <i>Clip capture failed</i>"
                    )
                    await self._refresh_alert_caption_locked(state)
            except Exception:
                logger.debug("[%s] Could not update alert caption after clip failure", event.cam_id)

    async def on_upload_complete(self, job: UploadJob) -> None:
        """Silently attaches Google Drive links or updates local save status in the existing Telegram message."""
        if not self._app:
            return

        # 1. Motion alert snapshot or clip -> update merged single alert message in-place
        if job.event_key and job.event_key in self._alerts:
            state = self._alerts[job.event_key]
            async with state.lock:
                if job.web_link:
                    if job.kind == "motion_snapshot":
                        state.snap_drive_url = job.web_link
                        if state.clip_drive_url:
                            state.status_note = "☁️ <i>Saved to Google Drive</i>"
                    elif job.kind == "motion_clip":
                        state.clip_drive_url = job.web_link
                        state.status_note = "☁️ <i>Saved to Google Drive</i>"
                    await self._refresh_alert_caption_locked(state)
                elif job.kind == "motion_clip":
                    state.status_note = "💾 <i>Saved locally</i>"
                    await self._refresh_alert_caption_locked(state)
            return

        # 2. Manual clip -> edit existing message in place instead of sending a new message
        if "clip" not in job.kind:
            return

        markup = (
            InlineKeyboardMarkup([[InlineKeyboardButton("☁️ Open in Google Drive", url=job.web_link)]])
            if job.web_link
            else None
        )
        status_line = "☁️ <i>Saved to Google Drive</i>" if job.web_link else "💾 <i>Saved locally</i>"
        if job.notify_chat_id and job.notify_message_id:
            new_cap = f"🎥 <b>{html.escape(job.cam_name)}</b> — Manual clip\n{status_line}"
            try:
                if job.kind == "manual_clip_text":
                    await self._app.bot.edit_message_text(
                        chat_id=job.notify_chat_id,
                        message_id=job.notify_message_id,
                        text=new_cap,
                        reply_markup=markup,
                        parse_mode=ParseMode.HTML,
                    )
                else:
                    await self._app.bot.edit_message_caption(
                        chat_id=job.notify_chat_id,
                        message_id=job.notify_message_id,
                        caption=new_cap,
                        reply_markup=markup,
                        parse_mode=ParseMode.HTML,
                    )
                return
            except Exception:
                logger.warning("Could not edit manual clip message #%s in place", job.notify_message_id)

        if not job.web_link:
            return

        # Silent fallback only if original message was restarted/uneditable
        targets = (
            [job.notify_chat_id]
            if job.notify_chat_id and job.notify_chat_id in self.allowed_ids
            else list(self.allowed_ids)
        )
        for chat_id in targets:
            try:
                msg = await self._app.bot.send_message(
                    chat_id=chat_id,
                    text=f"☁️ Uploaded <b>{html.escape(job.cam_name)}</b> clip (<code>{html.escape(job.local_path.name)}</code>)",
                    reply_markup=markup,
                    reply_to_message_id=job.notify_message_id if chat_id == job.notify_chat_id else None,
                    disable_notification=True,
                    parse_mode=ParseMode.HTML,
                )
                if msg:
                    self._track_message(chat_id, msg.message_id, kind="upload_link")
            except Exception:
                logger.exception("Failed sending Drive link notification to chat %s", chat_id)

    # ---- Lifecycle ----

    async def start(self) -> None:
        token = self.config.telegram.bot_token
        if not token or "REPLACE_WITH" in token:
            raise ValueError("TELEGRAM_BOT_TOKEN is not configured in .env")

        self._app = (
            Application.builder()
            .token(token)
            .connect_timeout(15.0)
            .read_timeout(30.0)
            .write_timeout(60.0)
            .media_write_timeout(60.0)
            .build()
        )
        self._app.add_handler(CommandHandler("start", self._cmd_menu))
        self._app.add_handler(CommandHandler("menu", self._cmd_menu))
        self._app.add_handler(CommandHandler("help", self._cmd_help))
        self._app.add_handler(CommandHandler("status", self._cmd_status))
        self._app.add_handler(CommandHandler("logs", self._cmd_logs))
        self._app.add_handler(CommandHandler("arm", self._cmd_arm))
        self._app.add_handler(CommandHandler("disarm", self._cmd_disarm))
        self._app.add_handler(CommandHandler("mute", self._cmd_mute))
        self._app.add_handler(CommandHandler("unmute", self._cmd_unmute))
        self._app.add_handler(CommandHandler("camid", self._cmd_camid))
        self._app.add_handler(CommandHandler("autodelete", self._cmd_autodelete))
        self._app.add_handler(CommandHandler("snap", self._cmd_snap))
        self._app.add_handler(CommandHandler("clip", self._cmd_clip))
        self._app.add_handler(CommandHandler("whoami", self._cmd_whoami))
        self._app.add_handler(CallbackQueryHandler(self._on_callback))

        await self._app.initialize()
        try:
            await self._app.bot.set_my_commands(BOT_COMMANDS)
            logger.info("Registered %d Telegram slash commands", len(BOT_COMMANDS))
        except Exception as exc:
            logger.warning("Could not register Telegram command menu: %s", exc)

        await self._app.start()
        assert self._app.updater is not None
        await self._app.updater.start_polling(drop_pending_updates=True)
        logger.info(
            "Telegram bot polling started (authorized chats: %s, auto_delete=%s)",
            sorted(self.allowed_ids),
            format_auto_delete_label(self.auto_delete_hours),
        )

        self._retention_stop.clear()
        self._retention_task = asyncio.create_task(
            self._retention_loop(), name="telegram-auto-delete"
        )
        self._startup_task = asyncio.create_task(
            self._send_startup_banners(), name="telegram-startup-banner"
        )

    async def _send_startup_banners(self, warmup_timeout: float = 6.0, followup_timeout: float = 20.0) -> None:
        """
        Waits briefly (~1.5-6s) for initial RTSP frames so the startup menu buttons render 🟢
        instead of 🔴, and silently refreshes the buttons if any slower camera connects shortly after.
        """
        deadline = time.monotonic() + warmup_timeout
        while self.cameras and time.monotonic() < deadline:
            if all(c.online for c in self.cameras.values()):
                break
            await asyncio.sleep(0.25)

        if not self._app:
            return

        initial_online = {cid: c.online for cid, c in self.cameras.items()}
        sent_msgs: dict[int, int] = {}
        for chat_id in self.allowed_ids:
            try:
                msg = await self._send_message_retry(
                    chat_id=chat_id,
                    text=(
                        f"✅ <b>StaSi online</b> — {len(self.cameras)} camera(s) active.\n"
                        "Type <code>/</code> for commands, /help for examples, or /menu to control cameras."
                    ),
                    reply_markup=self._main_menu_markup(),
                    parse_mode=ParseMode.HTML,
                )
                if msg:
                    sent_msgs[chat_id] = msg.message_id
                    self._track_message(chat_id, msg.message_id, kind="startup")
            except Exception as exc:
                logger.warning("Could not send startup message to chat %s: %s", chat_id, exc)

        if not sent_msgs or all(initial_online.values()):
            return

        # If any camera was still handshaking at 6s, watch briefly and update buttons in-place once online
        followup_deadline = time.monotonic() + followup_timeout
        last_seen = dict(initial_online)
        while self._app and time.monotonic() < followup_deadline:
            await asyncio.sleep(1.0)
            current = {cid: c.online for cid, c in self.cameras.items()}
            if current != last_seen:
                last_seen = current
                markup = self._main_menu_markup()
                for chat_id, msg_id in list(sent_msgs.items()):
                    try:
                        await self._app.bot.edit_message_reply_markup(
                            chat_id=chat_id,
                            message_id=msg_id,
                            reply_markup=markup,
                        )
                    except Exception:
                        pass
            if all(last_seen.values()):
                break

    async def stop(self) -> None:
        self._retention_stop.set()
        live_tasks = [t for t in self._live_log_tasks.values() if not t.done()]
        self._live_log_tasks.clear()
        bg_tasks = [t for t in self._bg_tasks if not t.done()]
        for task in (*live_tasks, *bg_tasks):
            task.cancel()
        if live_tasks or bg_tasks:
            await asyncio.gather(*live_tasks, *bg_tasks, return_exceptions=True)
        self._bg_tasks.clear()
        if self._startup_task:
            self._startup_task.cancel()
            try:
                await self._startup_task
            except asyncio.CancelledError:
                pass
            self._startup_task = None
        if self._retention_task:
            self._retention_task.cancel()
            try:
                await self._retention_task
            except asyncio.CancelledError:
                pass
            self._retention_task = None
        if self._app:
            try:
                if self._app.updater:
                    await self._app.updater.stop()
                await self._app.stop()
                await self._app.shutdown()
            finally:
                self._app = None
