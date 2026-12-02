"""Durable SQLite tracker for Telegram bot messages to support 24h/48h auto-deletion."""

from __future__ import annotations

import contextlib
import sqlite3
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator, Optional

from stasi.config import ALLOWED_AUTO_DELETE_HOURS

# Telegram's Bot API refuses deleteMessage once a message reaches 48h old.
# Run the "48h" cleanup 15 minutes early so deletions reliably succeed.
TELEGRAM_48H_SAFE_SECONDS = 47 * 3600 + 45 * 60
TELEGRAM_HARD_LIMIT_SECONDS = 49 * 3600


def normalize_auto_delete_hours(raw: int | str) -> Optional[int]:
    """Parses user/config tokens ('off', '0', '24', '24h', '48', '48h') into 0, 24, or 48."""
    if isinstance(raw, int):
        return raw if raw in ALLOWED_AUTO_DELETE_HOURS else None
    s = str(raw).strip().lower()
    if s in {"0", "0h", "off", "none", "disable", "disabled", "no"}:
        return 0
    if s in {"24", "24h", "1d", "day"}:
        return 24
    if s in {"48", "48h", "2d"}:
        return 48
    return None


def effective_ttl_seconds(hours: int) -> Optional[int]:
    """Returns the effective deletion age in seconds for a configured retention setting."""
    if hours <= 0:
        return None
    if hours >= 48:
        return TELEGRAM_48H_SAFE_SECONDS
    return hours * 3600


def format_auto_delete_label(hours: int) -> str:
    if hours <= 0:
        return "Off"
    return f"{hours}h"


@dataclass(frozen=True)
class TrackedMessage:
    chat_id: int
    message_id: int
    kind: str
    sent_at: float


class MessageRetentionStore:
    """Persists sent Telegram bot message IDs in SQLite so auto-delete survives restarts."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    @contextlib.contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        with contextlib.closing(sqlite3.connect(self.db_path, timeout=15.0)) as conn:
            with conn:
                yield conn

    def _init_db(self) -> None:
        with self._connect() as conn:
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS bot_messages (
                    chat_id INTEGER NOT NULL,
                    message_id INTEGER NOT NULL,
                    kind TEXT NOT NULL,
                    sent_at REAL NOT NULL,
                    PRIMARY KEY (chat_id, message_id)
                )
                """
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_bot_messages_sent_at ON bot_messages (sent_at)"
            )

    def record(
        self,
        chat_id: int,
        message_id: int,
        kind: str = "bot",
        sent_at: Optional[float] = None,
    ) -> None:
        ts = time.time() if sent_at is None else float(sent_at)
        with self._connect() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO bot_messages (chat_id, message_id, kind, sent_at)
                VALUES (?, ?, ?, ?)
                """,
                (int(chat_id), int(message_id), kind, ts),
            )

    def get_due_messages(
        self,
        hours: int,
        now: Optional[float] = None,
        limit: int = 50,
    ) -> list[TrackedMessage]:
        ttl = effective_ttl_seconds(hours)
        if ttl is None:
            return []
        cutoff = (time.time() if now is None else float(now)) - ttl
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT chat_id, message_id, kind, sent_at
                FROM bot_messages
                WHERE sent_at <= ?
                ORDER BY sent_at ASC
                LIMIT ?
                """,
                (cutoff, limit),
            ).fetchall()
        return [
            TrackedMessage(chat_id=r[0], message_id=r[1], kind=r[2], sent_at=r[3])
            for r in rows
        ]

    def remove(self, chat_id: int, message_id: int) -> None:
        with self._connect() as conn:
            conn.execute(
                "DELETE FROM bot_messages WHERE chat_id = ? AND message_id = ?",
                (int(chat_id), int(message_id)),
            )

    def prune_unremovable(self, now: Optional[float] = None) -> int:
        """Drops rows older than 49h (beyond Telegram's 48h bot deletion limit) to keep DB tiny."""
        cutoff = (time.time() if now is None else float(now)) - TELEGRAM_HARD_LIMIT_SECONDS
        with self._connect() as conn:
            cur = conn.execute("DELETE FROM bot_messages WHERE sent_at < ?", (cutoff,))
            return cur.rowcount or 0

    def count(self) -> int:
        with self._connect() as conn:
            row = conn.execute("SELECT COUNT(*) FROM bot_messages").fetchone()
            return int(row[0]) if row else 0
