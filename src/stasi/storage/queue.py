"""Durable SQLite upload spool queue with exponential backoff retries and SSD pruning."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import sqlite3
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Awaitable, Callable, Iterator, Optional

from stasi.config import SpoolSettings
from stasi.storage.base import NullStorageBackend, StorageBackend

logger = logging.getLogger(__name__)


@dataclass
class UploadJob:
    id: int
    local_path: Path
    cam_id: str
    cam_name: str
    date_folder: str
    kind: str
    status: str
    attempts: int
    remote_id: Optional[str] = None
    web_link: Optional[str] = None
    last_error: Optional[str] = None
    notify_chat_id: Optional[int] = None
    notify_message_id: Optional[int] = None
    event_key: Optional[str] = None


@dataclass
class QueueStats:
    pending: int
    retrying: int
    uploaded_24h: int
    uploaded_total: int
    last_error: Optional[str]
    spool_size_mb: float


class UploadQueueManager:
    """
    Local-first SSD spool + durable SQLite retry queue.
    Files are always saved safely to SSD first; the background worker pushes them to
    Google Drive (and optional mirror) with exponential backoff on network outages.
    """

    def __init__(
        self,
        db_path: Path,
        spool_dir: Path,
        backend: StorageBackend,
        settings: SpoolSettings,
        mirror_backend: Optional[StorageBackend] = None,
        on_upload_complete: Optional[Callable[[UploadJob], Awaitable[None]]] = None,
    ) -> None:
        self.db_path = db_path
        self.spool_dir = spool_dir
        self.backend = backend
        self.mirror_backend = mirror_backend
        self.settings = settings
        self.on_upload_complete = on_upload_complete

        self._stop_event = asyncio.Event()
        self._wakeup = asyncio.Event()
        self._task: Optional[asyncio.Task[None]] = None
        self._last_prune_ts: float = 0.0

        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.spool_dir.mkdir(parents=True, exist_ok=True)
        self._init_db()

    @contextlib.contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        with contextlib.closing(sqlite3.connect(self.db_path, timeout=15.0)) as conn:
            conn.row_factory = sqlite3.Row
            with conn:
                yield conn

    def _init_db(self) -> None:
        with self._connect() as conn:
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS uploads (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    local_path TEXT NOT NULL,
                    cam_id TEXT NOT NULL,
                    cam_name TEXT NOT NULL,
                    date_folder TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'pending',
                    attempts INTEGER NOT NULL DEFAULT 0,
                    next_retry_at REAL NOT NULL DEFAULT 0,
                    remote_id TEXT,
                    web_link TEXT,
                    last_error TEXT,
                    created_at REAL NOT NULL,
                    uploaded_at REAL,
                    notify_chat_id INTEGER,
                    notify_message_id INTEGER,
                    event_key TEXT,
                    local_deleted INTEGER NOT NULL DEFAULT 0
                )
                """
            )
            cols = {row[1] for row in conn.execute("PRAGMA table_info(uploads)").fetchall()}
            if "event_key" not in cols:
                conn.execute("ALTER TABLE uploads ADD COLUMN event_key TEXT")
            if "local_deleted" not in cols:
                conn.execute(
                    "ALTER TABLE uploads ADD COLUMN local_deleted INTEGER NOT NULL DEFAULT 0"
                )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_uploads_status_retry "
                "ON uploads (status, next_retry_at)"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_uploads_prune "
                "ON uploads (status, local_deleted, uploaded_at)"
            )

    def enqueue(
        self,
        local_path: Path,
        cam_id: str,
        cam_name: str,
        date_folder: str,
        kind: str,
        notify_chat_id: Optional[int] = None,
        notify_message_id: Optional[int] = None,
        event_key: Optional[str] = None,
    ) -> int:
        now = time.time()
        with self._connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO uploads (
                    local_path, cam_id, cam_name, date_folder, kind,
                    status, attempts, next_retry_at, created_at,
                    notify_chat_id, notify_message_id, event_key
                )
                VALUES (?, ?, ?, ?, ?, 'pending', 0, ?, ?, ?, ?, ?)
                """,
                (
                    str(local_path),
                    cam_id,
                    cam_name,
                    date_folder,
                    kind,
                    now,
                    now,
                    notify_chat_id,
                    notify_message_id,
                    event_key,
                ),
            )
            job_id = int(cur.lastrowid)
        self._wakeup.set()
        return job_id

    def _fetch_next_due(self) -> Optional[UploadJob]:
        now = time.time()
        with self._connect() as conn:
            row = conn.execute(
                """
                SELECT * FROM uploads
                WHERE status IN ('pending', 'retrying') AND next_retry_at <= ?
                ORDER BY created_at ASC
                LIMIT 1
                """,
                (now,),
            ).fetchone()
        if not row:
            return None
        return UploadJob(
            id=row["id"],
            local_path=Path(row["local_path"]),
            cam_id=row["cam_id"],
            cam_name=row["cam_name"],
            date_folder=row["date_folder"],
            kind=row["kind"],
            status=row["status"],
            attempts=row["attempts"],
            remote_id=row["remote_id"],
            web_link=row["web_link"],
            last_error=row["last_error"],
            notify_chat_id=row["notify_chat_id"],
            notify_message_id=row["notify_message_id"],
            event_key=row["event_key"],
        )

    def _mark_uploaded(self, job_id: int, remote_id: str, web_link: Optional[str]) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE uploads
                SET status = 'uploaded', remote_id = ?, web_link = ?,
                    last_error = NULL, uploaded_at = ?
                WHERE id = ?
                """,
                (remote_id, web_link, time.time(), job_id),
            )

    def _mark_missing(self, job_id: int) -> None:
        with self._connect() as conn:
            conn.execute(
                "UPDATE uploads SET status = 'missing', last_error = 'Local file not found' WHERE id = ?",
                (job_id,),
            )

    def _mark_retry(self, job_id: int, attempts: int, error: str) -> float:
        delay = min(
            self.settings.max_retry_seconds,
            self.settings.initial_retry_seconds * (2 ** max(0, attempts - 1)),
        )
        next_at = time.time() + delay
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE uploads
                SET status = 'retrying', attempts = ?, next_retry_at = ?, last_error = ?
                WHERE id = ?
                """,
                (attempts, next_at, error[:500], job_id),
            )
        return delay

    def get_stats(self) -> QueueStats:
        cutoff_24h = time.time() - 86400
        with self._connect() as conn:
            pending = conn.execute(
                "SELECT COUNT(*) FROM uploads WHERE status = 'pending'"
            ).fetchone()[0]
            retrying = conn.execute(
                "SELECT COUNT(*) FROM uploads WHERE status = 'retrying'"
            ).fetchone()[0]
            uploaded_24h = conn.execute(
                "SELECT COUNT(*) FROM uploads WHERE status = 'uploaded' AND uploaded_at >= ?",
                (cutoff_24h,),
            ).fetchone()[0]
            uploaded_total = conn.execute(
                "SELECT COUNT(*) FROM uploads WHERE status = 'uploaded'"
            ).fetchone()[0]
            err_row = conn.execute(
                "SELECT last_error FROM uploads WHERE last_error IS NOT NULL ORDER BY id DESC LIMIT 1"
            ).fetchone()
            last_error = err_row["last_error"] if err_row else None

        spool_bytes = 0
        if self.spool_dir.exists():
            for p in self.spool_dir.rglob("*"):
                if p.is_file():
                    try:
                        spool_bytes += p.stat().st_size
                    except OSError:
                        pass

        return QueueStats(
            pending=int(pending),
            retrying=int(retrying),
            uploaded_24h=int(uploaded_24h),
            uploaded_total=int(uploaded_total),
            last_error=last_error,
            spool_size_mb=spool_bytes / (1024 * 1024),
        )

    def prune_uploaded_spool(self) -> int:
        """
        Deletes ONLY already-uploaded local spool files that exceed retention_days or max_spool_gb.
        Never deletes files still waiting to upload, and never deletes files when using the
        local-only ('none') backend.
        """
        if isinstance(self.backend, NullStorageBackend):
            return 0

        now = time.time()
        removed = 0
        max_age_sec = self.settings.retention_days * 86400
        deleted_ids: list[int] = []

        try:
            with self._connect() as conn:
                rows = conn.execute(
                    """
                    SELECT id, local_path, uploaded_at FROM uploads
                    WHERE status = 'uploaded' AND local_deleted = 0
                    ORDER BY uploaded_at ASC
                    """
                ).fetchall()

            # 1. Age-based pruning (if retention_days == 0, delete immediately after upload)
            remaining: list[tuple[int, Path, int]] = []
            total_bytes = 0
            for row in rows:
                row_id = int(row["id"])
                p = Path(row["local_path"])
                if not p.exists():
                    deleted_ids.append(row_id)
                    continue
                try:
                    size = p.stat().st_size
                except OSError:
                    continue
                age = now - float(row["uploaded_at"] or now)
                if self.settings.retention_days == 0 or age > max_age_sec:
                    try:
                        p.unlink()
                        removed += 1
                        deleted_ids.append(row_id)
                        continue
                    except OSError:
                        pass
                remaining.append((row_id, p, size))
                total_bytes += size

            # 2. Size-based pruning of oldest uploaded files if spool exceeds cap
            max_bytes = int(self.settings.max_spool_gb * (1024**3))
            if max_bytes > 0 and total_bytes > max_bytes:
                for row_id, p, size in remaining:
                    if total_bytes <= max_bytes:
                        break
                    try:
                        p.unlink()
                        total_bytes -= size
                        removed += 1
                        deleted_ids.append(row_id)
                    except OSError:
                        continue

            if deleted_ids:
                with self._connect() as conn:
                    conn.executemany(
                        "UPDATE uploads SET local_deleted = 1 WHERE id = ?",
                        [(row_id,) for row_id in deleted_ids],
                    )
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Error pruning uploaded spool")

        if removed:
            logger.info("Pruned %d uploaded local spool file(s)", removed)
        return removed

    def start(self) -> None:
        if self._task is None or self._task.done():
            self._stop_event.clear()
            self._task = asyncio.create_task(self._worker_loop(), name="upload-queue-worker")

    async def stop(self) -> None:
        self._stop_event.set()
        self._wakeup.set()
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    async def process_one_now(self) -> bool:
        """Processes a single due job immediately (useful for tests and flush)."""
        job = self._fetch_next_due()
        if job is None:
            return False

        if not job.local_path.exists():
            logger.warning("Spool file missing for job #%d: %s", job.id, job.local_path)
            self._mark_missing(job.id)
            return True

        folder_parts = [job.cam_name, job.date_folder]
        try:
            result = await asyncio.to_thread(
                self.backend.upload_file, job.local_path, folder_parts
            )
            if self.mirror_backend is not None:
                try:
                    await asyncio.to_thread(
                        self.mirror_backend.upload_file, job.local_path, folder_parts
                    )
                except Exception as exc:
                    logger.warning("Secondary mirror upload failed for %s: %s", job.local_path.name, exc)

            self._mark_uploaded(job.id, result.remote_id, result.web_link)
            job.status = "uploaded"
            job.remote_id = result.remote_id
            job.web_link = result.web_link
            logger.info(
                "Uploaded %s -> %s (id=%s)",
                job.local_path.name,
                self.backend.name,
                result.remote_id,
            )
            if self.on_upload_complete:
                try:
                    await self.on_upload_complete(job)
                except Exception:
                    logger.exception("Error in on_upload_complete callback for job #%d", job.id)
        except Exception as exc:
            attempts = job.attempts + 1
            delay = self._mark_retry(job.id, attempts, str(exc))
            logger.warning(
                "Upload failed for %s (attempt %d, retrying in %.0fs): %s",
                job.local_path.name,
                attempts,
                delay,
                exc,
            )
        return True

    async def _worker_loop(self) -> None:
        logger.info("Upload queue worker started (backend=%s)", self.backend.name)
        while not self._stop_event.is_set():
            try:
                did_work = await self.process_one_now()

                now = time.time()
                if now - self._last_prune_ts > 300:
                    await asyncio.to_thread(self.prune_uploaded_spool)
                    self._last_prune_ts = now

                if did_work:
                    continue

                self._wakeup.clear()
                try:
                    await asyncio.wait_for(
                        self._wakeup.wait(), timeout=float(self.settings.worker_poll_seconds)
                    )
                except asyncio.TimeoutError:
                    pass
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Error in upload queue worker loop")
                try:
                    await asyncio.wait_for(
                        self._stop_event.wait(), timeout=float(self.settings.worker_poll_seconds)
                    )
                except asyncio.TimeoutError:
                    pass
