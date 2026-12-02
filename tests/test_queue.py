"""Unit tests for durable SQLite upload spool queue, retries, and safe pruning."""

import asyncio
import logging
import sqlite3
from pathlib import Path

import pytest

from stasi.config import SpoolSettings
from stasi.storage.base import NullStorageBackend, StorageBackend, UploadResult
from stasi.storage.queue import UploadJob, UploadQueueManager


class FakeBackend(StorageBackend):
    def __init__(self, fail_times: int = 0) -> None:
        self.fail_times = fail_times
        self.calls: list[tuple[str, list[str]]] = []

    @property
    def name(self) -> str:
        return "FakeDrive"

    def upload_file(self, local_path: Path, folder_parts: list[str]) -> UploadResult:
        self.calls.append((local_path.name, list(folder_parts)))
        if self.fail_times > 0:
            self.fail_times -= 1
            raise ConnectionError("Simulated network drop")
        return UploadResult(
            remote_id=f"id_{local_path.name}",
            web_link=f"https://drive.google.com/file/d/id_{local_path.name}/view",
        )


@pytest.mark.asyncio
async def test_enqueue_upload_and_callback(tmp_path: Path) -> None:
    spool = tmp_path / "spool"
    spool.mkdir()
    clip = spool / "cam1_clip.mp4"
    clip.write_bytes(b"fake mp4 payload")

    backend = FakeBackend()
    completed: list[UploadJob] = []

    async def on_done(job: UploadJob) -> None:
        completed.append(job)

    queue = UploadQueueManager(
        db_path=tmp_path / "queue.db",
        spool_dir=spool,
        backend=backend,
        settings=SpoolSettings(retention_days=7, initial_retry_seconds=1),
        on_upload_complete=on_done,
    )

    queue.enqueue(clip, "cam1", "Living Room", "2026-11-25", "motion_clip")
    assert queue.get_stats().pending == 1

    did = await queue.process_one_now()
    assert did is True
    stats = queue.get_stats()
    assert stats.pending == 0
    assert stats.uploaded_total == 1
    assert len(completed) == 1
    assert completed[0].web_link == "https://drive.google.com/file/d/id_cam1_clip.mp4/view"
    assert backend.calls == [("cam1_clip.mp4", ["Living Room", "2026-11-25"])]


@pytest.mark.asyncio
async def test_retry_on_failure_and_safe_pruning(tmp_path: Path) -> None:
    spool = tmp_path / "spool"
    spool.mkdir()
    clip_fail = spool / "pending.mp4"
    clip_fail.write_bytes(b"must not be deleted before upload")

    backend = FakeBackend(fail_times=1)
    queue = UploadQueueManager(
        db_path=tmp_path / "queue.db",
        spool_dir=spool,
        backend=backend,
        settings=SpoolSettings(retention_days=0, initial_retry_seconds=1),
    )

    queue.enqueue(clip_fail, "cam1", "Living Room", "2026-11-25", "motion_clip")
    await queue.process_one_now()

    stats = queue.get_stats()
    assert stats.retrying == 1
    assert stats.uploaded_total == 0
    assert stats.last_error and "Simulated network drop" in stats.last_error

    # Even with retention_days=0, pruning MUST NOT delete un-uploaded files!
    removed = queue.prune_uploaded_spool()
    assert removed == 0
    assert clip_fail.exists()

    # Force retry immediately and confirm recovery + prune after verified upload
    with queue._connect() as conn:
        conn.execute("UPDATE uploads SET next_retry_at = 0")
    await queue.process_one_now()
    assert queue.get_stats().uploaded_total == 1

    removed_after = queue.prune_uploaded_spool()
    assert removed_after == 1
    assert not clip_fail.exists()


@pytest.mark.asyncio
async def test_legacy_db_migrates_event_key_column(tmp_path: Path) -> None:
    import sqlite3

    db_path = tmp_path / "legacy_queue.db"
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            """
            CREATE TABLE uploads (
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
                notify_message_id INTEGER
            )
            """
        )

    spool = tmp_path / "spool"
    spool.mkdir()
    snap = spool / "snap.jpg"
    snap.write_bytes(b"jpeg")

    completed: list[UploadJob] = []

    async def on_done(job: UploadJob) -> None:
        completed.append(job)

    queue = UploadQueueManager(
        db_path=db_path,
        spool_dir=spool,
        backend=FakeBackend(),
        settings=SpoolSettings(),
        on_upload_complete=on_done,
    )
    queue.enqueue(snap, "cam1", "Wintergarten", "2026-11-26", "motion_snapshot", event_key="cam1:999")
    await queue.process_one_now()
    assert len(completed) == 1
    assert completed[0].event_key == "cam1:999"


@pytest.mark.asyncio
async def test_worker_loop_survives_transient_sqlite_error_and_cancels_cleanly(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    spool = tmp_path / "spool"
    spool.mkdir()
    clip = spool / "cam1_clip.mp4"
    clip.write_bytes(b"payload")

    queue = UploadQueueManager(
        db_path=tmp_path / "queue.db",
        spool_dir=spool,
        backend=FakeBackend(),
        settings=SpoolSettings(worker_poll_seconds=1),
    )
    queue.enqueue(clip, "cam1", "Living Room", "2026-11-25", "motion_clip")

    orig_process = queue.process_one_now
    calls = 0

    async def flaky_process() -> bool:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise sqlite3.OperationalError("database is locked")
        return await orig_process()

    monkeypatch.setattr(queue, "process_one_now", flaky_process)

    with caplog.at_level(logging.ERROR):
        queue.start()
        for _ in range(40):
            if queue.get_stats().uploaded_total == 1:
                break
            await asyncio.sleep(0.1)
        await queue.stop()

    assert queue.get_stats().uploaded_total == 1
    assert any("Error in upload queue worker loop" in r.message for r in caplog.records)


def test_prune_uploaded_spool_catches_sqlite_error(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    queue = UploadQueueManager(
        db_path=tmp_path / "queue.db",
        spool_dir=tmp_path / "spool",
        backend=FakeBackend(),
        settings=SpoolSettings(retention_days=0),
    )

    def broken_connect():
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(queue, "_connect", broken_connect)
    with caplog.at_level(logging.ERROR):
        removed = queue.prune_uploaded_spool()

    assert removed == 0
    assert any("Error pruning uploaded spool" in r.message for r in caplog.records)


@pytest.mark.asyncio
async def test_prune_skipped_for_null_storage_backend(tmp_path: Path) -> None:
    spool = tmp_path / "spool"
    spool.mkdir()
    clip = spool / "local_only.mp4"
    clip.write_bytes(b"only local copy")

    queue = UploadQueueManager(
        db_path=tmp_path / "queue.db",
        spool_dir=spool,
        backend=NullStorageBackend(),
        settings=SpoolSettings(retention_days=0, max_spool_gb=0.000001),
    )
    queue.enqueue(clip, "cam1", "Living Room", "2026-11-25", "motion_clip")
    await queue.process_one_now()

    assert queue.get_stats().uploaded_total == 1
    assert queue.prune_uploaded_spool() == 0
    assert clip.exists()


@pytest.mark.asyncio
async def test_prune_marks_local_deleted_and_migrates_legacy_db(tmp_path: Path) -> None:
    db_path = tmp_path / "legacy_queue.db"
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            """
            CREATE TABLE uploads (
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
                notify_message_id INTEGER
            )
            """
        )
        conn.execute(
            """
            INSERT INTO uploads (
                local_path, cam_id, cam_name, date_folder, kind,
                status, attempts, next_retry_at, remote_id, created_at, uploaded_at
            ) VALUES (?, 'cam1', 'Living Room', '2026-11-20', 'motion_clip',
                      'uploaded', 0, 0, 'old_id', 100.0, 101.0)
            """,
            (str(tmp_path / "spool" / "already_gone.mp4"),),
        )
    conn.close()

    spool = tmp_path / "spool"
    spool.mkdir()
    clip = spool / "fresh.mp4"
    clip.write_bytes(b"video bytes")

    queue = UploadQueueManager(
        db_path=db_path,
        spool_dir=spool,
        backend=FakeBackend(),
        settings=SpoolSettings(retention_days=0),
    )
    queue.enqueue(clip, "cam1", "Living Room", "2026-11-26", "motion_clip")
    await queue.process_one_now()

    removed = queue.prune_uploaded_spool()
    assert removed == 1
    assert not clip.exists()
    assert queue.get_stats().uploaded_total == 2

    with queue._connect() as conn:
        rows = conn.execute("SELECT id, local_deleted FROM uploads ORDER BY id ASC").fetchall()
        assert [(r["id"], r["local_deleted"]) for r in rows] == [(1, 1), (2, 1)]

    # Second prune should find no unpruned rows and return 0
    assert queue.prune_uploaded_spool() == 0
