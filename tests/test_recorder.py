"""Unit tests for CameraRecorder ring freshness, pre+post capture, and 24/7 archival."""

from __future__ import annotations

import asyncio
import os
import time
from pathlib import Path

import pytest

from stasi.camera.recorder import CameraRecorder
from stasi.config import CameraConfig, RecordingMode, RecordingSettings


def _make_recorder(tmp_path: Path, pre: int = 4, post: int = 2) -> CameraRecorder:
    cam = CameraConfig(
        id="cam1",
        short_id="wg",
        name="Wintergarten",
        main_rtsp="rtsp://127.0.0.1/main",
        sub_rtsp="rtsp://127.0.0.1/sub",
    )
    rec_settings = RecordingSettings(
        default_mode=RecordingMode.PRE_POST,
        pre_seconds=pre,
        post_seconds=post,
        ring_segment_seconds=2,
        continuous_segment_seconds=60,
    )
    return CameraRecorder(
        cam=cam,
        rec_settings=rec_settings,
        ffmpeg_bin="ffmpeg",
        ram_dir=tmp_path / "ram",
        continuous_dir=tmp_path / "continuous",
    )


def _write_seg(ring_dir: Path, name: str, mtime: float, payload: bytes = b"x" * 2048) -> Path:
    ring_dir.mkdir(parents=True, exist_ok=True)
    p = ring_dir / name
    p.write_bytes(payload)
    os.utime(p, (mtime, mtime))
    return p


@pytest.mark.asyncio
async def test_stale_ring_segments_are_never_reused(tmp_path: Path) -> None:
    rec = _make_recorder(tmp_path)
    old_ts = time.time() - 3600.0  # 1 hour old (simulates hung ffmpeg from earlier)
    _write_seg(rec.ring_dir, "seg_1000_000001.ts", old_ts - 6.0)
    _write_seg(rec.ring_dir, "seg_1000_000002.ts", old_ts)

    out = tmp_path / "stale_out.mp4"
    res = await rec._capture_pre_post_clip(out)
    assert res is None
    assert not out.exists()


@pytest.mark.asyncio
async def test_ring_falls_back_if_no_post_segments_arrive(tmp_path: Path) -> None:
    rec = _make_recorder(tmp_path, pre=2, post=1)
    now = time.time()
    _write_seg(rec.ring_dir, "seg_2000_000001.ts", now - 2.0)

    # Speed up post deadline in test by monkeypatching sleep & time progression
    direct_called: list[int] = []

    async def fake_capture_pre_post(_out: Path):
        return None

    async def fake_direct(out: Path, dur: int) -> Path:
        direct_called.append(dur)
        out.write_bytes(b"y" * 2048)
        return out

    # Directly verify _capture_pre_post_clip returns None if stream stalls right at trigger
    orig_sleep = asyncio.sleep
    clock = [now]

    async def fast_sleep(_delay: float) -> None:
        clock[0] += 5.0
        await orig_sleep(0.01)

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr("stasi.camera.recorder.time.time", lambda: clock[0])
        mp.setattr("stasi.camera.recorder.asyncio.sleep", fast_sleep)
        res = await rec._capture_pre_post_clip(tmp_path / "stalled.mp4")
        assert res is None

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(rec, "_capture_pre_post_clip", fake_capture_pre_post)
        mp.setattr(rec, "record_direct_clip", fake_direct)
        final = await rec.record_motion_clip(tmp_path / "fallback.mp4")
        assert final.exists()
        assert direct_called == [1]


@pytest.mark.asyncio
async def test_live_pre_post_concatenates_pre_and_post_segments(tmp_path: Path) -> None:
    rec = _make_recorder(tmp_path, pre=4, post=2)
    now = time.time()
    _write_seg(rec.ring_dir, "seg_3000_000001.ts", now - 4.0)
    _write_seg(rec.ring_dir, "seg_3000_000002.ts", now - 1.0)

    concatenated_names: list[str] = []

    async def fake_concat(ts_files: list[Path], output_path: Path) -> bool:
        concatenated_names.extend(p.name for p in ts_files)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_bytes(b"z" * 4096)
        return True

    async def writer() -> None:
        await asyncio.sleep(0.15)
        _write_seg(rec.ring_dir, "seg_3000_000003.ts", time.time() + 2.5)

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(rec, "_concat_ts_files", fake_concat)
        writer_task = asyncio.create_task(writer())
        out = await rec._capture_pre_post_clip(tmp_path / "clip.mp4")
        await writer_task

    assert out is not None and out.exists()
    # 2 pre segments + 1 post segment in strict order
    assert concatenated_names == ["part_0000.ts", "part_0001.ts", "part_0002.ts"]


@pytest.mark.asyncio
async def test_continuous_flush_and_safe_pruning(tmp_path: Path) -> None:
    rec = _make_recorder(tmp_path)
    now = time.time()
    s1 = _write_seg(rec.ring_dir, "seg_4000_000001.ts", now - 120.0)
    s2 = _write_seg(rec.ring_dir, "seg_4000_000002.ts", now - 90.0)
    s3 = _write_seg(rec.ring_dir, "seg_4000_000003.ts", now - 5.0)

    # Before flush in CONTINUOUS mode, old unarchived segments are protected from pruning
    rec._prune_ring_segments(RecordingMode.CONTINUOUS, now=now)
    assert s1.exists() and s2.exists() and s3.exists()

    async def fake_concat(ts_files: list[Path], output_path: Path) -> bool:
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_bytes(b"m" * 4096)
        return True

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(rec, "_concat_ts_files", fake_concat)
        mp.setattr(rec, "_last_continuous_flush_ts", now - 300.0)
        mp4 = await rec._flush_continuous_batch(force=False)

    assert mp4 is not None and mp4.exists()
    # Now s1 & s2 are archived AND >60s old -> pruned from RAM; s3 is recent -> kept for Pre+Post!
    rec._prune_ring_segments(RecordingMode.CONTINUOUS, now=now)
    assert not s1.exists()
    assert not s2.exists()
    assert s3.exists()


def test_ring_cmd_uses_udp_by_default_and_respects_tcp_override(tmp_path: Path) -> None:
    rec_udp = _make_recorder(tmp_path)
    cmd_udp = rec_udp._build_ring_cmd(1234)
    assert "-rtsp_transport" in cmd_udp
    assert cmd_udp[cmd_udp.index("-rtsp_transport") + 1] == "udp"
    assert "-buffer_size" in cmd_udp

    cam_tcp = CameraConfig(
        id="cam2",
        short_id="off",
        name="Office",
        main_rtsp="rtsp://127.0.0.1/main",
        sub_rtsp="rtsp://127.0.0.1/sub",
        rtsp_transport="tcp",
    )
    rec_tcp = CameraRecorder(
        cam=cam_tcp,
        rec_settings=RecordingSettings(),
        ffmpeg_bin="ffmpeg",
        ram_dir=tmp_path / "ram",
        continuous_dir=tmp_path / "cont",
        rtsp_transport="udp",
    )
    cmd_tcp = rec_tcp._build_ring_cmd(1234)
    assert cmd_tcp[cmd_tcp.index("-rtsp_transport") + 1] == "tcp"
    assert "-buffer_size" not in cmd_tcp


@pytest.mark.asyncio
async def test_manual_snapshot_prefers_live_ring_over_third_rtsp_connection(tmp_path: Path) -> None:
    rec = _make_recorder(tmp_path)
    out = tmp_path / "snap.jpg"
    ring_called = False
    rtsp_called = False

    async def fake_ring(path: Path) -> Path:
        nonlocal ring_called
        ring_called = True
        path.write_bytes(b"\xff\xd8\xff\xd9")
        return path

    async def fake_run_ffmpeg(_cmd: list[str], _timeout: float) -> tuple[int, str]:
        nonlocal rtsp_called
        rtsp_called = True
        return 1, "should not be called"

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(rec, "_capture_snapshot_from_ring", fake_ring)
        mp.setattr("stasi.camera.recorder._run_ffmpeg", fake_run_ffmpeg)
        result = await rec.capture_snapshot(out)

    assert result == out
    assert ring_called is True
    assert rtsp_called is False


@pytest.mark.asyncio
async def test_snapshot_skips_second_rtsp_url_when_camera_rejects_connection(tmp_path: Path) -> None:
    rec = _make_recorder(tmp_path)
    rec._mode = RecordingMode.POST_ONLY
    calls: list[list[str]] = []

    async def fake_run_ffmpeg(cmd: list[str], timeout: float) -> tuple[int, str]:
        assert timeout >= 12.0
        calls.append(cmd)
        return 183, "Error opening input: Invalid data found when processing input"

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr("stasi.camera.recorder._run_ffmpeg", fake_run_ffmpeg)
        with pytest.raises(RuntimeError):
            await rec.capture_snapshot(tmp_path / "snap.jpg", prefer_ring=False)

    # Must NOT immediately hammer sub_rtsp on the same wedged/full :554 daemon
    assert len(calls) == 1


@pytest.mark.asyncio
async def test_post_only_single_session_captures_snapshot_then_clip(tmp_path: Path) -> None:
    rec = _make_recorder(tmp_path, pre=4, post=2)
    rec._mode = RecordingMode.POST_ONLY
    snap_path = tmp_path / "event_snap.jpg"
    clip_path = tmp_path / "event_clip.mp4"

    spawned_cmds: list[tuple[str, ...]] = []
    allow_clip_finish = asyncio.Event()

    class FakeProc:
        def __init__(self, snap_tmp: Path, out_clip: Path) -> None:
            self.returncode: int | None = None
            self.stderr = asyncio.StreamReader()
            self._snap_tmp = snap_tmp
            self._out_clip = out_clip
            self._writer = asyncio.create_task(self._produce())

        async def _produce(self) -> None:
            await asyncio.sleep(0.05)
            # Valid SOI..EOI JPEG frame written early while clip continues
            self._snap_tmp.write_bytes(b"\xff\xd8" + (b"\x00" * 400) + b"\xff\xd9")
            await allow_clip_finish.wait()
            self._out_clip.write_bytes(b"M" * 4096)
            self.returncode = 0
            self.stderr.feed_eof()

        async def communicate(self) -> tuple[bytes, bytes]:
            await self._writer
            return b"", b""

    async def fake_exec(*cmd: str, **_kwargs) -> FakeProc:
        spawned_cmds.append(cmd)
        snap_tmp_arg = Path(cmd[cmd.index("-update") + 5])
        clip_arg = Path(cmd[-1])
        return FakeProc(snap_tmp_arg, clip_arg)

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr("stasi.camera.recorder.asyncio.create_subprocess_exec", fake_exec)
        finish_clip = await rec.start_post_only_event(snap_path, clip_path, duration_seconds=2)
        # Snapshot is ready on disk BEFORE the clip finishes, using only ONE ffmpeg RTSP process!
        assert snap_path.exists()
        assert not clip_path.exists()
        assert len(spawned_cmds) == 1

        allow_clip_finish.set()
        final_clip = await finish_clip()
        assert final_clip == clip_path
        assert clip_path.exists()
        assert len(spawned_cmds) == 1
