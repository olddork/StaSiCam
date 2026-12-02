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

    async def fake_capture_pre_post(_out: Path, **_kwargs):
        return None

    async def fake_direct(out: Path, dur: int, **_kwargs) -> Path:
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

    async def fake_concat(ts_files: list[Path], output_path: Path, **_kwargs) -> bool:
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

    async def fake_run_ffmpeg(_cmd: list[str], timeout: float) -> tuple[int, str]:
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


@pytest.mark.asyncio
async def test_post_only_dynamic_motion_extends_until_quiet_and_stops_cleanly(tmp_path: Path) -> None:
    rec = _make_recorder(tmp_path, pre=4, post=2)
    rec._mode = RecordingMode.POST_ONLY
    snap_path = tmp_path / "dyn_snap.jpg"
    clip_path = tmp_path / "dyn_clip.mp4"

    clock = [1000.0]
    latest_motion = [1000.0]
    stop_signals: list[str] = []
    spawned_cmds: list[tuple[str, ...]] = []

    class FakeDynProc:
        def __init__(self, snap_tmp: Path, out_clip: Path) -> None:
            self.returncode: int | None = None
            self.stderr = asyncio.StreamReader()
            self._out_clip = out_clip
            snap_tmp.write_bytes(b"\xff\xd8" + (b"\x00" * 400) + b"\xff\xd9")

        def send_signal(self, sig: int) -> None:
            stop_signals.append(f"sig:{sig}")

        def terminate(self) -> None:
            stop_signals.append("terminate")

        async def wait(self) -> int:
            # Once a single stop signal arrives, simulate ffmpeg 6.1.1 writing moov + RTSP TEARDOWN (rc=255)
            if stop_signals:
                self._out_clip.write_bytes(b"\x00\x00\x00\x18ftypmp42moov" + (b"V" * 2048))
                self.returncode = 255
                self.stderr.feed_eof()
                return 255
            clock[0] += 1.0
            # Simulate ongoing person movement up to t=1004.0 (4s past initial trigger)
            if clock[0] <= 1004.0:
                latest_motion[0] = clock[0]
            await asyncio.sleep(0.005)
            raise asyncio.TimeoutError

    async def fake_exec(*cmd: str, **_kwargs) -> FakeDynProc:
        spawned_cmds.append(cmd)
        snap_tmp_arg = Path(cmd[cmd.index("-update") + 5])
        clip_arg = Path(cmd[-1])
        return FakeDynProc(snap_tmp_arg, clip_arg)

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr("stasi.camera.recorder.asyncio.create_subprocess_exec", fake_exec)
        mp.setattr("stasi.camera.recorder.time.time", lambda: clock[0])
        finish_clip = await rec.start_post_only_event(
            snap_path,
            clip_path,
            duration_seconds=2,
            max_duration_seconds=30,
            last_motion_ts_fn=lambda: latest_motion[0],
        )
        assert snap_path.exists()
        # Must use -nostdin + single SIGINT/terminate (never 'q' + SIGINT double-interrupt!)
        assert "-nostdin" in spawned_cmds[0]
        assert spawned_cmds[0][spawned_cmds[0].index("-t") + 1] == "30"

        final_clip = await finish_clip()
        assert final_clip == clip_path
        # Must NOT stop at t=1002 (initial post=2s); must extend until t=1006 (latest_motion 1004 + 2s quiet)
        assert clock[0] >= 1006.0
        assert len(stop_signals) == 1


@pytest.mark.asyncio
async def test_pre_post_dynamic_motion_extends_ring_collection(tmp_path: Path) -> None:
    rec = _make_recorder(tmp_path, pre=2, post=2)
    clock = [2000.0]
    latest_motion = [2000.0]
    _write_seg(rec.ring_dir, "seg_5000_000001.ts", 1999.0)

    concatenated_count = 0

    async def fake_concat(ts_files: list[Path], output_path: Path, **_kwargs) -> bool:
        nonlocal concatenated_count
        concatenated_count = len(ts_files)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_bytes(b"z" * 4096)
        return True

    orig_sleep = asyncio.sleep
    step = [0]

    async def fake_sleep(_delay: float) -> None:
        step[0] += 1
        clock[0] += 2.0
        idx = step[0] + 1
        _write_seg(rec.ring_dir, f"seg_5000_{idx:06d}.ts", clock[0])
        # Keep moving through t=2004 (so quiet target becomes 2004 + 2 = 2006)
        if clock[0] <= 2004.0:
            latest_motion[0] = clock[0]
        await orig_sleep(0.005)

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(rec, "_concat_ts_files", fake_concat)
        mp.setattr("stasi.camera.recorder.time.time", lambda: clock[0])
        mp.setattr("stasi.camera.recorder.asyncio.sleep", fake_sleep)
        out = await rec._capture_pre_post_clip(
            tmp_path / "extended_ring.mp4",
            last_motion_ts_fn=lambda: latest_motion[0],
        )

    assert out is not None and out.exists()
    assert clock[0] >= 2006.0
    # 1 pre segment + 3 post segments (t=2002, 2004, 2006)
    assert concatenated_count == 4


@pytest.mark.asyncio
async def test_worker_ignores_sustain_when_idle_and_measures_cooldown_from_clip_end(
    tmp_path: Path,
) -> None:
    from stasi.camera.motion import MotionResult
    from stasi.camera.worker import CameraWorker, MotionAlertEvent
    from stasi.config import MotionConfig, RuntimeStateStore

    cam = CameraConfig(
        id="cam1",
        short_id="wg",
        name="Wintergarten",
        main_rtsp="rtsp://127.0.0.1/main",
        sub_rtsp="rtsp://127.0.0.1/sub",
        recording_mode=RecordingMode.POST_ONLY,
        motion=MotionConfig(cooldown_seconds=5),
    )
    alerts: list[MotionAlertEvent] = []

    async def on_alert(ev: MotionAlertEvent) -> None:
        alerts.append(ev)

    worker = CameraWorker(
        cam_cfg=cam,
        rec_settings=RecordingSettings(default_mode=RecordingMode.POST_ONLY, post_seconds=10, max_clip_seconds=60),
        ffmpeg_bin="ffmpeg",
        spool_dir=tmp_path / "spool",
        ram_dir=tmp_path / "ram",
        continuous_dir=tmp_path / "cont",
        state_store=RuntimeStateStore(tmp_path / "state.json"),
        on_motion_alert=on_alert,
    )

    release_clip = asyncio.Event()

    async def fake_start_post_only(snap_path: Path, clip_path: Path, **_kwargs):
        snap_path.parent.mkdir(parents=True, exist_ok=True)
        snap_path.write_bytes(b"\xff\xd8\xff\xd9")

        async def _finish() -> Path:
            await release_clip.wait()
            clip_path.write_bytes(b"C" * 2048)
            return clip_path

        return _finish

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(worker.recorder, "start_post_only_event", fake_start_post_only)

        # 1. Sustain-only frame while idle MUST NOT trigger an alert
        await worker._handle_motion_frame(
            MotionResult(triggered=False, sustained=True, changed_percent=1.8, timestamp=100.0)
        )
        assert len(alerts) == 0

        # 2. Full trigger starts Event 1
        await worker._handle_motion_frame(
            MotionResult(triggered=True, sustained=True, changed_percent=12.0, timestamp=101.0)
        )
        assert len(alerts) == 1
        assert worker._active_motion_ts == 101.0

        # 3. Sustain-only frame while Event 1 is active extends _active_motion_ts without a 2nd alert
        await worker._handle_motion_frame(
            MotionResult(triggered=False, sustained=True, changed_percent=1.6, timestamp=118.0)
        )
        assert len(alerts) == 1
        assert worker._active_motion_ts == 118.0

        # Finish clip at fake wall clock t=130.0 -> cooldown applies until t=135.0
        mp.setattr("stasi.camera.worker.time.time", lambda: 130.0)
        release_clip.set()
        await alerts[0].clip_task
        assert not worker._handling_event

        # 4. Trigger 3s after clip end (t=133.0 < 130+5) is suppressed by post-clip cooldown
        await worker._handle_motion_frame(
            MotionResult(triggered=True, sustained=True, changed_percent=9.0, timestamp=133.0)
        )
        assert len(alerts) == 1

        # 5. Trigger 6s after clip end (t=136.0 >= 130+5) immediately starts Event 2!
        await worker._handle_motion_frame(
            MotionResult(triggered=True, sustained=True, changed_percent=9.0, timestamp=136.0)
        )
        assert len(alerts) == 2
        await alerts[1].clip_task


@pytest.mark.asyncio
async def test_worker_backs_off_on_rtsp_failure_and_wakes_motion_on_manual_snapshot(
    tmp_path: Path,
) -> None:
    from stasi.camera.motion import MotionResult
    from stasi.camera.worker import CameraWorker, MotionAlertEvent
    from stasi.config import MotionConfig, RuntimeStateStore

    cam = CameraConfig(
        id="cam1",
        short_id="wg",
        name="Wintergarten",
        main_rtsp="rtsp://127.0.0.1/main",
        sub_rtsp="rtsp://127.0.0.1/sub",
        recording_mode=RecordingMode.POST_ONLY,
        motion=MotionConfig(cooldown_seconds=5),
    )
    alerts: list[MotionAlertEvent] = []

    async def on_alert(ev: MotionAlertEvent) -> None:
        alerts.append(ev)

    worker = CameraWorker(
        cam_cfg=cam,
        rec_settings=RecordingSettings(default_mode=RecordingMode.POST_ONLY),
        ffmpeg_bin="ffmpeg",
        spool_dir=tmp_path / "spool",
        ram_dir=tmp_path / "ram",
        continuous_dir=tmp_path / "cont",
        state_store=RuntimeStateStore(tmp_path / "state.json"),
        on_motion_alert=on_alert,
    )

    attempts = [0]
    should_fail = [True]

    async def flaky_post_only(snap_path: Path, clip_path: Path, **_kwargs):
        attempts[0] += 1
        if should_fail[0]:
            raise RuntimeError("[cam1] Snapshot failed: Invalid data found when processing input")
        snap_path.parent.mkdir(parents=True, exist_ok=True)
        snap_path.write_bytes(b"\xff\xd8\xff\xd9")

        async def _finish() -> Path:
            clip_path.write_bytes(b"K" * 2048)
            return clip_path

        return _finish

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(worker.recorder, "start_post_only_event", flaky_post_only)
        mp.setattr("stasi.camera.worker.time.time", lambda: 500.0)

        # 1. First RTSP rejection triggers 60s backoff (until t=560.0)
        await worker._handle_motion_frame(
            MotionResult(triggered=True, sustained=True, changed_percent=8.0, timestamp=500.0)
        )
        assert attempts[0] == 1
        assert len(alerts) == 0

        # 2. Motion 6s and 30s later MUST NOT hammer the wedged RTSP server!
        for ts in (506.0, 515.0, 540.0, 559.0):
            await worker._handle_motion_frame(
                MotionResult(triggered=True, sustained=True, changed_percent=8.0, timestamp=ts)
            )
        assert attempts[0] == 1

        # 3. Once 60s backoff expires (t=561.0) and camera recovered, capture succeeds & resets backoff
        should_fail[0] = False
        mp.setattr("stasi.camera.worker.time.time", lambda: 561.0)
        await worker._handle_motion_frame(
            MotionResult(triggered=True, sustained=True, changed_percent=8.0, timestamp=561.0)
        )
        assert attempts[0] == 2
        assert len(alerts) == 1
        await alerts[0].clip_task
        assert worker._consecutive_clip_failures == 0

    # 4. Manual snapshot while motion_runner.online is False wakes motion reconnect immediately
    woke = [False]

    async def fake_snap(path: Path, prefer_ring: bool = True) -> Path:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"\xff\xd8\xff\xd9")
        return path

    with pytest.MonkeyPatch.context() as mp:
        worker.motion_runner.online = False
        mp.setattr(worker.recorder, "capture_snapshot", fake_snap)
        mp.setattr(worker.motion_runner, "wake_reconnect", lambda: woke.__setitem__(0, True))
        await worker.take_snapshot()
        assert woke[0] is True


@pytest.mark.asyncio
async def test_post_only_flags_premature_camera_stream_eof_and_notifies_error(tmp_path: Path) -> None:
    errors: list[str] = []
    cam = CameraConfig(
        id="cam1",
        short_id="wg",
        name="Wintergarten",
        main_rtsp="rtsp://127.0.0.1/main",
        sub_rtsp="rtsp://127.0.0.1/sub",
    )
    rec = CameraRecorder(
        cam=cam,
        rec_settings=RecordingSettings(default_mode=RecordingMode.POST_ONLY, post_seconds=10, max_clip_seconds=60),
        ffmpeg_bin="ffmpeg",
        ram_dir=tmp_path / "ram",
        continuous_dir=tmp_path / "cont",
        on_error=errors.append,
    )
    snap_path = tmp_path / "short_snap.jpg"
    clip_path = tmp_path / "short_clip.mp4"
    clock = [3000.0]

    class PrematureEofProc:
        def __init__(self, snap_tmp: Path, out_clip: Path) -> None:
            self.returncode: int | None = None
            self.stderr = asyncio.StreamReader()
            self._out_clip = out_clip
            snap_tmp.write_bytes(b"\xff\xd8" + (b"\x00" * 400) + b"\xff\xd9")

        async def wait(self) -> int:
            # Simulate camera dropping TCP stream after 0.4s with valid MP4 header (rc=0)
            clock[0] += 0.4
            self._out_clip.write_bytes(b"\x00\x00\x00\x18ftypmp42moov" + (b"X" * 2048))
            self.returncode = 0
            self.stderr.feed_eof()
            return 0

    async def fake_exec(*cmd: str, **_kwargs) -> PrematureEofProc:
        snap_tmp_arg = Path(cmd[cmd.index("-update") + 5])
        clip_arg = Path(cmd[-1])
        return PrematureEofProc(snap_tmp_arg, clip_arg)

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr("stasi.camera.recorder.asyncio.create_subprocess_exec", fake_exec)
        mp.setattr("stasi.camera.recorder.time.time", lambda: clock[0])
        finish_clip = await rec.start_post_only_event(
            snap_path,
            clip_path,
            duration_seconds=10,
            max_duration_seconds=60,
            last_motion_ts_fn=lambda: 3000.0,
        )
        out = await finish_clip()

    assert out == clip_path
    assert rec.last_clip_truncated is True
    assert len(errors) == 1
    assert "cut short" in errors[0]


@pytest.mark.asyncio
async def test_worker_live_switches_between_mediamtx_proxy_and_direct_udp(tmp_path: Path) -> None:
    from stasi.camera.mediamtx import MediaMTXClient
    from stasi.camera.recorder import build_rtsp_input_args
    from stasi.camera.worker import CameraWorker, MotionAlertEvent
    from stasi.config import RuntimeStateStore

    cam = CameraConfig(
        id="cam1",
        short_id="wg",
        name="Wintergarten",
        main_rtsp="rtsp://192.168.1.10:554/main",
        sub_rtsp="rtsp://192.168.1.10:554/sub",
        recording_mode=RecordingMode.POST_ONLY,
    )

    async def noop(_ev: MotionAlertEvent) -> None:
        pass

    mtx = MediaMTXClient(api_url="http://127.0.0.1:9997", rtsp_base="rtsp://127.0.0.1:8554")
    api_calls: list[tuple[str, str]] = []

    def fake_req(method: str, path: str, payload=None, timeout: float = 3.0) -> tuple[int, str]:
        api_calls.append((method, path))
        if method == "PATCH":
            return 404, "not found"
        return 200, '{"status":"ok"}'

    mtx._request_sync = fake_req  # type: ignore[method-assign]
    state = RuntimeStateStore(tmp_path / "state.json")
    worker = CameraWorker(
        cam_cfg=cam,
        rec_settings=RecordingSettings(default_mode=RecordingMode.POST_ONLY),
        ffmpeg_bin="ffmpeg",
        spool_dir=tmp_path / "spool",
        ram_dir=tmp_path / "ram",
        continuous_dir=tmp_path / "cont",
        state_store=state,
        on_motion_alert=noop,
        rtsp_transport="udp",
        mediamtx=mtx,
    )

    # 1. Switch Direct UDP -> Proxy: registers cam1_main + cam1_sub and points ffmpeg at 127.0.0.1:8554 over TCP
    await worker.set_rtsp_transport("proxy")
    assert worker.rtsp_transport == "proxy"
    assert worker.recorder.main_rtsp == "rtsp://127.0.0.1:8554/cam1_main"
    assert worker.motion_runner.rtsp_url == "rtsp://127.0.0.1:8554/cam1_sub"
    assert ("POST", "/v3/config/paths/add/cam1_main") in api_calls
    assert ("POST", "/v3/config/paths/add/cam1_sub") in api_calls
    assert state.get_camera_state("cam1")["rtsp_transport"] == "proxy"
    assert build_rtsp_input_args("proxy")[1] == "tcp"

    # 2. Switch Proxy -> Direct UDP: deletes MediaMTX paths (frees camera slots!) & restores camera URLs
    api_calls.clear()
    await worker.set_rtsp_transport("udp")
    assert worker.rtsp_transport == "udp"
    assert worker.recorder.main_rtsp == "rtsp://192.168.1.10:554/main"
    assert worker.motion_runner.rtsp_url == "rtsp://192.168.1.10:554/sub"
    assert ("DELETE", "/v3/config/paths/delete/cam1_main") in api_calls
    assert ("DELETE", "/v3/config/paths/delete/cam1_sub") in api_calls
    assert state.get_camera_state("cam1")["rtsp_transport"] == "udp"


def test_audio_fix_modes_build_expected_ffmpeg_args(tmp_path: Path) -> None:
    rec_default = _make_recorder(tmp_path)
    cmd_default = rec_default._build_ring_cmd(100)
    assert "-af" in cmd_default
    assert cmd_default[cmd_default.index("-af") + 1] == "aselect='not(mod(n,2))',asetrate=16000,asetpts=N/SR/TB"

    rec_default.cam.audio_fix = "none"
    cmd_none = rec_default._build_ring_cmd(101)
    assert "-af" not in cmd_none
    assert "-c:a" in cmd_none and cmd_none[cmd_none.index("-c:a") + 1] == "aac"

    rec_default.cam.audio_fix = "mute"
    cmd_mute = rec_default._build_ring_cmd(102)
    assert "-an" in cmd_mute
    assert "-c:a" not in cmd_mute


@pytest.mark.asyncio
async def test_manual_clip_in_pre_post_skips_past_pre_segment_and_trims_to_requested_duration(
    tmp_path: Path,
) -> None:
    rec = _make_recorder(tmp_path, pre=6, post=10)
    clock = [5000.0]
    # Existing completed ring segments from before the user tapped "Clip (15s)"
    _write_seg(rec.ring_dir, "seg_9000_000001.ts", 4991.0)
    _write_seg(rec.ring_dir, "seg_9000_000002.ts", 4997.0)

    captured_cmds: list[list[str]] = []

    async def fake_run_ffmpeg(cmd: list[str], timeout: float) -> tuple[int, str]:
        captured_cmds.append(cmd)
        out = Path(cmd[-1])
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_bytes(b"M" * 4096)
        return 0, ""

    orig_sleep = asyncio.sleep
    # Realistic 6s camera GOP closing times after seg_000002 closed at t=4997.0: 5003, 5009, 5015
    close_times = [5003.0, 5009.0, 5015.0, 5021.0]
    step = [0]

    async def fake_sleep(_delay: float) -> None:
        idx = step[0]
        step[0] += 1
        clock[0] = close_times[idx]
        _write_seg(rec.ring_dir, f"seg_9000_{idx + 3:06d}.ts", clock[0])
        await orig_sleep(0.005)

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr("stasi.camera.recorder._run_ffmpeg", fake_run_ffmpeg)
        mp.setattr("stasi.camera.recorder.time.time", lambda: clock[0])
        mp.setattr("stasi.camera.recorder.asyncio.sleep", fake_sleep)
        out = await rec.record_manual_or_direct_clip(tmp_path / "manual_15s.mp4", duration_seconds=15)

    assert out.exists()
    assert len(captured_cmds) == 1
    cmd = captured_cmds[0]
    # Must trim output precisely to requested 15.00s and only concat newly arriving segments (3 x 6s = 18s -> trimmed to 15s)
    assert "-t" in cmd
    assert cmd[cmd.index("-t") + 1] == "15.00"
    concat_arg = cmd[cmd.index("-i") + 1]
    assert concat_arg.startswith("concat:")
    parts = concat_arg[len("concat:") :].split("|")
    assert len(parts) == 3


@pytest.mark.asyncio
async def test_mode_switch_flushes_leaving_continuous_and_not_entering_continuous(
    tmp_path: Path,
) -> None:
    rec = _make_recorder(tmp_path)
    flush_calls: list[bool] = []

    async def fake_flush(force: bool = False):
        flush_calls.append(force)
        return None

    async def fake_bg_loop(_mode: RecordingMode) -> None:
        await rec._stop_bg.wait()

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(rec, "_flush_continuous_batch", fake_flush)
        mp.setattr(rec, "_background_loop", fake_bg_loop)

        # Start in PRE_POST, then switch into CONTINUOUS -> must NOT flush PRE_POST ring
        await rec.start(RecordingMode.PRE_POST)
        await rec.start(RecordingMode.CONTINUOUS)
        assert flush_calls == []

        # Switch away from CONTINUOUS -> POST_ONLY -> MUST flush continuous footage
        await rec.start(RecordingMode.POST_ONLY)
        assert flush_calls == [True]

        # Re-enter CONTINUOUS and switch to PRE_POST -> MUST flush continuous footage
        await rec.start(RecordingMode.CONTINUOUS)
        assert flush_calls == [True]
        await rec.start(RecordingMode.PRE_POST)
        assert flush_calls == [True, True]

        await rec.stop()


def test_ring_prune_cap_scales_with_ring_segment_seconds(tmp_path: Path) -> None:
    cam = CameraConfig(
        id="cam1",
        short_id="wg",
        name="Wintergarten",
        main_rtsp="rtsp://127.0.0.1/main",
        sub_rtsp="rtsp://127.0.0.1/sub",
    )
    # 100s / 1s * 2 = 200 (distinct from the old hardcoded /2 == 100 -> max 120)
    rec = CameraRecorder(
        cam=cam,
        rec_settings=RecordingSettings(
            default_mode=RecordingMode.CONTINUOUS,
            ring_segment_seconds=1,
            continuous_segment_seconds=100,
        ),
        ffmpeg_bin="ffmpeg",
        ram_dir=tmp_path / "ram",
        continuous_dir=tmp_path / "continuous",
    )
    now = 10_000.0
    old_mtime = now - 500.0  # Older than keep_window

    # 180 unarchived segments < cap of 200 -> all preserved
    for idx in range(1, 181):
        _write_seg(rec.ring_dir, f"seg_6000_{idx:06d}.ts", old_mtime + idx * 0.01)
    rec._prune_ring_segments(RecordingMode.CONTINUOUS, now=now)
    assert len(list(rec.ring_dir.glob("seg_*.ts"))) == 180

    # Add 30 more (210 total) -> oldest 10 pruned, newest 200 kept
    for idx in range(181, 211):
        _write_seg(rec.ring_dir, f"seg_6000_{idx:06d}.ts", old_mtime + idx * 0.01)
    rec._prune_ring_segments(RecordingMode.CONTINUOUS, now=now)
    remaining = sorted(p.name for p in rec.ring_dir.glob("seg_*.ts"))
    assert len(remaining) == 200
    assert remaining[0] == "seg_6000_000011.ts"
    assert remaining[-1] == "seg_6000_000210.ts"


def test_worker_falls_back_on_invalid_saved_mode_and_sensitivity(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    import json
    import logging

    from stasi.camera.worker import CameraWorker, MotionAlertEvent
    from stasi.config import MotionConfig, RuntimeStateStore, Sensitivity

    state_file = tmp_path / "state.json"
    state_file.write_text(
        json.dumps(
            {
                "cam1": {
                    "recording_mode": "not_a_real_mode",
                    "sensitivity": "ultra_invalid",
                    "muted_until_ts": "bad_float",
                }
            }
        ),
        encoding="utf-8",
    )
    cam = CameraConfig(
        id="cam1",
        short_id="wg",
        name="Wintergarten",
        main_rtsp="rtsp://127.0.0.1/main",
        sub_rtsp="rtsp://127.0.0.1/sub",
        recording_mode=RecordingMode.POST_ONLY,
        motion=MotionConfig(sensitivity=Sensitivity.LOW),
    )

    async def noop(_ev: MotionAlertEvent) -> None:
        pass

    with caplog.at_level(logging.WARNING):
        worker = CameraWorker(
            cam_cfg=cam,
            rec_settings=RecordingSettings(default_mode=RecordingMode.PRE_POST),
            ffmpeg_bin="ffmpeg",
            spool_dir=tmp_path / "spool",
            ram_dir=tmp_path / "ram",
            continuous_dir=tmp_path / "cont",
            state_store=RuntimeStateStore(state_file),
            on_motion_alert=noop,
        )

    assert worker._initial_mode == RecordingMode.POST_ONLY
    assert worker.recording_mode == RecordingMode.POST_ONLY
    assert worker.sensitivity == Sensitivity.LOW
    assert any("invalid saved recording_mode" in rec.message for rec in caplog.records)
    assert any("invalid saved sensitivity" in rec.message for rec in caplog.records)


@pytest.mark.asyncio
async def test_worker_cancels_clip_task_when_alert_delivery_fails_without_capture_backoff(
    tmp_path: Path,
) -> None:
    from stasi.camera.motion import MotionResult
    from stasi.camera.worker import CameraWorker, MotionAlertEvent
    from stasi.config import MotionConfig, RuntimeStateStore

    cam = CameraConfig(
        id="cam1",
        short_id="wg",
        name="Wintergarten",
        main_rtsp="rtsp://127.0.0.1/main",
        sub_rtsp="rtsp://127.0.0.1/sub",
        recording_mode=RecordingMode.POST_ONLY,
        motion=MotionConfig(cooldown_seconds=5),
    )
    seen_clip_tasks: list[asyncio.Task[Path | None]] = []
    finish_cancelled = asyncio.Event()

    async def failing_alert(ev: MotionAlertEvent) -> None:
        seen_clip_tasks.append(ev.clip_task)
        await asyncio.sleep(0)
        raise RuntimeError("Telegram send_photo failed")

    worker = CameraWorker(
        cam_cfg=cam,
        rec_settings=RecordingSettings(default_mode=RecordingMode.POST_ONLY),
        ffmpeg_bin="ffmpeg",
        spool_dir=tmp_path / "spool",
        ram_dir=tmp_path / "ram",
        continuous_dir=tmp_path / "cont",
        state_store=RuntimeStateStore(tmp_path / "state.json"),
        on_motion_alert=failing_alert,
    )

    async def fake_start_post_only(snap_path: Path, _clip_path: Path, **_kwargs):
        snap_path.parent.mkdir(parents=True, exist_ok=True)
        snap_path.write_bytes(b"\xff\xd8\xff\xd9")

        async def _finish() -> Path:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                finish_cancelled.set()
                raise
            raise AssertionError("unreachable")

        return _finish

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(worker.recorder, "start_post_only_event", fake_start_post_only)
        await worker._handle_motion_frame(
            MotionResult(triggered=True, sustained=True, changed_percent=12.0, timestamp=200.0)
        )

    assert len(seen_clip_tasks) == 1
    assert seen_clip_tasks[0].cancelled()
    assert finish_cancelled.is_set()
    assert worker._handling_event is False
    assert worker._consecutive_clip_failures == 0
    assert worker._failure_backoff_until_ts == 0.0
    assert worker.recent_error_summary(600.0)[0] == 0


def test_worker_is_healthy_requires_motion_and_fresh_ring_in_ring_modes(tmp_path: Path) -> None:
    from stasi.camera.worker import CameraWorker, MotionAlertEvent
    from stasi.config import MotionConfig, RuntimeStateStore

    async def noop(_ev: MotionAlertEvent) -> None:
        pass

    for mode in (RecordingMode.PRE_POST, RecordingMode.CONTINUOUS):
        cam = CameraConfig(
            id=f"cam_{mode.value}",
            short_id=mode.value[:4],
            name="Test",
            main_rtsp="rtsp://127.0.0.1/main",
            sub_rtsp="rtsp://127.0.0.1/sub",
            recording_mode=mode,
            motion=MotionConfig(enabled=True),
        )
        worker = CameraWorker(
            cam_cfg=cam,
            rec_settings=RecordingSettings(default_mode=mode),
            ffmpeg_bin="ffmpeg",
            spool_dir=tmp_path / "spool",
            ram_dir=tmp_path / "ram",
            continuous_dir=tmp_path / "cont",
            state_store=RuntimeStateStore(tmp_path / f"state_{mode.value}.json"),
            on_motion_alert=noop,
        )

        # Motion online alone is NOT healthy when ring is empty/stale
        worker.motion_runner.online = True
        assert worker.is_healthy is False

        # Fresh ring + motion online -> healthy
        _write_seg(worker.recorder.ring_dir, "seg_1000_000001.ts", time.time())
        assert worker.is_healthy is True

        # Ring fresh but motion offline -> NOT healthy
        worker.motion_runner.online = False
        assert worker.is_healthy is False

    # POST_ONLY only requires motion_runner.online
    post_cam = CameraConfig(
        id="cam_post",
        short_id="post",
        name="PostOnly",
        main_rtsp="rtsp://127.0.0.1/main",
        sub_rtsp="rtsp://127.0.0.1/sub",
        recording_mode=RecordingMode.POST_ONLY,
    )
    post_worker = CameraWorker(
        cam_cfg=post_cam,
        rec_settings=RecordingSettings(default_mode=RecordingMode.POST_ONLY),
        ffmpeg_bin="ffmpeg",
        spool_dir=tmp_path / "spool",
        ram_dir=tmp_path / "ram",
        continuous_dir=tmp_path / "cont",
        state_store=RuntimeStateStore(tmp_path / "state_post.json"),
        on_motion_alert=noop,
    )
    post_worker.motion_runner.online = True
    assert post_worker.is_healthy is True


@pytest.mark.asyncio
async def test_worker_clock_sync_runs_on_fresh_boot_and_throttles_24h_or_drift(
    tmp_path: Path,
) -> None:
    from stasi.camera.worker import CLOCK_SYNC_INTERVAL_SECONDS, CameraWorker, MotionAlertEvent
    from stasi.config import PTZConfig, RuntimeStateStore

    cam = CameraConfig(
        id="cam1",
        short_id="wg",
        name="Wintergarten",
        main_rtsp="rtsp://127.0.0.1/main",
        sub_rtsp="rtsp://127.0.0.1/sub",
        ptz=PTZConfig(type="onvif_soap", host="192.168.1.50", port=8899),
    )

    async def noop(_ev: MotionAlertEvent) -> None:
        pass

    worker = CameraWorker(
        cam_cfg=cam,
        rec_settings=RecordingSettings(default_mode=RecordingMode.POST_ONLY),
        ffmpeg_bin="ffmpeg",
        spool_dir=tmp_path / "spool",
        ram_dir=tmp_path / "ram",
        continuous_dir=tmp_path / "cont",
        state_store=RuntimeStateStore(tmp_path / "state.json"),
        on_motion_alert=noop,
    )
    assert worker._last_clock_sync_ts is None

    sync_calls = 0

    async def fake_sync_clock() -> bool:
        nonlocal sync_calls
        sync_calls += 1
        worker.ptz._clock_offset = 0.0  # type: ignore[attr-defined]
        return True

    mono_now = [12.0]  # Fresh boot (<60s monotonic uptime)
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(worker.ptz, "sync_clock", fake_sync_clock)
        mp.setattr("stasi.camera.worker.time.monotonic", lambda: mono_now[0])

        # 1. Fresh boot (<60s uptime) syncs immediately
        worker._on_stream_status(True)
        await asyncio.gather(*list(worker._bg_tasks))
        assert sync_calls == 1

        # 2. Reconnect 5 minutes later (<24h, no drift) is throttled
        mono_now[0] = 312.0
        worker._on_stream_status(False)
        worker._on_stream_status(True)
        await asyncio.gather(*list(worker._bg_tasks))
        assert sync_calls == 1

        # 3. Reconnect with large clock drift triggers sync even before 24h
        mono_now[0] = 600.0
        worker.ptz._clock_offset = 45.0  # type: ignore[attr-defined]
        worker._on_stream_status(False)
        worker._on_stream_status(True)
        await asyncio.gather(*list(worker._bg_tasks))
        assert sync_calls == 2

        # 4. Reconnect after 24h triggers sync again
        mono_now[0] = 600.0 + CLOCK_SYNC_INTERVAL_SECONDS + 1.0
        worker._on_stream_status(False)
        worker._on_stream_status(True)
        await asyncio.gather(*list(worker._bg_tasks))
        assert sync_calls == 3


@pytest.mark.asyncio
async def test_credentials_are_redacted_in_recorder_and_worker_errors(tmp_path: Path) -> None:
    from stasi.camera.recorder import redact_credentials
    from stasi.camera.worker import CameraWorker, MotionAlertEvent
    from stasi.config import RuntimeStateStore

    sample = (
        "[rtsp @ 0x55a1b2] Error opening input rtsp://admin:SuperSecret99@192.168.1.50:554/live/ch00_0"
    )
    redacted = redact_credentials(sample)
    assert "SuperSecret99" not in redacted
    assert "admin:" not in redacted
    assert "rtsp://***:***@192.168.1.50:554/live/ch00_0" in redacted
    assert "[rtsp @ 0x55a1b2]" in redacted

    cam = CameraConfig(
        id="cam1",
        short_id="wg",
        name="Wintergarten",
        main_rtsp="rtsp://admin:SuperSecret99@192.168.1.50:554/main",
        sub_rtsp="rtsp://admin:SuperSecret99@192.168.1.50:554/sub",
        recording_mode=RecordingMode.POST_ONLY,
    )

    async def noop(_ev: MotionAlertEvent) -> None:
        pass

    worker = CameraWorker(
        cam_cfg=cam,
        rec_settings=RecordingSettings(default_mode=RecordingMode.POST_ONLY),
        ffmpeg_bin="ffmpeg",
        spool_dir=tmp_path / "spool",
        ram_dir=tmp_path / "ram",
        continuous_dir=tmp_path / "cont",
        state_store=RuntimeStateStore(tmp_path / "state.json"),
        on_motion_alert=noop,
    )

    worker.record_rtsp_error(sample, now=1000.0)
    count, detail, _ts = worker.recent_error_summary(600.0, now=1005.0)
    assert count == 1
    assert "SuperSecret99" not in detail
    assert "rtsp://***:***@192.168.1.50:554/live/ch00_0" in detail

    async def fake_run_ffmpeg(_cmd: list[str], timeout: float) -> tuple[int, str]:
        return 1, sample

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr("stasi.camera.recorder._run_ffmpeg", fake_run_ffmpeg)
        with pytest.raises(RuntimeError) as exc_info:
            await worker.recorder.capture_snapshot(tmp_path / "snap.jpg", prefer_ring=False)

    assert "SuperSecret99" not in str(exc_info.value)
    assert "rtsp://***:***@192.168.1.50:554/live/ch00_0" in str(exc_info.value)


@pytest.mark.asyncio
async def test_record_direct_clip_resets_truncated_and_flags_premature_eof(tmp_path: Path) -> None:
    errors: list[str] = []
    cam = CameraConfig(
        id="cam1",
        short_id="wg",
        name="Wintergarten",
        main_rtsp="rtsp://127.0.0.1/main",
        sub_rtsp="rtsp://127.0.0.1/sub",
    )
    rec = CameraRecorder(
        cam=cam,
        rec_settings=RecordingSettings(default_mode=RecordingMode.POST_ONLY, post_seconds=10, max_clip_seconds=60),
        ffmpeg_bin="ffmpeg",
        ram_dir=tmp_path / "ram",
        continuous_dir=tmp_path / "cont",
        on_error=errors.append,
    )
    clock = [4000.0]

    class PrematureDirectProc:
        def __init__(self, out_clip: Path) -> None:
            self.returncode: int | None = None
            self.stderr = asyncio.StreamReader()
            self._out_clip = out_clip

        async def wait(self) -> int:
            clock[0] += 0.4
            self._out_clip.write_bytes(b"\x00\x00\x00\x18ftypmp42moov" + (b"X" * 2048))
            self.returncode = 0
            self.stderr.feed_eof()
            return 0

    async def fake_exec(*cmd: str, **_kwargs) -> PrematureDirectProc:
        return PrematureDirectProc(Path(cmd[-1]))

    clip1 = tmp_path / "direct_short.mp4"
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr("stasi.camera.recorder.asyncio.create_subprocess_exec", fake_exec)
        mp.setattr("stasi.camera.recorder.time.time", lambda: clock[0])
        out1 = await rec.record_direct_clip(
            clip1,
            duration_seconds=10,
            max_duration_seconds=60,
            last_motion_ts_fn=lambda: 4000.0,
        )

    assert out1 == clip1
    assert rec.last_clip_truncated is True
    assert len(errors) == 1
    assert "cut short" in errors[0]

    # Subsequent healthy fixed-duration clip resets last_clip_truncated back to False
    async def fake_run_ffmpeg_ok(cmd: list[str], timeout: float) -> tuple[int, str]:
        clock[0] += 10.0
        out = Path(cmd[-1])
        out.write_bytes(b"\x00\x00\x00\x18ftypmp42moov" + (b"Y" * 2048))
        return 0, ""

    clip2 = tmp_path / "direct_ok.mp4"
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr("stasi.camera.recorder._run_ffmpeg", fake_run_ffmpeg_ok)
        mp.setattr("stasi.camera.recorder.time.time", lambda: clock[0])
        out2 = await rec.record_direct_clip(clip2, duration_seconds=10)

    assert out2 == clip2
    assert rec.last_clip_truncated is False
