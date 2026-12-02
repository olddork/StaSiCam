"""Unit tests for the Pillow-based FrameMotionDetector."""

from __future__ import annotations

import pytest
from PIL import Image, ImageDraw

from stasi.camera.motion import FrameMotionDetector
from stasi.config import Sensitivity


def _solid_frame(w: int, h: int, value: int = 80) -> bytes:
    return bytes([value] * (w * h))


def _frame_with_box(w: int, h: int, box: tuple[int, int, int, int], bg: int = 80, fg: int = 230) -> bytes:
    img = Image.new("L", (w, h), bg)
    draw = ImageDraw.Draw(img)
    draw.rectangle(box, fill=fg)
    return img.tobytes()


def test_static_scene_does_not_trigger() -> None:
    det = FrameMotionDetector(width=80, height=45, sensitivity=Sensitivity.HIGH, warmup_frames=2)
    static = _solid_frame(80, 45, 100)
    for _ in range(10):
        res = det.process_raw_frame(static)
        assert not res.triggered
        assert res.changed_percent == 0.0


def test_motion_triggers_after_warmup() -> None:
    det = FrameMotionDetector(width=80, height=45, sensitivity=Sensitivity.MEDIUM, warmup_frames=3)
    static = _solid_frame(80, 45, 60)
    for _ in range(5):
        assert not det.process_raw_frame(static).triggered

    moved = _frame_with_box(80, 45, (10, 10, 40, 35), bg=60, fg=240)
    res = det.process_raw_frame(moved)
    assert res.triggered
    assert res.changed_percent > 10.0


def test_exclude_zone_masks_motion() -> None:
    # Exclude the left half of the frame
    det = FrameMotionDetector(
        width=80,
        height=45,
        sensitivity=Sensitivity.HIGH,
        exclude_zones=[[0.0, 0.0, 0.5, 1.0]],
        warmup_frames=2,
    )
    static = _solid_frame(80, 45, 60)
    for _ in range(4):
        det.process_raw_frame(static)

    # Big movement strictly inside the excluded left half
    masked_move = _frame_with_box(80, 45, (5, 5, 32, 40), bg=60, fg=240)
    res = det.process_raw_frame(masked_move)
    assert not res.triggered

    # Movement in the active right half SHOULD trigger
    active_move = _frame_with_box(80, 45, (48, 8, 75, 38), bg=60, fg=240)
    res2 = det.process_raw_frame(active_move)
    assert res2.triggered


def test_ptz_reset_rebuilds_background_without_false_trigger() -> None:
    det = FrameMotionDetector(width=80, height=45, sensitivity=Sensitivity.HIGH, warmup_frames=4)
    old_scene = _solid_frame(80, 45, 50)
    for _ in range(6):
        assert not det.process_raw_frame(old_scene).triggered

    # Simulate PTZ settle window ending: detector is reset, then completely new scene arrives
    det.reset()
    new_scene = _solid_frame(80, 45, 200)
    for _ in range(8):
        assert not det.process_raw_frame(new_scene).triggered

    # Real motion in the new scene should trigger normally
    person = _frame_with_box(80, 45, (20, 10, 50, 35), bg=200, fg=40)
    assert det.process_raw_frame(person).triggered


def test_sustain_hysteresis_keeps_active_motion_without_false_initial_trigger() -> None:
    # 160x90 = 14,400 px. On LOW: trigger >= 3.0% (432 px), sustain >= 1.2% (173 px).
    det = FrameMotionDetector(width=160, height=90, sensitivity=Sensitivity.LOW, warmup_frames=2)
    static = _solid_frame(160, 90, 80)
    for _ in range(4):
        res = det.process_raw_frame(static)
        assert not res.triggered
        assert not res.sustained

    # ~18x14 box = ~252 px (~1.75% of 160x90) with diff 32 (>25 sustain, <35 trigger) -> sustained ONLY
    subtle_walk = _frame_with_box(160, 90, (40, 30, 58, 44), bg=80, fg=114)
    res_subtle = det.process_raw_frame(subtle_walk)
    assert not res_subtle.triggered
    assert res_subtle.sustained


@pytest.mark.asyncio
async def test_motion_runner_redacts_stderr_and_preserves_wake_during_teardown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio

    from stasi.camera.motion import MotionResult, MotionStreamRunner
    from stasi.config import MotionConfig

    errors: list[str] = []

    async def noop_motion(_res: MotionResult) -> None:
        pass

    runner = MotionStreamRunner(
        cam_id="cam1",
        rtsp_url="rtsp://admin:TopSecret42@192.168.1.50:554/sub",
        motion_cfg=MotionConfig(width=32, height=24, fps=2),
        ffmpeg_bin="ffmpeg",
        on_motion=noop_motion,
        on_error=errors.append,
    )

    spawn_count = 0
    second_spawn = asyncio.Event()

    class FakeProc:
        def __init__(self, idx: int) -> None:
            self.returncode: int | None = None
            self.stdout = asyncio.StreamReader()
            self.stderr = asyncio.StreamReader()
            self._idx = idx
            if idx == 1:
                self.stdout.feed_eof()
                self.stderr.feed_data(
                    b"Error opening input rtsp://admin:TopSecret42@192.168.1.50:554/sub: Invalid data\n"
                )
                self.stderr.feed_eof()

        async def wait(self) -> int:
            if self._idx == 1:
                # Simulate wake_reconnect arriving DURING ffmpeg teardown
                runner.wake_reconnect()
                self.returncode = 1
                return 1
            await asyncio.sleep(0)
            self.returncode = 0
            return 0

        def terminate(self) -> None:
            self.returncode = 0

        def kill(self) -> None:
            self.returncode = -9

    async def fake_exec(*_cmd: str, **_kwargs) -> FakeProc:
        nonlocal spawn_count
        spawn_count += 1
        if spawn_count >= 2:
            second_spawn.set()
            runner._stop_event.set()
        return FakeProc(spawn_count)

    monkeypatch.setattr("stasi.camera.motion.asyncio.create_subprocess_exec", fake_exec)
    runner.start()
    try:
        # Must wake immediately (<1s) instead of waiting 8-20s backoff!
        await asyncio.wait_for(second_spawn.wait(), timeout=1.5)
    finally:
        await runner.stop()

    assert spawn_count >= 2
    assert "TopSecret42" not in runner.last_error
    assert "rtsp://***:***@192.168.1.50:554/sub" in runner.last_error
    assert errors and all("TopSecret42" not in err for err in errors)


@pytest.mark.asyncio
async def test_motion_runner_dispatches_on_motion_in_background_with_sync_guard(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio

    from stasi.camera.motion import MotionResult, MotionStreamRunner
    from stasi.config import MotionConfig

    started_calls = 0
    release_callback = asyncio.Event()
    first_entered = asyncio.Event()

    async def slow_motion(_res: MotionResult) -> None:
        nonlocal started_calls
        started_calls += 1
        first_entered.set()
        await release_callback.wait()

    runner = MotionStreamRunner(
        cam_id="cam1",
        rtsp_url="rtsp://127.0.0.1/sub",
        motion_cfg=MotionConfig(width=32, height=24, fps=2, sensitivity=Sensitivity.HIGH),
        ffmpeg_bin="ffmpeg",
        on_motion=slow_motion,
    )
    runner.detector.warmup_frames = 1

    static = _solid_frame(32, 24, 60)
    moved = _frame_with_box(32, 24, (4, 4, 28, 20), bg=60, fg=240)
    all_frames_read = asyncio.Event()

    class BurstProc:
        def __init__(self) -> None:
            self.returncode: int | None = None
            self.stdout = asyncio.StreamReader()
            self.stderr = asyncio.StreamReader()
            # Feed warmup + 2 consecutive triggering frames into buffer at once
            self.stdout.feed_data(static + static + moved + moved)
            self.stderr.feed_eof()

        async def wait(self) -> int:
            self.returncode = 0
            return 0

        def terminate(self) -> None:
            self.returncode = 0

    proc = BurstProc()

    async def fake_exec(*_cmd: str, **_kwargs) -> BurstProc:
        return proc

    monkeypatch.setattr("stasi.camera.motion.asyncio.create_subprocess_exec", fake_exec)
    runner.start()
    try:
        await asyncio.wait_for(first_entered.wait(), timeout=1.5)
        # Wait briefly so stdout buffer is completely drained while slow_motion is still blocked
        await asyncio.sleep(0.05)
        assert len(proc.stdout._buffer) == 0
        # Synchronous guard prevented a second concurrent on_motion call for the back-to-back frame
        assert started_calls == 1
        assert runner._dispatching_motion is True
        all_frames_read.set()
        release_callback.set()
        await asyncio.sleep(0.05)
        assert runner._dispatching_motion is False
    finally:
        proc.stdout.feed_eof()
        await runner.stop()

    assert all_frames_read.is_set()
