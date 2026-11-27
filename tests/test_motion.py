"""Unit tests for the Pillow-based FrameMotionDetector."""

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
