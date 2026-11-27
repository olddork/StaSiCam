"""Camera motion detection, recording, health monitoring, and worker orchestration."""

from stasi.camera.health import CameraHealthEvent, CameraHealthMonitor
from stasi.camera.motion import FrameMotionDetector, MotionResult, MotionStreamRunner
from stasi.camera.recorder import CameraRecorder, prune_continuous_recordings
from stasi.camera.worker import CameraWorker, MotionAlertEvent

__all__ = [
    "CameraHealthEvent",
    "CameraHealthMonitor",
    "CameraRecorder",
    "CameraWorker",
    "FrameMotionDetector",
    "MotionAlertEvent",
    "MotionResult",
    "MotionStreamRunner",
    "prune_continuous_recordings",
]
