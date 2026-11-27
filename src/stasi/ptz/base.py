"""Abstract PTZ controller interface and shared types."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from enum import Enum


class PTZDirection(str, Enum):
    LEFT = "left"
    RIGHT = "right"
    UP = "up"
    DOWN = "down"


@dataclass(frozen=True)
class PTZPreset:
    token: str
    name: str


class PTZController(ABC):
    """Base interface for all camera PTZ backends."""

    @property
    @abstractmethod
    def supported(self) -> bool:
        """Whether this camera actually supports PTZ movement."""

    @abstractmethod
    async def move(self, direction: PTZDirection, duration_scale: float = 1.0) -> None:
        """Nudge the camera in the given direction."""

    async def list_presets(self) -> list[PTZPreset]:
        return []

    async def goto_preset(self, token: str) -> None:
        raise NotImplementedError("Presets are not supported by this PTZ driver.")

    async def sync_clock(self) -> bool:
        """Optionally synchronizes the camera's internal OSD clock to host time."""
        return False


class NoopPTZ(PTZController):
    """Placeholder driver for fixed (non-PTZ) cameras."""

    @property
    def supported(self) -> bool:
        return False

    async def move(self, direction: PTZDirection, duration_scale: float = 1.0) -> None:
        return None
