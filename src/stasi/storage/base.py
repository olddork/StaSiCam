"""Storage backend interface and result types."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from pathlib import Path
from typing import Optional


@dataclass(frozen=True)
class UploadResult:
    remote_id: str
    web_link: Optional[str] = None


class StorageBackend(ABC):
    """Abstract cloud/remote upload backend."""

    @property
    @abstractmethod
    def name(self) -> str:
        """Human-readable backend name."""

    @abstractmethod
    def upload_file(self, local_path: Path, folder_parts: list[str]) -> UploadResult:
        """Upload local_path into nested folder_parts (blocking; run in worker thread)."""


class NullStorageBackend(StorageBackend):
    """No-op backend when user wants local-SSD-only storage."""

    @property
    def name(self) -> str:
        return "local-only"

    def upload_file(self, local_path: Path, folder_parts: list[str]) -> UploadResult:
        return UploadResult(remote_id=str(local_path), web_link=None)
