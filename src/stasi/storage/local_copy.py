"""Local / mounted-folder storage backend (e.g., pCloudDrive mount or NAS mirror)."""

from __future__ import annotations

import shutil
from pathlib import Path

from stasi.storage.base import StorageBackend, UploadResult


class LocalCopyStorage(StorageBackend):
    """Copies files atomically into a target directory (e.g. a mounted pCloud drive)."""

    def __init__(self, target_root: Path) -> None:
        self.target_root = target_root

    @property
    def name(self) -> str:
        return f"LocalCopy({self.target_root})"

    def upload_file(self, local_path: Path, folder_parts: list[str]) -> UploadResult:
        dest_dir = self.target_root.joinpath(*folder_parts)
        dest_dir.mkdir(parents=True, exist_ok=True)
        dest_path = dest_dir / local_path.name
        tmp_path = dest_dir / f".{local_path.name}.part"
        shutil.copy2(local_path, tmp_path)
        tmp_path.replace(dest_path)
        return UploadResult(remote_id=str(dest_path), web_link=None)
