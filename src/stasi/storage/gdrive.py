"""Direct Google Drive API v3 backend with resumable uploads and folder caching."""

from __future__ import annotations

import logging
import mimetypes
import os
import threading
from pathlib import Path
from typing import Any, Optional

from google.auth.transport.requests import Request
from google.oauth2.credentials import Credentials
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError
from googleapiclient.http import MediaFileUpload

from stasi.config import GDriveSettings
from stasi.storage.base import StorageBackend, UploadResult

logger = logging.getLogger(__name__)

# Minimal scope needed to create/manage StaSi's own folders & uploaded files
SCOPES = ["https://www.googleapis.com/auth/drive.file"]


class GoogleDriveStorage(StorageBackend):
    """
    Uploads files reliably to Google Drive via the official v3 REST API:
      - Auto-refreshes OAuth 2.0 credentials from token.json (headless-safe)
      - Uses 5 MB chunked resumable uploads for videos
      - Organizes into <root_folder>/<camera_name>/<YYYY-MM-DD>/<filename>
      - Returns direct webViewLink for Telegram notifications
    """

    def __init__(self, settings: GDriveSettings, base_dir: Path) -> None:
        self.settings = settings
        self.credentials_file = (
            settings.credentials_file
            if settings.credentials_file.is_absolute()
            else (base_dir / settings.credentials_file).resolve()
        )
        self.token_file = (
            settings.token_file
            if settings.token_file.is_absolute()
            else (base_dir / settings.token_file).resolve()
        )
        self._lock = threading.Lock()
        self._creds: Optional[Credentials] = None
        self._service: Any = None
        self._folder_cache: dict[tuple[str, ...], str] = {}

    @property
    def name(self) -> str:
        return "Google Drive"

    def _get_service(self) -> Any:
        if self._creds is None:
            if not self.token_file.exists():
                raise FileNotFoundError(
                    f"Google Drive token file missing: {self.token_file}. "
                    "Run `python tools/setup_gdrive.py` once to authorize."
                )
            self._creds = Credentials.from_authorized_user_file(str(self.token_file), SCOPES)

        if self._creds.expired and self._creds.refresh_token:
            logger.debug("Refreshing expired Google Drive OAuth token")
            self._creds.refresh(Request())
            tmp = self.token_file.with_suffix(".tmp")
            tmp.write_text(self._creds.to_json(), encoding="utf-8")
            os.chmod(tmp, 0o600)
            tmp.replace(self.token_file)
            self._service = None

        if not self._creds.valid:
            raise RuntimeError(
                "Google Drive OAuth token is invalid and cannot be refreshed. "
                "Re-run `python tools/setup_gdrive.py`."
            )

        if self._service is None:
            self._service = build("drive", "v3", credentials=self._creds, cache_discovery=False)
        return self._service

    def _escape_query(self, value: str) -> str:
        return value.replace("\\", "\\\\").replace("'", "\\'")

    def _find_or_create_folder(self, service: Any, name: str, parent_id: Optional[str]) -> str:
        q_parts = [
            "mimeType = 'application/vnd.google-apps.folder'",
            f"name = '{self._escape_query(name)}'",
            "trashed = false",
        ]
        if parent_id:
            q_parts.append(f"'{parent_id}' in parents")
        else:
            q_parts.append("'root' in parents")

        resp = (
            service.files()
            .list(
                q=" and ".join(q_parts),
                spaces="drive",
                fields="files(id, name)",
                pageSize=1,
            )
            .execute()
        )
        files = resp.get("files", [])
        if files:
            return str(files[0]["id"])

        meta: dict[str, Any] = {
            "name": name,
            "mimeType": "application/vnd.google-apps.folder",
        }
        if parent_id:
            meta["parents"] = [parent_id]
        created = service.files().create(body=meta, fields="id").execute()
        folder_id = str(created["id"])
        logger.info("Created Google Drive folder %r (id=%s)", name, folder_id)
        return folder_id

    def _ensure_folder_path(self, service: Any, folder_parts: list[str]) -> str:
        cache_key = tuple(folder_parts)
        if cache_key in self._folder_cache:
            return self._folder_cache[cache_key]

        if self.settings.root_folder_id:
            parent_id = self.settings.root_folder_id
        else:
            root_key = ("__ROOT__",)
            if root_key in self._folder_cache:
                parent_id = self._folder_cache[root_key]
            else:
                parent_id = self._find_or_create_folder(
                    service, self.settings.root_folder_name, parent_id=None
                )
                self._folder_cache[root_key] = parent_id

        built: list[str] = []
        for part in folder_parts:
            built.append(part)
            part_key = tuple(built)
            if part_key in self._folder_cache:
                parent_id = self._folder_cache[part_key]
            else:
                parent_id = self._find_or_create_folder(service, part, parent_id=parent_id)
                self._folder_cache[part_key] = parent_id

        return parent_id

    def upload_file(self, local_path: Path, folder_parts: list[str]) -> UploadResult:
        with self._lock:
            service = self._get_service()
            mime_type, _ = mimetypes.guess_type(local_path.name)
            mime_type = mime_type or "application/octet-stream"

            file_size = local_path.stat().st_size
            use_resumable = file_size >= 4 * 1024 * 1024

            response = None
            for attempt in range(2):
                try:
                    parent_id = self._ensure_folder_path(service, folder_parts)
                    media = MediaFileUpload(
                        str(local_path),
                        mimetype=mime_type,
                        resumable=use_resumable,
                        chunksize=5 * 1024 * 1024 if use_resumable else -1,
                    )
                    file_meta = {
                        "name": local_path.name,
                        "parents": [parent_id],
                    }
                    request = service.files().create(
                        body=file_meta,
                        media_body=media,
                        fields="id, webViewLink",
                    )

                    if use_resumable:
                        response = None
                        while response is None:
                            _status, response = request.next_chunk(num_retries=5)
                    else:
                        response = request.execute()
                    break
                except HttpError as exc:
                    status = getattr(exc, "status_code", None)
                    if status is None:
                        status = getattr(getattr(exc, "resp", None), "status", None)
                    if attempt == 0 and status is not None and int(status) == 404:
                        logger.warning(
                            "Google Drive returned 404 (stale folder cache?); invalidating cache and retrying once"
                        )
                        self._folder_cache.clear()
                        continue
                    raise

            file_id = str(response["id"])
            web_link = response.get("webViewLink") or f"https://drive.google.com/file/d/{file_id}/view"

            if self.settings.share_anyone_with_link:
                try:
                    service.permissions().create(
                        fileId=file_id,
                        body={"type": "anyone", "role": "reader"},
                        fields="id",
                    ).execute()
                except Exception as exc:
                    logger.warning("Could not set anyone-with-link permission for %s: %s", file_id, exc)

            return UploadResult(remote_id=file_id, web_link=web_link)
