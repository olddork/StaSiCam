"""Unit tests for GoogleDriveStorage and tools/setup_gdrive.py."""

from __future__ import annotations

import importlib.util
import os
import sys
from pathlib import Path
from unittest.mock import MagicMock

import httplib2
import pytest
from googleapiclient.errors import HttpError

from stasi.config import GDriveSettings
from stasi.storage.gdrive import GoogleDriveStorage


def _load_setup_gdrive_module():
    script_path = Path(__file__).resolve().parent.parent / "tools" / "setup_gdrive.py"
    spec = importlib.util.spec_from_file_location("setup_gdrive", script_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_gdrive_token_refresh_chmods_before_replace(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    token_file = tmp_path / "token.json"
    token_file.write_text('{"token": "old"}', encoding="utf-8")
    creds_file = tmp_path / "credentials.json"
    creds_file.write_text("{}", encoding="utf-8")

    fake_creds = MagicMock()
    fake_creds.expired = True
    fake_creds.refresh_token = "refresh-tok"
    fake_creds.valid = True
    fake_creds.to_json.return_value = '{"token": "new"}'

    monkeypatch.setattr(
        "stasi.storage.gdrive.Credentials.from_authorized_user_file",
        lambda *_args, **_kwargs: fake_creds,
    )
    monkeypatch.setattr("stasi.storage.gdrive.build", lambda *_args, **_kwargs: MagicMock())

    events: list[tuple[str, object]] = []
    orig_chmod = os.chmod
    orig_replace = Path.replace

    def spy_chmod(path: Path | str, mode: int) -> None:
        events.append(("chmod", (Path(path).name, mode)))
        orig_chmod(path, mode)

    def spy_replace(self_path: Path, target: Path) -> Path:
        events.append(("replace", (self_path.name, Path(target).name)))
        return orig_replace(self_path, target)

    monkeypatch.setattr("stasi.storage.gdrive.os.chmod", spy_chmod)
    monkeypatch.setattr(Path, "replace", spy_replace)

    storage = GoogleDriveStorage(
        GDriveSettings(credentials_file=creds_file, token_file=token_file),
        base_dir=tmp_path,
    )
    storage._get_service()

    assert fake_creds.refresh.called
    assert token_file.read_text(encoding="utf-8") == '{"token": "new"}'
    assert events == [
        ("chmod", ("token.tmp", 0o600)),
        ("replace", ("token.tmp", "token.json")),
    ]


def test_gdrive_invalidates_folder_cache_and_retries_once_on_404(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clip = tmp_path / "clip.mp4"
    clip.write_bytes(b"small clip")

    storage = GoogleDriveStorage(
        GDriveSettings(root_folder_name="StaSi"),
        base_dir=tmp_path,
    )
    storage._folder_cache[("__ROOT__",)] = "stale_root"
    storage._folder_cache[("Living Room",)] = "stale_cam"
    storage._folder_cache[("Living Room", "2026-12-02")] = "stale_date"

    fake_service = MagicMock()
    monkeypatch.setattr(storage, "_get_service", lambda: fake_service)

    # Folder lookup/create calls after cache clear
    list_exec = fake_service.files.return_value.list.return_value.execute
    list_exec.side_effect = [
        {"files": [{"id": "new_root", "name": "StaSi"}]},
        {"files": [{"id": "new_cam", "name": "Living Room"}]},
        {"files": [{"id": "new_date", "name": "2026-12-02"}]},
    ]

    not_found = HttpError(resp=httplib2.Response({"status": "404"}), content=b"Not Found")
    create_exec = fake_service.files.return_value.create.return_value.execute
    create_exec.side_effect = [
        not_found,
        {"id": "file_123", "webViewLink": "https://drive.google.com/file/d/file_123/view"},
    ]

    result = storage.upload_file(clip, ["Living Room", "2026-12-02"])
    assert result.remote_id == "file_123"
    assert storage._folder_cache[("Living Room", "2026-12-02")] == "new_date"

    # Persistent 404 on both attempts should raise after 1 retry
    create_exec.side_effect = [not_found, not_found]
    list_exec.side_effect = [
        {"files": [{"id": "new_root", "name": "StaSi"}]},
        {"files": [{"id": "new_cam", "name": "Living Room"}]},
        {"files": [{"id": "new_date", "name": "2026-12-02"}]},
    ]
    with pytest.raises(HttpError):
        storage.upload_file(clip, ["Living Room", "2026-12-02"])


def test_gdrive_resumable_upload_passes_num_retries_5(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clip = tmp_path / "large.mp4"
    clip.write_bytes(b"\x00" * (4 * 1024 * 1024))

    storage = GoogleDriveStorage(
        GDriveSettings(root_folder_id="root_id"),
        base_dir=tmp_path,
    )
    storage._folder_cache[("Cam", "2026-12-02")] = "folder_id"

    fake_service = MagicMock()
    monkeypatch.setattr(storage, "_get_service", lambda: fake_service)
    fake_req = fake_service.files.return_value.create.return_value
    fake_req.next_chunk.side_effect = [
        (MagicMock(), None),
        (MagicMock(), {"id": "big_1", "webViewLink": "https://drive.google.com/file/d/big_1/view"}),
    ]

    res = storage.upload_file(clip, ["Cam", "2026-12-02"])
    assert res.remote_id == "big_1"
    assert fake_req.next_chunk.call_count == 2
    for call in fake_req.next_chunk.call_args_list:
        assert call.kwargs.get("num_retries") == 5


def test_setup_gdrive_escapes_folder_name_in_query(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    mod = _load_setup_gdrive_module()
    assert mod._escape_query("O'Reilly\\Cam") == "O\\'Reilly\\\\Cam"

    creds_file = tmp_path / "credentials.json"
    creds_file.write_text("{}", encoding="utf-8")
    token_file = tmp_path / "token.json"
    token_file.write_text("{}", encoding="utf-8")

    fake_creds = MagicMock()
    fake_creds.valid = True
    monkeypatch.setattr(mod.Credentials, "from_authorized_user_file", lambda *_a, **_kw: fake_creds)

    fake_service = MagicMock()
    fake_service.about.return_value.get.return_value.execute.return_value = {
        "user": {"displayName": "Test", "emailAddress": "test@example.com"}
    }
    fake_service.files.return_value.list.return_value.execute.return_value = {
        "files": [{"id": "fld_1", "name": "Stasi's\\Clips", "webViewLink": "https://drive/fld_1"}]
    }
    monkeypatch.setattr(mod, "build", lambda *_a, **_kw: fake_service)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "setup_gdrive.py",
            "--credentials",
            str(creds_file),
            "--token",
            str(token_file),
            "--folder-name",
            "Stasi's\\Clips",
        ],
    )

    rc = mod.main()
    assert rc == 0
    q_arg = fake_service.files.return_value.list.call_args.kwargs["q"]
    assert "name = 'Stasi\\'s\\\\Clips'" in q_arg
