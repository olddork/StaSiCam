"""Unit tests for config loading, env substitution, and persistent runtime state."""

import logging
from pathlib import Path

import pytest

from stasi.camera.worker import RESERVED_SHORT_IDS as WORKER_RESERVED_SHORT_IDS
from stasi.config import (
    MIN_PTZ_SETTLE_SECONDS,
    RESERVED_SHORT_IDS,
    CameraConfig,
    RecordingMode,
    RuntimeStateStore,
    Sensitivity,
    _derive_short_id,
    load_config,
)


def test_load_example_configs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = Path(__file__).resolve().parent.parent
    cfg_dir = tmp_path / "config"
    cfg_dir.mkdir()
    (cfg_dir / "config.yaml").write_text(
        (root / "config" / "config.yaml.example").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    (cfg_dir / "cameras.yaml").write_text(
        (root / "config" / "cameras.yaml.example").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    (tmp_path / ".env").write_text(
        "TELEGRAM_BOT_TOKEN=999:TEST_TOKEN\n"
        "TELEGRAM_ALLOWED_CHAT_IDS=111, 222\n"
        "CAM_USER=admin\n"
        "CAM_PASS=admin123\n",
        encoding="utf-8",
    )

    monkeypatch.delenv("TELEGRAM_BOT_TOKEN", raising=False)
    monkeypatch.delenv("TELEGRAM_ALLOWED_CHAT_IDS", raising=False)
    monkeypatch.delenv("CAM_USER", raising=False)
    monkeypatch.delenv("CAM_PASS", raising=False)

    cfg = load_config(
        config_path=cfg_dir / "config.yaml",
        cameras_path=cfg_dir / "cameras.yaml",
        env_path=tmp_path / ".env",
    )

    assert cfg.telegram.bot_token == "999:TEST_TOKEN"
    assert cfg.telegram.allowed_chat_ids == [111, 222]
    assert cfg.app.rtsp_transport == "udp"
    assert cfg.health.enabled is True
    assert cfg.health.check_interval_seconds == 30
    assert cfg.health.offline_grace_seconds == 120
    assert cfg.recording.default_mode == RecordingMode.PRE_POST
    assert cfg.recording.post_seconds == 10
    assert cfg.recording.max_clip_seconds == 60
    assert cfg.recording.audio_fix == "dedup_pcma_16k"
    assert len(cfg.cameras) == 3
    enabled = [c for c in cfg.cameras if c.enabled]
    assert len(enabled) == 2
    assert enabled[0].motion.cooldown_seconds == 5
    assert enabled[0].short_id == "lr"
    assert enabled[1].short_id == "hall"
    assert "admin:admin123@" in enabled[0].main_rtsp
    assert enabled[0].ptz.password == "admin123"


def test_derive_short_id_when_omitted(tmp_path: Path) -> None:
    cfg_dir = tmp_path / "config"
    cfg_dir.mkdir()
    (cfg_dir / "config.yaml").write_text("app:\n  data_dir: ./data\n", encoding="utf-8")
    (cfg_dir / "cameras.yaml").write_text(
        "cameras:\n"
        "  - id: cam1\n"
        "    name: Wintergarten\n"
        "    main_rtsp: rtsp://127.0.0.1/0\n"
        "  - id: cam2\n"
        "    name: Office\n"
        "    main_rtsp: rtsp://127.0.0.1/1\n",
        encoding="utf-8",
    )
    cfg = load_config(cfg_dir / "config.yaml", cfg_dir / "cameras.yaml", env_path=None)
    assert cfg.cameras[0].short_id == "wg"
    assert cfg.cameras[1].short_id == "ofc"


def test_runtime_state_store_roundtrip(tmp_path: Path) -> None:
    state_file = tmp_path / "state.json"
    store = RuntimeStateStore(state_file)
    store.update_camera_state(
        "cam1",
        armed=False,
        recording_mode=RecordingMode.CONTINUOUS,
        sensitivity=Sensitivity.HIGH,
    )

    reloaded = RuntimeStateStore(state_file)
    cam_state = reloaded.get_camera_state("cam1")
    assert cam_state["armed"] is False
    assert cam_state["recording_mode"] == "continuous"
    assert cam_state["sensitivity"] == "high"


def test_load_config_handles_null_optional_sections(tmp_path: Path) -> None:
    cfg_dir = tmp_path / "config"
    cfg_dir.mkdir()
    (cfg_dir / "config.yaml").write_text(
        "app: null\n"
        "health: null\n"
        "telegram: null\n"
        "recording: null\n"
        "storage:\n"
        "  gdrive: null\n"
        "  spool: null\n",
        encoding="utf-8",
    )
    (cfg_dir / "cameras.yaml").write_text("cameras: null\n", encoding="utf-8")

    cfg = load_config(cfg_dir / "config.yaml", cfg_dir / "cameras.yaml", env_path=None)
    assert cfg.cameras == []
    assert cfg.app.rtsp_transport == "udp"
    assert cfg.storage.backend == "gdrive"

    (cfg_dir / "config.yaml").write_text("storage: null\n", encoding="utf-8")
    (cfg_dir / "cameras.yaml").write_text(
        "cameras:\n"
        "  - id: cam1\n"
        "    name: Patio\n"
        "    main_rtsp: rtsp://127.0.0.1/0\n"
        "    motion: null\n"
        "    ptz: null\n",
        encoding="utf-8",
    )
    cfg2 = load_config(cfg_dir / "config.yaml", cfg_dir / "cameras.yaml", env_path=None)
    assert len(cfg2.cameras) == 1
    assert cfg2.cameras[0].motion.ptz_settle_seconds == MIN_PTZ_SETTLE_SECONDS


def test_runtime_state_store_renames_corrupt_file(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    state_file = tmp_path / "state.json"
    state_file.write_text("{broken json", encoding="utf-8")

    with caplog.at_level(logging.ERROR):
        store = RuntimeStateStore(state_file)

    assert store.get_camera_state("cam1") == {}
    assert not state_file.exists()
    bad_file = tmp_path / "state.json.bad"
    assert bad_file.exists()
    assert bad_file.read_text(encoding="utf-8") == "{broken json"
    assert any("Corrupt state file" in r.message for r in caplog.records)

    # Non-dict JSON should also be treated as corrupt
    state_file.write_text("[1, 2, 3]", encoding="utf-8")
    store2 = RuntimeStateStore(state_file)
    assert store2.get_camera_state("cam1") == {}
    assert bad_file.read_text(encoding="utf-8") == "[1, 2, 3]"


def test_reserved_short_ids_unified_and_ptz_settle_minimum(tmp_path: Path) -> None:
    assert WORKER_RESERVED_SHORT_IDS is RESERVED_SHORT_IDS
    assert _derive_short_id("menu", "Menu Cam", "menu", set()) not in RESERVED_SHORT_IDS

    cfg_dir = tmp_path / "config"
    cfg_dir.mkdir()
    (cfg_dir / "config.yaml").write_text("app:\n  data_dir: ./data\n", encoding="utf-8")
    (cfg_dir / "cameras.yaml").write_text(
        "cameras:\n"
        "  - id: cam1\n"
        "    name: Front\n"
        "    main_rtsp: rtsp://127.0.0.1/0\n"
        "    motion:\n"
        "      ptz_settle_seconds: 2\n",
        encoding="utf-8",
    )
    cfg = load_config(cfg_dir / "config.yaml", cfg_dir / "cameras.yaml", env_path=None)
    assert cfg.cameras[0].motion.ptz_settle_seconds == MIN_PTZ_SETTLE_SECONDS


def test_camera_config_has_substream_and_optional_yaml_loading(tmp_path: Path) -> None:
    # Direct CameraConfig property checks: omitted, blank, identical (with whitespace), distinct
    cam_omitted = CameraConfig(id="c1", name="C1", main_rtsp="rtsp://127.0.0.1/main")
    assert cam_omitted.sub_rtsp == ""
    assert cam_omitted.has_substream is False

    cam_blank = CameraConfig(id="c2", name="C2", main_rtsp="rtsp://127.0.0.1/main", sub_rtsp="   ")
    assert cam_blank.has_substream is False

    cam_same = CameraConfig(
        id="c3",
        name="C3",
        main_rtsp="rtsp://127.0.0.1/main",
        sub_rtsp=" rtsp://127.0.0.1/main ",
    )
    assert cam_same.has_substream is False

    cam_distinct = CameraConfig(
        id="c4",
        name="C4",
        main_rtsp="rtsp://127.0.0.1/main",
        sub_rtsp="rtsp://127.0.0.1/sub",
    )
    assert cam_distinct.has_substream is True

    # YAML loading checks: omitted, null, blank, identical, distinct
    cfg_dir = tmp_path / "config"
    cfg_dir.mkdir()
    (cfg_dir / "config.yaml").write_text("app:\n  data_dir: ./data\n", encoding="utf-8")
    (cfg_dir / "cameras.yaml").write_text(
        "cameras:\n"
        "  - id: cam_omitted\n"
        "    name: Omitted\n"
        "    main_rtsp: rtsp://127.0.0.1/m1\n"
        "  - id: cam_null\n"
        "    name: NullSub\n"
        "    main_rtsp: rtsp://127.0.0.1/m2\n"
        "    sub_rtsp: null\n"
        "  - id: cam_blank\n"
        "    name: BlankSub\n"
        "    main_rtsp: rtsp://127.0.0.1/m3\n"
        "    sub_rtsp: '   '\n"
        "  - id: cam_same\n"
        "    name: SameSub\n"
        "    main_rtsp: rtsp://127.0.0.1/m4\n"
        "    sub_rtsp: rtsp://127.0.0.1/m4\n"
        "  - id: cam_dual\n"
        "    name: Dual\n"
        "    main_rtsp: rtsp://127.0.0.1/m5\n"
        "    sub_rtsp: rtsp://127.0.0.1/s5\n",
        encoding="utf-8",
    )
    cfg = load_config(cfg_dir / "config.yaml", cfg_dir / "cameras.yaml", env_path=None)
    by_id = {c.id: c for c in cfg.cameras}

    assert by_id["cam_omitted"].sub_rtsp == ""
    assert by_id["cam_omitted"].has_substream is False
    assert by_id["cam_null"].sub_rtsp == ""
    assert by_id["cam_null"].has_substream is False
    assert by_id["cam_blank"].sub_rtsp == ""
    assert by_id["cam_blank"].has_substream is False
    assert by_id["cam_same"].has_substream is False
    assert by_id["cam_dual"].sub_rtsp == "rtsp://127.0.0.1/s5"
    assert by_id["cam_dual"].has_substream is True
