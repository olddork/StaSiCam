"""Configuration loading, validation, and persistent runtime state."""

from __future__ import annotations

import json
import logging
import os
import re
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any, Optional

import yaml
from dotenv import load_dotenv

logger = logging.getLogger(__name__)

ENV_PATTERN = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-(.*?))?\}")


class RecordingMode(str, Enum):
    PRE_POST = "pre_post"
    POST_ONLY = "post_only"
    CONTINUOUS = "continuous"

    @property
    def label(self) -> str:
        return {
            RecordingMode.PRE_POST: "Pre+Post Clip",
            RecordingMode.POST_ONLY: "Post-Only",
            RecordingMode.CONTINUOUS: "24/7 Loop + Events",
        }[self]


class Sensitivity(str, Enum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"

    @property
    def thresholds(self) -> tuple[int, float]:
        """Returns (pixel_diff_threshold 0..255, changed_area_percent) to START an event."""
        return {
            Sensitivity.LOW: (35, 3.0),
            Sensitivity.MEDIUM: (25, 1.5),
            Sensitivity.HIGH: (18, 0.7),
        }[self]

    @property
    def sustain_thresholds(self) -> tuple[int, float]:
        """Gentler hysteresis thresholds used ONLY to keep an already-active clip recording."""
        return {
            Sensitivity.LOW: (25, 1.2),
            Sensitivity.MEDIUM: (20, 0.7),
            Sensitivity.HIGH: (16, 0.4),
        }[self]


def _expand_env(value: Any) -> Any:
    if isinstance(value, str):
        def _repl(match: re.Match[str]) -> str:
            var_name = match.group(1)
            default = match.group(2) if match.group(2) is not None else ""
            return os.environ.get(var_name, default)
        return ENV_PATTERN.sub(_repl, value)
    if isinstance(value, list):
        return [_expand_env(v) for v in value]
    if isinstance(value, dict):
        return {k: _expand_env(v) for k, v in value.items()}
    return value


def _parse_chat_ids(raw: Any) -> list[int]:
    if isinstance(raw, list):
        return [int(x) for x in raw if str(x).strip()]
    if isinstance(raw, int):
        return [raw]
    if isinstance(raw, str):
        ids: list[int] = []
        for part in raw.split(","):
            s = part.strip()
            if s:
                ids.append(int(s))
        return ids
    return []


VALID_RTSP_TRANSPORTS = ("udp", "tcp", "proxy")
VALID_AUDIO_FIXES = ("dedup_pcma_16k", "none", "mute")
ALLOWED_AUTO_DELETE_HOURS: tuple[int, ...] = (0, 24, 48)
RESERVED_SHORT_IDS: frozenset[str] = frozenset(
    {"all", "none", "help", "status", "menu", "logs", "live", "file", "err", "errors"}
)
MIN_PTZ_SETTLE_SECONDS = 6
DEFAULT_PTZ_SETTLE_SECONDS = 6


@dataclass
class AppSettings:
    data_dir: Path = Path("./data")
    log_dir: Path = Path("./logs")
    log_max_mb: float = 2.0
    log_backup_count: int = 5
    ram_buffer_dir: Path = Path("/dev/shm/stasi")
    ffmpeg_bin: str = "ffmpeg"
    log_level: str = "INFO"
    rtsp_transport: str = "udp"
    mediamtx_rtsp_base: str = ""
    mediamtx_api_url: str = "http://127.0.0.1:9997"
    mediamtx_upstream_transport: str = "udp"

    def resolved_ram_buffer_dir(self) -> Path:
        """Use /dev/shm on Linux when available; otherwise fall back inside data_dir."""
        parent = self.ram_buffer_dir.parent
        if os.name == "posix" and parent.exists() and os.access(parent, os.W_OK):
            return self.ram_buffer_dir
        return self.data_dir / "ram_buffer"


@dataclass
class HealthSettings:
    enabled: bool = True
    check_interval_seconds: int = 30
    offline_grace_seconds: int = 120
    startup_grace_seconds: int = 90
    notify_recovery: bool = True
    error_burst_threshold: int = 3
    error_burst_window_seconds: int = 600
    error_alert_cooldown_seconds: int = 900


@dataclass
class TelegramSettings:
    bot_token: str = ""
    allowed_chat_ids: list[int] = field(default_factory=list)
    send_clip_in_telegram: bool = True
    max_telegram_video_mb: int = 45
    auto_delete_hours: int = 0


@dataclass
class RecordingSettings:
    default_mode: RecordingMode = RecordingMode.PRE_POST
    pre_seconds: int = 6
    post_seconds: int = 10
    max_clip_seconds: int = 60
    ring_segment_seconds: int = 2
    continuous_segment_seconds: int = 300
    max_continuous_gb: float = 200.0
    manual_clip_seconds: int = 15
    audio_fix: str = "dedup_pcma_16k"


@dataclass
class GDriveSettings:
    credentials_file: Path = Path("./secrets/credentials.json")
    token_file: Path = Path("./secrets/token.json")
    root_folder_name: str = "StaSi"
    root_folder_id: str = ""
    share_anyone_with_link: bool = False


@dataclass
class SpoolSettings:
    retention_days: int = 7
    max_spool_gb: float = 50.0
    initial_retry_seconds: int = 10
    max_retry_seconds: int = 900
    worker_poll_seconds: int = 2


@dataclass
class StorageSettings:
    backend: str = "gdrive"
    mirror_dir: Optional[Path] = None
    gdrive: GDriveSettings = field(default_factory=GDriveSettings)
    spool: SpoolSettings = field(default_factory=SpoolSettings)


@dataclass
class MotionConfig:
    enabled: bool = True
    fps: int = 2
    width: int = 160
    height: int = 90
    sensitivity: Sensitivity = Sensitivity.MEDIUM
    cooldown_seconds: int = 5
    ptz_settle_seconds: int = DEFAULT_PTZ_SETTLE_SECONDS
    exclude_zones: list[list[float]] = field(default_factory=list)


@dataclass
class PTZConfig:
    type: str = "none"
    host: str = ""
    port: int = 8899
    username: str = "admin"
    password: str = ""
    profile_token: Optional[str] = None
    ptz_url: Optional[str] = None
    auth_mode: str = "auto"  # auto | wsse | none
    move_mode: str = "continuous"  # continuous | relative
    speed: float = 0.5
    step_duration: float = 0.4
    invert_pan: bool = False
    invert_tilt: bool = False


@dataclass
class CameraConfig:
    id: str
    name: str
    main_rtsp: str
    sub_rtsp: str = ""
    short_id: str = ""
    enabled: bool = True
    recording_mode: Optional[RecordingMode] = None
    rtsp_transport: Optional[str] = None
    audio_fix: Optional[str] = None
    armed: bool = True
    motion: MotionConfig = field(default_factory=MotionConfig)
    ptz: PTZConfig = field(default_factory=PTZConfig)

    @property
    def has_substream(self) -> bool:
        """True only when sub_rtsp is non-empty and distinct from main_rtsp."""
        sub = (self.sub_rtsp or "").strip()
        return bool(sub) and sub != (self.main_rtsp or "").strip()


def normalize_short_id(raw: str) -> str:
    """Normalizes a user-supplied camera short ID to lowercase [a-z0-9_-]."""
    cleaned = re.sub(r"[^a-z0-9_-]+", "", raw.strip().lower())
    return cleaned[:16]


def _derive_short_id(cam_id: str, name: str, raw_short: Optional[str], used: set[str]) -> str:
    """Produces a short, recognizable, unique handle for slash commands."""
    candidates: list[str] = []
    if raw_short:
        candidates.append(normalize_short_id(raw_short))
    if not re.fullmatch(r"cam\d+", cam_id.lower()):
        candidates.append(normalize_short_id(cam_id))

    words = re.findall(r"[A-Za-z0-9]+", name.lower())
    if len(words) >= 2:
        candidates.append("".join(w[0] for w in words)[:6])
    if words:
        w0 = words[0]
        # Common compound German/English words -> crisp 2-4 char handle
        if w0 == "wintergarten":
            candidates.append("wg")
        elif w0 == "office":
            candidates.append("ofc")
        candidates.append(w0[:3] if len(w0) > 4 else w0)
        candidates.append(w0[:4])
    candidates.append(normalize_short_id(cam_id))

    for cand in candidates:
        if cand and cand not in RESERVED_SHORT_IDS and cand not in used:
            return cand

    base = normalize_short_id(raw_short or cam_id) or "cam"
    idx = 2
    while f"{base}{idx}" in RESERVED_SHORT_IDS or f"{base}{idx}" in used:
        idx += 1
    return f"{base}{idx}"


@dataclass
class StaSiConfig:
    app: AppSettings
    telegram: TelegramSettings
    recording: RecordingSettings
    storage: StorageSettings
    cameras: list[CameraConfig]
    base_dir: Path
    health: HealthSettings = field(default_factory=HealthSettings)

    def resolve_path(self, p: Path) -> Path:
        return p if p.is_absolute() else (self.base_dir / p).resolve()


def load_config(
    config_path: Path | str = "config/config.yaml",
    cameras_path: Path | str = "config/cameras.yaml",
    env_path: Optional[Path | str] = ".env",
) -> StaSiConfig:
    config_file = Path(config_path).resolve()
    cameras_file = Path(cameras_path).resolve()
    base_dir = config_file.parent.parent

    if env_path is not None:
        env_file = Path(env_path)
        if not env_file.is_absolute():
            env_file = base_dir / env_file
        if env_file.exists():
            load_dotenv(env_file, override=False)

    if not config_file.exists():
        raise FileNotFoundError(
            f"Config file not found: {config_file} "
            f"(copy config/config.yaml.example to config/config.yaml)"
        )
    if not cameras_file.exists():
        raise FileNotFoundError(
            f"Cameras file not found: {cameras_file} "
            f"(copy config/cameras.yaml.example to config/cameras.yaml)"
        )

    raw_cfg = _expand_env(yaml.safe_load(config_file.read_text(encoding="utf-8")) or {}) or {}
    raw_cams = _expand_env(yaml.safe_load(cameras_file.read_text(encoding="utf-8")) or {}) or {}

    app_raw = raw_cfg.get("app") or {}
    raw_transport = str(app_raw.get("rtsp_transport", "udp")).strip().lower()
    if raw_transport not in VALID_RTSP_TRANSPORTS:
        raise ValueError(
            f"Unsupported app.rtsp_transport: {raw_transport!r} (expected one of {VALID_RTSP_TRANSPORTS})"
        )
    mtx_up = str(app_raw.get("mediamtx_upstream_transport", "udp")).strip().lower()
    if mtx_up not in ("tcp", "udp", "automatic"):
        raise ValueError(
            f"Unsupported app.mediamtx_upstream_transport: {mtx_up!r} (expected 'tcp', 'udp', or 'automatic')"
        )
    app_settings = AppSettings(
        data_dir=Path(app_raw.get("data_dir", "./data")),
        log_dir=Path(app_raw.get("log_dir", "./logs")),
        log_max_mb=max(0.5, float(app_raw.get("log_max_mb", 2.0))),
        log_backup_count=max(1, int(app_raw.get("log_backup_count", 5))),
        ram_buffer_dir=Path(app_raw.get("ram_buffer_dir", "/dev/shm/stasi")),
        ffmpeg_bin=str(app_raw.get("ffmpeg_bin", "ffmpeg")),
        log_level=str(app_raw.get("log_level", "INFO")).upper(),
        rtsp_transport=raw_transport,
        mediamtx_rtsp_base=str(app_raw.get("mediamtx_rtsp_base", "")).strip(),
        mediamtx_api_url=str(app_raw.get("mediamtx_api_url", "http://127.0.0.1:9997")).strip(),
        mediamtx_upstream_transport=mtx_up,
    )

    health_raw = raw_cfg.get("health", {}) or {}
    health_settings = HealthSettings(
        enabled=bool(health_raw.get("enabled", True)),
        check_interval_seconds=max(5, int(health_raw.get("check_interval_seconds", 30))),
        offline_grace_seconds=max(10, int(health_raw.get("offline_grace_seconds", 120))),
        startup_grace_seconds=max(10, int(health_raw.get("startup_grace_seconds", 90))),
        notify_recovery=bool(health_raw.get("notify_recovery", True)),
        error_burst_threshold=max(0, int(health_raw.get("error_burst_threshold", 3))),
        error_burst_window_seconds=max(30, int(health_raw.get("error_burst_window_seconds", 600))),
        error_alert_cooldown_seconds=max(60, int(health_raw.get("error_alert_cooldown_seconds", 900))),
    )

    tg_raw = raw_cfg.get("telegram") or {}
    raw_autodel = int(tg_raw.get("auto_delete_hours", 0) or 0)
    if raw_autodel not in ALLOWED_AUTO_DELETE_HOURS:
        raise ValueError(
            f"Unsupported telegram.auto_delete_hours: {raw_autodel!r} (expected 0, 24, or 48)"
        )
    telegram_settings = TelegramSettings(
        bot_token=str(tg_raw.get("bot_token", "")).strip(),
        allowed_chat_ids=_parse_chat_ids(tg_raw.get("allowed_chat_ids", "")),
        send_clip_in_telegram=bool(tg_raw.get("send_clip_in_telegram", True)),
        max_telegram_video_mb=int(tg_raw.get("max_telegram_video_mb", 45)),
        auto_delete_hours=raw_autodel,
    )

    rec_raw = raw_cfg.get("recording") or {}
    post_sec = max(1, int(rec_raw.get("post_seconds", 10)))
    raw_audio_fix = str(rec_raw.get("audio_fix", "dedup_pcma_16k")).strip().lower()
    if raw_audio_fix not in VALID_AUDIO_FIXES:
        raise ValueError(
            f"Unsupported recording.audio_fix: {raw_audio_fix!r} (expected one of {VALID_AUDIO_FIXES})"
        )
    recording_settings = RecordingSettings(
        default_mode=RecordingMode(rec_raw.get("default_mode", "pre_post")),
        pre_seconds=max(0, int(rec_raw.get("pre_seconds", 6))),
        post_seconds=post_sec,
        max_clip_seconds=max(post_sec, int(rec_raw.get("max_clip_seconds", 60))),
        ring_segment_seconds=max(1, int(rec_raw.get("ring_segment_seconds", 2))),
        continuous_segment_seconds=max(30, int(rec_raw.get("continuous_segment_seconds", 300))),
        max_continuous_gb=float(rec_raw.get("max_continuous_gb", 200.0)),
        manual_clip_seconds=max(3, int(rec_raw.get("manual_clip_seconds", 15))),
        audio_fix=raw_audio_fix,
    )

    st_raw = raw_cfg.get("storage") or {}
    gd_raw = st_raw.get("gdrive") or {}
    sp_raw = st_raw.get("spool") or {}
    mirror_raw = st_raw.get("mirror_dir")
    storage_settings = StorageSettings(
        backend=str(st_raw.get("backend", "gdrive")).lower(),
        mirror_dir=Path(mirror_raw) if mirror_raw else None,
        gdrive=GDriveSettings(
            credentials_file=Path(gd_raw.get("credentials_file", "./secrets/credentials.json")),
            token_file=Path(gd_raw.get("token_file", "./secrets/token.json")),
            root_folder_name=str(gd_raw.get("root_folder_name", "StaSi")),
            root_folder_id=str(gd_raw.get("root_folder_id", "")).strip(),
            share_anyone_with_link=bool(gd_raw.get("share_anyone_with_link", False)),
        ),
        spool=SpoolSettings(
            retention_days=max(0, int(sp_raw.get("retention_days", 7))),
            max_spool_gb=float(sp_raw.get("max_spool_gb", 50.0)),
            initial_retry_seconds=max(2, int(sp_raw.get("initial_retry_seconds", 10))),
            max_retry_seconds=max(30, int(sp_raw.get("max_retry_seconds", 900))),
            worker_poll_seconds=max(1, int(sp_raw.get("worker_poll_seconds", 2))),
        ),
    )

    cameras: list[CameraConfig] = []
    seen_ids: set[str] = set()
    used_short_ids: set[str] = set()
    for item in (raw_cams.get("cameras") or []):
        cam_id = str(item["id"]).strip()
        if not cam_id or cam_id in seen_ids:
            raise ValueError(f"Duplicate or empty camera id: {cam_id!r}")
        seen_ids.add(cam_id)
        cam_name = str(item.get("name", cam_id))
        short_id = _derive_short_id(
            cam_id=cam_id,
            name=cam_name,
            raw_short=str(item["short_id"]) if item.get("short_id") else None,
            used=used_short_ids,
        )
        used_short_ids.add(short_id)

        m_raw = item.get("motion") or {}
        raw_ptz_settle = m_raw.get("ptz_settle_seconds")
        motion_cfg = MotionConfig(
            enabled=bool(m_raw.get("enabled", True)),
            fps=max(1, int(m_raw.get("fps", 2))),
            width=max(32, int(m_raw.get("width", 160))),
            height=max(24, int(m_raw.get("height", 90))),
            sensitivity=Sensitivity(m_raw.get("sensitivity", "medium")),
            cooldown_seconds=max(0, int(m_raw.get("cooldown_seconds", 5))),
            ptz_settle_seconds=max(
                MIN_PTZ_SETTLE_SECONDS,
                int(raw_ptz_settle if raw_ptz_settle is not None else DEFAULT_PTZ_SETTLE_SECONDS),
            ),
            exclude_zones=[
                [float(c) for c in zone]
                for zone in (m_raw.get("exclude_zones") or [])
                if len(zone) == 4
            ],
        )

        p_raw = item.get("ptz") or {}
        ptz_cfg = PTZConfig(
            type=str(p_raw.get("type", "none")).lower(),
            host=str(p_raw.get("host", "")),
            port=int(p_raw.get("port", 8899)),
            username=str(p_raw.get("username", "admin")),
            password=str(p_raw.get("password", "")),
            profile_token=p_raw.get("profile_token") or None,
            ptz_url=p_raw.get("ptz_url") or None,
            auth_mode=str(p_raw.get("auth_mode", "auto")).lower(),
            move_mode=str(p_raw.get("move_mode", "continuous")).lower(),
            speed=float(p_raw.get("speed", 0.5)),
            step_duration=float(p_raw.get("step_duration", 0.4)),
            invert_pan=bool(p_raw.get("invert_pan", False)),
            invert_tilt=bool(p_raw.get("invert_tilt", False)),
        )

        rec_mode_raw = item.get("recording_mode")
        rec_mode = RecordingMode(rec_mode_raw) if rec_mode_raw else None

        cam_transport_raw = item.get("rtsp_transport")
        cam_transport: Optional[str] = None
        if cam_transport_raw is not None and str(cam_transport_raw).strip():
            cam_transport = str(cam_transport_raw).strip().lower()
            if cam_transport not in VALID_RTSP_TRANSPORTS:
                raise ValueError(
                    f"Unsupported rtsp_transport for {cam_id}: {cam_transport!r} (expected one of {VALID_RTSP_TRANSPORTS})"
                )

        cam_audio_fix_raw = item.get("audio_fix")
        cam_audio_fix: Optional[str] = None
        if cam_audio_fix_raw is not None and str(cam_audio_fix_raw).strip():
            cam_audio_fix = str(cam_audio_fix_raw).strip().lower()
            if cam_audio_fix not in VALID_AUDIO_FIXES:
                raise ValueError(
                    f"Unsupported audio_fix for {cam_id}: {cam_audio_fix!r} (expected one of {VALID_AUDIO_FIXES})"
                )

        raw_sub = item.get("sub_rtsp")
        cameras.append(
            CameraConfig(
                id=cam_id,
                name=cam_name,
                short_id=short_id,
                main_rtsp=str(item["main_rtsp"]).strip(),
                sub_rtsp=str(raw_sub).strip() if raw_sub is not None else "",
                enabled=bool(item.get("enabled", True)),
                recording_mode=rec_mode,
                rtsp_transport=cam_transport,
                audio_fix=cam_audio_fix,
                armed=bool(item.get("armed", True)),
                motion=motion_cfg,
                ptz=ptz_cfg,
            )
        )

    return StaSiConfig(
        app=app_settings,
        telegram=telegram_settings,
        recording=recording_settings,
        storage=storage_settings,
        cameras=cameras,
        base_dir=base_dir,
        health=health_settings,
    )


class RuntimeStateStore:
    """Persists per-camera runtime overrides (armed, recording_mode, sensitivity) across restarts."""

    def __init__(self, state_file: Path) -> None:
        self.state_file = state_file
        self._data: dict[str, dict[str, Any]] = {}
        self._load()

    def _load(self) -> None:
        if not self.state_file.exists():
            return
        try:
            loaded = json.loads(self.state_file.read_text(encoding="utf-8"))
            if not isinstance(loaded, dict):
                raise ValueError(
                    f"Expected JSON object in {self.state_file}, got {type(loaded).__name__}"
                )
            self._data = loaded
        except Exception as exc:
            bad_path = self.state_file.with_name(f"{self.state_file.name}.bad")
            logger.error(
                "Corrupt state file %s (%s); renaming to %s and starting fresh",
                self.state_file,
                exc,
                bad_path,
            )
            try:
                self.state_file.replace(bad_path)
            except OSError as rename_exc:
                logger.error("Failed to rename corrupt state file %s: %s", self.state_file, rename_exc)
            self._data = {}

    def _save(self) -> None:
        self.state_file.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.state_file.with_suffix(".tmp")
        tmp.write_text(json.dumps(self._data, indent=2), encoding="utf-8")
        tmp.replace(self.state_file)

    def get_camera_state(self, cam_id: str) -> dict[str, Any]:
        return dict(self._data.get(cam_id, {}))

    def update_camera_state(self, cam_id: str, **kwargs: Any) -> None:
        entry = self._data.setdefault(cam_id, {})
        for k, v in kwargs.items():
            entry[k] = v.value if isinstance(v, Enum) else v
        self._save()

    def get_app_setting(self, key: str, default: Any = None) -> Any:
        app_section = self._data.get("_app", {})
        if isinstance(app_section, dict) and key in app_section:
            return app_section[key]
        return default

    def set_app_setting(self, key: str, value: Any) -> None:
        app_section = self._data.setdefault("_app", {})
        if not isinstance(app_section, dict):
            app_section = {}
            self._data["_app"] = app_section
        app_section[key] = value.value if isinstance(value, Enum) else value
        self._save()
