# StaSi — AI Architecture & Interface Reference

> **Purpose:** Fast-path context map for AI coding assistants and maintainers. Read this document **before** scanning `src/stasi/` so you immediately know where every responsibility, public interface, config knob, persistence table, callback route, and architectural invariant lives.

---

## 1. Repository Layout

| Path | Role |
| --- | --- |
| `src/stasi/__main__.py` | CLI entrypoint (`python -m stasi` / `stasi` script); parses `--config`, `--cameras`, `--env`, configures logging, runs `asyncio.run(StaSiApp(cfg).run())`. |
| `src/stasi/config.py` | YAML + `.env` loader (`${VAR}` and `${VAR:-default}`), all config dataclasses & enums (`RecordingMode`, `Sensitivity`), `short_id` normalization/derivation, and `RuntimeStateStore` (`data/state.json`). |
| `src/stasi/app.py` | Top-level `StaSiApp` orchestrator: creates directories, `RuntimeStateStore`, primary + optional mirror `StorageBackend`, `UploadQueueManager`, per-camera `CameraWorker`s, `StaSiTelegramBot`, `CameraHealthMonitor`, and continuous pruner loop. |
| `src/stasi/camera/worker.py` | `CameraWorker` (per-camera lifecycle, state overrides, PTZ suppression, motion cooldown, snapshot/clip dispatch) + `MotionAlertEvent`. |
| `src/stasi/camera/motion.py` | `FrameMotionDetector` (Pillow-only adaptive grayscale background diff + exclusion mask) and `MotionStreamRunner` (`ffmpeg` rawvideo grayscale substream pipe + reconnect backoff). |
| `src/stasi/camera/recorder.py` | `CameraRecorder` (`ffmpeg -c:v copy` HLS RAM ring in `/dev/shm/stasi`, ring-first snapshots, pre+post lossless concat, direct clips, 24/7 continuous SSD flush), `build_rtsp_input_args`, `stop_ffmpeg_process`, `prune_continuous_recordings`. |
| `src/stasi/camera/mediamtx.py` | `MediaMTXClient` — stdlib-only local MediaMTX v3 REST API client (`127.0.0.1:9997`): keeps `<cam_id>_sub` on 24/7 UDP (`sourceOnDemand=False`), pulls `<cam_id>_main` over TCP on dual-stream cameras (`sourceOnDemand=True` with `closeAfter=2s` in `post_only`, or persistent TCP in `pre_post`/`continuous`) to prevent UDP keyframe corruption, guards against `bytesReceived == 0` zombie slots, and auto-re-registers missing paths on proxy restart. |
| `src/stasi/camera/health.py` | `CameraHealthMonitor` (debounced offline/recovery & repeated-RTSP-error warning alerts), `CameraHealthEvent`, and `probe_camera_endpoint` (lightweight ONVIF port probe). |
| `src/stasi/ptz/base.py` | `PTZController` ABC, `NoopPTZ`, `PTZDirection` enum, `PTZPreset` dataclass. |
| `src/stasi/ptz/factory.py` | `PTZ_REGISTRY: dict[str, PTZBuilder]` and `create_ptz_controller(cfg: PTZConfig)`. |
| `src/stasi/ptz/onvif_soap.py` | `OnvifSoapPTZ` — stdlib-only (`urllib` + `xml.etree`) raw SOAP ONVIF PTZ driver (clock skew probe, WS-Security PasswordDigest, XAddr/ProfileToken auto-discovery, `ContinuousMove+Stop` / `RelativeMove`, `GetPresets`/`GotoPreset`). |
| `src/stasi/storage/base.py` | `StorageBackend` ABC, `UploadResult`, `NullStorageBackend`. |
| `src/stasi/storage/gdrive.py` | `GoogleDriveStorage` — Google Drive API v3 backend (OAuth refresh, 5 MB resumable chunks for ≥4 MB files, cached folder hierarchy, optional `anyone` reader permission). |
| `src/stasi/storage/local_copy.py` | `LocalCopyStorage` — atomic copy (`tmp -> replace`) into a mounted folder (pCloud, NAS). |
| `src/stasi/storage/queue.py` | `UploadQueueManager` — durable SQLite WAL queue (`data/queue.db`), exponential backoff retries, optional secondary mirror, `on_upload_complete` async callback, safe `prune_uploaded_spool`, `UploadJob`, `QueueStats`. |
| `src/stasi/bot/telegram_bot.py` | `StaSiTelegramBot` — `python-telegram-bot` v21+ async polling UI: slash commands, inline keyboard callbacks, single-message merged motion alerts (`photo -> video -> Drive buttons`), camera health alerts, and periodic auto-delete sweep. |
| `src/stasi/bot/retention.py` | `MessageRetentionStore` (SQLite `data/telegram_messages.db`), `ALLOWED_AUTO_DELETE_HOURS = (0, 24, 48)`, `normalize_auto_delete_hours`, `effective_ttl_seconds`, `TrackedMessage`. |
| `tools/setup_gdrive.py` | Interactive OAuth 2.0 browser flow to generate `secrets/token.json` and create/verify the Drive root folder. |
| `tools/test_ptz.py` | Standalone zero-dependency ONVIF PTZ probe & interactive CLI (`--ip`, `--port`, `--user`, `--password`, `--probe-only`, `--move`, `--token`). |
| `deploy/deploy.ps1` | Windows PowerShell SSH/SCP tarball deployer (`-HostName`, `-User`, `-RemoteDir`, `-IncludeSecrets`, `-FirstSetup`, `-NoRestart`). |
| `deploy/setup_linux_host.sh` | Idempotent Debian/Mint bootstrap (`ffmpeg`, `.venv`, `pip install -e .`, `stasi.service`). |
| `deploy/stasi.service.template` | `systemd` unit template (`__USER__`, `__INSTALL_DIR__`). |

---

## 2. Runtime Architecture & Event Flow

```mermaid
flowchart TD
    Main["__main__.py / StaSiApp"] --> State["RuntimeStateStore (data/state.json)"]
    Main --> Queue["UploadQueueManager (data/queue.db)"]
    Main --> Bot["StaSiTelegramBot (polling)"]
    Main --> Health["CameraHealthMonitor"]
    Main --> Cam["CameraWorker (1 per enabled camera)"]

    Cam --> Motion["MotionStreamRunner (sub_rtsp -> 160x90 gray @ 2fps)"]
    Cam --> Rec["CameraRecorder (main_rtsp -> /dev/shm ring & MP4)"]
    Cam --> PTZ["PTZController (PTZ_REGISTRY)"]

    Motion -- "MotionResult" --> Cam
    Cam -- "MotionAlertEvent (snap + clip_task)" --> Bot
    Health -- "CameraHealthEvent (offline/online)" --> Bot
    Bot -- "enqueue(snap/clip, event_key)" --> Queue
    Queue -- "upload_file()" --> Primary["StorageBackend (GoogleDrive / LocalCopy / Null)"]
    Queue -. "optional" .-> Mirror["LocalCopyStorage (mirror_dir)"]
    Queue -- "on_upload_complete(UploadJob)" --> Bot
    Bot -- "track/delete expired" --> Ret["MessageRetentionStore (telegram_messages.db)"]
```

### Wiring Summary (`StaSiApp.__init__`)
1. `CameraWorker.on_motion_alert` → `StaSiApp._on_motion_alert` → `StaSiTelegramBot.send_motion_alert(event)`
2. `CameraHealthMonitor.on_health_event` → `StaSiApp._on_health_event` → `StaSiTelegramBot.send_camera_health_alert(event)`
3. `UploadQueueManager.on_upload_complete` → `StaSiTelegramBot.on_upload_complete(job)`
4. `StaSiTelegramBot` holds direct references to `cameras: dict[str, CameraWorker]`, `upload_queue: UploadQueueManager`, and `state_store: RuntimeStateStore`.

---

## 3. Extension Guides (Recipes for Adding Functionality)

### 3.1 Add a New PTZ Driver

1. Create `src/stasi/ptz/<driver_name>.py` implementing `PTZController` (`src/stasi/ptz/base.py`):
   ```python
   class MyBrandPTZ(PTZController):
       def __init__(self, cfg: PTZConfig) -> None: ...

       @property
       def supported(self) -> bool:
           return bool(self.cfg.host)

       async def move(self, direction: PTZDirection, duration_scale: float = 1.0) -> None:
           # Respect self.cfg.speed, self.cfg.step_duration * duration_scale,
           # self.cfg.invert_pan, self.cfg.invert_tilt. Serialize with an asyncio.Lock.
           ...

       # Optional (defaults return [] / raise NotImplementedError):
       async def list_presets(self) -> list[PTZPreset]: ...
       async def goto_preset(self, token: str) -> None: ...
   ```
2. Register it in `PTZ_REGISTRY` in `src/stasi/ptz/factory.py`:
   ```python
   PTZ_REGISTRY["my_brand"] = MyBrandPTZ
   ```
3. Export in `src/stasi/ptz/__init__.py` (optional) and add unit tests in `tests/test_ptz.py`.
4. If the driver needs extra fields beyond `PTZConfig`, add optional fields with defaults to `PTZConfig` and parse them in `load_config()` (`src/stasi/config.py`).
5. **No changes needed** in `CameraWorker` or `StaSiTelegramBot` — motion suppression, D-Pad UI, step scaling (`0.5 / 1.0 / 2.0`), and presets work automatically.

### 3.2 Add a New Storage Backend

1. Create `src/stasi/storage/<backend_name>.py` implementing `StorageBackend` (`src/stasi/storage/base.py`):
   ```python
   class MyCloudStorage(StorageBackend):
       @property
       def name(self) -> str:
           return "MyCloud"

       def upload_file(self, local_path: Path, folder_parts: list[str]) -> UploadResult:
           # Blocking I/O is fine; UploadQueueManager calls this via asyncio.to_thread().
           # folder_parts is [cam_name, "YYYY-MM-DD"].
           # Return UploadResult(remote_id=..., web_link="https://..." or None).
           ...
   ```
2. Add its config dataclass to `StorageSettings` and parse in `load_config()` (`src/stasi/config.py`).
3. Wire it in `StaSiApp._build_primary_backend()` (`src/stasi/app.py`).
4. Export in `src/stasi/storage/__init__.py` and add tests in `tests/test_queue.py`.
5. **No changes needed** in `UploadQueueManager` or `StaSiTelegramBot` — retries, SQLite persistence, and Drive/URL link attachment (`if job.web_link:`) work automatically.

### 3.3 Add a New Telegram Slash Command or Inline Button

All Telegram UI lives in `src/stasi/bot/telegram_bot.py`:
1. **Slash command:**
   - Add `BotCommand("mycmd", "Short description")` to `BOT_COMMANDS`.
   - Implement `async def _cmd_mycmd(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None`.
   - First line MUST enforce auth: `if not self._is_authorized(update) or not update.effective_message: return`.
   - Prefer `await self._reply_tracked(update, text, kind="...", ...)` so auto-delete tracks the reply.
   - Register in `StaSiTelegramBot.start()`: `self._app.add_handler(CommandHandler("mycmd", self._cmd_mycmd))`.
   - Update `_build_help_text()`.
2. **Inline button (`callback_data`):**
   - Route inside `_on_callback()` (`parts = query.data.split(":")`, `action = parts[0]`).
   - Always call `await self._safe_answer(query, ...)` (resilient to transient network blips).
   - **Existing `callback_data` namespace (do NOT collide):**

     | Pattern | Scope | Meaning |
     | --- | --- | --- |
     | `menu:main` | Global | Show main camera grid |
     | `sys:status`, `sys:help` | Global | Show status or help |
     | `logs:view:<all\|err\|mtx\|cam_id>`, `logs:live:<filter>`, `logs:stop:<filter>`, `logs:file` | Global | View logs (including MediaMTX), 60s live tail, stop tail, or download `.txt` log |
     | `autodel:menu`, `autodel:set:<0\|24\|48>` | Global | Auto-delete menu / set TTL |
     | `all:arm`, `all:disarm`, `all:snap`, `all:mute:<mins>` | Global | Bulk actions on all cameras |
     | `cam:<cam_id>` | Per-camera | Open/refresh camera control panel |
     | `snap:<cam_id>` | Per-camera | Instant HD snapshot |
     | `clip:<cam_id>` | Per-camera | Record manual clip (`manual_clip_seconds`) |
     | `step:<cam_id>` | Per-camera | Cycle chat's PTZ step (`short`/`med`/`long`) |
     | `ptz:<cam_id>:<left\|right\|up\|down>` | Per-camera | Nudge PTZ + send post-move snapshot |
     | `presets:<cam_id>` | Per-camera | List camera's ONVIF presets (up to 8) |
     | `preset:<cam_id>:<token>` | Per-camera | Move to preset + send post-move snapshot |
     | `arm:<cam_id>:<0\|1>` | Per-camera | Disarm / Arm camera |
     | `mute:<cam_id>:<mins>` | Per-camera | Mute (`>0`) or unmute (`0`) camera |
     | `mode:<cam_id>:<pre_post\|post_only\|continuous>` | Per-camera | Live-switch recording mode |
     | `rtsp:<cam_id>:<proxy\|udp\|tcp>` | Per-camera | Live-switch RTSP transport (MediaMTX proxy vs direct UDP/TCP) |
     | `sens:<cam_id>:<low\|medium\|high>` | Per-camera | Live-switch motion sensitivity |

### 3.4 Add a New Config Option or Runtime-Persisted Setting

- **Static config:** Add field with default to the relevant `@dataclass` in `src/stasi/config.py`, parse/validate it in `load_config()`, and document it in `config/config.yaml.example` or `config/cameras.yaml.example`.
- **Runtime-persisted override (`data/state.json`):**
  - Per-camera: `state_store.get_camera_state(cam_id)` / `state_store.update_camera_state(cam_id, key=val)` (Enums are auto-serialized via `.value`).
  - Global app setting: `state_store.get_app_setting(key, default)` / `state_store.set_app_setting(key, val)` (stored under `state["_app"]`).

---

## 4. Complete Module & Public Interface Reference

### `stasi.config`
- **Enums:**
  - `RecordingMode(str, Enum)`: `PRE_POST="pre_post"`, `POST_ONLY="post_only"`, `CONTINUOUS="continuous"` (`.label` → human display name).
  - `Sensitivity(str, Enum)`:
    - `.thresholds -> tuple[int, float]` (wake-up bar to start a new alert): `LOW` `(35, 3.0%)`, `MEDIUM` `(25, 1.5%)`, `HIGH` `(18, 0.7%)`.
    - `.sustain_thresholds -> tuple[int, float]` (stay-awake hysteresis bar to extend an active clip; ignored when idle): `LOW` `(25, 1.2%)`, `MEDIUM` `(20, 0.7%)`, `HIGH` `(16, 0.4%)`.
- **Dataclasses:**
  - `StaSiConfig(app, telegram, recording, storage, cameras, base_dir, health)` — `.resolve_path(p: Path) -> Path`.
  - `AppSettings(data_dir, log_dir, log_max_mb, log_backup_count, ram_buffer_dir, ffmpeg_bin, log_level, rtsp_transport, mediamtx_rtsp_base, mediamtx_api_url, mediamtx_upstream_transport)` — `.resolved_ram_buffer_dir() -> Path` (uses `/dev/shm/stasi` on POSIX if writable, else `<data_dir>/ram_buffer`).
  - `HealthSettings(enabled, check_interval_seconds, offline_grace_seconds, startup_grace_seconds, notify_recovery, error_burst_threshold, error_burst_window_seconds, error_alert_cooldown_seconds)`.
  - `TelegramSettings(bot_token, allowed_chat_ids, send_clip_in_telegram, max_telegram_video_mb, auto_delete_hours)`.
  - `RecordingSettings(default_mode, pre_seconds, post_seconds, max_clip_seconds, ring_segment_seconds, continuous_segment_seconds, max_continuous_gb, manual_clip_seconds, audio_fix)`.
  - `StorageSettings(backend, mirror_dir, gdrive: GDriveSettings, spool: SpoolSettings)`.
  - `CameraConfig(id, name, main_rtsp, sub_rtsp, short_id, enabled, recording_mode, rtsp_transport, audio_fix, armed, motion: MotionConfig, ptz: PTZConfig)`.
  - Constants: `VALID_RTSP_TRANSPORTS = ("udp", "tcp", "proxy")`, `VALID_AUDIO_FIXES = ("dedup_pcma_16k", "none", "mute")`.
- **Functions & Classes:**
  - `load_config(config_path="config/config.yaml", cameras_path="config/cameras.yaml", env_path=".env") -> StaSiConfig`
  - `normalize_short_id(raw: str) -> str` (lowercase `[a-z0-9_-]`, max 16 chars)
  - `RuntimeStateStore(state_file: Path)` — atomic JSON write (`.tmp` → `replace`).

### `stasi.app`
- `StaSiApp(config: StaSiConfig)`:
  - Attributes: `config`, `data_dir`, `spool_dir`, `continuous_dir`, `ram_dir`, `state_store`, `upload_queue`, `cameras: dict[str, CameraWorker]`, `bot`, `health_monitor`.
  - `async run() -> None` (installs SIGINT/SIGTERM handlers on POSIX, starts queue, pruner, cameras, bot, health monitor; waits until stop; calls `shutdown()`).
  - `async shutdown() -> None` (reverse teardown: health monitor → bot → cameras → pruner → upload queue).

### `stasi.camera`
- `CameraWorker` (`worker.py`):
  - Properties: `id`, `name`, `short_id` (attr), `armed` (attr), `online`, `is_healthy`, `last_error`, `recording_mode`, `sensitivity`, `is_muted`, `last_motion_dt`, `offline_since_ts`, `ptz`, `recorder`, `motion_runner`.
  - Lifecycle: `async start()`, `async stop()`.
  - Live controls: `set_short_id(new_short_id) -> str`, `set_armed(bool)`, `mute_for(minutes: int)`, `unmute()`, `async set_recording_mode(RecordingMode)`, `async set_rtsp_transport(transport: str) -> str`, `set_sensitivity(Sensitivity)`, `mute_remaining_seconds() -> int`, `offline_duration_seconds() -> Optional[float]`, `record_rtsp_error(detail, now=None)`, `record_proxy_upstream_drop(detail, now=None)`.
  - PTZ (with automatic motion suppression): `async move_ptz(direction: PTZDirection, duration_scale=1.0)`, `async list_presets() -> list[PTZPreset]`, `async goto_preset(token: str)`.
  - Capture: `async take_snapshot(kind="manual") -> Path`, `async record_manual_clip(duration_seconds=None) -> Path`.
- `MotionAlertEvent(cam_id, cam_name, timestamp, changed_percent, snapshot_path, clip_task: asyncio.Task[Optional[Path]], short_id="")`.
- `FrameMotionDetector` (`motion.py`): `reset()`, `process_raw_frame(raw_bytes: bytes, now=None) -> MotionResult(triggered, changed_percent, timestamp, sustained)`.
- `MotionStreamRunner` (`motion.py`): `start()`, `async stop()`, `wake_reconnect()`, `set_sensitivity(Sensitivity)`, `suppress_for(seconds: float)` (invokes `on_motion` when `triggered or sustained`; `CameraWorker` only starts alerts on `triggered`, uses `sustained` to extend `_active_motion_ts`, measures `cooldown_seconds` from clip end, and applies escalating `60s -> 300s` backoff on RTSP capture failure).
- `CameraRecorder` (`recorder.py`):
  - `mode` property, `is_ring_fresh(max_age_seconds=20.0) -> bool`, `async start(mode=None)`, `async set_mode(RecordingMode)`, `async stop()`.
  - `async capture_snapshot(output_path, prefer_ring=True) -> Path`.
  - `async start_post_only_event(snap_path, clip_path, duration_seconds=None, max_duration_seconds=None, last_motion_ts_fn=None) -> Callable[[], Awaitable[Path]]` (single-session dual-output; stops cleanly via a single `SIGINT` with `-nostdin` once `post_seconds` of quiet elapses or `max_clip_seconds` hits).
  - `async record_direct_clip(output_path, duration_seconds, max_duration_seconds=None, last_motion_ts_fn=None) -> Path` (resets `last_clip_truncated`, supports dynamic-stop polling, and flags premature stream EOFs).
  - `async record_manual_or_direct_clip(output_path, duration_seconds) -> Path` (in `pre_post`/`continuous`, skips stale pre-segments and trims concat cleanly via `-t <duration_seconds>`).
  - `async record_motion_clip(output_path, last_motion_ts_fn=None) -> Path`.
  - Helpers & constants: `build_rtsp_input_args(transport="udp", timeout_us="20000000") -> list[str]`, `async stop_ffmpeg_process(proc, timeout=3.0)`, `prune_continuous_recordings(continuous_root, max_gb) -> int`, `PROXY_ON_DEMAND_TCP_MAX_CLIP_SECONDS = 52`, `AUDIO_DEDUP_PCMA_16K_FILTER = "aselect='not(mod(n,2))',asetrate=16000,asetpts=N/SR/TB"`.
- `MediaMTXClient` (`mediamtx.py`):
  - `proxy_urls_for(cam_id, has_distinct_sub=True) -> tuple[str, str]`
  - `check_path_state_sync(path_name, require_bytes=True) -> str` (`'ready' | 'not_ready' | 'missing' | 'unreachable'`)
  - `async ensure_camera_paths(cam_id, main_rtsp, sub_rtsp, main_on_demand=False) -> tuple[str, str]`
  - `async remove_camera_paths(cam_id) -> None`
  - `async ensure_path_configured(cam_id, target, main_rtsp, sub_rtsp, main_on_demand=True) -> str`
  - `async wait_until_path_ready(cam_id, target, main_rtsp, sub_rtsp, stop_event=None, wake_event=None, max_wait_seconds=12.0, poll_interval=1.0, main_on_demand=False) -> tuple[str, float, bool]`.
- `CameraHealthMonitor` (`health.py`):
  - `start()`, `async stop()`, `async check_once() -> list[CameraHealthEvent]`.
  - `probe_camera_endpoint(cam: CameraWorker, timeout=3.0) -> str`.

### `stasi.ptz`
- `PTZDirection`: `LEFT`, `RIGHT`, `UP`, `DOWN`.
- `PTZPreset(token: str, name: str)`.
- `PTZController` ABC: `supported: bool`, `async move(direction, duration_scale=1.0)`, `async list_presets() -> list[PTZPreset]`, `async goto_preset(token: str)`.
- `NoopPTZ`: `supported = False`.
- `OnvifSoapPTZ(cfg: PTZConfig)`: lazy `_discover_sync()` under `asyncio.Lock`, `asyncio.to_thread` wrapper for SOAP calls.
- `PTZ_REGISTRY: dict[str, PTZBuilder]` (`"none"`, `"onvif_soap"`), `create_ptz_controller(cfg: PTZConfig) -> PTZController`.

### `stasi.storage`
- `UploadResult(remote_id: str, web_link: Optional[str] = None)`.
- `StorageBackend` ABC: `name: str`, `upload_file(local_path: Path, folder_parts: list[str]) -> UploadResult`.
- Implementations: `GoogleDriveStorage(settings, base_dir)`, `LocalCopyStorage(target_root)`, `NullStorageBackend()`.
- `UploadQueueManager(db_path, spool_dir, backend, settings, mirror_backend=None, on_upload_complete=None)`:
  - `enqueue(local_path, cam_id, cam_name, date_folder, kind, notify_chat_id=None, notify_message_id=None, event_key=None) -> int`
  - `get_stats() -> QueueStats`, `prune_uploaded_spool() -> int`
  - `start()`, `async stop()`, `async process_one_now() -> bool`.

### `stasi.bot`
- `StaSiTelegramBot(config, cameras, upload_queue, state_store=None, retention_store=None)`:
  - `async start()`, `async stop()`.
  - `resolve_camera(token: str) -> Optional[CameraWorker]` (exact `short_id` → exact `id` → exact `name` → unique prefix ≥2 chars).
  - `set_auto_delete_hours(hours: int) -> int` (only `0`, `24`, `48`).
  - `async sweep_expired_messages(now=None) -> int`.
  - `async send_motion_alert(event: MotionAlertEvent) -> None`.
  - `async send_camera_health_alert(event: CameraHealthEvent) -> None`.
  - `async on_upload_complete(job: UploadJob) -> None`.
- Helpers: `parse_duration_minutes(raw: str) -> Optional[int]`, `format_minutes(mins: int) -> str`, `normalize_auto_delete_hours(raw) -> Optional[int]`.
- `MessageRetentionStore(db_path)`: `record(chat_id, message_id, kind="bot", sent_at=None)`, `get_due_messages(hours, now=None, limit=50)`, `remove(chat_id, message_id)`, `prune_unremovable(now=None) -> int`, `count() -> int`.

---

## 5. Persistence & Filesystem Contracts

| Path | Format / Schema | Notes |
| --- | --- | --- |
| `data/state.json` | JSON dict `{ "<cam_id>": { "armed", "short_id", "recording_mode", "rtsp_transport", "sensitivity", "muted_until_ts" }, "_app": { "auto_delete_hours" } }` | Overrides YAML defaults on restart. Written atomically via `.tmp`. |
| `data/queue.db` | SQLite WAL, table `uploads(id, local_path, cam_id, cam_name, date_folder, kind, status, attempts, next_retry_at, remote_id, web_link, last_error, created_at, uploaded_at, notify_chat_id, notify_message_id, event_key)` | `status` ∈ `{'pending', 'retrying', 'uploaded', 'missing'}`. Index on `(status, next_retry_at)`. |
| `data/telegram_messages.db` | SQLite WAL, table `bot_messages(chat_id, message_id, kind, sent_at)` PK `(chat_id, message_id)` | Index on `sent_at`. Rows >49h auto-pruned (`TELEGRAM_HARD_LIMIT_SECONDS`). |
| `data/spool/<cam_id>/<YYYY-MM-DD>/` | `<cam_id>_<HH-MM-SS>_<kind>.<jpg\|mp4>` | Local-first spool; pruned **only** after `status='uploaded'`. |
| `data/continuous/<cam_id>/` | `<YYYY-MM-DD_HH-MM-SS>.mp4` | 24/7 loop files; oldest pruned when total > `max_continuous_gb` (never deletes newest file per dir). |
| `/dev/shm/stasi/<cam_id>/` | `seg_<run_tag_ms>_%06d.ts` + `ring.m3u8` | HLS ring with `-hls_flags temp_file+omit_endlist`; `.tmp` only renamed to `.ts` when finalized. |

---

## 6. Critical Architectural Invariants (DO NOT BREAK)

1. **No OpenCV / No AVX2 assumptions:** Target hardware includes Intel Pentium SU4100 (no AVX/SSE4.2). Keep motion detection pure `ffmpeg` pipe + `Pillow`.
2. **2-RTSP-session budget camera cap:** Many cheap IP cameras reject a 3rd simultaneous RTSP connection. Because `pre_post`/`continuous` already holds 2 sessions (`sub_rtsp` motion + `main_rtsp` HLS ring), **always** keep ring-first snapshots (`_capture_snapshot_from_ring`) and ring-based manual clips (`record_manual_or_direct_clip`), and **always** stop `ffmpeg` with `SIGINT` first (`stop_ffmpeg_process`) so it sends RTSP `TEARDOWN` and frees the camera slot cleanly.
3. **Hybrid MediaMTX & Direct UDP/TCP RTSP rules:** Budget LIVE555 RTSP servers ignore TCP keepalives (hard-resetting TCP at 60s/110s) and only refresh liveness via UDP RTCP Receiver Reports, while large 2K H.264 keyframes suffer Wi-Fi UDP packet loss. In `proxy` mode on dual-stream cameras, always keep `<cam_id>_sub` on **24/7 UDP** (`sourceOnDemand=False`) and pull `<cam_id>_main` over **TCP** (on-demand with `sourceOnDemandCloseAfter=2s` and `52s` clip cap in `post_only`; persistent TCP in `pre_post`/`continuous`). In direct mode, keep `"udp"` as default with per-camera `"tcp"` override.
4. **Budget IPC audio repair (`audio_fix`) & Python 3.12 child reaping:** Jooan/Cam720 firmware duplicates every 640-byte 16 kHz G.711 A-law frame back-to-back and triggers MediaMTX's RFC 3551 `PCMA/8000` rewrite (4× stretched slow-mo audio). Keep `audio_fix="dedup_pcma_16k"` (`aselect='not(mod(n,2))',asetrate=16000,asetpts=N/SR/TB`) as default with per-camera `"none"` / `"mute"` overrides. In `MotionStreamRunner`, always `await proc.wait()` on stdout EOF before signaling to avoid Python 3.12 `PidfdChildWatcher` `rc=255` race warnings.
5. **Single-ding motion alerts:** `send_motion_alert()` sends **one** photo message, `_finalize_motion_clip()` replaces it in-place via `edit_message_media(InputMediaVideo)` using the detection still as `thumbnail`, and `on_upload_complete()` attaches Drive URL buttons in-place via `edit_message_caption()`. Never emit separate notification messages per artifact.
6. **Telegram 48h `deleteMessage` hard limit:** Telegram refuses bot `deleteMessage` once a message is ≥48h old. Keep `TELEGRAM_48H_SAFE_SECONDS = 47h 45m` for the `48h` option, and remember auto-delete **never** touches local files or Google Drive.
7. **PTZ self-trigger suppression:** Both `move_ptz()` and `goto_preset()` suppress motion and continuously reset `FrameMotionDetector` for `settle + 5s` before the move and `settle` (≥6s / ≥7s) after completion so panning + RTSP lag + auto-exposure never fire false alerts.
8. **Zero data loss in spool pruning:** `UploadQueueManager.prune_uploaded_spool()` MUST ONLY unlink files with `status = 'uploaded'`. Pending/retrying files must survive indefinitely during outages.
9. **Stale ring guard:** `_select_pre_segments()` refuses ring segments older than `MAX_RING_STALE_SECONDS` (20s) and `_capture_pre_post_clip()` falls back to `record_direct_clip()` if no post-trigger segments arrive.
10. **`deploy.ps1` secret safety:** Never include `.env`, `secrets/`, `config/config.yaml`, or `config/cameras.yaml` in default deploys without `-IncludeSecrets`, and never commit them to Git.
11. **Single bot polling instance:** Never start two StaSi processes with the same `TELEGRAM_BOT_TOKEN`.

---

## 7. Test Suite & Dev Commands

Run the full test suite (all tests are offline/mocked — no live cameras, Telegram, or Google Drive required):

```powershell
uv run pytest
```

| Test File | What It Verifies |
| --- | --- |
| `tests/test_app.py` | Boot-failure `shutdown()` cleanup, continuous pruner error resilience, secondary mirror backend. |
| `tests/test_config.py` | Example YAML + `.env` expansion, `short_id` derivation, `RuntimeStateStore` round-trip. |
| `tests/test_gdrive.py` | Drive OAuth refresh, folder caching, resumable uploads, error handling. |
| `tests/test_motion.py` | Static scene silence, post-warmup trigger, exclusion zone masking, PTZ background reset. |
| `tests/test_recorder.py` | Stale ring rejection, post-segment fallback, pre+post concat, manual clip exact `-t` trimming, `audio_fix` modes, continuous flush + pruning, UDP/TCP flags, ring-first manual snapshot, premature EOF detection (`start_post_only_event` & `record_direct_clip`). |
| `tests/test_mediamtx.py` | Hybrid MediaMTX TCP-main/UDP-sub path modes, `bytesReceived > 0` zombie-slot guard, missing-path recovery, 52s clip cap, benign decode stderr filtering, upstream drop deduplication, and clean EOF child reaping. |
| `tests/test_health.py` | Grace periods (startup + runtime), single offline alert + recovery alert, Telegram health message formatting. |
| `tests/test_ptz.py` | `PTZ_REGISTRY` factory, WS-Security Digest header generation, direction vectors + pan/tilt inversion. |
| `tests/test_queue.py` | Enqueue → upload → `on_upload_complete` callback, exponential retry + safe spool pruning, legacy `event_key` DB migration. |
| `tests/test_telegram_bot.py` | Duration parsing, `BOT_COMMANDS` + `resolve_camera`, single-message alert merge (`photo -> video -> Drive buttons`), auto-delete 24h/48h + persistence. |
