# StaSi

Lightweight, expandable multi-camera RTSP/ONVIF surveillance system designed for low-power Linux hosts (such as an Acer Aspire 1825PTZ running Linux Mint Xfce), controlled via Telegram with reliable Google Drive archival.

## Key Features

- **Ultra-low CPU footprint:** Motion detection runs on each camera's low-res substream (`160x90` grayscale @ 2 FPS via `ffmpeg` + Pillow — no OpenCV or AVX2 required). HD clips are recorded using `ffmpeg -c copy` (zero re-encoding).
- **3 Live-Switchable Recording Modes (per camera in Telegram, with dynamic "record until motion stops" & sustain hysteresis):**
  - **Pre+Post Clip (`pre_post`):** Maintains a rolling RAM ring buffer in `/dev/shm/stasi` (zero SSD wear while idle) and losslessly concatenates pre-motion footage + ongoing movement until `post_seconds` of calm (up to `max_clip_seconds`).
  - **Post-Only (`post_only`):** Zero idle HD stream; opens a single RTSP session on trigger to grab an instant HD snapshot and record continuously until movement stops.
  - **24/7 Loop + Events (`continuous`):** Records continuous local SSD segments with automatic disk-quota pruning, plus dynamic motion event snapshots & clips to Google Drive.
- **Rock-solid Google Drive Uploads:** Local SSD spool + durable SQLite upload queue with exponential backoff retries on outages + clickable Google Drive links attached directly onto the alert message (optional secondary mirror to pCloud mount).
- **Single-Ding Motion Notifications:** Sends one instant HD snapshot on motion, then upgrades that same Telegram message in-place with the playable video clip (using the detection still as thumbnail) and Google Drive buttons — zero duplicate notification pings.
- **Full Telegram Control Panel & Slash Autocomplete:** Registers native `/` command suggestions (`/menu`, `/help`, `/mute <cam> <minutes>`, `/unmute`, `/snap`, `/clip`, `/arm`, `/disarm`, `/camid`, `/status`), short customizable camera IDs (`short_id` in `cameras.yaml` or live via `/camid`), interactive PTZ D-Pad, and live recording-mode switcher.
- **Expandable:** Add cameras or different brands directly in `config/cameras.yaml` with pluggable PTZ drivers.

## Quick Links

- **Complete Operations & Maintenance Manual (start here!):** [docs/MANUAL.md](docs/MANUAL.md)
- **AI Architecture & Interface Reference (for AI assistants & devs):** [docs/AI_INTERFACES.md](docs/AI_INTERFACES.md)
- Quick first-time setup checklist: [docs/SETUP.md](docs/SETUP.md)
- PTZ diagnostic tool: `python tools/test_ptz.py --ip <CAMERA_IP>`
- Google Drive OAuth helper: `uv run python tools/setup_gdrive.py`
- Deploy from Windows to Linux Mint: `.\deploy\deploy.ps1 -HostName <ACER_IP> -User <USER>` (add `-IncludeSecrets` when updating `.env` or `config/*.yaml`)
