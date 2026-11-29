# Future Architecture Proposal: Native Android App (Replacing or Complementing Telegram)

> **Status:** Theoretical design note / future enhancement idea. No code changes implemented yet.

---

## Overview

StaSi's core runtime (`StaSiApp` in `src/stasi/app.py`) already separates camera orchestration (`CameraWorker`, `CameraHealthMonitor`, `UploadQueueManager`) from the notification/control frontend (`StaSiTelegramBot`).

An Android app can either **replace** Telegram or run **alongside** it by adding a lightweight authenticated **FastAPI / WebSocket API** on the Linux host (`192.168.178.80`).

---

## Core Components

### 1. Control & On-Demand Recording (REST / WebSocket API)
Expose authenticated endpoints on the Linux host that map directly to existing `CameraWorker` methods:
- **Live control:** `set_armed()`, `mute_for()`, `unmute()`, `set_recording_mode()`, `set_sensitivity()`, `set_rtsp_transport()`
- **On-demand capture:** `take_snapshot()`, `record_manual_clip()`
- **System status & history:** Camera online/offline states, upload queue stats, and locally spooled or Google Drive clips/stills

### 2. Live Streams & Camera Switching (Respecting the 2-RTSP-Session Cap)
- **Critical hardware constraint:** Budget Jooan/Cam720 cameras cap concurrent RTSP connections at **2 sessions** (`ch00_1` motion substream + `ch00_0` HD capture/ring). The Android app must **never** connect directly to `:554` on the cameras.
- **Solution — Local Stream Relay (`go2rtc` or `MediaMTX` on `.80`):**
  - The Linux host holds **one** RTSP connection per camera stream and re-serves it locally via **WebRTC / MSE / HLS** (and can even feed StaSi's own `ffmpeg` motion/recording pipelines from `localhost` so each camera only sees 1 RTSP client total).
  - Switching between cameras in the Android app simply swaps which WebRTC/MSE stream URL the player subscribes to—with zero extra RTSP load on the camera.

### 3. Live Pan & Tilt (PTZ)
- An on-screen D-Pad or virtual joystick in the Android app sends WebSocket or HTTP commands to `.80` → `CameraWorker.move_ptz()` / `goto_preset()`.
- StaSi's existing `ptz_settle_seconds` motion-suppression guard automatically prevents panning from triggering false motion alerts while you watch the low-latency WebRTC feed.

### 4. Push Notifications (Replacing Telegram Alerts)
Hook `on_motion_alert` and `on_health_event` to push notifications to the phone:
- **Option A — Firebase Cloud Messaging (FCM):** Wakes the Android app instantly even in Doze mode, carrying the alert metadata + thumbnail URL. Tapping the notification opens the app straight to the still, clip (served from `.80` or Drive), or live camera view.
- **Option B — 100% Self-Hosted (No Google FCM):** Run **ntfy** / **UnifiedPush** on `.80` over VPN.

### 5. Remote Access Security
- Cameras remain **100% WAN-blocked** in the router.
- The Android phone connects only to the Linux host (`.80`) over **WireGuard** (e.g., FRITZ!Box WireGuard) or **Tailscale** (zero open ports on the router), or via an HTTPS reverse proxy with token/mTLS authentication.
