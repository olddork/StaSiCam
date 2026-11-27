# StaSi — Step-by-Step Setup Guide

This guide walks through setting up **StaSi** on your **Acer Aspire 1825PTZ (Linux Mint Xfce)** and deploying from your **Windows** machine over LAN.

---

## 1. Enable SSH on the Acer Linux Mint Laptop (One-Time)

On the Linux Mint laptop, open a terminal and run:

```bash
sudo apt update && sudo apt install -y openssh-server
sudo systemctl enable --now ssh
hostname -I
```

Note the laptop's local IP address (e.g., `192.168.178.40`) and your Linux username (`whoami`).

### Optional: Passwordless SSH from Windows
On Windows PowerShell (so `deploy.ps1` doesn't ask for your Linux password every time):

```powershell
# Generate a key if you don't already have ~/.ssh/id_ed25519
if (!(Test-Path "$env:USERPROFILE\.ssh\id_ed25519")) { ssh-keygen -t ed25519 }
type "$env:USERPROFILE\.ssh\id_ed25519.pub" | ssh <LINUX_USER>@<ACER_IP> "mkdir -p ~/.ssh && cat >> ~/.ssh/authorized_keys && chmod 600 ~/.ssh/authorized_keys"
```

### Keep the Acer Running with the Lid Closed
On the Linux Mint laptop:
1. Edit `/etc/systemd/logind.conf` (`sudo nano /etc/systemd/logind.conf`) and set:
   ```ini
   HandleLidSwitch=ignore
   HandleLidSwitchExternalPower=ignore
   ```
2. Apply: `sudo systemctl restart systemd-logind`
3. Also disable automatic sleep in **Xfce Power Manager** (Settings → Power Manager → System → When inactive: Never).

---

## 2. Create Your Telegram Bot & Get Your Chat ID

1. In Telegram, message **@BotFather** and run `/newbot`.
2. Choose a name and username; copy the **Bot Token**.
3. Get your personal numeric **Chat ID**:
   - Message **@userinfobot** (or **@raw_data_bot**) on Telegram — it immediately replies with your numeric ID (e.g., `123456789`).
   - Send `/start` to your newly created bot so it is allowed to message you.

---

## 3. Set Up Direct Google Drive API Access (Reliable Uploads + Links)

Writing to a mounted Google Drive folder (FUSE/GVFS) is slow and fragile. StaSi writes locally to the Acer's 512 GB SSD first, then uploads asynchronously via the official Google Drive REST API with automatic retries.

1. Go to [Google Cloud Console](https://console.cloud.google.com/) and create a project (e.g., `StaSi-Cam`).
2. Navigate to **APIs & Services → Library**, search for **Google Drive API**, and click **Enable**.
3. Navigate to **APIs & Services → OAuth consent screen**:
   - Choose **External** (or Internal if Workspace).
   - Fill in app name (`StaSi`) and your email.
   - Under **Test users**, add your own Google account email (so you don't need Google app verification!).
   - *(Tip: If you leave the OAuth app in "Testing" mode, Google expires refresh tokens after 7 days. To keep your token working indefinitely without re-authorizing every week, click **Publish App** on the OAuth consent screen — you do NOT need to submit for verification for personal use; just click "Advanced → Go to StaSi (unsafe)" once during sign-in.)*
4. Navigate to **APIs & Services → Credentials → Create Credentials → OAuth client ID**:
   - Application type: **Desktop app**.
   - Download the JSON file and save it on Windows as `b:\StaSi\secrets\credentials.json`.
5. Run the one-time authorization helper on Windows:
   ```powershell
   cd b:\StaSi
   uv run python tools/setup_gdrive.py
   ```
   A browser window opens → sign in → grant access to the `StaSi` folder.
   This creates `b:\StaSi\secrets\token.json` and prints the link to your `StaSi` Google Drive folder.
6. **Easy sharing with family/friends:** Open that `StaSi` folder in Google Drive once and share the folder with whoever should see clips. All future camera subfolders and clips inherit access automatically!

---

## 4. Configure Local Settings & Cameras

On Windows, copy the three template files:

```powershell
cd b:\StaSi
copy .env.example .env
copy config\config.yaml.example config\config.yaml
copy config\cameras.yaml.example config\cameras.yaml
```

1. Edit `.env`:
   - Set `TELEGRAM_BOT_TOKEN`
   - Set `TELEGRAM_ALLOWED_CHAT_IDS` (comma-separated if multiple family members should control/receive alerts)
   - Verify `CAM_USER=admin` and `CAM_PASS=YOUR_CAM_PASS`
2. Edit `config/cameras.yaml`:
   - Put in the static local IPs of your two cameras (`cam1`, `cam2`).
   - Keep `cam3` set to `enabled: false` until you add the 3rd camera.
3. Optional: In `config/config.yaml`, if you also want a local copy mirrored to your pCloud mount on Linux Mint, set `storage.mirror_dir: "/home/<USER>/pCloudDrive/StaSi"`.

---

## 5. Deploy to the Acer Linux Mint Laptop

First-time deploy (copies code + configs + `secrets/token.json`, installs `ffmpeg`, creates `.venv`, and registers `stasi.service`):

```powershell
cd b:\StaSi
.\deploy\deploy.ps1 -HostName <ACER_IP> -User <LINUX_USER> -IncludeSecrets -FirstSetup
```

Then start the service on the Acer:

```powershell
ssh -t <LINUX_USER>@<ACER_IP> "sudo systemctl restart stasi.service && journalctl -u stasi.service -n 30 --no-pager"
```

For all future code updates from Windows:

```powershell
.\deploy\deploy.ps1 -HostName <ACER_IP> -User <LINUX_USER>
```

---

## 6. Router Hardening (Recommended)

Once you confirm Telegram snapshots, PTZ control, and motion alerts work:
1. Assign **static DHCP reservations** to each camera and to the Acer laptop in your router.
2. **Block WAN (internet) access** for the cameras in your router's parental controls / firewall while keeping LAN access enabled.
   - Cameras continue streaming RTSP and responding to ONVIF locally to the Acer, with zero unsolicited cloud traffic.

---

## Adding Camera #3 (or Other Brands Later)

Edit `config/cameras.yaml`, add/enable a new camera entry, and redeploy with `-IncludeSecrets`:
- **Same Jooan/Cam720 model:** Just set `enabled: true` on `cam3` and update its IP.
- **Fixed / non-PTZ RTSP camera (e.g., ESP32-CAM, Reolink fixed, Tapo):** Set `ptz.type: "none"` and paste its `main_rtsp` / `sub_rtsp` URLs.
- **Custom PTZ protocol:** Implement a small subclass of `PTZController` in `src/stasi/ptz/` and register it in `PTZ_REGISTRY`.
