# Deploying & Restarting StaSi on the Linux Host

## Quick Deploy + Restart (Passwordless)

From the Windows workspace root (`b:\StaSi`), run:

```powershell
powershell -ExecutionPolicy Bypass -File .\deploy\deploy.ps1 -HostName 192.168.178.80 -User steffen
```

Pass `-NoRestart` to sync code without restarting the service, or `-IncludeSecrets` only when intentionally updating `.env`, `secrets/`, or `config/*.yaml`.

## How Passwordless Restart Works

`stasi.service` is a system unit (`/etc/systemd/system/stasi.service`) configured with:

- `User=steffen`
- `Restart=always`
- `RestartSec=5`
- `WorkingDirectory=/home/steffen/stasi` (editable install in `.venv`, **not** a git repository)

Because `steffen` does not have passwordless `sudo` for `systemctl`, **do not** block on `sudo systemctl stop/start/restart`. Instead, `deploy/deploy.ps1` updates the files over SSH/SCP, runs `.venv/bin/pip install -q -e .`, and restarts the service by sending `SIGTERM` to the `steffen`-owned `MainPID`:

```bash
pid=$(systemctl show -p MainPID --value stasi.service)
[ "$pid" -gt 0 ] && kill -TERM "$pid"
sleep 6
systemctl --no-pager -n 15 status stasi.service
```

`systemd` detects the clean `SIGTERM` exit and automatically starts a fresh `stasi.service` process after `RestartSec=5`.

## Manual Stop / Update / Start Pattern (Without `sudo`)

1. If you need to pause or restart manually over SSH:
   - `systemctl show -p MainPID --value stasi.service` returns the `python` PID owned by `steffen`.
   - `kill -TERM "$pid"` triggers a clean shutdown (`StaSiApp.shutdown()` stops `ffmpeg` children and flushes state), after which `systemd` restarts it in ~5s.
2. Verify the new process and `ffmpeg` child streams are healthy:
   ```bash
   ssh steffen@192.168.178.80 "systemctl status stasi.service --no-pager -n 15"
   ```
