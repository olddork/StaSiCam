# StaSi — Project Rules for Antigravity

## Overview & Environment
- **Stack:** Python 3, `asyncio`, `ffmpeg`, MediaMTX, SQLite, `python-telegram-bot`, raw-SOAP ONVIF PTZ.
- **Venv & Tests:** Use the project's `.venv` (`pytest` for unit tests). Always mock `ffmpeg`, network/ONVIF, and Telegram calls in unit tests—never hit live cameras or external APIs.
- **Sensitive / Local Paths:** Never read, modify, log, or commit anything under `secrets/` or live `config/config.yaml` and `config/cameras.yaml`.
- **Credential Redaction:** Never log, store in `last_error`, or send to Telegram raw RTSP URLs containing `user:pass@`. Always redact credentials from `ffmpeg` stderr before storing or surfacing it.
- **Deployment & Service Restart:** Deploy to the Linux host using `powershell -ExecutionPolicy Bypass -File .\deploy\deploy.ps1 -HostName <ip> -User <user>` (see `docs/DEPLOY.md`). Do not require `sudo systemctl`—`stasi.service` runs as `User=<user>` with `Restart=always`, so `deploy.ps1` restarts it passwordlessly by sending `SIGTERM` to `MainPID`.

## Hardware & Architecture Invariants (Do Not Break)
- **LIVE555 2-Slot RTSP Limit:** Target cameras are budget Jooan/Cam720 units with a strict 2-session RTSP limit and 60s/120s firmware TCP resets. Never open concurrent main-stream sessions on the same camera, and respect RTSP teardown/cooldown timings.
- **MediaMTX Hybrid Proxy:** Keep `_sub` on persistent UDP for 24/7 motion detection and `_main` on TCP (on-demand for `post_only`, persistent for `pre_post`).
- **Recorder State Ordering:** When switching recording modes, capture the previous mode and flush/stop the old background loop *before* mutating `self._mode` so `continuous` footage is never discarded.
- **Asyncio Event Loop & Supervision:** Never run blocking I/O, `subprocess.run`, `psutil.cpu_percent(interval=...)`, or heavy SQLite/filesystem scans directly on the event loop; offload via `asyncio.to_thread()`. Wrap long-running worker/pruner loops in `try/except Exception` (always re-raising `CancelledError`) so transient DB errors don't permanently kill them.
- **Task & Process Lifecycle:** Never spawn untracked fire-and-forget `asyncio.create_task()` calls—track tasks in a `set` with a `discard` done-callback and cancel cleanly on shutdown. Keep startup inside `try/finally: await self.shutdown()` so boot failures never leak `ffmpeg` children. Close SQLite connections explicitly (`contextlib.closing`).
- **Config & State Resilience:** Guard optional YAML sections with `or {}`. Never crash startup on unknown or corrupt `state.json` values—log a warning, preserve bad files (`state.json.bad`), and fall back to config defaults.
- **Telegram API Constraints:** A `CallbackQuery` can only be answered once. Route bot replies through `_reply_tracked()` / `_track_message()` so `auto_delete_hours` cleans them up. Keep `concurrent_updates` disabled unless shared mutable bot state is explicitly locked.
- **Shared Constants:** Import `VALID_RTSP_TRANSPORTS` and reserved short-ID / auto-delete constants from a single source of truth (`stasi.config`) instead of duplicating tuples.

## Editing & Verification Discipline
- **Scope:** Only modify files explicitly referenced in the prompt. Do not reformat, rename, or refactor unrelated code or comments.
- **Planning:** For multi-file or concurrency changes, produce an Implementation Plan before editing.
- **Verification:** Every behavioral fix must include targeted `pytest` coverage and a passing test run in the terminal. If a test fails twice in a row, stop and report the traceback instead of looping.