"""CLI entrypoint for `python -m stasi`."""

from __future__ import annotations

import argparse
import asyncio
import logging
from logging.handlers import RotatingFileHandler
from pathlib import Path
import sys
from typing import Optional

from stasi.app import StaSiApp
from stasi.config import load_config


def _setup_logging(
    level_name: str,
    log_file: Optional[Path] = None,
    max_bytes: int = 2_097_152,
    backup_count: int = 5,
) -> None:
    level = getattr(logging, level_name.upper(), logging.INFO)
    fmt = logging.Formatter(
        fmt="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    handlers: list[logging.Handler] = []
    file_handler: Optional[logging.Handler] = None
    if log_file is not None:
        try:
            log_file.parent.mkdir(parents=True, exist_ok=True)
            file_handler = RotatingFileHandler(
                log_file,
                maxBytes=max_bytes,
                backupCount=backup_count,
                encoding="utf-8",
            )
            file_handler.setLevel(level)
            handlers.append(file_handler)
        except OSError as exc:
            sys.stderr.write(f"Warning: could not open log file {log_file}: {exc}\n")

    # Avoid duplicating every INFO/DEBUG line into both stasi.log and systemd journald.
    # In a non-interactive service, only send WARNING+ to stderr/journald; in a TTY (or if
    # the log file could not be opened), mirror the full log level to stderr.
    stream_handler = logging.StreamHandler()
    if file_handler is not None and not sys.stderr.isatty():
        stream_handler.setLevel(max(level, logging.WARNING))
    else:
        stream_handler.setLevel(level)
    handlers.append(stream_handler)

    for h in handlers:
        h.setFormatter(fmt)

    logging.basicConfig(level=level, handlers=handlers, force=True)
    # Quiet noisy third-party HTTP loggers
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    logging.getLogger("googleapiclient.discovery").setLevel(logging.WARNING)


def main() -> int:
    parser = argparse.ArgumentParser(description="StaSi multi-camera surveillance service")
    parser.add_argument("--config", default="config/config.yaml", help="Path to config.yaml")
    parser.add_argument("--cameras", default="config/cameras.yaml", help="Path to cameras.yaml")
    parser.add_argument("--env", default=".env", help="Path to .env file")
    args = parser.parse_args()

    cfg = load_config(config_path=args.config, cameras_path=args.cameras, env_path=args.env)
    log_file = cfg.resolve_path(cfg.app.log_dir) / "stasi.log"
    _setup_logging(
        cfg.app.log_level,
        log_file=log_file,
        max_bytes=int(cfg.app.log_max_mb * 1024 * 1024),
        backup_count=cfg.app.log_backup_count,
    )

    app = StaSiApp(cfg)
    try:
        asyncio.run(app.run())
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
