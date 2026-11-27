"""CLI entrypoint for `python -m stasi`."""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys

from stasi.app import StaSiApp
from stasi.config import load_config


def _setup_logging(level_name: str) -> None:
    level = getattr(logging, level_name.upper(), logging.INFO)
    logging.basicConfig(
        level=level,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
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
    _setup_logging(cfg.app.log_level)

    app = StaSiApp(cfg)
    try:
        asyncio.run(app.run())
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
