"""Factory for instantiating PTZ drivers by config type."""

from __future__ import annotations

from typing import Callable

from stasi.config import PTZConfig
from stasi.ptz.base import NoopPTZ, PTZController
from stasi.ptz.onvif_soap import OnvifSoapPTZ

PTZBuilder = Callable[[PTZConfig], PTZController]

PTZ_REGISTRY: dict[str, PTZBuilder] = {
    "none": lambda _cfg: NoopPTZ(),
    "onvif_soap": OnvifSoapPTZ,
}


def create_ptz_controller(cfg: PTZConfig) -> PTZController:
    driver_type = (cfg.type or "none").lower()
    builder = PTZ_REGISTRY.get(driver_type)
    if builder is None:
        raise ValueError(
            f"Unsupported PTZ driver type {driver_type!r}. "
            f"Available: {sorted(PTZ_REGISTRY.keys())}"
        )
    return builder(cfg)
