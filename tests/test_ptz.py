"""Unit tests for PTZ factory, ONVIF SOAP WS-Security, and axis inversion."""

import pytest

from stasi.config import PTZConfig
from stasi.ptz import NoopPTZ, OnvifSoapPTZ, PTZDirection, create_ptz_controller
from stasi.ptz.onvif_soap import build_wsse_header


def test_factory_creates_expected_drivers() -> None:
    noop = create_ptz_controller(PTZConfig(type="none"))
    assert isinstance(noop, NoopPTZ)
    assert not noop.supported

    onvif = create_ptz_controller(PTZConfig(type="onvif_soap", host="192.168.1.50"))
    assert isinstance(onvif, OnvifSoapPTZ)
    assert onvif.supported

    with pytest.raises(ValueError):
        create_ptz_controller(PTZConfig(type="unknown_brand"))


def test_wsse_header_contains_digest_and_username() -> None:
    xml = build_wsse_header("admin", "admin123", clock_offset_sec=0.0)
    assert "<Username>admin</Username>" in xml
    assert "PasswordDigest" in xml
    assert "<Nonce " in xml
    assert "<Created " in xml


def test_direction_vectors_and_inversion() -> None:
    cam = OnvifSoapPTZ(
        PTZConfig(type="onvif_soap", host="192.168.1.50", speed=0.6, invert_pan=True, invert_tilt=False)
    )
    assert cam._direction_vector(PTZDirection.RIGHT) == (-0.6, 0.0)
    assert cam._direction_vector(PTZDirection.LEFT) == (0.6, 0.0)
    assert cam._direction_vector(PTZDirection.UP) == (0.0, 0.6)
    assert cam._direction_vector(PTZDirection.DOWN) == (0.0, -0.6)
