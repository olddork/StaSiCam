"""Unit tests for PTZ factory, ONVIF SOAP WS-Security, and axis inversion."""

import pytest

from stasi.config import PTZConfig
from stasi.ptz import NoopPTZ, OnvifSoapPTZ, PTZDirection, create_ptz_controller
from stasi.ptz.onvif_soap import _posix_tz_string, build_wsse_header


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


@pytest.mark.asyncio
async def test_onvif_sync_clock_posts_utc_and_posix_tz(monkeypatch: pytest.MonkeyPatch) -> None:
    import datetime

    cet = datetime.timezone(datetime.timedelta(hours=1))
    sample = datetime.datetime(2026, 11, 27, 20, 15, 0, tzinfo=cet)
    assert _posix_tz_string(sample) == "GMT-1"

    cam = OnvifSoapPTZ(PTZConfig(type="onvif_soap", host="192.168.1.50", port=8899))
    posted: list[tuple[str, str, bool]] = []

    def fake_post(url: str, body_xml: str, use_wsse: bool, timeout: float = 5.0) -> tuple[int, str]:
        posted.append((url, body_xml, use_wsse))
        return 200, "<ok/>"

    monkeypatch.setattr(cam, "_post_soap", fake_post)
    assert await cam.sync_clock() is True
    assert len(posted) == 1
    assert posted[0][0] == "http://192.168.1.50:8899/onvif/device_service"
    assert "SetSystemDateAndTime" in posted[0][1]


def test_onvif_discover_only_marks_discovered_when_capabilities_or_profiles_succeed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cam = OnvifSoapPTZ(PTZConfig(type="onvif_soap", host="192.168.1.50", port=8899))
    caps_status = [0]
    prof_status = [0]

    def fake_post(_url: str, body_xml: str, use_wsse: bool, timeout: float = 5.0) -> tuple[int, str]:
        if "GetSystemDateAndTime" in body_xml:
            return 200, "<GetSystemDateAndTimeResponse/>"
        if "GetCapabilities" in body_xml:
            return caps_status[0], "<Capabilities/>"
        if "GetProfiles" in body_xml:
            return prof_status[0], '<GetProfilesResponse><Profiles token="PROF_1"/></GetProfilesResponse>'
        return 500, "err"

    monkeypatch.setattr(cam, "_post_soap", fake_post)

    # 1. Both capabilities and profiles fail -> _discovered MUST stay False
    cam._discover_sync()
    assert cam._discovered is False

    # 2. Profiles succeeds on retry -> _discovered becomes True and profile token is learned
    prof_status[0] = 200
    cam._discover_sync()
    assert cam._discovered is True
    assert cam._profile_token == "PROF_1"

    # 3. Capabilities alone succeeding also sets _discovered = True
    cam_cap = OnvifSoapPTZ(
        PTZConfig(type="onvif_soap", host="192.168.1.50", port=8899, profile_token="FIXED")
    )
    caps_status[0] = 200
    prof_status[0] = 0
    monkeypatch.setattr(cam_cap, "_post_soap", fake_post)
    cam_cap._discover_sync()
    assert cam_cap._discovered is True
