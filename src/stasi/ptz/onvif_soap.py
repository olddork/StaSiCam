"""Raw ONVIF SOAP PTZ controller (bypasses buggy zeep handshakes on budget cameras)."""

from __future__ import annotations

import asyncio
import base64
import datetime
import hashlib
import logging
import os
import time
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET
from typing import Optional

from stasi.config import PTZConfig
from stasi.ptz.base import PTZController, PTZDirection, PTZPreset

logger = logging.getLogger(__name__)

SOAP_ENV_NS = "http://www.w3.org/2003/05/soap-envelope"
WSSE_NS = "http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-wssecurity-secext-1.0.xsd"
WSU_NS = "http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-wssecurity-utility-1.0.xsd"
PWD_DIGEST_TYPE = (
    "http://docs.oasis-open.org/wss/2004/01/"
    "oasis-200401-wss-username-token-profile-1.0#PasswordDigest"
)
BASE64_TYPE = (
    "http://docs.oasis-open.org/wss/2004/01/"
    "oasis-200401-wss-soap-message-security-1.0#Base64Binary"
)


def _xml_escape(text: str) -> str:
    return (
        text.replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace('"', "&quot;")
        .replace("'", "&apos;")
    )


def _local_name(tag: str) -> str:
    return tag.split("}", 1)[-1] if "}" in tag else tag


def _find_text(root: ET.Element, name: str) -> Optional[str]:
    for elem in root.iter():
        if _local_name(elem.tag) == name and elem.text:
            return elem.text.strip()
    return None


def _posix_tz_string(now_local: Optional[datetime.datetime] = None) -> str:
    """
    Builds a POSIX TZ string (where UTC+1 is 'GMT-1') for ONVIF SetSystemDateAndTime
    so camera OSD overlays display accurate host local wall-clock time.
    """
    dt = now_local or datetime.datetime.now().astimezone()
    offset_sec = int(round((dt.utcoffset() or datetime.timedelta(0)).total_seconds()))
    posix_sec = -offset_sec
    sign = "-" if posix_sec < 0 else "+"
    total_mins = abs(posix_sec) // 60
    hours, mins = divmod(total_mins, 60)
    if mins:
        return f"GMT{sign}{hours}:{mins:02d}"
    return f"GMT{sign}{hours}"


def build_wsse_header(username: str, password: str, clock_offset_sec: float = 0.0) -> str:
    nonce_bytes = os.urandom(16)
    nonce_b64 = base64.b64encode(nonce_bytes).decode("ascii")
    now = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(
        seconds=clock_offset_sec
    )
    created = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    digest_raw = hashlib.sha1(
        nonce_bytes + created.encode("utf-8") + password.encode("utf-8")
    ).digest()
    digest_b64 = base64.b64encode(digest_raw).decode("ascii")
    return f"""
  <s:Header>
    <Security s:mustUnderstand="1" xmlns="{WSSE_NS}">
      <UsernameToken>
        <Username>{_xml_escape(username)}</Username>
        <Password Type="{PWD_DIGEST_TYPE}">{digest_b64}</Password>
        <Nonce EncodingType="{BASE64_TYPE}">{nonce_b64}</Nonce>
        <Created xmlns="{WSU_NS}">{created}</Created>
      </UsernameToken>
    </Security>
  </s:Header>"""


class OnvifSoapPTZ(PTZController):
    """Lightweight raw-SOAP ONVIF PTZ driver using only stdlib urllib."""

    def __init__(self, cfg: PTZConfig) -> None:
        self.cfg = cfg
        self._lock = asyncio.Lock()
        self._discovered = False
        self._ptz_url: str = cfg.ptz_url or f"http://{cfg.host}:{cfg.port}/onvif/ptz_service"
        self._profile_token: str = cfg.profile_token or "PROFILE_000"
        self._use_wsse: bool = cfg.auth_mode == "wsse"
        self._clock_offset: float = 0.0

    @property
    def supported(self) -> bool:
        return bool(self.cfg.host)

    def _post_soap(
        self,
        url: str,
        body_xml: str,
        use_wsse: bool,
        timeout: float = 5.0,
    ) -> tuple[int, str]:
        header = (
            build_wsse_header(self.cfg.username, self.cfg.password, self._clock_offset)
            if use_wsse
            else ""
        )
        envelope = f"""<?xml version="1.0" encoding="utf-8"?>
<s:Envelope xmlns:s="{SOAP_ENV_NS}">{header}
  <s:Body xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
          xmlns:xsd="http://www.w3.org/2001/XMLSchema">
    {body_xml.strip()}
  </s:Body>
</s:Envelope>"""
        req = urllib.request.Request(
            url,
            data=envelope.encode("utf-8"),
            headers={"Content-Type": "application/soap+xml; charset=utf-8"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.status, resp.read().decode("utf-8", errors="replace")
        except urllib.error.HTTPError as exc:
            return exc.code, exc.read().decode("utf-8", errors="replace")
        except Exception as exc:
            return 0, str(exc)

    def _discover_sync(self) -> None:
        if self._discovered:
            return

        base = f"http://{self.cfg.host}:{self.cfg.port}"
        device_url = f"{base}/onvif/device_service"

        # 1. Probe camera clock for WS-Security tolerance
        status, text = self._post_soap(
            device_url,
            '<GetSystemDateAndTime xmlns="http://www.onvif.org/ver10/device/wsdl"/>',
            use_wsse=False,
        )
        if status == 200:
            try:
                root = ET.fromstring(text)
                for elem in root.iter():
                    if _local_name(elem.tag) == "UTCDateTime":
                        y = int(_find_text(elem, "Year") or 0)
                        mo = int(_find_text(elem, "Month") or 0)
                        d = int(_find_text(elem, "Day") or 0)
                        h = int(_find_text(elem, "Hour") or 0)
                        mi = int(_find_text(elem, "Minute") or 0)
                        s = int(_find_text(elem, "Second") or 0)
                        cam_dt = datetime.datetime(y, mo, d, h, mi, s, tzinfo=datetime.timezone.utc)
                        self._clock_offset = (
                            cam_dt - datetime.datetime.now(datetime.timezone.utc)
                        ).total_seconds()
                        break
            except Exception:
                pass

        auth_candidates = (
            [False]
            if self.cfg.auth_mode == "none"
            else [True]
            if self.cfg.auth_mode == "wsse"
            else [False, True]
        )

        # 2. Discover Media and PTZ service XAddrs
        capabilities_ok = False
        media_url = f"{base}/onvif/media_service"
        cap_body = """
        <GetCapabilities xmlns="http://www.onvif.org/ver10/device/wsdl">
          <Category>All</Category>
        </GetCapabilities>"""
        for use_wsse in auth_candidates:
            st, txt = self._post_soap(device_url, cap_body, use_wsse=use_wsse)
            if st == 200:
                capabilities_ok = True
                self._use_wsse = use_wsse
                try:
                    root = ET.fromstring(txt)
                    for elem in root.iter():
                        ln = _local_name(elem.tag)
                        if ln == "Media":
                            found = _find_text(elem, "XAddr")
                            if found:
                                media_url = found
                        elif ln == "PTZ" and not self.cfg.ptz_url:
                            found = _find_text(elem, "XAddr")
                            if found:
                                self._ptz_url = found
                except ET.ParseError:
                    pass
                break

        # 3. Discover ProfileToken if not explicitly set
        profiles_ok = False
        if not self.cfg.profile_token:
            prof_body = '<GetProfiles xmlns="http://www.onvif.org/ver10/media/wsdl"/>'
            for url in (media_url, f"{base}/onvif/media_service", f"{base}/onvif/Media"):
                found_token = None
                for use_wsse in (
                    [self._use_wsse, not self._use_wsse]
                    if self.cfg.auth_mode == "auto"
                    else auth_candidates
                ):
                    st, txt = self._post_soap(url, prof_body, use_wsse=use_wsse)
                    if st == 200:
                        profiles_ok = True
                        self._use_wsse = use_wsse
                        try:
                            root = ET.fromstring(txt)
                            first_token = None
                            for elem in root.iter():
                                if _local_name(elem.tag) == "Profiles":
                                    tok = elem.attrib.get("token")
                                    if tok and first_token is None:
                                        first_token = tok
                                    if tok and any(
                                        _local_name(c.tag) == "PTZConfiguration"
                                        for c in elem.iter()
                                    ):
                                        found_token = tok
                                        break
                            if not found_token:
                                found_token = first_token
                        except ET.ParseError:
                            pass
                        break
                if found_token:
                    self._profile_token = found_token
                    break

        if capabilities_ok or profiles_ok:
            self._discovered = True
            logger.info(
                "ONVIF PTZ ready for %s: url=%s token=%s wsse=%s offset=%.1fs",
                self.cfg.host,
                self._ptz_url,
                self._profile_token,
                self._use_wsse,
                self._clock_offset,
            )
        else:
            logger.warning(
                "ONVIF PTZ discovery incomplete for %s (capabilities and profile calls failed); will retry",
                self.cfg.host,
            )

    def _direction_vector(self, direction: PTZDirection) -> tuple[float, float]:
        s = abs(self.cfg.speed)
        x, y = {
            PTZDirection.LEFT: (-s, 0.0),
            PTZDirection.RIGHT: (s, 0.0),
            PTZDirection.UP: (0.0, s),
            PTZDirection.DOWN: (0.0, -s),
        }[direction]
        if self.cfg.invert_pan:
            x = -x
        if self.cfg.invert_tilt:
            y = -y
        return x, y

    def _move_sync(self, direction: PTZDirection, duration_scale: float) -> None:
        self._discover_sync()
        x, y = self._direction_vector(direction)
        duration = max(0.1, min(3.0, self.cfg.step_duration * duration_scale))
        token = _xml_escape(self._profile_token)

        auth_attempts = (
            [self._use_wsse, not self._use_wsse]
            if self.cfg.auth_mode == "auto"
            else [self._use_wsse]
        )

        if self.cfg.move_mode == "relative":
            body = f"""
            <RelativeMove xmlns="http://www.onvif.org/ver20/ptz/wsdl">
              <ProfileToken>{token}</ProfileToken>
              <Translation>
                <PanTilt x="{x * duration_scale * 0.4:.2f}" y="{y * duration_scale * 0.4:.2f}"
                         xmlns="http://www.onvif.org/ver10/schema"/>
              </Translation>
            </RelativeMove>"""
            last_err = ""
            for use_wsse in auth_attempts:
                st, txt = self._post_soap(self._ptz_url, body, use_wsse=use_wsse)
                if st == 200:
                    self._use_wsse = use_wsse
                    return
                last_err = f"HTTP {st}: {txt[:200]}"
            raise RuntimeError(f"ONVIF RelativeMove failed on {self.cfg.host}: {last_err}")

        move_body = f"""
        <ContinuousMove xmlns="http://www.onvif.org/ver20/ptz/wsdl">
          <ProfileToken>{token}</ProfileToken>
          <Velocity>
            <PanTilt x="{x:.2f}" y="{y:.2f}" xmlns="http://www.onvif.org/ver10/schema"/>
          </Velocity>
        </ContinuousMove>"""

        stop_body = f"""
        <Stop xmlns="http://www.onvif.org/ver20/ptz/wsdl">
          <ProfileToken>{token}</ProfileToken>
          <PanTilt>true</PanTilt>
          <Zoom>false</Zoom>
        </Stop>"""

        last_err = ""
        for use_wsse in auth_attempts:
            st, txt = self._post_soap(self._ptz_url, move_body, use_wsse=use_wsse)
            if st == 200:
                self._use_wsse = use_wsse
                try:
                    time.sleep(duration)
                finally:
                    self._post_soap(self._ptz_url, stop_body, use_wsse=use_wsse)
                return
            last_err = f"HTTP {st}: {txt[:200]}"
        raise RuntimeError(f"ONVIF ContinuousMove failed on {self.cfg.host}: {last_err}")

    def _list_presets_sync(self) -> list[PTZPreset]:
        self._discover_sync()
        body = f"""
        <GetPresets xmlns="http://www.onvif.org/ver20/ptz/wsdl">
          <ProfileToken>{_xml_escape(self._profile_token)}</ProfileToken>
        </GetPresets>"""
        st, txt = self._post_soap(self._ptz_url, body, use_wsse=self._use_wsse)
        if st != 200:
            return []
        presets: list[PTZPreset] = []
        try:
            root = ET.fromstring(txt)
            for elem in root.iter():
                if _local_name(elem.tag) == "Preset":
                    tok = elem.attrib.get("token", "").strip()
                    name = _find_text(elem, "Name") or f"Preset {tok}"
                    if tok:
                        presets.append(PTZPreset(token=tok, name=name))
        except ET.ParseError:
            pass
        return presets

    def _goto_preset_sync(self, preset_token: str) -> None:
        self._discover_sync()
        body = f"""
        <GotoPreset xmlns="http://www.onvif.org/ver20/ptz/wsdl">
          <ProfileToken>{_xml_escape(self._profile_token)}</ProfileToken>
          <PresetToken>{_xml_escape(preset_token)}</PresetToken>
        </GotoPreset>"""
        st, txt = self._post_soap(self._ptz_url, body, use_wsse=self._use_wsse)
        if st != 200:
            raise RuntimeError(f"ONVIF GotoPreset failed on {self.cfg.host}: HTTP {st} {txt[:200]}")

    def _sync_clock_sync(self) -> bool:
        if not self.cfg.host:
            return False
        device_url = f"http://{self.cfg.host}:{self.cfg.port}/onvif/device_service"
        now_local = datetime.datetime.now().astimezone()
        now_utc = now_local.astimezone(datetime.timezone.utc)
        tz_str = _xml_escape(_posix_tz_string(now_local))

        body = f"""
        <SetSystemDateAndTime xmlns="http://www.onvif.org/ver10/device/wsdl">
          <DateTimeType>Manual</DateTimeType>
          <DaylightSavings>false</DaylightSavings>
          <TimeZone>
            <TZ xmlns="http://www.onvif.org/ver10/schema">{tz_str}</TZ>
          </TimeZone>
          <UTCDateTime>
            <Time xmlns="http://www.onvif.org/ver10/schema">
              <Hour>{now_utc.hour}</Hour>
              <Minute>{now_utc.minute}</Minute>
              <Second>{now_utc.second}</Second>
            </Time>
            <Date xmlns="http://www.onvif.org/ver10/schema">
              <Year>{now_utc.year}</Year>
              <Month>{now_utc.month}</Month>
              <Day>{now_utc.day}</Day>
            </Date>
          </UTCDateTime>
        </SetSystemDateAndTime>"""

        auth_candidates = (
            [False]
            if self.cfg.auth_mode == "none"
            else [True]
            if self.cfg.auth_mode == "wsse"
            else [False, True]
        )
        for use_wsse in auth_candidates:
            st, _txt = self._post_soap(device_url, body, use_wsse=use_wsse, timeout=4.0)
            if st == 200:
                self._clock_offset = 0.0
                return True
        return False

    async def move(self, direction: PTZDirection, duration_scale: float = 1.0) -> None:
        async with self._lock:
            await asyncio.to_thread(self._move_sync, direction, duration_scale)

    async def list_presets(self) -> list[PTZPreset]:
        async with self._lock:
            return await asyncio.to_thread(self._list_presets_sync)

    async def goto_preset(self, token: str) -> None:
        async with self._lock:
            await asyncio.to_thread(self._goto_preset_sync, token)

    async def sync_clock(self) -> bool:
        async with self._lock:
            return await asyncio.to_thread(self._sync_clock_sync)
