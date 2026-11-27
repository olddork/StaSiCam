#!/usr/bin/env python3
"""
StaSi ONVIF PTZ Diagnostic & Test Tool (zero external dependencies).

Probes a camera's ONVIF port (default 8899) to discover:
  - Camera clock & skew (for WS-Security PasswordDigest)
  - Exact Media and PTZ service endpoint URLs
  - Required authentication mode (none vs WS-Security Digest)
  - Exact ProfileToken(s) and preset support
  - Live Pan/Tilt movement (ContinuousMove + Stop, or RelativeMove)

Usage:
  python tools/test_ptz.py --ip 192.168.178.XX
  python tools/test_ptz.py --ip 192.168.178.XX --user admin --port 8899
  python tools/test_ptz.py --ip 192.168.178.XX --probe-only
"""

from __future__ import annotations

import argparse
import base64
import datetime
import getpass
import hashlib
import os
import sys
import time
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET
from typing import Optional, Tuple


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


def _xml_escape(text: str) -> str:
    return (
        text.replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace('"', "&quot;")
        .replace("'", "&apos;")
    )


def send_soap(
    url: str,
    body_xml: str,
    username: Optional[str] = None,
    password: Optional[str] = None,
    use_wsse: bool = False,
    clock_offset_sec: float = 0.0,
    soap_action: Optional[str] = None,
    timeout: float = 5.0,
) -> Tuple[int, str]:
    header_xml = ""
    if use_wsse and username is not None and password is not None:
        header_xml = build_wsse_header(username, password, clock_offset_sec)

    envelope = f"""<?xml version="1.0" encoding="utf-8"?>
<s:Envelope xmlns:s="{SOAP_ENV_NS}">{header_xml}
  <s:Body xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
          xmlns:xsd="http://www.w3.org/2001/XMLSchema">
    {body_xml.strip()}
  </s:Body>
</s:Envelope>"""

    content_type = "application/soap+xml; charset=utf-8"
    if soap_action:
        content_type += f'; action="{soap_action}"'

    req = urllib.request.Request(
        url,
        data=envelope.encode("utf-8"),
        headers={"Content-Type": content_type},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        return exc.code, body
    except Exception as exc:
        return 0, f"CONNECTION_ERROR: {exc}"


def local_name(tag: str) -> str:
    return tag.split("}", 1)[-1] if "}" in tag else tag


def find_text_by_local(root: ET.Element, name: str) -> Optional[str]:
    for elem in root.iter():
        if local_name(elem.tag) == name and elem.text:
            return elem.text.strip()
    return None


def probe_clock(device_url: str) -> Tuple[bool, float]:
    body = '<GetSystemDateAndTime xmlns="http://www.onvif.org/ver10/device/wsdl"/>'
    status, text = send_soap(device_url, body, use_wsse=False)
    print(f"[1] GetSystemDateAndTime -> HTTP {status}")
    if status != 200:
        print(f"    Response snippet: {text[:240]!r}")
        return False, 0.0
    try:
        root = ET.fromstring(text)
        utc_elem = None
        for elem in root.iter():
            if local_name(elem.tag) == "UTCDateTime":
                utc_elem = elem
                break
        if utc_elem is None:
            print("    OK (no UTCDateTime field found, assuming 0s offset)")
            return True, 0.0
        y = int(find_text_by_local(utc_elem, "Year") or 0)
        mo = int(find_text_by_local(utc_elem, "Month") or 0)
        d = int(find_text_by_local(utc_elem, "Day") or 0)
        h = int(find_text_by_local(utc_elem, "Hour") or 0)
        mi = int(find_text_by_local(utc_elem, "Minute") or 0)
        s = int(find_text_by_local(utc_elem, "Second") or 0)
        cam_dt = datetime.datetime(y, mo, d, h, mi, s, tzinfo=datetime.timezone.utc)
        local_dt = datetime.datetime.now(datetime.timezone.utc)
        offset = (cam_dt - local_dt).total_seconds()
        print(f"    Camera UTC: {cam_dt.isoformat()} (offset vs PC: {offset:+.1f}s)")
        return True, offset
    except Exception as exc:
        print(f"    Could not parse time XML ({exc}); assuming 0s offset")
        return True, 0.0


def probe_capabilities(
    device_url: str, user: str, password: str, offset: float
) -> Tuple[Optional[str], Optional[str], Optional[bool]]:
    """Returns (media_url, ptz_url, working_use_wsse)."""
    body = """
    <GetCapabilities xmlns="http://www.onvif.org/ver10/device/wsdl">
      <Category>All</Category>
    </GetCapabilities>"""

    for use_wsse in (False, True):
        label = "WS-Security" if use_wsse else "No-Auth"
        status, text = send_soap(
            device_url,
            body,
            username=user,
            password=password,
            use_wsse=use_wsse,
            clock_offset_sec=offset,
        )
        print(f"[2] GetCapabilities ({label}) -> HTTP {status}")
        if status == 200:
            media_url = None
            ptz_url = None
            try:
                root = ET.fromstring(text)
                for elem in root.iter():
                    ln = local_name(elem.tag)
                    if ln == "Media":
                        media_url = find_text_by_local(elem, "XAddr") or media_url
                    elif ln == "PTZ":
                        ptz_url = find_text_by_local(elem, "XAddr") or ptz_url
            except ET.ParseError:
                pass
            print(f"    Media XAddr: {media_url}")
            print(f"    PTZ   XAddr: {ptz_url}")
            return media_url, ptz_url, use_wsse
        else:
            print(f"    Snippet: {text[:200]!r}")
    return None, None, None


def probe_profiles(
    media_urls: list[str],
    user: str,
    password: str,
    offset: float,
    preferred_wsse: Optional[bool],
) -> Tuple[list[dict], Optional[bool]]:
    body = '<GetProfiles xmlns="http://www.onvif.org/ver10/media/wsdl"/>'
    auth_order = (
        [preferred_wsse, not preferred_wsse]
        if preferred_wsse is not None
        else [False, True]
    )

    for url in media_urls:
        for use_wsse in auth_order:
            label = "WS-Security" if use_wsse else "No-Auth"
            status, text = send_soap(
                url,
                body,
                username=user,
                password=password,
                use_wsse=use_wsse,
                clock_offset_sec=offset,
            )
            print(f"[3] GetProfiles @ {url} ({label}) -> HTTP {status}")
            if status == 200:
                profiles = []
                try:
                    root = ET.fromstring(text)
                    for elem in root.iter():
                        if local_name(elem.tag) == "Profiles":
                            token = elem.attrib.get("token", "")
                            name = find_text_by_local(elem, "Name") or ""
                            has_ptz = any(
                                local_name(c.tag) == "PTZConfiguration"
                                for c in elem.iter()
                            )
                            profiles.append(
                                {"token": token, "name": name, "has_ptz": has_ptz}
                            )
                except ET.ParseError as exc:
                    print(f"    XML parse warning: {exc}")
                for p in profiles:
                    print(
                        f"    Profile token={p['token']!r} name={p['name']!r} has_ptz={p['has_ptz']}"
                    )
                if profiles:
                    return profiles, use_wsse
            else:
                print(f"    Snippet: {text[:200]!r}")
    return [], preferred_wsse


def probe_presets(
    ptz_url: str, token: str, user: str, password: str, offset: float, use_wsse: bool
) -> list[Tuple[str, str]]:
    body = f"""
    <GetPresets xmlns="http://www.onvif.org/ver20/ptz/wsdl">
      <ProfileToken>{_xml_escape(token)}</ProfileToken>
    </GetPresets>"""
    status, text = send_soap(
        ptz_url,
        body,
        username=user,
        password=password,
        use_wsse=use_wsse,
        clock_offset_sec=offset,
    )
    print(f"[4] GetPresets @ {ptz_url} (token={token!r}) -> HTTP {status}")
    presets: list[Tuple[str, str]] = []
    if status == 200:
        try:
            root = ET.fromstring(text)
            for elem in root.iter():
                if local_name(elem.tag) == "Preset":
                    pt = elem.attrib.get("token", "")
                    pn = find_text_by_local(elem, "Name") or ""
                    presets.append((pt, pn))
        except ET.ParseError:
            pass
        print(f"    Found {len(presets)} presets: {presets[:8]}")
    else:
        print(f"    Presets unavailable/unsupported (snippet: {text[:160]!r})")
    return presets


def do_continuous_move(
    ptz_url: str,
    token: str,
    x: float,
    y: float,
    duration: float,
    user: str,
    password: str,
    offset: float,
    use_wsse: bool,
) -> bool:
    move_body = f"""
    <ContinuousMove xmlns="http://www.onvif.org/ver20/ptz/wsdl">
      <ProfileToken>{_xml_escape(token)}</ProfileToken>
      <Velocity>
        <PanTilt x="{x:.2f}" y="{y:.2f}" xmlns="http://www.onvif.org/ver10/schema"/>
      </Velocity>
    </ContinuousMove>"""

    stop_body = f"""
    <Stop xmlns="http://www.onvif.org/ver20/ptz/wsdl">
      <ProfileToken>{_xml_escape(token)}</ProfileToken>
      <PanTilt>true</PanTilt>
      <Zoom>false</Zoom>
    </Stop>"""

    st1, t1 = send_soap(
        ptz_url,
        move_body,
        username=user,
        password=password,
        use_wsse=use_wsse,
        clock_offset_sec=offset,
    )
    print(f"    ContinuousMove (x={x}, y={y}, wsse={use_wsse}) -> HTTP {st1}")
    if st1 != 200:
        print(f"    Response: {t1[:260]!r}")
        return False

    time.sleep(duration)
    st2, t2 = send_soap(
        ptz_url,
        stop_body,
        username=user,
        password=password,
        use_wsse=use_wsse,
        clock_offset_sec=offset,
    )
    print(f"    Stop -> HTTP {st2}")
    if st2 != 200:
        print(f"    Stop response: {t2[:200]!r}")
    return True


def do_relative_move(
    ptz_url: str,
    token: str,
    x: float,
    y: float,
    user: str,
    password: str,
    offset: float,
    use_wsse: bool,
) -> bool:
    body = f"""
    <RelativeMove xmlns="http://www.onvif.org/ver20/ptz/wsdl">
      <ProfileToken>{_xml_escape(token)}</ProfileToken>
      <Translation>
        <PanTilt x="{x:.2f}" y="{y:.2f}" xmlns="http://www.onvif.org/ver10/schema"/>
      </Translation>
    </RelativeMove>"""
    st, text = send_soap(
        ptz_url,
        body,
        username=user,
        password=password,
        use_wsse=use_wsse,
        clock_offset_sec=offset,
    )
    print(f"    RelativeMove (x={x}, y={y}, wsse={use_wsse}) -> HTTP {st}")
    if st != 200:
        print(f"    Response: {text[:260]!r}")
        return False
    return True


DIRECTIONS = {
    "r": ("right", 0.5, 0.0),
    "right": ("right", 0.5, 0.0),
    "l": ("left", -0.5, 0.0),
    "left": ("left", -0.5, 0.0),
    "u": ("up", 0.0, 0.5),
    "up": ("up", 0.0, 0.5),
    "d": ("down", 0.0, -0.5),
    "down": ("down", 0.0, -0.5),
}


def main() -> int:
    parser = argparse.ArgumentParser(description="StaSi ONVIF PTZ diagnostic tool")
    parser.add_argument("--ip", required=True, help="Camera local IP address")
    parser.add_argument("--port", type=int, default=8899, help="ONVIF port (default: 8899)")
    parser.add_argument("--user", default="admin", help="ONVIF username (default: admin)")
    parser.add_argument("--password", default=None, help="ONVIF password (prompted if omitted)")
    parser.add_argument("--duration", type=float, default=0.4, help="Move pulse seconds (default: 0.4)")
    parser.add_argument("--probe-only", action="store_true", help="Only probe ONVIF info, do not move")
    parser.add_argument(
        "--move",
        choices=["left", "right", "up", "down"],
        default=None,
        help="Run one non-interactive movement pulse and exit",
    )
    parser.add_argument("--token", default=None, help="Override ProfileToken")
    args = parser.parse_args()

    password = args.password
    if password is None:
        password = getpass.getpass(f"ONVIF password for {args.user}@{args.ip} (leave empty if none): ")

    base = f"http://{args.ip}:{args.port}"
    device_url = f"{base}/onvif/device_service"
    print(f"\n=== StaSi ONVIF Probe: {base} ===\n")

    _, offset = probe_clock(device_url)
    media_xaddr, ptz_xaddr, auth_wsse = probe_capabilities(
        device_url, args.user, password, offset
    )

    media_candidates = []
    if media_xaddr:
        media_candidates.append(media_xaddr)
    for fallback in (f"{base}/onvif/media_service", f"{base}/onvif/Media", device_url):
        if fallback not in media_candidates:
            media_candidates.append(fallback)

    profiles, auth_wsse = probe_profiles(
        media_candidates, args.user, password, offset, auth_wsse
    )

    ptz_candidates = []
    if ptz_xaddr:
        ptz_candidates.append(ptz_xaddr)
    for fallback in (f"{base}/onvif/ptz_service", f"{base}/onvif/PTZ", device_url):
        if fallback not in ptz_candidates:
            ptz_candidates.append(fallback)

    token = args.token
    if not token:
        ptz_profiles = [p for p in profiles if p["has_ptz"]]
        if ptz_profiles:
            token = ptz_profiles[0]["token"]
        elif profiles:
            token = profiles[0]["token"]
        else:
            token = "PROFILE_000"

    use_wsse = True if auth_wsse is None else auth_wsse
    ptz_url = ptz_candidates[0]

    presets = probe_presets(ptz_url, token, args.user, password, offset, use_wsse)

    print("\n=== Probe Summary ===")
    print(f"  PTZ URL      : {ptz_url}")
    print(f"  ProfileToken : {token}")
    print(f"  Auth Mode    : {'WS-Security Digest' if use_wsse else 'No-Auth'}")
    print(f"  Clock Offset : {offset:+.1f}s")
    print(f"  Presets Found: {len(presets)}")

    if args.probe_only:
        return 0

    def run_move(direction_key: str, relative: bool = False) -> None:
        name, x, y = DIRECTIONS[direction_key]
        print(f"\n-> Testing {name} ({'RelativeMove' if relative else 'ContinuousMove'})...")
        for candidate_url in ptz_candidates:
            for candidate_wsse in ([use_wsse, not use_wsse]):
                ok = (
                    do_relative_move(
                        candidate_url, token, x * 0.2, y * 0.2, args.user, password, offset, candidate_wsse
                    )
                    if relative
                    else do_continuous_move(
                        candidate_url, token, x, y, args.duration, args.user, password, offset, candidate_wsse
                    )
                )
                if ok:
                    print(
                        f"   SUCCESS via {candidate_url} "
                        f"(auth={'WS-Security' if candidate_wsse else 'No-Auth'}, token={token!r})"
                    )
                    return

    if args.move:
        run_move(args.move, relative=False)
        return 0

    print("\n=== Interactive PTZ Test ===")
    print("Commands: [l]eft, [r]ight, [u]p, [d]own, [rl/rr/ru/rd] relative move, [q]uit")
    while True:
        try:
            cmd = input("ptz> ").strip().lower()
        except (EOFError, KeyboardInterrupt):
            print()
            break
        if cmd in ("q", "quit", "exit"):
            break
        if cmd in DIRECTIONS:
            run_move(cmd, relative=False)
        elif len(cmd) == 2 and cmd.startswith("r") and cmd[1] in ("l", "r", "u", "d"):
            run_move(cmd[1], relative=True)
        elif cmd:
            print("Unknown command. Use l, r, u, d, rl, rr, ru, rd, or q.")

    return 0


if __name__ == "__main__":
    sys.exit(main())
