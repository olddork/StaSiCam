"""Lightweight stdlib-only client for the local MediaMTX v3 Control API."""

from __future__ import annotations

import asyncio
import json
import logging
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Optional

logger = logging.getLogger(__name__)


class MediaMTXClient:
    """Manages dynamic per-camera RTSP proxy paths in a local MediaMTX instance."""

    def __init__(
        self,
        api_url: str = "http://127.0.0.1:9997",
        rtsp_base: str = "rtsp://127.0.0.1:8554",
        upstream_transport: str = "udp",
    ) -> None:
        self.api_url = api_url.rstrip("/")
        self.rtsp_base = rtsp_base.rstrip("/")
        self.upstream_transport = (upstream_transport or "udp").strip().lower()

    @property
    def enabled(self) -> bool:
        return bool(self.api_url and self.rtsp_base)

    def _has_distinct_sub(
        self,
        main_rtsp: str,
        sub_rtsp: Optional[str] = "",
        cam_id: str = "",
    ) -> bool:
        sub = (sub_rtsp or "").strip()
        if not sub or sub == (main_rtsp or "").strip():
            return False
        if cam_id and self.rtsp_base and sub == f"{self.rtsp_base}/{cam_id}_main":
            return False
        return True

    def path_name_for(
        self,
        cam_id: str,
        target: str = "main",
        has_distinct_sub: bool = True,
    ) -> str:
        """Resolves logical stream target ('main' or 'sub') to an active MediaMTX path name."""
        if target == "sub" and has_distinct_sub:
            return f"{cam_id}_sub"
        return f"{cam_id}_main"

    def proxy_urls_for(self, cam_id: str, has_distinct_sub: bool = True) -> tuple[str, str]:
        main_url = f"{self.rtsp_base}/{self.path_name_for(cam_id, 'main', has_distinct_sub)}"
        sub_url = f"{self.rtsp_base}/{self.path_name_for(cam_id, 'sub', has_distinct_sub)}"
        return main_url, sub_url

    def _request_sync(
        self,
        method: str,
        path: str,
        payload: Optional[dict[str, Any]] = None,
        timeout: float = 3.0,
    ) -> tuple[int, str]:
        url = f"{self.api_url}{path}"
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        headers = {"Content-Type": "application/json"} if data is not None else {}
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                body = resp.read().decode("utf-8", errors="replace")
                return resp.status, body
        except urllib.error.HTTPError as exc:
            body = exc.read().decode("utf-8", errors="replace")
            return exc.code, body
        except Exception as exc:
            return 0, str(exc)

    def check_path_state_sync(self, path_name: str, require_bytes: bool = True) -> str:
        """
        Inspects live MediaMTX runtime state for `path_name`.
        Returns one of:
          - 'ready'       : upstream camera stream is connected (and has delivered >0 RTP bytes when require_bytes=True)
          - 'not_ready'   : path is configured, but upstream stream is idle/reconnecting or 0-byte zombie
          - 'missing'     : path is not configured (e.g. MediaMTX restarted and lost dynamic paths)
          - 'unreachable' : MediaMTX control API did not respond or returned unexpected status
        """
        encoded = urllib.parse.quote(path_name, safe="")
        status, body = self._request_sync("GET", f"/v3/paths/get/{encoded}", timeout=2.0)
        if status == 200:
            try:
                info = json.loads(body)
                if not bool(info.get("ready")):
                    return "not_ready"
                if require_bytes and int(info.get("bytesReceived", 0) or 0) <= 0:
                    # Guards against 2-slot camera accepting TCP PLAY on a zombie slot while sending 0 UDP bytes
                    return "not_ready"
                return "ready"
            except Exception:
                return "unreachable"
        if status in (404, 400):
            return "missing"
        return "unreachable"

    def _upsert_path_sync(
        self,
        path_name: str,
        source_url: str,
        transport: Optional[str] = None,
        on_demand: bool = False,
    ) -> None:
        encoded = urllib.parse.quote(path_name, safe="")
        payload: dict[str, Any] = {
            "source": source_url,
            "rtspTransport": (transport or self.upstream_transport).strip().lower(),
            "sourceOnDemand": bool(on_demand),
        }
        if on_demand:
            payload["sourceOnDemandStartTimeout"] = "10s"
            payload["sourceOnDemandCloseAfter"] = "10s"

        status, body = self._request_sync(
            "PATCH", f"/v3/config/paths/patch/{encoded}", payload=payload
        )
        if status == 200:
            return
        if status in (404, 400):
            # Path does not exist yet (MediaMTX v3 returns 404 or 400 'path not found') -> add it
            status_add, body_add = self._request_sync(
                "POST", f"/v3/config/paths/add/{encoded}", payload=payload
            )
            if status_add == 200:
                return
            raise RuntimeError(
                f"MediaMTX add path {path_name!r} failed (HTTP {status_add}): {body_add[:160]}"
            )
        if status == 0:
            raise RuntimeError(f"MediaMTX API unreachable at {self.api_url}: {body[:160]}")
        raise RuntimeError(f"MediaMTX patch path {path_name!r} failed (HTTP {status}): {body[:160]}")

    def _delete_path_sync(self, path_name: str) -> None:
        encoded = urllib.parse.quote(path_name, safe="")
        status, body = self._request_sync("DELETE", f"/v3/config/paths/delete/{encoded}")
        if status in (200, 400, 404, 0):
            return
        logger.debug("MediaMTX delete path %r returned HTTP %s: %s", path_name, status, body[:120])

    async def ensure_camera_paths(
        self,
        cam_id: str,
        main_rtsp: str,
        sub_rtsp: str = "",
        main_on_demand: bool = False,
        has_substream: Optional[bool] = None,
    ) -> tuple[str, str]:
        """
        Registers/updates main (and optional sub) proxy paths in MediaMTX and returns localhost URLs.
        - `<cam_id>_main` ALWAYS pulls upstream over TCP so large HD/2K H.264 keyframes never suffer
          Wi-Fi UDP packet loss / frame smearing:
            * Dual-stream + `main_on_demand=True` (`post_only`): opens TCP only during clips
              (`sourceOnDemandCloseAfter=10s`), leaving camera Slot #2 free when idle.
            * Dual-stream + `main_on_demand=False` (`pre_post` / `continuous`): keeps persistent TCP
              for the RAM ring while `<cam_id>_sub` remains isolated on 24/7 UDP.
            * Single-stream (`has_substream=False`): registers ONLY `<cam_id>_main` on persistent TCP
              (`sourceOnDemand=False`) so MediaMTX pulls once and fans out locally to motion + recording.
        - `<cam_id>_sub` is registered ONLY when a distinct substream exists (24/7 UDP, `sourceOnDemand=False`).
        """
        distinct_sub = self._has_distinct_sub(main_rtsp, sub_rtsp, cam_id)
        if has_substream is not None:
            distinct_sub = bool(has_substream) and distinct_sub
        effective_main_on_demand = bool(main_on_demand and distinct_sub)
        clean_main = (main_rtsp or "").strip()
        clean_sub = (sub_rtsp or "").strip()

        def _sync_all() -> None:
            self._upsert_path_sync(
                f"{cam_id}_main",
                clean_main,
                transport="tcp",
                on_demand=effective_main_on_demand,
            )
            if distinct_sub:
                self._upsert_path_sync(
                    f"{cam_id}_sub",
                    clean_sub,
                    transport=self.upstream_transport,
                    on_demand=False,
                )
            else:
                self._delete_path_sync(f"{cam_id}_sub")

        await asyncio.to_thread(_sync_all)
        return self.proxy_urls_for(cam_id, has_distinct_sub=distinct_sub)

    async def remove_camera_paths(self, cam_id: str) -> None:
        """Removes a camera's paths from MediaMTX so MediaMTX releases the camera's RTSP slots."""

        def _del_all() -> None:
            self._delete_path_sync(f"{cam_id}_main")
            self._delete_path_sync(f"{cam_id}_sub")

        await asyncio.to_thread(_del_all)

    async def ensure_path_configured(
        self,
        cam_id: str,
        target: str,
        main_rtsp: str,
        sub_rtsp: str = "",
        main_on_demand: bool = True,
    ) -> str:
        """
        For `sourceOnDemand=True` paths (`post_only` main stream), verifies the path exists in MediaMTX
        (re-registering if MediaMTX restarted) without waiting for `ready: true`, since MediaMTX only
        starts an on-demand source once `ffmpeg` connects to `:8554`.
        """
        distinct_sub = self._has_distinct_sub(main_rtsp, sub_rtsp, cam_id)
        effective_main_on_demand = bool(main_on_demand and distinct_sub)
        path_name = self.path_name_for(cam_id, target, has_distinct_sub=distinct_sub)
        state = await asyncio.to_thread(self.check_path_state_sync, path_name, False)
        if state == "missing":
            try:
                await self.ensure_camera_paths(
                    cam_id,
                    main_rtsp,
                    sub_rtsp if distinct_sub else "",
                    main_on_demand=effective_main_on_demand,
                    has_substream=distinct_sub,
                )
                logger.warning(
                    "[%s] MediaMTX on-demand path %r was missing (proxy restarted?); re-registered camera paths",
                    cam_id,
                    path_name,
                )
                return "configured"
            except Exception as exc:
                logger.warning("[%s] Failed re-registering MediaMTX paths: %s", cam_id, exc)
                return "unreachable"
        return "unreachable" if state == "unreachable" else "configured"

    async def wait_until_path_ready(
        self,
        cam_id: str,
        target: str,
        main_rtsp: str,
        sub_rtsp: str = "",
        stop_event: Optional[asyncio.Event] = None,
        wake_event: Optional[asyncio.Event] = None,
        max_wait_seconds: float = 12.0,
        poll_interval: float = 1.0,
        main_on_demand: bool = False,
    ) -> tuple[str, float, bool]:
        """
        Polls MediaMTX until persistent `<cam_id>_<target>` has `ready: true` and `bytesReceived > 0`.
        Automatically re-registers camera paths if MediaMTX restarted and lost dynamic config.
        """
        distinct_sub = self._has_distinct_sub(main_rtsp, sub_rtsp, cam_id)
        effective_main_on_demand = bool(main_on_demand and distinct_sub)
        path_name = self.path_name_for(cam_id, target, has_distinct_sub=distinct_sub)
        start_mono = time.monotonic()
        re_registered = False

        while True:
            if stop_event is not None and stop_event.is_set():
                return "stopped", max(0.0, time.monotonic() - start_mono), re_registered

            state = await asyncio.to_thread(self.check_path_state_sync, path_name, True)
            elapsed = max(0.0, time.monotonic() - start_mono)

            if state == "ready":
                return "ready", elapsed, re_registered

            if state == "missing":
                try:
                    await self.ensure_camera_paths(
                        cam_id,
                        main_rtsp,
                        sub_rtsp if distinct_sub else "",
                        main_on_demand=effective_main_on_demand,
                        has_substream=distinct_sub,
                    )
                    if not re_registered:
                        logger.warning(
                            "[%s] MediaMTX path %r was missing (proxy restarted?); re-registered camera paths",
                            cam_id,
                            path_name,
                        )
                    re_registered = True
                except Exception as exc:
                    logger.warning("[%s] Failed re-registering MediaMTX paths: %s", cam_id, exc)
                    return "unreachable", max(0.0, time.monotonic() - start_mono), re_registered

            elif state == "unreachable":
                return "unreachable", elapsed, re_registered

            elapsed = max(0.0, time.monotonic() - start_mono)
            if elapsed >= max_wait_seconds:
                return "not_ready", elapsed, re_registered

            step = min(poll_interval, max(0.1, max_wait_seconds - elapsed))
            if stop_event is None and wake_event is None:
                await asyncio.sleep(step)
                continue

            waiters: set[asyncio.Task[Any]] = set()
            stop_task = asyncio.create_task(stop_event.wait()) if stop_event is not None else None
            wake_task = asyncio.create_task(wake_event.wait()) if wake_event is not None else None
            if stop_task is not None:
                waiters.add(stop_task)
            if wake_task is not None:
                waiters.add(wake_task)
            try:
                done, _ = await asyncio.wait(
                    waiters,
                    timeout=step,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if wake_task is not None and wake_task in done and wake_event is not None:
                    wake_event.clear()
            finally:
                for t in waiters:
                    t.cancel()
