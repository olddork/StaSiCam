"""Unit tests for MediaMTX hybrid path modes, zombie-slot guard, benign decode handling, and error deduplication."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest

from stasi.camera.mediamtx import MediaMTXClient
from stasi.camera.motion import MotionStreamRunner
from stasi.camera.recorder import CameraRecorder, _is_benign_decode_stderr
from stasi.camera.worker import CameraWorker, MotionAlertEvent
from stasi.config import (
    CameraConfig,
    MotionConfig,
    RecordingMode,
    RecordingSettings,
    RuntimeStateStore,
)


@pytest.mark.asyncio
async def test_mediamtx_hybrid_post_only_uses_ondemand_tcp_main_and_persistent_udp_sub() -> None:
    client = MediaMTXClient(
        api_url="http://127.0.0.1:9997",
        rtsp_base="rtsp://127.0.0.1:8554",
        upstream_transport="udp",
    )
    upserted: dict[str, dict[str, Any]] = {}

    def fake_request(method: str, path: str, payload=None, timeout: float = 3.0) -> tuple[int, str]:
        if method == "PATCH":
            return 404, '{"status":"error","error":"path not found"}'
        if method == "POST" and path.startswith("/v3/config/paths/add/"):
            name = path.rsplit("/", 1)[-1]
            upserted[name] = dict(payload or {})
            return 200, ""
        return 500, "unexpected"

    client._request_sync = fake_request  # type: ignore[method-assign]

    # In post_only mode: main is on-demand TCP (frees Slot #2 + lossless 2K keyframes), sub is 24/7 UDP
    await client.ensure_camera_paths("cam1", "rtsp://cam/main", "rtsp://cam/sub", main_on_demand=True)
    assert upserted["cam1_main"]["rtspTransport"] == "tcp"
    assert upserted["cam1_main"]["sourceOnDemand"] is True
    assert upserted["cam1_main"]["sourceOnDemandCloseAfter"] == "10s"
    assert upserted["cam1_sub"]["rtspTransport"] == "udp"
    assert upserted["cam1_sub"]["sourceOnDemand"] is False

    # In pre_post / continuous mode: main stays persistent TCP (zero UDP 2K keyframe smearing), sub stays 24/7 UDP
    upserted.clear()
    await client.ensure_camera_paths("cam1", "rtsp://cam/main", "rtsp://cam/sub", main_on_demand=False)
    assert upserted["cam1_main"]["rtspTransport"] == "tcp"
    assert upserted["cam1_main"]["sourceOnDemand"] is False
    assert upserted["cam1_sub"]["rtspTransport"] == "udp"
    assert upserted["cam1_sub"]["sourceOnDemand"] is False

    # Single-stream camera (sub == main): keeps upstream_transport (udp) so motion does not drop every 60s
    upserted.clear()
    await client.ensure_camera_paths("cam3", "rtsp://cam/only", "rtsp://cam/only", main_on_demand=False)
    assert upserted["cam3_main"]["rtspTransport"] == "udp"
    assert upserted["cam3_main"]["sourceOnDemand"] is False


@pytest.mark.asyncio
async def test_mediamtx_wait_until_ready_recovers_missing_paths_and_rejects_zero_byte_zombie() -> None:
    client = MediaMTXClient(api_url="http://127.0.0.1:9997", rtsp_base="rtsp://127.0.0.1:8554")
    registered: dict[str, dict[str, Any]] = {}
    get_attempts = 0

    def fake_request(method: str, path: str, payload=None, timeout: float = 3.0) -> tuple[int, str]:
        nonlocal get_attempts
        if method == "GET" and path == "/v3/paths/get/cam2_sub":
            get_attempts += 1
            if "cam2_sub" not in registered:
                return 404, '{"status":"error","error":"path not found"}'
            if get_attempts == 2:
                # Simulates 2-slot zombie: ready=True on TCP PLAY 200 OK, but 0 UDP RTP bytes received!
                return 200, json.dumps({"name": "cam2_sub", "ready": True, "bytesReceived": 0})
            return 200, json.dumps({"name": "cam2_sub", "ready": True, "bytesReceived": 4096})
        if method == "PATCH":
            return 404, '{"status":"error","error":"path not found"}'
        if method == "POST" and path.startswith("/v3/config/paths/add/"):
            name = path.rsplit("/", 1)[-1]
            registered[name] = dict(payload or {})
            return 200, ""
        return 500, "unexpected"

    client._request_sync = fake_request  # type: ignore[method-assign]
    state, waited, rereg = await client.wait_until_path_ready(
        cam_id="cam2",
        target="sub",
        main_rtsp="rtsp://cam/main",
        sub_rtsp="rtsp://cam/sub",
        max_wait_seconds=5.0,
        poll_interval=0.05,
        main_on_demand=True,
    )

    assert state == "ready"
    assert rereg is True
    assert get_attempts == 3
    assert registered["cam2_main"]["sourceOnDemand"] is True
    assert registered["cam2_sub"]["sourceOnDemand"] is False


@pytest.mark.asyncio
async def test_mediamtx_wait_until_ready_times_out_cleanly_when_camera_stays_down() -> None:
    client = MediaMTXClient()

    def fake_request(method: str, path: str, payload=None, timeout: float = 3.0) -> tuple[int, str]:
        return 200, json.dumps({"name": "cam2_main", "ready": False, "bytesReceived": 0})

    client._request_sync = fake_request  # type: ignore[method-assign]
    state, waited, rereg = await client.wait_until_path_ready(
        cam_id="cam2",
        target="main",
        main_rtsp="rtsp://cam/main",
        sub_rtsp="rtsp://cam/sub",
        max_wait_seconds=0.15,
        poll_interval=0.05,
    )
    assert state == "not_ready"
    assert rereg is False
    assert waited >= 0.14


@pytest.mark.asyncio
async def test_post_only_proxy_clip_caps_below_60s_tcp_reset_and_sets_wallclock_and_audio_pts(
    tmp_path: Path,
) -> None:
    client = MediaMTXClient()
    ensured_calls: list[str] = []

    async def fake_ensure_cfg(cam_id: str, target: str, *_args, **_kwargs) -> str:
        ensured_calls.append(f"{cam_id}_{target}")
        return "configured"

    client.ensure_path_configured = fake_ensure_cfg  # type: ignore[method-assign]

    cam = CameraConfig(
        id="cam2",
        short_id="ofc",
        name="Office",
        main_rtsp="rtsp://192.168.178.133:554/live/ch00_0",
        sub_rtsp="rtsp://192.168.178.133:554/live/ch00_1",
        recording_mode=RecordingMode.POST_ONLY,
        rtsp_transport="proxy",
    )
    rec = CameraRecorder(
        cam=cam,
        rec_settings=RecordingSettings(default_mode=RecordingMode.POST_ONLY, max_clip_seconds=60),
        ffmpeg_bin="ffmpeg",
        ram_dir=tmp_path / "ram",
        continuous_dir=tmp_path / "cont",
        rtsp_transport="proxy",
        main_rtsp="rtsp://127.0.0.1:8554/cam2_main",
        sub_rtsp="rtsp://127.0.0.1:8554/cam2_sub",
        mediamtx=client,
    )

    spawned_cmds: list[tuple[str, ...]] = []

    class FakeProc:
        def __init__(self, snap_tmp: Path, out_clip: Path) -> None:
            self.returncode: int | None = 0
            self.stderr = asyncio.StreamReader()
            self.stderr.feed_eof()
            snap_tmp.write_bytes(b"\xff\xd8" + (b"\x00" * 400) + b"\xff\xd9")
            out_clip.write_bytes(b"\x00\x00\x00\x18ftypmp42moov" + (b"V" * 2048))

        async def communicate(self) -> tuple[bytes, bytes]:
            return b"", b""

    async def fake_exec(*cmd: str, **_kwargs) -> FakeProc:
        spawned_cmds.append(cmd)
        snap_tmp_arg = Path(cmd[cmd.index("-update") + 5])
        clip_arg = Path(cmd[-1])
        return FakeProc(snap_tmp_arg, clip_arg)

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr("stasi.camera.recorder.asyncio.create_subprocess_exec", fake_exec)
        finish = await rec.start_post_only_event(
            tmp_path / "s.jpg",
            tmp_path / "c.mp4",
            duration_seconds=10,
            max_duration_seconds=60,
        )
        await finish()

    assert ensured_calls == ["cam2_main"]
    cmd = spawned_cmds[0]
    # Must cap max duration at 52s (< cam2's 60.0s TCP reset), use wallclock timestamps, and deduplicate 16kHz PCMA
    assert cmd[cmd.index("-t") + 1] == "52"
    assert "-use_wallclock_as_timestamps" in cmd
    assert "aselect='not(mod(n,2))',asetrate=16000,asetpts=N/SR/TB" in cmd
    assert "-shortest" not in cmd


def test_benign_decode_stderr_distinguishes_packet_loss_from_fatal_errors() -> None:
    assert _is_benign_decode_stderr("") is True
    assert (
        _is_benign_decode_stderr(
            "[h264 @ 0x5926e8819100] error while decoding MB 81 77, bytestream -8\n"
            "[h264 @ 0x5926e8819100] concealing 150 DC, 150 AC, 150 MV errors in P frame"
        )
        is True
    )
    assert (
        _is_benign_decode_stderr(
            "[in#0 @ 0x617bdf1f1e00] Error opening input: Server returned 404 Not Found"
        )
        is False
    )


def test_worker_deduplicates_simultaneous_main_and_sub_upstream_drops(tmp_path: Path) -> None:
    cam_cfg = CameraConfig(
        id="cam2",
        short_id="ofc",
        name="Office",
        main_rtsp="rtsp://127.0.0.1:554/main",
        sub_rtsp="rtsp://127.0.0.1:554/sub",
    )

    async def noop(_ev: MotionAlertEvent) -> None:
        pass

    worker = CameraWorker(
        cam_cfg=cam_cfg,
        rec_settings=RecordingSettings(),
        ffmpeg_bin="ffmpeg",
        spool_dir=tmp_path / "spool",
        ram_dir=tmp_path / "ram",
        continuous_dir=tmp_path / "cont",
        state_store=RuntimeStateStore(tmp_path / "state.json"),
        on_motion_alert=noop,
    )

    worker.motion_runner.online = True
    worker.record_proxy_upstream_drop("Main upstream lost", now=1000.0)
    worker.record_proxy_upstream_drop("Sub upstream lost", now=1001.2)
    count, detail, _ = worker.recent_error_summary(600.0, now=1005.0)
    assert count == 1
    assert detail == "Main upstream lost"

    worker.record_proxy_upstream_drop("Second drop", now=1060.0)
    count2, _, _ = worker.recent_error_summary(600.0, now=1065.0)
    assert count2 == 2


@pytest.mark.asyncio
async def test_motion_runner_eof_waits_for_clean_reap_without_signaling_exited_child() -> None:
    signals_sent: list[str] = []
    spawned_cmds: list[tuple[str, ...]] = []

    class FakeMotionProc:
        def __init__(self, runner: MotionStreamRunner) -> None:
            self.returncode: int | None = None
            self.stdout = asyncio.StreamReader()
            self.stderr = asyncio.StreamReader()
            self._runner = runner
            self.stdout.feed_data(bytes([90] * (16 * 16)))
            self.stdout.feed_eof()
            self.stderr.feed_eof()

        def send_signal(self, sig: int) -> None:
            signals_sent.append(f"sig:{sig}")

        def terminate(self) -> None:
            signals_sent.append("terminate")

        async def wait(self) -> int:
            await asyncio.sleep(0.01)
            self.returncode = 0
            self._runner._stop_event.set()
            return 0

    async def noop_motion(_res) -> None:
        pass

    runner = MotionStreamRunner(
        cam_id="cam2",
        rtsp_url="rtsp://127.0.0.1:8554/cam2_sub",
        motion_cfg=MotionConfig(width=16, height=16, fps=2),
        ffmpeg_bin="ffmpeg",
        on_motion=noop_motion,
        rtsp_transport="proxy",
    )

    async def fake_exec(*cmd: str, **_kwargs) -> FakeMotionProc:
        spawned_cmds.append(cmd)
        return FakeMotionProc(runner)

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr("stasi.camera.motion.asyncio.create_subprocess_exec", fake_exec)
        await runner._run_loop()

    assert "-analyzeduration" in spawned_cmds[0]
    assert "-probesize" in spawned_cmds[0]
    assert signals_sent == []
