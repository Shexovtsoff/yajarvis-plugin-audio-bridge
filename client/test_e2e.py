"""Full-stack live E2E test: YaJarvis Core <-> UNIX socket <-> Rust audio-bridge plugin v0.2 <-> Python WS."""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import re
import struct
import sys
import time
from typing import Optional
from urllib.parse import urlparse

import requests
import websockets

from protocol import KIND_CUE, KIND_MIC, MIC_FLAG_SELF, VALID_RATES, pack_frame, unpack_frame


def make_sine_pcm(freq_hz: float, rate: int, samples: int, amplitude: int = 8000, phase_offset: int = 0) -> bytes:
    out = bytearray(samples * 2)
    for i in range(samples):
        val = int(amplitude * math.sin(2.0 * math.pi * freq_hz * (phase_offset + i) / rate))
        struct.pack_into("<h", out, i * 2, max(-32768, min(32767, val)))
    return bytes(out)


def pcm_rms(pcm: bytes) -> float:
    count = len(pcm) // 2
    if count == 0:
        return 0.0
    samples = struct.unpack(f"<{count}h", pcm[: count * 2])
    return math.sqrt(sum(s * s for s in samples) / count)


def wait_for_json(url: str, predicate, timeout: float = 20.0) -> dict:
    deadline = time.monotonic() + timeout
    last_err: Optional[str] = None
    while time.monotonic() < deadline:
        try:
            r = requests.get(url, timeout=2)
            if r.status_code == 200:
                data = r.json()
                if predicate(data):
                    return data
                last_err = str(data)
        except Exception as exc:
            last_err = str(exc)
        time.sleep(0.2)
    raise AssertionError(f"Timed out waiting for {url}: {last_err}")


def status_code_from_ws_error(exc: Exception) -> Optional[int]:
    resp = getattr(exc, "response", None)
    if resp is not None:
        return getattr(resp, "status_code", None)
    return getattr(exc, "status_code", None)


async def assert_ws_rejected(ws_url: str, headers: Optional[dict[str, str]], label: str) -> None:
    try:
        async with websockets.connect(ws_url, additional_headers=headers, open_timeout=5):
            raise AssertionError(f"{label}: expected HTTP 401 rejection, but WS connected")
    except AssertionError:
        raise
    except Exception as exc:
        code = status_code_from_ws_error(exc)
        if code != 401:
            raise AssertionError(f"{label}: expected HTTP 401, got {type(exc).__name__} (status={code}): {exc}") from exc


def gen_token(session: requests.Session, core_url: str) -> str:
    r = session.post(
        f"{core_url}/api/plugins/audio-bridge/actions/gen-token",
        headers={"X-Jarvis": "1", "Content-Type": "application/json"},
        json={},
        timeout=10,
    )
    assert r.status_code == 200, f"gen-token failed: {r.status_code} {r.text}"
    m = re.search(r"([0-9a-f]{48})", r.json()["message"])
    assert m, f"no token in response: {r.json()}"
    return m.group(1)


async def collect_cue_stream(ws, label: str, timeout: float = 8.0) -> dict:
    got_start = got_stop = False
    start_evt = None
    frames = 0
    total_bytes = 0
    last_seq: Optional[int] = None
    chunks: list[bytes] = []
    deadline = time.monotonic() + timeout

    while time.monotonic() < deadline:
        msg = await asyncio.wait_for(ws.recv(), timeout=max(0.05, deadline - time.monotonic()))
        if isinstance(msg, bytes):
            frame = unpack_frame(msg)
            assert frame is not None and frame.kind == KIND_CUE
            assert frame.channels == 1 and frame.rate in VALID_RATES
            if last_seq is not None:
                diff = (frame.seq - last_seq) & 0xFFFF
                assert 0 < diff < 32768
            last_seq = frame.seq
            frames += 1
            total_bytes += len(frame.pcm)
            chunks.append(frame.pcm)
        else:
            evt = json.loads(msg)
            if evt.get("type") == "stream_start" and evt.get("stream") == "cue":
                got_start = True
                start_evt = evt
            elif evt.get("type") == "stream_stop" and evt.get("stream") == "cue":
                got_stop = True
                break

    assert got_start and got_stop and frames >= 2 and total_bytes >= 1000
    rms = pcm_rms(b"".join(chunks))
    assert rms > 1.0
    return {"frames": frames, "bytes": total_bytes, "rate": start_evt["rate"], "rms": rms}


async def run_e2e(core_url: str, plugin_url: str) -> None:
    parsed = urlparse(plugin_url)
    ws_url = f"ws://{parsed.netloc}/ws"
    hdr = {"X-Jarvis": "1", "Content-Type": "application/json"}
    session = requests.Session()

    health = wait_for_json(f"{core_url}/healthz", lambda d: d.get("ready") is True)
    assert health.get("mic") is False
    print(f"[PASS] core healthz ready=true mic=false version={health.get('version')}")

    r = session.post(f"{core_url}/api/setup", headers=hdr, json={"password": "test-plugin-password"}, timeout=10)
    assert r.status_code == 200 and r.json().get("ok") is True

    # Confirm plugin running + ws_port has no min/max (renders as numeric input, NOT slider!)
    deadline = time.monotonic() + 20.0
    while time.monotonic() < deadline:
        plist = session.get(f"{core_url}/api/plugins", headers={"X-Jarvis": "1"}, timeout=5).json()
        ab = next((p for p in plist.get("installed", []) if p["id"] == "audio-bridge" and p.get("running")), None)
        if ab:
            break
        time.sleep(0.25)
    else:
        raise AssertionError(f"audio-bridge plugin not running: {plist}")
    ws_port_field = next(f for f in ab["settings"] if f["key"] == "ws_port")
    assert ws_port_field.get("type") == "number" and ws_port_field.get("min") is None and ws_port_field.get("max") is None, ws_port_field
    nodes_field = next(f for f in ab["settings"] if f["key"] == "nodes")
    assert nodes_field.get("type") == "table", nodes_field
    print("[PASS] manifest validated: numeric ws_port (no slider), nodes table, plugin running")

    p_health = wait_for_json(f"{plugin_url}/health", lambda d: d.get("ok") and d.get("bridge_connected") is True)
    print(f"[PASS] plugin /health OK bridge_connected=true mic_mode_default={p_health.get('mic_mode_default')}")

    # Generate 2 tokens via 1-click Card Action & save into `nodes` table!
    tok1 = gen_token(session, core_url)
    tok2 = gen_token(session, core_url)
    tok2_new = gen_token(session, core_url)
    r = session.post(
        f"{core_url}/api/plugins/audio-bridge/settings",
        headers=hdr,
        json={
            "ws_port": parsed.port,
            "lan_only": True,
            "mic_mode_default": "jarvis",
            "voice_route_default": "remote",
            "music_route": "station",
            "nodes": [
                {"name": "PC-Test", "token": tok1, "enabled": True, "default_reply": "self", "mic_mode": "auto"},
                {"name": "ESP32-Sim", "token": tok2, "enabled": True, "default_reply": "self", "mic_mode": "raw"},
            ],
        },
        timeout=10,
    )
    assert r.status_code == 200, f"save table settings failed: {r.status_code} {r.text}"
    await asyncio.sleep(0.2)
    print("[PASS] generated tokens and saved 2 devices in 'nodes' table")

    await assert_ws_rejected(ws_url, None, "WS without token")
    await assert_ws_rejected(ws_url, {"Authorization": "Bearer wrong-token-value-123456"}, "WS wrong token")
    print("[PASS] WS rejected missing/wrong token (401)")

    ws1 = ws2 = None
    try:
        ws1 = await websockets.connect(ws_url, additional_headers={"Authorization": f"Bearer {tok1}"}, max_size=128 * 1024)
        hello1 = json.loads(await asyncio.wait_for(ws1.recv(), timeout=5))
        assert hello1["type"] == "hello" and hello1["effective_mic_mode"] == "jarvis", hello1

        ws2 = await websockets.connect(ws_url, additional_headers={"Authorization": f"Bearer {tok2}"}, max_size=128 * 1024)
        hello2 = json.loads(await asyncio.wait_for(ws2.recv(), timeout=5))
        assert hello2["type"] == "hello" and hello2["effective_mic_mode"] == "raw", hello2
        print("[PASS] hello reflects precedence: auto->jarvis (global), raw->raw (node override)")

        # Client override forces raw mode on WS1 before sending uplink PCM.
        await ws1.send(json.dumps({"type": "config", "reply_target": "self", "mic_mode": "raw"}))
        for i in range(20):
            await ws1.send(pack_frame(KIND_MIC, MIC_FLAG_SELF, 1, 16000, i, make_sine_pcm(440.0, 16000, 320, phase_offset=i * 320)))
            await asyncio.sleep(0.015)
        wait_for_json(f"{core_url}/healthz", lambda d: d.get("mic") is True, timeout=3.0)
        print("[PASS] uplink PCM delivered to core (/healthz mic=true)")

        def trigger_sound() -> requests.Response:
            return session.post(f"{core_url}/api/sounds/spotter_start/play", headers={"X-Jarvis": "1"}, timeout=10)

        t1 = asyncio.create_task(collect_cue_stream(ws1, "WS1"))
        t2 = asyncio.create_task(collect_cue_stream(ws2, "WS2"))
        tp = asyncio.create_task(asyncio.to_thread(trigger_sound))
        c1, c2, resp = await asyncio.gather(t1, t2, tp)
        assert resp.status_code == 200 and resp.json().get("ok") is True
        print(f"[PASS] downlink broadcast: WS1({c1['frames']}f/{c1['bytes']}B/RMS={c1['rms']:.1f}) + WS2({c2['frames']}f/{c2['bytes']}B/RMS={c2['rms']:.1f})")

        # Disable PC-Test & rotate ESP32-Sim token via settings table -> both kicked immediately!
        r = session.post(
            f"{core_url}/api/plugins/audio-bridge/settings",
            headers=hdr,
            json={
                "ws_port": parsed.port,
                "lan_only": True,
                "mic_mode_default": "auto",
                "voice_route_default": "remote",
                "music_route": "station",
                "nodes": [
                    {"name": "PC-Test", "token": tok1, "enabled": False, "default_reply": "self", "mic_mode": "auto"},
                    {"name": "ESP32-Sim", "token": tok2_new, "enabled": True, "default_reply": "self", "mic_mode": "raw"},
                ],
            },
            timeout=10,
        )
        assert r.status_code == 200, r.text

        for ws, label in ((ws1, "WS1-disabled"), (ws2, "WS2-rotated")):
            closed = False
            try:
                async def drain(s) -> None:
                    while True:
                        await s.recv()
                await asyncio.wait_for(drain(ws), timeout=2.0)
            except websockets.exceptions.ConnectionClosed:
                closed = True
            assert closed, f"{label} was not kicked immediately!"
        ws1 = ws2 = None

        await assert_ws_rejected(ws_url, {"Authorization": f"Bearer {tok1}"}, "disabled row reconnect")
        await assert_ws_rejected(ws_url, {"Authorization": f"Bearer {tok2}"}, "old rotated token reconnect")
        ws2 = await websockets.connect(ws_url, additional_headers={"Authorization": f"Bearer {tok2_new}"}, max_size=128 * 1024)
        hello2_new = json.loads(await asyncio.wait_for(ws2.recv(), timeout=5))
        assert hello2_new["type"] == "hello"
        print("[PASS] table disable & token rotation kicked old WS (401) and accepted new token")
    finally:
        if ws1 is not None:
            await ws1.close()
        if ws2 is not None:
            await ws2.close()

    # Disable plugin -> WS closes, core remains healthy
    r = session.post(f"{core_url}/api/plugins/audio-bridge/enable", headers=hdr, json={"enabled": False}, timeout=10)
    assert r.status_code == 200
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        try:
            requests.get(f"{plugin_url}/health", timeout=0.5)
            time.sleep(0.15)
        except Exception:
            break
    else:
        raise AssertionError("Plugin port stayed open after disable")
    assert session.get(f"{core_url}/healthz", timeout=3).json().get("ready") is True
    print("[PASS] disabling plugin closed port and kept core healthy")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--core-url", default="http://127.0.0.1:18080")
    parser.add_argument("--plugin-url", default="http://127.0.0.1:18095")
    args = parser.parse_args()
    asyncio.run(run_e2e(args.core_url.rstrip("/"), args.plugin_url.rstrip("/")))
    print("ALL PLUGIN v0.2 E2E CHECKS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
