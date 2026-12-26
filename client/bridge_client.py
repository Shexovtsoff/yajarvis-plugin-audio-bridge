"""Interactive Python test client for the YaJarvis remote audio bridge (WebSocket)."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import queue
import sys
import threading
import time
from pathlib import Path
from typing import Optional

from protocol import (
    KIND_CUE,
    KIND_MIC,
    KIND_MUSIC,
    KIND_NAMES,
    KIND_VOICE,
    ROUTE_NAME_TO_FLAG,
    unpack_frame,
    pack_frame,
)

DEFAULT_CONFIG = Path(__file__).with_name("node_config.json")
MIC_RATE = 16000
MIC_CHANNELS = 1
MIC_CHUNK_SAMPLES = 320  # 20 ms @ 16 kHz


def list_audio_devices() -> None:
    import sounddevice as sd

    print(sd.query_devices())


def register_node(host: str, port: int, password: str, name: str, config_path: Path) -> None:
    import requests

    base = f"http://{host}:{port}"
    session = requests.Session()
    headers = {"X-Jarvis": "1", "Content-Type": "application/json"}

    r = session.post(f"{base}/api/login", headers=headers, json={"password": password}, timeout=10)
    if r.status_code != 200:
        raise SystemExit(f"Ошибка входа (HTTP {r.status_code}): {r.text}")

    r = session.post(
        f"{base}/api/remote-audio/nodes",
        headers=headers,
        json={
            "name": name,
            "allow_speaker": True,
            "allow_mic": True,
            "default_reply": "self",
        },
        timeout=10,
    )
    if r.status_code != 200:
        raise SystemExit(f"Ошибка регистрации узла (HTTP {r.status_code}): {r.text}")

    data = r.json()
    node = data["node"]
    cfg = {
        "host": host,
        "port": port,
        "node_id": node["id"],
        "name": node["name"],
        "token": data["token"],
        "ws_path": data.get("ws_path", "/api/remote-audio/ws"),
    }
    config_path.write_text(json.dumps(cfg, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"Узел зарегистрирован: {node['name']} ({node['id']})")
    print(f"Токен (хвост): ...{node.get('token_hint', '')}")
    print(f"Конфиг сохранён в: {config_path}")


class AudioPlayer:
    """Thread-safe raw PCM s16le output stream that reconfigures when rate/channels change."""

    def __init__(self, device: Optional[int] = None) -> None:
        self.device = device
        self._q: queue.Queue[bytes] = queue.Queue(maxsize=120)
        self._stream = None
        self._rate = 0
        self._channels = 0
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="audio-out", daemon=True)
        self._thread.start()

    def write(self, rate: int, channels: int, pcm: bytes) -> None:
        with self._lock:
            if rate != self._rate or channels != self._channels:
                self._rate = rate
                self._channels = channels
                self._clear_queue_unlocked()
                self._reopen_stream_unlocked(rate, channels)
        try:
            self._q.put_nowait(pcm)
        except queue.Full:
            # Drop oldest chunk to keep playback latency bounded.
            try:
                self._q.get_nowait()
            except queue.Empty:
                pass
            try:
                self._q.put_nowait(pcm)
            except queue.Full:
                pass

    def clear(self) -> None:
        with self._lock:
            self._clear_queue_unlocked()

    def _clear_queue_unlocked(self) -> None:
        while True:
            try:
                self._q.get_nowait()
            except queue.Empty:
                break

    def _reopen_stream_unlocked(self, rate: int, channels: int) -> None:
        import sounddevice as sd

        if self._stream is not None:
            try:
                self._stream.stop()
                self._stream.close()
            except Exception:
                pass
            self._stream = None
        try:
            self._stream = sd.RawOutputStream(
                samplerate=rate,
                channels=channels,
                dtype="int16",
                device=self.device,
                blocksize=0,
            )
            self._stream.start()
        except Exception as exc:
            print(f"[speaker] Не удалось открыть вывод {rate} Гц / {channels} кан.: {exc}")
            self._stream = None

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                chunk = self._q.get(timeout=0.1)
            except queue.Empty:
                continue
            with self._lock:
                stream = self._stream
                if stream is None:
                    continue
                try:
                    stream.write(chunk)
                except Exception as exc:
                    print(f"[speaker] Ошибка вывода: {exc}")

    def close(self) -> None:
        self._stop.set()
        self._thread.join(timeout=1.0)
        with self._lock:
            if self._stream is not None:
                try:
                    self._stream.stop()
                    self._stream.close()
                except Exception:
                    pass
                self._stream = None


async def run_bridge(args: argparse.Namespace) -> None:
    import websockets

    host = args.host
    port = args.port
    token = args.token
    ws_path = "/ws"

    if args.config and Path(args.config).is_file():
        cfg = json.loads(Path(args.config).read_text(encoding="utf-8"))
        host = host or cfg.get("host")
        port = port or int(cfg.get("port", 8095))
        token = token or cfg.get("token")
        ws_path = cfg.get("ws_path", ws_path)

    if not host or not token:
        raise SystemExit("Укажите --host и --token (или выполните --register для создания node_config.json)")
    port = port or 8095

    url = f"ws://{host}:{port}{ws_path}"
    route_state = {"name": args.route, "muted": bool(args.no_mic)}
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    trigger_q: asyncio.Queue[str] = asyncio.Queue()
    config_q: asyncio.Queue[str] = asyncio.Queue()

    player = None if args.no_speaker else AudioPlayer(device=args.output_device)

    def hotkey_loop() -> None:
        if os.name != "nt":
            return
        import msvcrt

        print("Горячие клавиши: [m] mute/unmute, [1] self, [2] station, [3] both, [4] all, [t] слушать, [q] выход")
        while not stop_event.is_set():
            if msvcrt.kbhit():
                ch = msvcrt.getwch().lower()
                if ch == "q":
                    loop.call_soon_threadsafe(stop_event.set)
                    return
                if ch == "m":
                    route_state["muted"] = not route_state["muted"]
                    print(f"[mic] {'ВЫКЛ (mute)' if route_state['muted'] else 'ВКЛ'}")
                elif ch in ("1", "2", "3", "4"):
                    name = {"1": "self", "2": "station", "3": "both", "4": "all"}[ch]
                    route_state["name"] = name
                    loop.call_soon_threadsafe(config_q.put_nowait, name)
                    print(f"[route] Ответ и музыка -> {name}")
                elif ch == "t":
                    loop.call_soon_threadsafe(trigger_q.put_nowait, route_state["name"])
                    print(f"[trigger] Активация ({route_state['name']})")
            time.sleep(0.05)

    hk_thread = threading.Thread(target=hotkey_loop, name="hotkeys", daemon=True)
    hk_thread.start()

    try:
        while not stop_event.is_set():
            print(f"[ws] Подключение к {url} ...")
            try:
                async with websockets.connect(
                    url,
                    additional_headers={"Authorization": f"Bearer {token}"},
                    max_size=128 * 1024,
                    ping_interval=20,
                    ping_timeout=20,
                ) as ws:
                    print("[ws] Подключено.")
                    await ws.send(json.dumps({"type": "config", "reply_target": route_state["name"]}))

                    mic_q: asyncio.Queue[bytes] = asyncio.Queue(maxsize=32)
                    mic_seq = 0

                    def mic_cb(indata, frames, _time_info, status) -> None:
                        if status:
                            return
                        if route_state["muted"]:
                            return
                        raw = bytes(indata)
                        loop.call_soon_threadsafe(_enqueue_drop_oldest, mic_q, raw)

                    mic_stream = None
                    if not args.no_mic:
                        import sounddevice as sd

                        mic_stream = sd.RawInputStream(
                            samplerate=MIC_RATE,
                            channels=MIC_CHANNELS,
                            dtype="int16",
                            blocksize=MIC_CHUNK_SAMPLES,
                            device=args.input_device,
                            callback=mic_cb,
                        )
                        mic_stream.start()
                        print(f"[mic] Поток 16 кГц моно запущен (маршрут: {route_state['name']})")

                    async def send_mic() -> None:
                        nonlocal mic_seq
                        while not stop_event.is_set():
                            pcm = await mic_q.get()
                            flag = ROUTE_NAME_TO_FLAG.get(route_state["name"], 0)
                            frame = pack_frame(KIND_MIC, flag, MIC_CHANNELS, MIC_RATE, mic_seq, pcm)
                            mic_seq = (mic_seq + 1) & 0xFFFF
                            await ws.send(frame)

                    async def send_control() -> None:
                        while not stop_event.is_set():
                            t_task = asyncio.create_task(trigger_q.get())
                            c_task = asyncio.create_task(config_q.get())
                            done, pending = await asyncio.wait(
                                {t_task, c_task}, return_when=asyncio.FIRST_COMPLETED
                            )
                            for p in pending:
                                p.cancel()
                            for d in done:
                                val = d.result()
                                if d is t_task:
                                    await ws.send(json.dumps({"type": "trigger", "reply_target": val}))
                                else:
                                    await ws.send(json.dumps({"type": "config", "reply_target": val}))

                    async def recv_loop() -> None:
                        async for message in ws:
                            if isinstance(message, bytes):
                                frame = unpack_frame(message)
                                if frame is None:
                                    continue
                                if frame.kind in (KIND_VOICE, KIND_MUSIC, KIND_CUE) and player is not None:
                                    player.write(frame.rate, frame.channels, frame.pcm)
                            else:
                                try:
                                    evt = json.loads(message)
                                except json.JSONDecodeError:
                                    continue
                                etype = evt.get("type")
                                if etype == "stream_stop" and player is not None:
                                    print(f"[stream] stop: {evt.get('stream')}")
                                elif etype == "stream_start":
                                    print(
                                        f"[stream] start: {evt.get('stream')} "
                                        f"{evt.get('rate')} Гц / {evt.get('channels')} кан."
                                    )
                                elif etype == "hello":
                                    print(f"[hello] Узел «{evt.get('name')}» ({evt.get('node_id')})")
                                elif etype == "state":
                                    print(f"[dialog] {evt.get('dialog')}")

                    async def wait_stop() -> None:
                        await stop_event.wait()

                    tasks = [
                        asyncio.create_task(recv_loop()),
                        asyncio.create_task(send_mic()),
                        asyncio.create_task(send_control()),
                        asyncio.create_task(wait_stop()),
                    ]
                    try:
                        done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                        for p in pending:
                            p.cancel()
                        for d in done:
                            exc = d.exception()
                            if exc is not None:
                                raise exc
                    finally:
                        if mic_stream is not None:
                            mic_stream.stop()
                            mic_stream.close()
            except Exception as exc:
                if stop_event.is_set():
                    break
                print(f"[ws] Разрыв: {exc}. Повтор через 2 с...")
                await asyncio.sleep(2.0)
    finally:
        stop_event.set()
        if player is not None:
            player.close()


def _enqueue_drop_oldest(q: asyncio.Queue[bytes], item: bytes) -> None:
    try:
        q.put_nowait(item)
    except asyncio.QueueFull:
        try:
            q.get_nowait()
        except asyncio.QueueEmpty:
            pass
        try:
            q.put_nowait(item)
        except asyncio.QueueFull:
            pass


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Тестовый клиент аудиомоста YaJarvis (WebSocket)")
    p.add_argument("--list-devices", action="store_true", help="Показать аудиоустройства ПК")
    p.add_argument("--register", action="store_true", help="Зарегистрировать новый узел через API панели")
    p.add_argument("--host", default=None, help="IP или домен колонки")
    p.add_argument("--port", type=int, default=8080, help="Порт панели (по умолчанию 8080)")
    p.add_argument("--password", default=None, help="Пароль панели (только для --register)")
    p.add_argument("--name", default="PC Bridge", help="Имя узла (для --register)")
    p.add_argument("--token", default=None, help="Токен узла (если не используется --config)")
    p.add_argument("--config", default=str(DEFAULT_CONFIG), help="Путь к node_config.json")
    p.add_argument(
        "--route",
        choices=["self", "station", "both", "all"],
        default="self",
        help="Куда направлять ответы и музыку для запросов с этого микрофона",
    )
    p.add_argument("--no-mic", action="store_true", help="Только приём звука (без отправки микрофона)")
    p.add_argument("--no-speaker", action="store_true", help="Только отправка микрофона (без динамика)")
    p.add_argument("--input-device", type=int, default=None, help="ID микрофона")
    p.add_argument("--output-device", type=int, default=None, help="ID динамиков")
    return p


def main() -> None:
    args = build_parser().parse_args()
    if args.list_devices:
        list_audio_devices()
        return
    if args.register:
        if not args.host or not args.password:
            raise SystemExit("Для --register нужны --host и --password")
        register_node(args.host, args.port, args.password, args.name, Path(args.config))
        return
    try:
        asyncio.run(run_bridge(args))
    except KeyboardInterrupt:
        print("\nОстановлено.")


if __name__ == "__main__":
    main()
