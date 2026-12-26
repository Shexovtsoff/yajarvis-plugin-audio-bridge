"""Local web client & WebSocket proxy for the YaJarvis remote audio bridge."""

from __future__ import annotations

import argparse
import asyncio
import json
import re
import secrets
import threading
import time
import webbrowser
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Optional

import requests
import uvicorn
import websockets
from fastapi import FastAPI, Query, Request, Response, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel

CLIENT_DIR = Path(__file__).resolve().parent
WEB_INDEX = CLIENT_DIR / "web" / "index.html"
DEFAULT_CONFIG = CLIENT_DIR / "node_config.json"

DEFAULT_HOST = "192.168.1.31"
DEFAULT_PORT = 8095
DEFAULT_WS_PATH = "/ws"

COOKIE_NAME = "yajarvis_client_sid"
COOKIE_MAX_AGE = 365 * 24 * 3600
_PROFILE_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
_CONFIG_LOCK = threading.Lock()

app = FastAPI(title="YaJarvis Bridge Web Client")
app.state.config_path = DEFAULT_CONFIG


def _clean_ws_path(raw: Optional[str]) -> str:
    path = (raw or DEFAULT_WS_PATH).strip()
    if not path.startswith("/"):
        path = "/" + path
    return path


def _clean_profile_id(raw: Optional[str]) -> Optional[str]:
    if not raw:
        return None
    val = raw.strip()
    return val if _PROFILE_RE.match(val) else None


def _default_profile(host: str, port: int) -> dict[str, Any]:
    return {
        "host": host,
        "port": port,
        "node_id": "",
        "name": "Веб-клиент ПК",
        "ws_path": DEFAULT_WS_PATH,
        "token": "",
    }


def _load_store_unlocked() -> dict[str, Any]:
    path: Path = app.state.config_path
    raw: Any = {}
    if path.is_file():
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            raw = {}
    if not isinstance(raw, dict):
        raw = {}

    if "profiles" not in raw and ("token" in raw or "node_id" in raw):
        host = str(raw.get("host") or DEFAULT_HOST)
        port = int(raw.get("port") or DEFAULT_PORT)
        token = str(raw.get("token") or "")
        store: dict[str, Any] = {
            "default_host": host,
            "default_port": port,
            "profiles": {},
        }
        if token:
            store["legacy_unclaimed"] = {
                "host": host,
                "port": port,
                "node_id": str(raw.get("node_id") or ""),
                "name": str(raw.get("name") or "Веб-клиент ПК"),
                "token": token,
                "ws_path": _clean_ws_path(raw.get("ws_path")),
            }
        return store

    profiles = raw.get("profiles")
    if not isinstance(profiles, dict):
        profiles = {}
    store = {
        "default_host": str(raw.get("default_host") or DEFAULT_HOST),
        "default_port": int(raw.get("default_port") or DEFAULT_PORT),
        "profiles": profiles,
    }
    legacy = raw.get("legacy_unclaimed")
    if isinstance(legacy, dict) and legacy.get("token"):
        store["legacy_unclaimed"] = legacy
    return store


def _save_store_unlocked(store: dict[str, Any]) -> None:
    path: Path = app.state.config_path
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(store, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(path)


def _resolve_session(
    cookies: Mapping[str, str],
    profile: Optional[str],
    allow_create: bool,
) -> tuple[str, Optional[str]]:
    clean_prof = _clean_profile_id(profile)
    if clean_prof:
        return f"p:{clean_prof}", None
    sid = _clean_profile_id(cookies.get(COOKIE_NAME))
    if sid:
        return sid, None
    if allow_create:
        new_sid = secrets.token_hex(16)
        return new_sid, new_sid
    return "", None


def _attach_cookie(resp: Response, new_sid: Optional[str]) -> None:
    if new_sid:
        resp.set_cookie(
            COOKIE_NAME,
            new_sid,
            max_age=COOKIE_MAX_AGE,
            httponly=True,
            samesite="lax",
            path="/",
        )


def _get_or_init_profile(key: str) -> dict[str, Any]:
    with _CONFIG_LOCK:
        store = _load_store_unlocked()
        if key and key in store["profiles"] and isinstance(store["profiles"][key], dict):
            return dict(store["profiles"][key])
        if key and not key.startswith("p:") and "legacy_unclaimed" in store:
            migrated = dict(store.pop("legacy_unclaimed"))
            store["profiles"][key] = migrated
            _save_store_unlocked(store)
            return dict(migrated)
        return _default_profile(store["default_host"], store["default_port"])


def _peek_profile(key: str) -> dict[str, Any]:
    if not key:
        return _default_profile(DEFAULT_HOST, DEFAULT_PORT)
    with _CONFIG_LOCK:
        store = _load_store_unlocked()
        cfg = store["profiles"].get(key)
        if isinstance(cfg, dict):
            return dict(cfg)
        return _default_profile(store["default_host"], store["default_port"])


def _save_profile(key: str, cfg: dict[str, Any]) -> None:
    with _CONFIG_LOCK:
        store = _load_store_unlocked()
        store["profiles"][key] = dict(cfg)
        store["default_host"] = str(cfg.get("host") or store["default_host"])
        store["default_port"] = int(cfg.get("port") or store["default_port"])
        _save_store_unlocked(store)


def _reset_profile(key: str) -> dict[str, Any]:
    with _CONFIG_LOCK:
        store = _load_store_unlocked()
        if key in store["profiles"]:
            del store["profiles"][key]
            _save_store_unlocked(store)
        return _default_profile(store["default_host"], store["default_port"])


def _profile_label(key: str) -> str:
    if not key:
        return ""
    if key.startswith("p:"):
        return key[2:]
    return f"браузер #{key[:6]}"


def _public_config(cfg: dict[str, Any], key: str = "") -> dict[str, Any]:
    token = str(cfg.get("token") or "")
    return {
        "host": str(cfg.get("host") or DEFAULT_HOST),
        "port": int(cfg.get("port") or DEFAULT_PORT),
        "node_id": str(cfg.get("node_id") or ""),
        "name": str(cfg.get("name") or "Веб-клиент ПК"),
        "ws_path": str(cfg.get("ws_path") or DEFAULT_WS_PATH),
        "has_token": bool(token),
        "token_hint": token[-4:] if len(token) >= 4 else "",
        "profile_label": _profile_label(key),
    }


def _validate_port(port: int) -> bool:
    return 1 <= port <= 65535


def _ws_error_status(exc: Exception) -> Optional[int]:
    resp = getattr(exc, "response", None)
    if resp is not None:
        return getattr(resp, "status_code", None)
    return getattr(exc, "status_code", None)


class ConfigUpdateReq(BaseModel):
    host: str = DEFAULT_HOST
    port: int = DEFAULT_PORT
    name: str = "Веб-клиент ПК"
    node_id: Optional[str] = None
    ws_path: Optional[str] = None
    token: Optional[str] = None


class RegisterReq(BaseModel):
    host: str = DEFAULT_HOST
    port: int = DEFAULT_PORT
    password: str
    name: str = "Веб-клиент ПК"


@app.get("/", response_class=HTMLResponse)
async def serve_index(
    request: Request,
    profile: Optional[str] = Query(default=None),
) -> HTMLResponse:
    if not WEB_INDEX.is_file():
        return HTMLResponse("<h1>Файл web/index.html не найден</h1>", status_code=500)
    key, new_sid = _resolve_session(request.cookies, profile, allow_create=True)
    _get_or_init_profile(key)
    html = WEB_INDEX.read_text(encoding="utf-8")
    resp = HTMLResponse(html, headers={"Cache-Control": "no-store"})
    _attach_cookie(resp, new_sid)
    return resp


@app.get("/api/config")
async def get_config(
    request: Request,
    profile: Optional[str] = Query(default=None),
) -> JSONResponse:
    key, new_sid = _resolve_session(request.cookies, profile, allow_create=True)
    cfg = _get_or_init_profile(key)
    resp = JSONResponse(_public_config(cfg, key), headers={"Cache-Control": "no-store"})
    _attach_cookie(resp, new_sid)
    return resp


@app.post("/api/config")
async def update_config(
    req: ConfigUpdateReq,
    request: Request,
    profile: Optional[str] = Query(default=None),
) -> JSONResponse:
    host = req.host.strip()
    if not host:
        return JSONResponse({"ok": False, "error": "Укажите IP или хост колонки"}, status_code=400)
    if not _validate_port(req.port):
        return JSONResponse({"ok": False, "error": "Неверный порт (1–65535)"}, status_code=400)
    name = req.name.strip() or "Веб-клиент ПК"

    key, new_sid = _resolve_session(request.cookies, profile, allow_create=True)
    cfg = _get_or_init_profile(key)
    cfg["host"] = host
    cfg["port"] = req.port
    cfg["name"] = name
    cfg["ws_path"] = _clean_ws_path(req.ws_path or cfg.get("ws_path"))
    if req.node_id is not None:
        cfg["node_id"] = req.node_id.strip()
    if req.token is not None and req.token.strip():
        cfg["token"] = req.token.strip()
    _save_profile(key, cfg)
    resp = JSONResponse({"ok": True, **_public_config(cfg, key)})
    _attach_cookie(resp, new_sid)
    return resp


@app.post("/api/config/reset")
async def reset_config(
    request: Request,
    profile: Optional[str] = Query(default=None),
) -> JSONResponse:
    key, new_sid = _resolve_session(request.cookies, profile, allow_create=True)
    fresh = _reset_profile(key)
    resp = JSONResponse({"ok": True, **_public_config(fresh, key)})
    _attach_cookie(resp, new_sid)
    return resp


def _register_sync(key: str, host: str, port: int, password: str, name: str) -> tuple[int, dict[str, Any]]:
    base = f"http://{host}:{port}"
    session = requests.Session()
    headers = {"X-Jarvis": "1", "Content-Type": "application/json"}
    try:
        r = session.post(f"{base}/api/login", headers=headers, json={"password": password}, timeout=8)
    except requests.RequestException as exc:
        return 502, {"ok": False, "error": f"Колонка {host}:{port} недоступна: {exc}"}

    if r.status_code != 200:
        msg = "Неверный пароль веб-панели" if r.status_code == 401 else f"Ошибка входа (HTTP {r.status_code})"
        return (401 if r.status_code == 401 else 502), {"ok": False, "error": msg}

    try:
        r = session.post(
            f"{base}/api/remote-audio/nodes",
            headers=headers,
            json={
                "name": name,
                "allow_speaker": True,
                "allow_mic": True,
                "default_reply": "self",
            },
            timeout=8,
        )
    except requests.RequestException as exc:
        return 502, {"ok": False, "error": f"Сбой при регистрации узла: {exc}"}

    if r.status_code == 404:
        return 400, {
            "ok": False,
            "error": "Используется плагин «Аудиомост»: создайте ключ в панели колонки (Плагины → Аудиомост → «Создать ключ») и вставьте его в поле «Токен узла».",
        }
    if r.status_code != 200:
        detail = ""
        try:
            detail = r.json().get("error") or ""
        except ValueError:
            detail = r.text.strip()[:200]
        return 400 if r.status_code == 400 else 502, {
            "ok": False,
            "error": detail or f"Не удалось зарегистрировать узел (HTTP {r.status_code})",
        }

    data = r.json()
    node = data["node"]
    token = str(data["token"])
    cfg = {
        "host": host,
        "port": port,
        "node_id": str(node["id"]),
        "name": str(node["name"]),
        "token": token,
        "ws_path": _clean_ws_path(data.get("ws_path")),
    }
    _save_profile(key, cfg)
    return 200, {"ok": True, **_public_config(cfg, key)}


@app.post("/api/register")
async def register_node(
    req: RegisterReq,
    request: Request,
    profile: Optional[str] = Query(default=None),
) -> JSONResponse:
    host = req.host.strip()
    if not host:
        return JSONResponse({"ok": False, "error": "Укажите IP или хост колонки"}, status_code=400)
    if not _validate_port(req.port):
        return JSONResponse({"ok": False, "error": "Неверный порт (1–65535)"}, status_code=400)
    if not req.password:
        return JSONResponse({"ok": False, "error": "Введите пароль веб-панели колонки"}, status_code=400)
    name = req.name.strip() or "Веб-клиент ПК"
    key, new_sid = _resolve_session(request.cookies, profile, allow_create=True)
    status, payload = await asyncio.to_thread(_register_sync, key, host, req.port, req.password, name)
    resp = JSONResponse(payload, status_code=status)
    _attach_cookie(resp, new_sid)
    return resp


def _health_sync(host: str, port: int) -> dict[str, Any]:
    for path in ("/health", "/healthz"):
        url = f"http://{host}:{port}{path}"
        try:
            r = requests.get(url, timeout=3)
            if r.status_code == 200:
                return {"ok": True, "endpoint": path, "health": r.json()}
        except requests.RequestException as exc:
            if path == "/healthz":
                return {"ok": False, "error": f"Нет связи с {host}:{port}: {exc}"}
    return {"ok": False, "error": f"Нет ответа от {host}:{port} (/health, /healthz)"}


@app.get("/api/speaker/health")
async def speaker_health(
    request: Request,
    host: Optional[str] = Query(default=None),
    port: Optional[int] = Query(default=None),
    profile: Optional[str] = Query(default=None),
) -> JSONResponse:
    key, new_sid = _resolve_session(request.cookies, profile, allow_create=False)
    cfg = _peek_profile(key)
    target_host = (host or cfg.get("host") or DEFAULT_HOST).strip()
    target_port = int(port or cfg.get("port") or DEFAULT_PORT)
    if not _validate_port(target_port):
        return JSONResponse({"ok": False, "error": "Неверный порт"}, status_code=400)
    payload = await asyncio.to_thread(_health_sync, target_host, target_port)
    resp = JSONResponse(payload, headers={"Cache-Control": "no-store"})
    _attach_cookie(resp, new_sid)
    return resp


@app.websocket("/ws")
async def ws_proxy(
    ws: WebSocket,
    host: Optional[str] = Query(default=None),
    port: Optional[int] = Query(default=None),
    profile: Optional[str] = Query(default=None),
) -> None:
    await ws.accept()
    key, _ = _resolve_session(ws.cookies, profile, allow_create=False)
    cfg = _peek_profile(key)
    target_host = (host or cfg.get("host") or "").strip()
    target_port = int(port or cfg.get("port") or DEFAULT_PORT)
    token = str(cfg.get("token") or "").strip()
    ws_path = _clean_ws_path(cfg.get("ws_path"))

    if not target_host or not token:
        await ws.send_text(
            json.dumps(
                {
                    "type": "proxy_error",
                    "message": "Сначала укажите ключ доступа для этого клиента в настройках",
                },
                ensure_ascii=False,
            )
        )
        await ws.close(code=1008)
        return

    upstream_url = f"ws://{target_host}:{target_port}{ws_path}"
    try:
        upstream = await websockets.connect(
            upstream_url,
            additional_headers={"Authorization": f"Bearer {token}"},
            max_size=128 * 1024,
            ping_interval=20,
            ping_timeout=20,
            open_timeout=6,
        )
    except Exception as exc:
        code = _ws_error_status(exc)
        if code == 401:
            msg = "Колонка отклонила ключ (401). Виртуальная колонка выключена или ключ был изменён."
        else:
            msg = f"Не удалось подключиться к {upstream_url}: {exc}"
        try:
            await ws.send_text(json.dumps({"type": "proxy_error", "message": msg}, ensure_ascii=False))
            await ws.close(code=1011)
        except Exception:
            pass
        return

    async def browser_to_speaker() -> None:
        while True:
            msg = await ws.receive()
            if msg.get("type") == "websocket.disconnect":
                break
            raw_bytes = msg.get("bytes")
            if raw_bytes is not None:
                await upstream.send(raw_bytes)
                continue
            raw_text = msg.get("text")
            if raw_text is not None:
                await upstream.send(raw_text)

    async def speaker_to_browser() -> None:
        async for msg in upstream:
            if isinstance(msg, (bytes, bytearray)):
                await ws.send_bytes(bytes(msg))
            else:
                await ws.send_text(msg)

    t_up = asyncio.create_task(browser_to_speaker())
    t_down = asyncio.create_task(speaker_to_browser())
    try:
        done, pending = await asyncio.wait({t_up, t_down}, return_when=asyncio.FIRST_COMPLETED)
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
        for task in done:
            try:
                task.result()
            except (WebSocketDisconnect, websockets.exceptions.ConnectionClosed):
                pass
            except Exception as exc:
                try:
                    await ws.send_text(
                        json.dumps({"type": "proxy_error", "message": f"Связь прервана: {exc}"}, ensure_ascii=False)
                    )
                except Exception:
                    pass
    finally:
        try:
            await upstream.close()
        except Exception:
            pass
        try:
            await ws.close()
        except Exception:
            pass


def _open_browser_later(url: str) -> None:
    def _runner() -> None:
        time.sleep(0.6)
        webbrowser.open(url)

    threading.Thread(target=_runner, daemon=True).start()


def main() -> None:
    parser = argparse.ArgumentParser(description="Web client for YaJarvis remote audio bridge")
    parser.add_argument("--host", default="127.0.0.1", help="Local bind host (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=8770, help="Local HTTP port (default: 8770)")
    parser.add_argument("--config", default=str(DEFAULT_CONFIG), help="Path to node_config.json")
    parser.add_argument("--no-browser", action="store_true", help="Do not open browser automatically")
    args = parser.parse_args()

    app.state.config_path = Path(args.config).resolve()
    url = f"http://{args.host}:{args.port}"
    print(f"YaJarvis Bridge Web Client: {url}")
    print(f"Конфиг узла: {app.state.config_path}")
    if not args.no_browser:
        _open_browser_later(url)
    uvicorn.run(app, host=args.host, port=args.port, log_level="warning")


if __name__ == "__main__":
    main()
