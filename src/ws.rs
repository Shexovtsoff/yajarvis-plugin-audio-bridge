//! WebSocket-сервер и лёгкий `/health` плагина аудиомоста (LAN-only по умолчанию).
//! Плагин отвечает исключительно за виртуальные устройства, не трогая физическую стереопару.

use crate::hub::{Hub, KIND_MEDIA_IN, KIND_MIC, MicMode, OutboundMsg, ReplyTarget, decode_frame};
use crate::media_player::MediaPlayer;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{
    net::{IpAddr, SocketAddr},
    sync::{Arc, atomic::Ordering},
};
use tokio::{
    io::AsyncWriteExt,
    net::{TcpListener, TcpStream},
    sync::watch,
};
use tokio_tungstenite::{
    accept_hdr_async_with_config,
    tungstenite::{
        Message,
        handshake::server::{ErrorResponse, Request, Response},
        http::StatusCode,
        protocol::WebSocketConfig,
    },
};

fn is_local_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v) => v.is_loopback() || v.is_private() || v.is_link_local(),
        IpAddr::V6(v) => {
            if let Some(v4) = v.to_ipv4_mapped() {
                return is_local_ip(IpAddr::V4(v4));
            }
            v.is_loopback() || (v.segments()[0] & 0xfe00) == 0xfc00 || (v.segments()[0] & 0xffc0) == 0xfe80
        }
    }
}

fn query_token(uri_query: Option<&str>) -> Option<String> {
    let q = uri_query?;
    for pair in q.split('&') {
        if let Some((k, v)) = pair.split_once('=')
            && k == "token"
        {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

fn extract_token(req: &Request) -> Option<String> {
    if let Some(val) = req.headers().get("authorization").and_then(|v| v.to_str().ok())
        && let Some(bearer) = val.strip_prefix("Bearer ").or_else(|| val.strip_prefix("bearer "))
    {
        let t = bearer.trim();
        if !t.is_empty() {
            return Some(t.to_string());
        }
    }
    query_token(req.uri().query())
}

fn error_response(status: StatusCode, body: &'static str) -> ErrorResponse {
    tokio_tungstenite::tungstenite::http::Response::builder()
        .status(status)
        .header("content-type", "text/plain; charset=utf-8")
        .body(Some(body.to_string()))
        .unwrap()
}

pub async fn run_ws_server(
    hub: Arc<Hub>,
    media: Arc<MediaPlayer>,
    port: u16,
    mut shutdown: watch::Receiver<bool>,
) {
    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    let listener = match TcpListener::bind(addr).await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("audio-bridge: не удалось занять порт {port}: {e}");
            return;
        }
    };
    eprintln!("audio-bridge: WebSocket запущен на 0.0.0.0:{port} (/ws и /health)");

    loop {
        let accepted = tokio::select! {
            biased;
            _ = shutdown.changed() => break,
            res = listener.accept() => res,
        };
        let Ok((stream, peer)) = accepted else {
            continue;
        };
        let _ = stream.set_nodelay(true);
        if hub.settings().lan_only && !is_local_ip(peer.ip()) {
            drop(stream);
            continue;
        }
        let hub_conn = hub.clone();
        let media_conn = media.clone();
        tokio::spawn(async move {
            handle_tcp(stream, peer, hub_conn, media_conn, port).await;
        });
    }
}

async fn is_health_probe(stream: &TcpStream) -> bool {
    let mut buf = [0u8; 2048];
    let n = match tokio::time::timeout(
        std::time::Duration::from_millis(250),
        stream.peek(&mut buf),
    )
    .await
    {
        Ok(Ok(n)) if n > 0 => n,
        _ => return false,
    };
    let head = String::from_utf8_lossy(&buf[..n]).to_ascii_lowercase();
    let first = head.lines().next().unwrap_or("");
    let is_get_health = first.starts_with("get /health ") || first.starts_with("get /health?");
    let is_upgrade = head.contains("upgrade: websocket");
    is_get_health && !is_upgrade
}

async fn handle_tcp(
    mut stream: TcpStream,
    peer: SocketAddr,
    hub: Arc<Hub>,
    media: Arc<MediaPlayer>,
    port: u16,
) {
    if is_health_probe(&stream).await {
        let s = hub.settings();
        let body = json!({
            "ok": true,
            "plugin": "audio-bridge",
            "version": env!("CARGO_PKG_VERSION"),
            "port": port,
            "bridge_connected": hub.bridge_connected.load(Ordering::Acquire),
            "connected_nodes": hub.connected_count(),
            "mic_mode_default": s.mic_mode_default.as_wire(),
            "sync_buffer_ms": s.sync_buffer_ms,
            "allow_media_in": s.allow_media_in,
            "media_in": media.status_json(),
        })
        .to_string();
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nAccess-Control-Allow-Origin: *\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        let _ = stream.write_all(resp.as_bytes()).await;
        let _ = stream.shutdown().await;
        return;
    }

    let mut authed: Option<crate::hub::NodeConfig> = None;
    let hub_auth = hub.clone();
    let mut ws_cfg = WebSocketConfig::default();
    ws_cfg.max_message_size = Some(64 * 1024);
    ws_cfg.max_frame_size = Some(64 * 1024);

    let ws_stream = match accept_hdr_async_with_config(
        stream,
        |req: &Request, resp: Response| {
            let path = req.uri().path();
            if path != "/ws" && path != "/api/remote-audio/ws" {
                return Err(error_response(StatusCode::NOT_FOUND, "Используйте /ws"));
            }
            let Some(token) = extract_token(req) else {
                return Err(error_response(StatusCode::UNAUTHORIZED, "Нужен токен узла"));
            };
            let Some(node) = hub_auth.authenticate(&token) else {
                return Err(error_response(StatusCode::UNAUTHORIZED, "Неверный или отключённый токен"));
            };
            authed = Some(node);
            Ok(resp)
        },
        Some(ws_cfg),
    )
    .await
    {
        Ok(s) => s,
        Err(_) => return,
    };

    let Some(node) = authed else { return };
    let node_id = node.id.clone();
    let peer_ip = peer.ip().to_string();
    let mut handle = hub.register_peer(&node_id, peer_ip.clone());
    let (mut sink, mut source) = ws_stream.split();

    let s = hub.settings();
    let hello = json!({
        "type": "hello",
        "node_id": node.id,
        "name": node.name,
        "allow_speaker": node.allow_speaker,
        "allow_mic": node.allow_mic,
        "default_reply": node.default_reply.as_wire(),
        "mic_mode_default": s.mic_mode_default.as_wire(),
        "effective_mic_mode": hub.effective_mic_mode(&node_id).as_wire(),
        "delay_ms": node.delay_ms,
        "sync_buffer_ms": s.sync_buffer_ms,
        "core_us": hub.core_now_us(),
        "music_playing": hub.music_playing(),
        "in_dialog": hub.in_dialog(),
        "busy": hub.in_dialog(),
        "active_dialog_node": hub.active_dialog_node_id(),
        "allow_media_in": s.allow_media_in,
        "media_in": media.status_json(),
        "outputs": hub.outputs_snapshot(),
        "audio": {
            "voice_format": "pcm_s16le",
            "music_rate": 48000,
            "music_channels": 2,
            "mic_rate": 16000,
            "mic_channels": 1,
        }
    })
    .to_string();
    if sink.send(Message::Text(hello.into())).await.is_err() {
        hub.unregister_peer(&handle);
        return;
    }

    let mut cancel_w = handle.cancel.clone();
    let mut out_rx = std::mem::replace(&mut handle.rx, tokio::sync::mpsc::channel(1).1);
    let writer = tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                res = cancel_w.changed() => {
                    if res.is_err() || *cancel_w.borrow() {
                        let _ = sink.send(Message::Close(None)).await;
                        break;
                    }
                }
                msg = out_rx.recv() => {
                    let Some(msg) = msg else { break };
                    let ws_msg = match msg {
                        OutboundMsg::Binary(b) => Message::Binary(b.into()),
                        OutboundMsg::Text(t) => Message::Text(t.into()),
                    };
                    if sink.send(ws_msg).await.is_err() {
                        break;
                    }
                }
            }
        }
    });

    let mut cancel_r = handle.cancel.clone();
    loop {
        let next = tokio::select! {
            biased;
            res = cancel_r.changed() => {
                if res.is_err() || *cancel_r.borrow() {
                    break;
                }
                continue;
            }
            item = source.next() => item,
        };
        let Some(Ok(msg)) = next else {
            break;
        };
        match msg {
            Message::Binary(raw) => {
                let Some(frame) = decode_frame(&raw) else {
                    continue;
                };
                if frame.kind == KIND_MIC && frame.channels == 1 && frame.rate == 16000 {
                    let _ = hub.on_mic_frame(&node_id, frame.flags, raw.to_vec());
                } else if frame.kind == KIND_MEDIA_IN {
                    media.push_frame(&node_id, frame.rate, frame.channels, frame.pcm);
                }
            }
            Message::Text(text) => {
                let Ok(v) = serde_json::from_str::<Value>(&text) else {
                    continue;
                };
                match v["type"].as_str().unwrap_or("") {
                    "config" => {
                        if let Some(rt) = v["reply_target"].as_str() {
                            hub.set_peer_reply_override(&node_id, ReplyTarget::parse(rt));
                        }
                        if let Some(mm) = v["mic_mode"].as_str() {
                            hub.set_peer_mic_mode_override(&node_id, MicMode::parse(mm));
                        }
                        if let Some(ic) = v["icon"].as_str() {
                            hub.set_peer_icon_override(&node_id, crate::hub::parse_node_icon_opt(ic));
                        }
                    }
                    "trigger" => {
                        let rt = v["reply_target"].as_str().and_then(ReplyTarget::parse);
                        let _ = hub.record_trigger_origin(&node_id, rt);
                    }
                    "cancel" => {
                        let _ = hub.request_cancel(&node_id);
                    }
                    "media" => {
                        if let Some(action) = v["action"].as_str() {
                            let _ = hub.request_media(&node_id, action);
                        }
                    }
                    "media_in_start" => {
                        let title = v["title"].as_str().unwrap_or("").to_string();
                        let artist = v["artist"].as_str().unwrap_or("Аудиомост").to_string();
                        if let Err(err) = media.start(&node_id, &node.name, title, artist) {
                            hub.send_text_to(
                                &node_id,
                                json!({"type": "error", "message": err}).to_string(),
                            );
                        }
                    }
                    "media_in_meta" => {
                        media.update_meta(&node_id, v["title"].as_str(), v["artist"].as_str());
                    }
                    "media_in_stop" => {
                        media.stop_if_node(&node_id);
                    }
                    "set_output" => {
                        if hub.has_house_snapshot() {
                            hub.send_core_control(&json!({
                                "type": "house_action",
                                "node_id": node_id,
                                "payload": v,
                            }));
                        } else {
                            match hub.plan_virtual_request(&v, Some(&node_id)) {
                                Ok(plan) => {
                                    hub.commit_virtual_selection(plan);
                                }
                                Err(err) => {
                                    hub.send_text_to(
                                        &node_id,
                                        json!({"type": "error", "message": err}).to_string(),
                                    );
                                }
                            }
                        }
                    }
                    "get_mic_status" => {
                        hub.send_text_to(&node_id, hub.mic_status_for(&node_id).to_string());
                    }
                    "get_outputs" => {
                        hub.send_core_control(&json!({"type": "house_refresh"}));
                        let mut snap = hub.outputs_snapshot();
                        if let Some(obj) = snap.as_object_mut() {
                            obj.insert("type".into(), json!("outputs"));
                        }
                        hub.send_text_to(&node_id, snap.to_string());
                    }
                    "clock_sync" => {
                        let s = hub.settings();
                        hub.send_text_to(
                            &node_id,
                            json!({
                                "type": "clock_sync",
                                "seq": v["seq"],
                                "c0": v["c0"],
                                "s_us": hub.core_now_us(),
                                "delay_ms": hub.node_delay_ms(&node_id),
                                "buffer_ms": s.sync_buffer_ms,
                            })
                            .to_string(),
                        );
                    }
                    "ping" => {
                        hub.send_text_to(&node_id, json!({"type": "pong"}).to_string());
                    }
                    _ => {}
                }
            }
            Message::Close(_) => break,
            Message::Ping(_) | Message::Pong(_) | Message::Frame(_) => {}
        }
    }

    writer.abort();
    media.stop_if_node(&node_id);
    hub.unregister_peer(&handle);
}
