//! Мост по UNIX-сокету между плагином и ядром YaJarvis + сверка часов.

use crate::hub::{Hub, KIND_CUE, KIND_MUSIC, MAX_WIRE_LEN, MSG_AUDIO, MSG_CONTROL, OutboundMsg, StreamKind, plugin_us};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    sync::{mpsc, oneshot, watch},
};

type PendingPings = Arc<Mutex<HashMap<u64, (i64, oneshot::Sender<(i64, i64)>)>>>;

pub async fn run_core_bridge(hub: Arc<Hub>, sock_path: String, mut shutdown: watch::Receiver<bool>) {
    loop {
        if *shutdown.borrow() {
            break;
        }
        let stream = tokio::select! {
            biased;
            _ = shutdown.changed() => break,
            res = UnixStream::connect(&sock_path) => match res {
                Ok(s) => s,
                Err(_) => {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    continue;
                }
            },
        };
        let (mut reader, mut writer) = stream.into_split();
        let (tx, mut rx) = mpsc::channel::<(u8, Vec<u8>)>(96);
        hub.set_core_tx(Some(tx));
        hub.push_core_defaults();

        let pending: PendingPings = Arc::new(Mutex::new(HashMap::new()));
        let ping_seq = Arc::new(AtomicU64::new(1));

        let mut sd_w = shutdown.clone();
        let writer_task = tokio::spawn(async move {
            loop {
                let item = tokio::select! {
                    biased;
                    _ = sd_w.changed() => break,
                    m = rx.recv() => match m {
                        Some(m) => m,
                        None => break,
                    },
                };
                let (msg_type, payload) = item;
                let total = 1usize + payload.len();
                if total > MAX_WIRE_LEN {
                    continue;
                }
                if writer.write_u32_le(total as u32).await.is_err()
                    || writer.write_u8(msg_type).await.is_err()
                    || writer.write_all(&payload).await.is_err()
                    || writer.flush().await.is_err()
                {
                    break;
                }
            }
        });

        let mut sd_c = shutdown.clone();
        let hub_c = hub.clone();
        let pending_c = pending.clone();
        let seq_c = ping_seq.clone();
        let clock_task = tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(30));
            loop {
                let mut best: Option<(i64, i64)> = None;
                for _ in 0..5 {
                    let id = seq_c.fetch_add(1, Ordering::Relaxed);
                    let (otx, orx) = oneshot::channel();
                    let t0 = plugin_us();
                    pending_c.lock().unwrap().insert(id, (t0, otx));
                    hub_c.send_core_control(&json!({"type": "clock_ping", "id": id}));
                    if let Ok(Ok((rtt, delta))) = tokio::time::timeout(Duration::from_millis(500), orx).await {
                        if best.is_none_or(|(b_rtt, _)| rtt < b_rtt) {
                            best = Some((rtt, delta));
                        }
                    } else {
                        pending_c.lock().unwrap().remove(&id);
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
                if let Some((_rtt, delta)) = best {
                    hub_c.set_core_clock_delta(delta);
                }
                tokio::select! {
                    biased;
                    _ = sd_c.changed() => break,
                    _ = interval.tick() => {}
                }
            }
        });

        let mut sd_r = shutdown.clone();
        loop {
            let len_res = tokio::select! {
                biased;
                _ = sd_r.changed() => break,
                r = reader.read_u32_le() => r,
            };
            let Ok(frame_len) = len_res else { break };
            let frame_len = frame_len as usize;
            if frame_len == 0 || frame_len > MAX_WIRE_LEN {
                break;
            }
            let mut buf = vec![0u8; frame_len];
            if reader.read_exact(&mut buf).await.is_err() {
                break;
            }
            let msg_type = buf[0];
            let payload = &buf[1..];
            match msg_type {
                MSG_AUDIO => {
                    let kind = match payload.first().copied() {
                        Some(KIND_MUSIC) => StreamKind::Music,
                        Some(KIND_CUE) => StreamKind::Cue,
                        _ => StreamKind::Voice,
                    };
                    hub.forward_downstream_kind(kind, OutboundMsg::Binary(payload.to_vec()));
                }
                MSG_CONTROL => handle_core_control(&hub, &pending, payload),
                _ => {}
            }
        }

        clock_task.abort();
        writer_task.abort();
        hub.set_core_tx(None);
        hub.set_house_snapshot(None);
        if *shutdown.borrow() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

fn handle_core_control(hub: &Hub, pending: &PendingPings, payload: &[u8]) {
    let Ok(v) = serde_json::from_slice::<Value>(payload) else {
        return;
    };
    let text = String::from_utf8_lossy(payload).into_owned();
    match v["type"].as_str().unwrap_or("") {
        "dialog" => {
            let dlg = v["state"].as_str().unwrap_or("");
            match dlg {
                "listening" => hub.on_dialog_start(v["source"].as_str().unwrap_or("")),
                "ended" => hub.on_dialog_end(),
                _ => {}
            }
            let (active_id, by_name) = hub.active_dialog_holder_info();
            hub.broadcast_text_all(
                &json!({
                    "type": "state",
                    "dialog": dlg,
                    "busy": dlg != "ended",
                    "active_node_id": active_id,
                    "by_name": by_name,
                })
                .to_string(),
            );
        }
        "music_from_dialog" => hub.on_music_from_dialog(),
        "music_state" => {
            let playing = v["playing"].as_bool().unwrap_or(false);
            hub.set_music_playing(playing);
            hub.broadcast_text_all(&json!({"type": "music", "playing": playing}).to_string());
        }
        "station_info" => {
            if let Some(name) = v["name"].as_str()
                && hub.set_station_name(name)
            {
                hub.broadcast_outputs();
            }
        }
        "house_outputs" => {
            if let Some(house) = v.get("house") {
                hub.set_house_snapshot(Some(house.clone()));
            }
        }
        "house_error" => {
            if let (Some(node_id), Some(message)) = (v["node_id"].as_str(), v["message"].as_str())
                && !node_id.is_empty()
            {
                hub.send_text_to(
                    node_id,
                    json!({"type": "error", "message": message}).to_string(),
                );
            }
        }
        "clock_pong" => {
            if let (Some(id), Some(core_us)) = (v["id"].as_u64(), v["core_us"].as_i64())
                && let Some((t0, tx)) = pending.lock().unwrap().remove(&id)
            {
                let t1 = plugin_us();
                let rtt = (t1 - t0).max(0);
                let delta = core_us - (t0 + rtt / 2);
                let _ = tx.send((rtt, delta));
            }
        }
        "stream_start" | "stream_stop" => {
            let kind = match v["stream"].as_str() {
                Some("music") => StreamKind::Music,
                Some("cue") => StreamKind::Cue,
                _ => StreamKind::Voice,
            };
            hub.forward_downstream_kind(kind, OutboundMsg::Text(text));
        }
        _ => {}
    }
}
