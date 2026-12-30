//! Адаптер между внутренним `Hub` плагина и минимальными хуками ядра YaJarvis (`audio.tap` + `audio_outputs`).

use crate::hub::{
    Hub, KIND_CUE, KIND_MIC, KIND_MUSIC, KIND_VOICE, MSG_AUDIO, MSG_CONTROL, OutboundMsg, StreamKind,
};
use jarvis_plugin_sdk::process::HostLink;
use serde_json::{Value, json};
use std::{
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicU16, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    sync::{mpsc, watch},
};

const TAP_HEADER_LEN: usize = 16;
const TAP_STOP_VOICE: u8 = 0x81;
const TAP_STOP_MUSIC: u8 = 0x82;
const TAP_STOP_CUE: u8 = 0x83;
const TAP_MAX_PCM: usize = 32 * 1024;
const WS_FLAG_TIMESTAMPED: u8 = 0x02;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ChanRoute {
    local: bool,
    tap: bool,
}

impl Default for ChanRoute {
    fn default() -> Self {
        Self { local: true, tap: false }
    }
}

#[derive(Clone, Default)]
struct RouteState {
    default_voice: ChanRoute,
    default_cue: Option<ChanRoute>,
    default_music: ChanRoute,
    mic_voice: Option<ChanRoute>,
    mic_music: Option<ChanRoute>,
    session_music: Option<ChanRoute>,
    in_dialog: bool,
}

impl RouteState {
    fn parse(v: &Value) -> Option<ChanRoute> {
        let obj = v.as_object()?;
        Some(ChanRoute {
            local: obj.get("local").and_then(Value::as_bool).unwrap_or(true),
            tap: obj.get("bridge").and_then(Value::as_bool).unwrap_or(false),
        })
    }

    fn effective(&self) -> (ChanRoute, ChanRoute, ChanRoute) {
        let voice = self.mic_voice.unwrap_or(self.default_voice);
        let cue = self.default_cue.unwrap_or(voice);
        let music = self.session_music.or(self.mic_music).unwrap_or(self.default_music);
        (voice, cue, music)
    }

    fn to_json(&self) -> Value {
        let (v, c, m) = self.effective();
        json!({
            "voice": {"local": v.local, "tap": v.tap},
            "cue": {"local": c.local, "tap": c.tap},
            "music": {"local": m.local, "tap": m.tap},
        })
    }
}

static ROUTES: OnceLock<Mutex<RouteState>> = OnceLock::new();
fn routes() -> &'static Mutex<RouteState> {
    ROUTES.get_or_init(|| Mutex::new(RouteState::default()))
}

fn push_routes(host: &HostLink) {
    let payload = routes().lock().unwrap_or_else(|e| e.into_inner()).to_json();
    let host = host.clone();
    tokio::spawn(async move {
        let _ = host
            .call("audio.tap.route", payload, Duration::from_secs(5))
            .await;
    });
}

/// Обработка событий ядра (`provides: ["events"]`): `dialog.*` и `music.state`.
pub fn on_core_event(hub: &Hub, host: &HostLink, v: &Value) {
    let ty = v["type"].as_str().unwrap_or("");
    match ty {
        "dialog.listening" => {
            let source = v["source"].as_str().unwrap_or("");
            let cont = matches!(source, "ready" | "after_reply" | "interrupt" | "resume");
            {
                let mut r = routes().lock().unwrap_or_else(|e| e.into_inner());
                if !(cont && r.in_dialog) {
                    r.in_dialog = true;
                    if source != "удалённый микрофон" {
                        r.mic_voice = None;
                        r.mic_music = None;
                    }
                }
            }
            hub.on_dialog_start(source);
            push_routes(host);
            broadcast_dialog(hub, "listening", true);
        }
        "dialog.thinking" => {
            broadcast_dialog(hub, "thinking", true);
        }
        "dialog.speaking_start" => {
            broadcast_dialog(hub, "speaking", true);
        }
        "dialog.ended" => {
            {
                let mut r = routes().lock().unwrap_or_else(|e| e.into_inner());
                r.in_dialog = false;
                r.mic_voice = None;
                r.mic_music = None;
            }
            hub.on_dialog_end();
            push_routes(host);
            broadcast_dialog(hub, "ended", false);
        }
        "music.state" => {
            let playing = v["playing"].as_bool().unwrap_or(false);
            hub.set_music_playing(playing);
            hub.broadcast_text_all(&json!({"type": "music", "playing": playing}).to_string());
        }
        _ => {}
    }
}

fn broadcast_dialog(hub: &Hub, dlg: &str, busy: bool) {
    let (active_id, by_name) = hub.active_dialog_holder_info();
    hub.broadcast_text_all(
        &json!({
            "type": "state",
            "dialog": dlg,
            "busy": busy,
            "active_node_id": active_id,
            "by_name": by_name,
        })
        .to_string(),
    );
}

pub async fn run_core_bridge(
    hub: Arc<Hub>,
    host: HostLink,
    sock_path: String,
    mut shutdown: watch::Receiver<bool>,
) {
    // Плагин и ядро работают на одном Linux CLOCK_MONOTONIC.
    hub.set_core_clock_delta(0);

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

        // Подтянуть актуальный снимок дома и фактический статус диалога ядра один раз при подключении.
        {
            let h = host.clone();
            let hub_init = hub.clone();
            tokio::spawn(async move {
                if let Ok(house) = h.call("outputs.list", Value::Null, Duration::from_secs(3)).await {
                    if let Some(name) = house["local_name"].as_str() {
                        hub_init.set_station_name(name);
                    }
                    hub_init.set_house_snapshot(Some(house));
                }
                if let Ok(st) = h.call("audio.tap.status", Value::Null, Duration::from_secs(2)).await
                    && st["in_dialog"].as_bool() == Some(false)
                {
                    {
                        let mut r = routes().lock().unwrap_or_else(|e| e.into_inner());
                        r.in_dialog = false;
                        r.mic_voice = None;
                        r.mic_music = None;
                    }
                    hub_init.force_end_dialog(true);
                }
            });
        }

        let mut sd_w = shutdown.clone();
        let hub_w = hub.clone();
        let host_w = host.clone();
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
                match item {
                    (MSG_AUDIO, raw) => {
                        // WS uplink frame: [kind, flags, ch, 0, rate_le, seq_le, pcm...]
                        if raw.len() <= 8 || raw[0] != KIND_MIC {
                            continue;
                        }
                        let pcm = &raw[8..];
                        if pcm.len() > TAP_MAX_PCM || pcm.len() % 2 != 0 {
                            continue;
                        }
                        let mut hdr = [0u8; TAP_HEADER_LEN];
                        hdr[0] = KIND_MIC;
                        hdr[1] = 1;
                        hdr[2..4].copy_from_slice(&16000u16.to_le_bytes());
                        hdr[4..8].copy_from_slice(&(pcm.len() as u32).to_le_bytes());
                        if writer.write_all(&hdr).await.is_err()
                            || writer.write_all(pcm).await.is_err()
                            || writer.flush().await.is_err()
                        {
                            break;
                        }
                    }
                    (MSG_CONTROL, payload) => {
                        handle_outbound_control(&hub_w, &host_w, &payload);
                    }
                    _ => {}
                }
            }
        });

        let voice_seq = Arc::new(AtomicU16::new(0));
        let music_seq = Arc::new(AtomicU16::new(0));
        let cue_seq = Arc::new(AtomicU16::new(0));
        let voice_live = AtomicBool::new(false);
        let music_live = AtomicBool::new(false);
        let cue_live = AtomicBool::new(false);

        let mut sd_r = shutdown.clone();
        let mut hdr = [0u8; TAP_HEADER_LEN];
        loop {
            let res = tokio::select! {
                biased;
                _ = sd_r.changed() => break,
                r = reader.read_exact(&mut hdr) => r,
            };
            if res.is_err() {
                break;
            }
            let kind = hdr[0];
            let channels = hdr[1];
            let rate = u16::from_le_bytes([hdr[2], hdr[3]]);
            let pcm_len = u32::from_le_bytes([hdr[4], hdr[5], hdr[6], hdr[7]]) as usize;
            let at_us = i64::from_le_bytes(hdr[8..16].try_into().unwrap());
            if pcm_len > TAP_MAX_PCM {
                break;
            }
            let mut pcm = vec![0u8; pcm_len];
            if pcm_len > 0 && reader.read_exact(&mut pcm).await.is_err() {
                break;
            }
            match kind {
                KIND_VOICE | KIND_MUSIC | KIND_CUE => {
                    let (sk, sname, seq_ctr, live) = match kind {
                        KIND_MUSIC => (StreamKind::Music, "music", &music_seq, &music_live),
                        KIND_CUE => (StreamKind::Cue, "cue", &cue_seq, &cue_live),
                        _ => (StreamKind::Voice, "voice", &voice_seq, &voice_live),
                    };
                    if !live.swap(true, Ordering::AcqRel) {
                        hub.forward_downstream_kind(
                            sk,
                            OutboundMsg::Text(
                                json!({
                                    "type": "stream_start",
                                    "stream": sname,
                                    "rate": rate,
                                    "channels": channels,
                                })
                                .to_string(),
                            ),
                        );
                    }
                    let seq = seq_ctr.fetch_add(1, Ordering::Relaxed);
                    let flags = if at_us != 0 { WS_FLAG_TIMESTAMPED } else { 0 };
                    let ws_hdr_len = if at_us != 0 { 16 } else { 8 };
                    let mut out = Vec::with_capacity(ws_hdr_len + pcm.len());
                    out.push(kind);
                    out.push(flags);
                    out.push(channels);
                    out.push(0);
                    out.extend_from_slice(&rate.to_le_bytes());
                    out.extend_from_slice(&seq.to_le_bytes());
                    if at_us != 0 {
                        out.extend_from_slice(&at_us.to_le_bytes());
                    }
                    out.extend_from_slice(&pcm);
                    hub.forward_downstream_kind(sk, OutboundMsg::Binary(out));
                }
                TAP_STOP_VOICE | TAP_STOP_MUSIC | TAP_STOP_CUE => {
                    let (sk, sname, live) = match kind {
                        TAP_STOP_MUSIC => (StreamKind::Music, "music", &music_live),
                        TAP_STOP_CUE => (StreamKind::Cue, "cue", &cue_live),
                        _ => (StreamKind::Voice, "voice", &voice_live),
                    };
                    if live.swap(false, Ordering::AcqRel) {
                        hub.forward_downstream_kind(
                            sk,
                            OutboundMsg::Text(json!({"type": "stream_stop", "stream": sname}).to_string()),
                        );
                    }
                }
                _ => {}
            }
        }

        writer_task.abort();
        {
            let mut r = routes().lock().unwrap_or_else(|e| e.into_inner());
            r.in_dialog = false;
            r.mic_voice = None;
            r.mic_music = None;
        }
        hub.set_core_tx(None);
        hub.set_house_snapshot(None);
        if *shutdown.borrow() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

fn handle_outbound_control(hub: &Arc<Hub>, host: &HostLink, payload: &[u8]) {
    let Ok(v) = serde_json::from_slice::<Value>(payload) else {
        return;
    };
    match v["type"].as_str().unwrap_or("") {
        "defaults" => {
            {
                let mut r = routes().lock().unwrap_or_else(|e| e.into_inner());
                if let Some(dv) = v.get("voice").and_then(RouteState::parse) {
                    r.default_voice = dv;
                }
                if let Some(dm) = v.get("music").and_then(RouteState::parse) {
                    r.default_music = dm;
                }
                if let Some(cue_val) = v.get("cue") {
                    r.default_cue = if cue_val.is_null() { None } else { RouteState::parse(cue_val) };
                }
            }
            push_routes(host);
        }
        "mic_route" => {
            {
                let mut r = routes().lock().unwrap_or_else(|e| e.into_inner());
                r.mic_voice = v.get("voice").and_then(RouteState::parse);
                r.mic_music = v.get("music").and_then(RouteState::parse);
            }
            push_routes(host);
        }
        "session_music" => {
            {
                let mut r = routes().lock().unwrap_or_else(|e| e.into_inner());
                if v["auto"] == true {
                    r.session_music = None;
                } else {
                    r.session_music = RouteState::parse(&v);
                }
            }
            push_routes(host);
        }
        "trigger" => {
            let h = host.clone();
            let hub = hub.clone();
            let node_id = v["node_id"].as_str().unwrap_or("").to_owned();
            let dlg_gen = v["gen"].as_u64().unwrap_or(0);
            let mut payload = v.clone();
            if let Some(obj) = payload.as_object_mut() {
                obj.remove("node_id");
                obj.remove("gen");
            }
            tokio::spawn(async move {
                if let Err(err) = h.call("audio.tap.trigger", payload, Duration::from_secs(3)).await {
                    eprintln!("audio-bridge: audio.tap.trigger failed: {err}");
                    {
                        let mut r = routes().lock().unwrap_or_else(|e| e.into_inner());
                        r.in_dialog = false;
                        r.mic_voice = None;
                        r.mic_music = None;
                    }
                    push_routes(&h);
                    if dlg_gen > 0 {
                        hub.rollback_failed_trigger(
                            &node_id,
                            dlg_gen,
                            format!("Ядро отклонило активацию: {err}"),
                        );
                    }
                }
            });
        }
        "cancel" => {
            {
                let mut r = routes().lock().unwrap_or_else(|e| e.into_inner());
                r.in_dialog = false;
                r.mic_voice = None;
                r.mic_music = None;
            }
            push_routes(host);
            let h = host.clone();
            let p = v.clone();
            tokio::spawn(async move {
                if let Err(err) = h.call("audio.tap.cancel", p, Duration::from_secs(3)).await {
                    eprintln!("audio-bridge: audio.tap.cancel failed: {err}");
                }
            });
        }
        "media" => {
            let h = host.clone();
            let p = v.clone();
            tokio::spawn(async move {
                let _ = h.call("music.control", p, Duration::from_secs(3)).await;
            });
        }
        "house_refresh" => {
            let h = host.clone();
            let hub = hub.clone();
            tokio::spawn(async move {
                if let Ok(house) = h.call("outputs.list", Value::Null, Duration::from_secs(3)).await {
                    if let Some(name) = house["local_name"].as_str() {
                        hub.set_station_name(name);
                    }
                    hub.set_house_snapshot(Some(house));
                }
            });
        }
        "house_action" => {
            let node_id = v["node_id"].as_str().unwrap_or("").to_owned();
            let body = v.get("payload").cloned().unwrap_or(Value::Null);
            let h = host.clone();
            let hub = hub.clone();
            tokio::spawn(async move {
                match h.call("outputs.set", body, Duration::from_secs(5)).await {
                    Ok(snap) => {
                        if let Some(name) = snap["local_name"].as_str() {
                            hub.set_station_name(name);
                        }
                        hub.set_house_snapshot(Some(snap));
                    }
                    Err(err) if !node_id.is_empty() => {
                        hub.send_text_to(
                            &node_id,
                            json!({"type": "error", "message": err}).to_string(),
                        );
                    }
                    Err(_) => {}
                }
            });
        }
        "clock_ping" => {
            hub.set_core_clock_delta(0);
        }
        _ => {}
    }
}
