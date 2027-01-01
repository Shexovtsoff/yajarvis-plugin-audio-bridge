//! Внешний Rust-плагин `audio-bridge` (`api: 2`) для YaJarvis.
//! Работает строго с виртуальными колонками и удалёнными микрофонами, не трогая стереопару ядра.

mod bridge_io;
mod hub;
mod media_player;
mod ws;

use hub::{Hub, PluginSettings, generate_token};
use media_player::MediaPlayer;
use jarvis_plugin_sdk::{Map, Plugin, Response, Value, json, process};
use std::sync::{Arc, Mutex, atomic::Ordering};
use tokio::sync::watch;

struct ServerHandle {
    port: u16,
    stop: watch::Sender<bool>,
}

struct AudioBridgePlugin {
    hub: Arc<Hub>,
    media: Arc<MediaPlayer>,
    host: process::HostLink,
    bridge_stop: Mutex<Option<watch::Sender<bool>>>,
    ws_server: Mutex<Option<ServerHandle>>,
}

impl AudioBridgePlugin {
    fn start_ws(&self, port: u16) {
        let mut guard = self.ws_server.lock().unwrap();
        if guard.as_ref().is_some_and(|s| s.port == port) {
            return;
        }
        if let Some(prev) = guard.take() {
            let _ = prev.stop.send(true);
        }
        let (tx, rx) = watch::channel(false);
        let hub = self.hub.clone();
        let media = self.media.clone();
        tokio::spawn(async move {
            ws::run_ws_server(hub, media, port, rx).await;
        });
        *guard = Some(ServerHandle { port, stop: tx });
    }

    fn ensure_bridge(&self) {
        let mut guard = self.bridge_stop.lock().unwrap();
        if guard.is_some() {
            return;
        }
        let (tx, rx) = watch::channel(false);
        *guard = Some(tx);
        let host = self.host.clone();
        let hub = self.hub.clone();
        tokio::spawn(async move {
            let mut backoff = 1u64;
            loop {
                if *rx.borrow() {
                    break;
                }
                let open_res = host
                    .call("audio.tap.open", Value::Null, std::time::Duration::from_secs(5))
                    .await
                    .and_then(|reply| {
                        reply["socket"]
                            .as_str()
                            .map(str::to_owned)
                            .ok_or_else(|| "Ядро не вернуло путь сокета audio.tap".into())
                    });
                match open_res {
                    Ok(sock_path) => {
                        bridge_io::run_core_bridge(hub.clone(), host.clone(), sock_path, rx.clone()).await;
                        break;
                    }
                    Err(e) => {
                        eprintln!("audio-bridge: ошибка открытия сокета ядра: {e}");
                        tokio::time::sleep(std::time::Duration::from_secs(backoff)).await;
                        backoff = (backoff * 2).min(10);
                    }
                }
            }
        });
    }

    fn handle_action(&self, params: Value) -> Result<Value, String> {
        let action = params["action"].as_str().unwrap_or("");
        let s = self.hub.settings();

        match action {
            "gen-token" => {
                let token = generate_token()?;
                Ok(json!({
                    "message": format!(
                        "Новый ключ доступа (вставьте в поле «Ключ доступа» и нажмите «Сохранить»):\n{token}"
                    )
                }))
            }
            "list-nodes" => {
                let nodes = self.hub.list_views();
                let bridge = if self.hub.bridge_connected.load(Ordering::Acquire) {
                    "подключено"
                } else {
                    "нет связи"
                };
                let snap = self.hub.outputs_snapshot();
                let active = snap["active_label"].as_str().unwrap_or("Колонка");
                let mut lines = vec![format!(
                    "Порт: {} | Буфер: {} мс | Ядро: {} | Музыка: {}",
                    s.ws_port, s.sync_buffer_ms, bridge, active
                )];
                if nodes.is_empty() {
                    lines.push("Список виртуальных колонок пока пуст.".into());
                } else {
                    for n in nodes.iter().take(12) {
                        let st = if !n.enabled {
                            "выключена".to_string()
                        } else if n.connected {
                            format!("в сети ({})", n.peer_ip)
                        } else {
                            "не в сети".to_string()
                        };
                        let delay = if n.delay_ms >= 0 {
                            format!("+{} мс", n.delay_ms)
                        } else {
                            format!("{} мс", n.delay_ms)
                        };
                        lines.push(format!(
                            "• {} (...{}, {delay}) — {st}",
                            n.name, n.token_hint
                        ));
                    }
                }
                let text: String = lines.join("\n").chars().take(480).collect();
                Ok(json!({"message": text}))
            }
            _ => Err("Неизвестное действие".into()),
        }
    }

    fn handle_tool(&self, params: Value) -> Result<Value, String> {
        if params["name"].as_str() != Some("audio_output") {
            return Err("Неизвестный инструмент".into());
        }
        let args = &params["arguments"];
        let action = args["action"].as_str().unwrap_or("list").trim().to_ascii_lowercase();
        match action.as_str() {
            "list" | "status" | "get" => {
                let snap = self.hub.outputs_snapshot();
                let active = snap["active_label"].as_str().unwrap_or("Колонка");
                let devices: Vec<String> = snap["outputs"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(|o| {
                        let name = o["label"].as_str().unwrap_or("Колонка");
                        let st = if o["online"] == true { "в сети" } else { "не в сети" };
                        let tag = if o["kind"] == "node" { "виртуальная, " } else { "" };
                        format!("{name} ({tag}{st})")
                    })
                    .collect();
                let msg = if devices.is_empty() {
                    format!("Сейчас музыка играет на: {active}.")
                } else {
                    format!(
                        "Сейчас музыка играет на: {active}. Доступные колонки: {}.",
                        devices.join(", ")
                    )
                };
                Ok(Value::String(msg))
            }
            "set" | "switch" | "add" | "remove" => {
                let raw = args["target"].as_str().unwrap_or("").trim();
                if raw.is_empty() {
                    return Ok(Value::String(
                        "Укажите колонку, «вместе» или «все колонки».".into(),
                    ));
                }
                if self.hub.has_house_snapshot() {
                    match self.hub.plan_merged_voice_tool(action.as_str(), raw) {
                        Ok((targets, msg)) => {
                            self.hub.send_core_control(&json!({
                                "type": "house_action",
                                "node_id": "",
                                "payload": { "targets": targets },
                            }));
                            Ok(Value::String(msg))
                        }
                        Err(err) => Ok(Value::String(err)),
                    }
                } else {
                    let plan_res = match action.as_str() {
                        "add" => self.hub.plan_add_remove(raw, true),
                        "remove" => self.hub.plan_add_remove(raw, false),
                        _ => self.hub.plan_virtual_request(&json!({"target": raw}), None),
                    };
                    match plan_res {
                        Ok(plan) => {
                            let snap = self.hub.commit_virtual_selection(plan);
                            let label = snap["active_label"].as_str().unwrap_or("Колонка");
                            let msg = if snap["all_active"] == true {
                                format!("Музыка теперь играет на всех устройствах ({label}).")
                            } else {
                                format!("Музыка теперь играет на: {label}.")
                            };
                            Ok(Value::String(msg))
                        }
                        Err(err) => Ok(Value::String(err)),
                    }
                }
            }
            _ => Ok(Value::String("Поддерживаются действия list, set, add и remove.".into())),
        }
    }
}

impl Plugin for AudioBridgePlugin {
    fn tools(&self) -> Vec<Value> {
        vec![json!({
            "type": "function",
            "name": "audio_output",
            "description": "Показать все колонки в доме и виртуальные устройства (ПК / браузер) или перенести/переключить вывод музыки и звука между ними.",
            "parameters": {
                "type": "object",
                "properties": {
                    "action": {
                        "type": "string",
                        "enum": ["set", "add", "remove", "list"],
                        "description": "list — список всех колонок (физических в доме и виртуальных); set — перенести/переключить вывод; add — добавить колонку; remove — убрать."
                    },
                    "target": {
                        "type": "string",
                        "description": "Название колонки в доме (например «Зал», «Спальня»), «компьютер» / «ПК», «другая колонка», «вместе» или «все колонки»."
                    }
                },
                "required": ["action"]
            }
        })]
    }

    fn request(&self, method: &str, params: Value) -> Response<'_> {
        let method = method.to_owned();
        Box::pin(async move {
            match method.as_str() {
                "panel.action" => self.handle_action(params),
                "panel.widget.render" => {
                    let snap = self.hub.outputs_snapshot();
                    let active_label = snap["active_label"].as_str().unwrap_or("Колонка");
                    let virt_items: Vec<Value> = snap["outputs"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter(|o| o["group"] == "virtual")
                        .map(|o| {
                            let online = o["online"].as_bool().unwrap_or(false);
                            let active = o["active"].as_bool().unwrap_or(false);
                            json!({
                                "label": o["label"].as_str().unwrap_or("Устройство"),
                                "value": if active { "Активно" } else if online { "В сети" } else { "Офлайн" },
                                "tone": if active { "ok" } else if online { "acc" } else { "" }
                            })
                        })
                        .take(8)
                        .collect();
                    let online_virt = snap["outputs"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter(|o| o["group"] == "virtual" && o["online"].as_bool().unwrap_or(false))
                        .count();
                    let mut blocks = vec![json!({
                        "type": "stat",
                        "value": active_label,
                        "label": "текущий вывод",
                        "hint": format!("Виртуальных в сети: {online_virt}"),
                        "tone": if online_virt > 0 { "ok" } else { "" }
                    })];
                    if !virt_items.is_empty() {
                        blocks.push(json!({ "type": "list", "items": virt_items }));
                    }
                    if self.media.is_active() {
                        blocks.push(json!({
                            "type": "stat",
                            "value": self.media.active_title(),
                            "label": "приём звука (плеер)",
                            "tone": "ok"
                        }));
                    }
                    Ok(json!({
                        "title": "Аудиомост",
                        "badge": if online_virt > 0 { format!("{online_virt} в сети") } else { "Нет".into() },
                        "accent": if online_virt > 0 { "ok" } else { "" },
                        "blocks": blocks
                    }))
                }
                "event" => {
                    bridge_io::on_core_event(&self.hub, &self.host, &params);
                    Ok(Value::Null)
                }
                "audio.outputs" => Ok(self.hub.outputs_snapshot()),
                "audio.set_virtual" => {
                    let local = params["local"].as_bool().unwrap_or(true);
                    let has_physical_peers = params["has_physical_peers"].as_bool().unwrap_or(false);
                    let node_ids: Vec<String> = params["node_ids"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect();
                    Ok(self.hub.set_virtual_selection(local, has_physical_peers, node_ids))
                }
                "audio.set_output" => {
                    let plan = self.hub.plan_virtual_request(&params, None)?;
                    Ok(self.hub.commit_virtual_selection(plan))
                }
                "volume" => {
                    if let Some(v) = params["v"].as_f64() {
                        self.media.set_gain_unit(v as f32);
                    }
                    Ok(Value::Null)
                }
                "music" => Ok(self.media.handle_music_rpc(&params)),
                "tool" => self.handle_tool(params),
                _ => Ok(Value::Null),
            }
        })
    }

    fn configure(&self, settings: Map<String, Value>) {
        let prev_allow = self.hub.settings().allow_media_in;
        let next = PluginSettings::from_map(&settings);
        let port = next.ws_port;
        let next_allow = next.allow_media_in;
        self.hub.update_settings(next);
        self.hub.sync_nodes_from_settings(&settings);
        if !next_allow {
            self.media.stop(true, Some("disabled"));
        }
        if prev_allow != next_allow {
            self.media.broadcast_status();
        }
        self.start_ws(port);
    }

    fn stop(&self) {
        self.media.stop(false, None);
        if let Some(tx) = self.bridge_stop.lock().unwrap().take() {
            let _ = tx.send(true);
        }
        if let Some(srv) = self.ws_server.lock().unwrap().take() {
            let _ = srv.stop.send(true);
        }
        let host = self.host.clone();
        tokio::spawn(async move {
            let _ = host
                .call("audio.tap.close", Value::Null, std::time::Duration::from_secs(5))
                .await;
        });
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    process::serve_rpc(|init, host| {
        let settings = PluginSettings::from_map(&init.settings);
        let port = settings.ws_port;
        let hub = Arc::new(Hub::new(settings));
        hub.sync_nodes_from_settings(&init.settings);
        let data_dir = std::env::current_dir().unwrap_or_default();
        let media = Arc::new(MediaPlayer::new(host.clone(), hub.clone(), data_dir));
        let plugin = Box::new(AudioBridgePlugin {
            hub,
            media,
            host,
            bridge_stop: Mutex::new(None),
            ws_server: Mutex::new(None),
        });
        plugin.ensure_bridge();
        plugin.start_ws(port);
        Ok(plugin)
    })
    .await
}
