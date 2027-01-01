//! Хранилище виртуальных колонок, SHA-256 токены, кодек PCM, часы ядра
//! и маршрутизация звука только для виртуальных устройств.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet},
    sync::{
        OnceLock, RwLock,
        atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, watch};

pub const HEADER_LEN: usize = 8;
pub const TS_HEADER_LEN: usize = 16;
pub const FLAG_TIMESTAMPED: u8 = 0x02;
pub const MAX_FRAME_PAYLOAD: usize = 32768;
pub const MAX_WIRE_LEN: usize = 65536;
const MAX_NODES: usize = 16;
const PEER_QUEUE_CAP: usize = 96;
const MIC_ORIGIN_TTL: Duration = Duration::from_millis(4000);
const TRIGGER_CONFIRM_TTL: Duration = Duration::from_secs(6);
const DIALOG_MAX_TTL: Duration = Duration::from_secs(180);

fn apply_gain_db(pcm: &mut [u8], db: i32) {
    if db == 0 || pcm.len() < 2 {
        return;
    }
    let k = 10f32.powf(db as f32 / 20.0);
    for chunk in pcm.chunks_exact_mut(2) {
        let s = i16::from_le_bytes([chunk[0], chunk[1]]) as f32 * k;
        let clamped = s.clamp(-40000.0, 40000.0);
        // Мягкое прижатие пиков, как в jarvis_dsp::audio::gain_pcm.
        let out = if clamped > 28000.0 {
            28000.0 + (clamped - 28000.0) * (4767.0 / 12000.0)
        } else if clamped < -28000.0 {
            -28000.0 + (clamped + 28000.0) * (4767.0 / 12000.0)
        } else {
            clamped
        };
        let b = (out.clamp(-32767.0, 32767.0) as i16).to_le_bytes();
        chunk[0] = b[0];
        chunk[1] = b[1];
    }
}

fn audio_frame_header_len(frame: &[u8]) -> Option<usize> {
    if frame.len() < HEADER_LEN {
        return None;
    }
    let hlen = if (frame[1] & FLAG_TIMESTAMPED) != 0 {
        TS_HEADER_LEN
    } else {
        HEADER_LEN
    };
    (frame.len() > hlen).then_some(hlen)
}

#[allow(dead_code)]
pub const KIND_VOICE: u8 = 0x01;
pub const KIND_MUSIC: u8 = 0x02;
#[allow(dead_code)]
pub const KIND_CUE: u8 = 0x03;
pub const KIND_MIC: u8 = 0x10;
pub const KIND_MEDIA_IN: u8 = 0x11;

pub const MSG_AUDIO: u8 = 0x01;
pub const MSG_CONTROL: u8 = 0x02;

#[allow(dead_code)]
pub const MIC_FLAG_SELF: u8 = 0x01;
#[allow(dead_code)]
pub const MIC_FLAG_STATION: u8 = 0x02;
#[allow(dead_code)]
pub const MIC_FLAG_BOTH: u8 = 0x03;
#[allow(dead_code)]
pub const MIC_FLAG_ALL: u8 = 0x04;

pub fn plugin_us() -> i64 {
    static ZERO: OnceLock<Instant> = OnceLock::new();
    ZERO.get_or_init(Instant::now).elapsed().as_micros() as i64
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AudioFrame<'a> {
    pub kind: u8,
    pub flags: u8,
    pub channels: u8,
    pub rate: u16,
    pub seq: u16,
    pub pcm: &'a [u8],
}

pub fn decode_frame(raw: &[u8]) -> Option<AudioFrame<'_>> {
    if raw.len() <= HEADER_LEN {
        return None;
    }
    let kind = raw[0];
    let flags = raw[1];
    let channels = raw[2];
    if channels != 1 && channels != 2 {
        return None;
    }
    let rate = u16::from_le_bytes([raw[4], raw[5]]);
    if !matches!(rate, 8000 | 16000 | 22050 | 24000 | 32000 | 44100 | 48000) {
        return None;
    }
    let seq = u16::from_le_bytes([raw[6], raw[7]]);
    let pcm = &raw[HEADER_LEN..];
    let align = usize::from(channels) * 2;
    if pcm.is_empty() || pcm.len() > MAX_FRAME_PAYLOAD || pcm.len() % align != 0 {
        return None;
    }
    Some(AudioFrame { kind, flags, channels, rate, seq, pcm })
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MicMode {
    #[default]
    Auto,
    Raw,
    Jarvis,
}

impl MicMode {
    pub fn as_wire(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Raw => "raw",
            Self::Jarvis => "jarvis",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "auto" => Some(Self::Auto),
            "raw" => Some(Self::Raw),
            "jarvis" => Some(Self::Jarvis),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutputTarget {
    #[default]
    Station,
    Node(String),
    Both(String),
    All,
    Remote,
}

impl OutputTarget {
    pub fn from_wire(raw: &str) -> Option<Self> {
        let clean = raw.trim().to_ascii_lowercase();
        match clean.as_str() {
            "station" | "local" => Some(Self::Station),
            "all" => Some(Self::All),
            "remote" | "all_remote" => Some(Self::Remote),
            other => {
                if let Some(id) = other.strip_prefix("node:") {
                    let id = id.trim();
                    (!id.is_empty()).then(|| Self::Node(id.to_string()))
                } else if let Some(id) = other.strip_prefix("both:") {
                    let id = id.trim();
                    (!id.is_empty()).then(|| Self::Both(id.to_string()))
                } else {
                    None
                }
            }
        }
    }

    pub fn from_setting(raw: &str) -> Self {
        Self::from_wire(raw).unwrap_or(Self::Station)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplyTarget {
    #[default]
    SelfNode,
    Station,
    Both,
    All,
}

impl ReplyTarget {
    #[allow(dead_code)]
    pub fn as_wire(&self) -> &'static str {
        match self {
            Self::SelfNode => "self",
            Self::Station => "station",
            Self::Both => "both",
            Self::All => "all",
        }
    }

    #[allow(dead_code)]
    pub fn as_ru(&self) -> &'static str {
        match self {
            Self::SelfNode => "На это устройство",
            Self::Station => "На основную колонку",
            Self::Both => "На обоих",
            Self::All => "На всех колонках",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_lowercase().as_str() {
            "self" | "self_node" | "на это устройство" | "на узле" | "сюда" => Some(Self::SelfNode),
            "station" | "local" | "на основную колонку" | "на колонку" | "на колонке" | "основная" => Some(Self::Station),
            "both" | "на обоих" | "и там и там" | "вместе" => Some(Self::Both),
            "all" | "на всех колонках" | "на всех" | "везде" => Some(Self::All),
            _ => None,
        }
    }

    pub fn to_output(&self, node_id: &str) -> OutputTarget {
        match self {
            Self::SelfNode => OutputTarget::Node(node_id.to_string()),
            Self::Station => OutputTarget::Station,
            Self::Both => OutputTarget::Both(node_id.to_string()),
            Self::All => OutputTarget::All,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MusicSelection {
    pub local: bool,
    pub node_ids: Vec<String>,
}

impl Default for MusicSelection {
    fn default() -> Self {
        Self {
            local: true,
            node_ids: Vec::new(),
        }
    }
}

impl MusicSelection {
    pub fn is_empty(&self) -> bool {
        !self.local && self.node_ids.is_empty()
    }
}

pub fn parse_node_icon_opt(raw: &str) -> Option<&'static str> {
    match raw.trim().to_lowercase().as_str() {
        "" | "auto" | "авто" => None,
        "pc" | "компьютер" | "пк" => Some("pc"),
        "phone" | "телефон" | "смартфон" | "smartphone" => Some("phone"),
        "laptop" | "ноутбук" => Some("laptop"),
        "tablet" | "планшет" => Some("tablet"),
        "headphones" | "наушники" => Some("headphones"),
        "tv" | "телевизор" | "тв" => Some("tv"),
        "speaker" | "колонка" => Some("speaker"),
        _ => None,
    }
}

#[cfg(test)]
pub fn parse_node_icon(raw: &str) -> &'static str {
    parse_node_icon_opt(raw).unwrap_or("pc")
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NodeConfig {
    pub id: String,
    pub name: String,
    pub token_hash: String,
    pub token_hint: String,
    pub enabled: bool,
    pub allow_speaker: bool,
    pub allow_mic: bool,
    pub default_reply: ReplyTarget,
    pub mic_mode: MicMode,
    pub delay_ms: i32,
    #[serde(default)]
    pub mic_gain_db: i32,
    #[serde(default)]
    pub gain_db: i32,
    #[serde(default)]
    pub icon: Option<String>,
}

#[derive(Clone, Debug)]
pub enum OutboundMsg {
    Binary(Vec<u8>),
    Text(String),
}

#[derive(Clone, Copy, Debug)]
pub struct CoreRouteFlags {
    pub local: bool,
    pub bridge: bool,
    pub sync_timed: bool,
}

impl CoreRouteFlags {
    pub fn to_json(self) -> Value {
        json!({"local": self.local, "bridge": self.bridge, "sync_timed": self.sync_timed})
    }
}

pub struct PeerHandle {
    pub node_id: String,
    pub rx: mpsc::Receiver<OutboundMsg>,
    pub cancel: watch::Receiver<bool>,
    conn_id: u64,
}

struct ConnectedPeer {
    conn_id: u64,
    ip: String,
    tx: mpsc::Sender<OutboundMsg>,
    cancel: watch::Sender<bool>,
    reply_override: Option<ReplyTarget>,
    mic_mode_override: Option<MicMode>,
    icon_override: Option<&'static str>,
}

struct MicOrigin {
    output: OutputTarget,
    at: Instant,
}

#[derive(Clone, Debug)]
pub struct NodeView {
    #[allow(dead_code)]
    pub id: String,
    pub name: String,
    pub token_hint: String,
    pub enabled: bool,
    #[allow(dead_code)]
    pub default_reply: ReplyTarget,
    #[allow(dead_code)]
    pub mic_mode: MicMode,
    pub delay_ms: i32,
    pub connected: bool,
    pub peer_ip: String,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StreamKind {
    #[default]
    Voice,
    Cue,
    Music,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CueRoute {
    #[default]
    FollowVoice,
    Station,
    All,
    Remote,
}

impl CueRoute {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_lowercase().as_str() {
            "follow" | "voice" | "auto" | "как голос" | "вслед за диалогом" => Some(Self::FollowVoice),
            "station" | "local" | "только на колонке" | "на колонке" => Some(Self::Station),
            "all" | "both" | "на всех устройствах" | "везде" | "на всех" | "колонка + виртуальные" | "колонка и виртуальные" | "колонка плюс виртуальные" => Some(Self::All),
            "remote" | "nodes" | "только на подключённых" | "только на подключенных" | "только виртуальные" => Some(Self::Remote),
            _ => None,
        }
    }

    pub fn to_target(self) -> Option<OutputTarget> {
        match self {
            Self::FollowVoice => None,
            Self::Station => Some(OutputTarget::Station),
            Self::All => Some(OutputTarget::All),
            Self::Remote => Some(OutputTarget::Remote),
        }
    }
}

#[derive(Clone, Debug)]
pub struct PluginSettings {
    pub ws_port: u16,
    pub lan_only: bool,
    pub allow_media_in: bool,
    pub sync_buffer_ms: u16,
    pub mic_mode_default: MicMode,
    pub voice_route_default: OutputTarget,
    pub cue_route: CueRoute,
    pub music_route: OutputTarget,
}

impl Default for PluginSettings {
    fn default() -> Self {
        Self {
            ws_port: 8095,
            lan_only: true,
            allow_media_in: false,
            sync_buffer_ms: 260,
            mic_mode_default: MicMode::Jarvis,
            voice_route_default: OutputTarget::Station,
            cue_route: CueRoute::FollowVoice,
            music_route: OutputTarget::Station,
        }
    }
}

fn parse_num_i64(v: &Value) -> Option<i64> {
    v.as_i64()
        .or_else(|| v.as_f64().filter(|f| f.is_finite()).map(|f| f.round() as i64))
        .or_else(|| v.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
}

impl PluginSettings {
    pub fn from_map(map: &Map<String, Value>) -> Self {
        let mut s = Self::default();
        if let Some(p) = map.get("ws_port").and_then(parse_num_i64)
            && (1024..=65535).contains(&p)
        {
            s.ws_port = p as u16;
        }
        if let Some(lan) = map.get("lan_only").and_then(Value::as_bool) {
            s.lan_only = lan;
        }
        if let Some(allow) = map.get("allow_media_in").and_then(Value::as_bool) {
            s.allow_media_in = allow;
        }
        if let Some(ms) = map.get("sync_buffer_ms").and_then(parse_num_i64) {
            s.sync_buffer_ms = ms.clamp(0, 600) as u16;
        }
        if let Some(mm) = map.get("mic_mode_default").and_then(Value::as_str).and_then(MicMode::parse) {
            s.mic_mode_default = mm;
        }
        if let Some(v) = map.get("voice_route_default").and_then(Value::as_str) {
            s.voice_route_default = OutputTarget::from_setting(v);
        }
        if let Some(c) = map.get("cue_route").and_then(Value::as_str).and_then(CueRoute::parse) {
            s.cue_route = c;
        }
        if let Some(m) = map.get("music_route").and_then(Value::as_str) {
            s.music_route = OutputTarget::from_setting(m);
        }
        s
    }
}

pub fn sha256_hex(secret: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(secret.as_bytes());
    hex::encode(hasher.finalize())
}

fn ct_eq(a: &str, b: &str) -> bool {
    a.len() == b.len() && a.bytes().zip(b.bytes()).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

pub fn generate_token() -> Result<String, String> {
    let mut buf = [0u8; 24];
    getrandom::fill(&mut buf).map_err(|e| format!("random: {e}"))?;
    Ok(hex::encode(buf))
}

fn stable_node_id(name: &str, used: &mut HashSet<String>) -> String {
    let base = format!("dev_{}", &sha256_hex(&name.trim().to_lowercase())[..8]);
    if used.insert(base.clone()) {
        return base;
    }
    let mut n = 2usize;
    loop {
        let candidate = format!("{base}-{n}");
        if used.insert(candidate.clone()) {
            return candidate;
        }
        n += 1;
    }
}

pub struct Hub {
    nodes: RwLock<Vec<NodeConfig>>,
    peers: RwLock<HashMap<String, ConnectedPeer>>,
    station_name: RwLock<String>,
    house_snapshot: RwLock<Option<Value>>,
    has_physical_peers: AtomicBool,
    settings: RwLock<PluginSettings>,
    next_conn: AtomicU64,
    mic_origin: RwLock<Option<MicOrigin>>,
    active_dialog_node: RwLock<Option<String>>,
    dialog_target: RwLock<Option<OutputTarget>>,
    active_music: RwLock<MusicSelection>,
    media_in_node: RwLock<Option<String>>,
    in_dialog: AtomicBool,
    dialog_confirmed: AtomicBool,
    dialog_started_at: RwLock<Option<Instant>>,
    dialog_generation: AtomicU64,
    music_playing: AtomicBool,
    pub bridge_connected: AtomicBool,
    core_clock_delta_us: AtomicI64,
    core_tx: RwLock<Option<mpsc::Sender<(u8, Vec<u8>)>>>,
}

impl Hub {
    pub fn new(settings: PluginSettings) -> Self {
        Self {
            nodes: RwLock::new(Vec::new()),
            peers: RwLock::new(HashMap::new()),
            station_name: RwLock::new("Колонка".into()),
            house_snapshot: RwLock::new(None),
            has_physical_peers: AtomicBool::new(false),
            settings: RwLock::new(settings),
            next_conn: AtomicU64::new(1),
            mic_origin: RwLock::new(None),
            active_dialog_node: RwLock::new(None),
            dialog_target: RwLock::new(None),
            active_music: RwLock::new(MusicSelection::default()),
            media_in_node: RwLock::new(None),
            in_dialog: AtomicBool::new(false),
            dialog_confirmed: AtomicBool::new(false),
            dialog_started_at: RwLock::new(None),
            dialog_generation: AtomicU64::new(0),
            music_playing: AtomicBool::new(false),
            bridge_connected: AtomicBool::new(false),
            core_clock_delta_us: AtomicI64::new(0),
            core_tx: RwLock::new(None),
        }
    }

    pub fn set_core_clock_delta(&self, delta_us: i64) {
        self.core_clock_delta_us.store(delta_us, Ordering::Release);
    }

    pub fn core_now_us(&self) -> i64 {
        plugin_us().saturating_add(self.core_clock_delta_us.load(Ordering::Acquire))
    }

    pub fn set_station_name(&self, name: &str) -> bool {
        let clean = name.trim();
        if clean.is_empty() {
            return false;
        }
        let mut g = self.station_name.write().unwrap();
        if *g == clean {
            return false;
        }
        *g = clean.to_string();
        true
    }

    pub fn node_delay_ms(&self, node_id: &str) -> i32 {
        self.nodes
            .read()
            .unwrap()
            .iter()
            .find(|n| n.id == node_id)
            .map(|n| n.delay_ms)
            .unwrap_or(0)
    }

    /// Синхронизировать список виртуальных колонок из таблицы `settings["nodes"]`.
    pub fn sync_nodes_from_settings(&self, map: &Map<String, Value>) {
        let mut parsed = Vec::new();
        let mut used_ids = HashSet::new();
        if let Some(arr) = map.get("nodes").and_then(Value::as_array) {
            for row in arr.iter().take(MAX_NODES) {
                let name = row.get("name").and_then(Value::as_str).unwrap_or("").trim();
                let token = row.get("token").and_then(Value::as_str).unwrap_or("").trim();
                if name.is_empty() || name.chars().count() > 48 || token.len() < 8 {
                    continue;
                }
                let id = stable_node_id(name, &mut used_ids);
                let enabled = row.get("enabled").and_then(Value::as_bool).unwrap_or(true);
                let default_reply = row
                    .get("default_reply")
                    .and_then(Value::as_str)
                    .and_then(ReplyTarget::parse)
                    .unwrap_or(ReplyTarget::SelfNode);
                let mic_mode = row
                    .get("mic_mode")
                    .and_then(Value::as_str)
                    .and_then(MicMode::parse)
                    .unwrap_or(MicMode::Auto);
                let delay_ms = row
                    .get("delay_ms")
                    .and_then(parse_num_i64)
                    .unwrap_or(0)
                    .clamp(-200, 200) as i32;
                let mic_gain_db = row
                    .get("mic_gain_db")
                    .and_then(parse_num_i64)
                    .unwrap_or(0)
                    .clamp(-12, 24) as i32;
                let gain_db = row
                    .get("gain_db")
                    .and_then(parse_num_i64)
                    .unwrap_or(0)
                    .clamp(-24, 12) as i32;
                let icon = row
                    .get("icon")
                    .and_then(Value::as_str)
                    .and_then(parse_node_icon_opt)
                    .map(str::to_string);
                parsed.push(NodeConfig {
                    id,
                    name: name.to_string(),
                    token_hash: sha256_hex(token),
                    token_hint: token[token.len().saturating_sub(4)..].to_string(),
                    enabled,
                    allow_speaker: true,
                    allow_mic: true,
                    default_reply,
                    mic_mode,
                    delay_ms,
                    mic_gain_db,
                    gain_db,
                    icon,
                });
            }
        }

        let (to_kick, delay_updates): (Vec<String>, Vec<(String, i32)>) = {
            let mut nodes = self.nodes.write().unwrap();
            let old_by_id: HashMap<String, (String, bool, i32)> = nodes
                .iter()
                .map(|n| (n.id.clone(), (n.token_hash.clone(), n.enabled, n.delay_ms)))
                .collect();
            let new_by_id: HashMap<String, (String, bool, i32)> = parsed
                .iter()
                .map(|n| (n.id.clone(), (n.token_hash.clone(), n.enabled, n.delay_ms)))
                .collect();
            let mut kick = Vec::new();
            let mut delays = Vec::new();
            for (id, (old_hash, _old_en, old_delay)) in &old_by_id {
                match new_by_id.get(id) {
                    None => kick.push(id.clone()),
                    Some((new_hash, new_en, new_delay)) => {
                        if !new_en || new_hash != old_hash {
                            kick.push(id.clone());
                        } else if new_delay != old_delay {
                            delays.push((id.clone(), *new_delay));
                        }
                    }
                }
            }
            *nodes = parsed;
            (kick, delays)
        };

        for id in to_kick {
            self.disconnect_peer(&id);
        }
        let buf_ms = self.settings().sync_buffer_ms;
        for (id, delay_ms) in delay_updates {
            self.send_text_to(
                &id,
                json!({
                    "type": "sync_config",
                    "delay_ms": delay_ms,
                    "buffer_ms": buf_ms,
                })
                .to_string(),
            );
        }
        self.ensure_active_music_valid();
        self.push_core_defaults();
        self.broadcast_outputs();
    }

    pub fn set_core_tx(&self, tx: Option<mpsc::Sender<(u8, Vec<u8>)>>) {
        let connected = tx.is_some();
        self.bridge_connected.store(connected, Ordering::Release);
        *self.core_tx.write().unwrap() = tx;
        if !connected {
            self.force_end_dialog(true);
        }
    }

    pub fn send_core_audio(&self, frame: Vec<u8>) {
        if let Some(tx) = self.core_tx.read().unwrap().clone() {
            let _ = tx.try_send((MSG_AUDIO, frame));
        }
    }

    pub fn send_core_control(&self, value: &Value) -> bool {
        if let Ok(bytes) = serde_json::to_vec(value)
            && let Some(tx) = self.core_tx.read().unwrap().clone()
        {
            return tx.try_send((MSG_CONTROL, bytes)).is_ok();
        }
        false
    }

    pub fn settings(&self) -> PluginSettings {
        self.settings.read().unwrap().clone()
    }

    pub fn update_settings(&self, next: PluginSettings) {
        let old_buf = self.settings().sync_buffer_ms;
        let new_buf = next.sync_buffer_ms;
        *self.settings.write().unwrap() = next;
        if old_buf != new_buf {
            let nodes = self.nodes.read().unwrap();
            let peers = self.peers.read().unwrap();
            for n in nodes.iter() {
                if let Some(peer) = peers.get(&n.id) {
                    let _ = peer.tx.try_send(OutboundMsg::Text(
                        json!({
                            "type": "sync_config",
                            "delay_ms": n.delay_ms,
                            "buffer_ms": new_buf,
                        })
                        .to_string(),
                    ));
                }
            }
        }
        self.push_core_defaults();
    }

    pub fn active_music_selection(&self) -> MusicSelection {
        self.active_music.read().unwrap().clone()
    }

    fn ensure_active_music_valid(&self) {
        let nodes = self.nodes.read().unwrap();
        let peers = self.peers.read().unwrap();
        let mut sel = self.active_music.write().unwrap();
        sel.node_ids.retain(|id| {
            peers.contains_key(id) && nodes.iter().any(|n| n.id == *id && n.enabled && n.allow_speaker)
        });
        if sel.is_empty() && !self.has_physical_peers.load(Ordering::Acquire) {
            sel.local = true;
        }
    }

    pub fn has_house_snapshot(&self) -> bool {
        self.house_snapshot.read().unwrap().is_some()
    }

    pub fn set_house_snapshot(&self, house: Option<Value>) {
        if let Some(name) = house
            .as_ref()
            .and_then(|h| h["local_name"].as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            *self.station_name.write().unwrap() = name.to_string();
        }
        let next_has_phys = house
            .as_ref()
            .and_then(|h| h["active_peers"].as_array())
            .is_some_and(|arr| !arr.is_empty());
        let prev_has_phys = self.has_physical_peers.swap(next_has_phys, Ordering::AcqRel);
        *self.house_snapshot.write().unwrap() = house;
        if prev_has_phys != next_has_phys {
            self.push_core_defaults();
        }
        self.broadcast_outputs();
    }

    pub fn outputs_snapshot(&self) -> Value {
        let s = self.settings();
        let sel = self.active_music_selection();
        let house = self.house_snapshot.read().unwrap().clone();
        let local_name = house
            .as_ref()
            .and_then(|h| h["local_name"].as_str())
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| self.station_name.read().unwrap().clone());
        let local_model = house
            .as_ref()
            .and_then(|h| h.get("model"))
            .cloned()
            .unwrap_or(Value::Null);
        let output_order: Vec<String> = house
            .as_ref()
            .and_then(|h| h["output_order"].as_array())
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::to_string)
            .collect();
        let house_local_active = house
            .as_ref()
            .and_then(|h| h["local_active"].as_bool())
            .unwrap_or(true);
        let stereo_side = house
            .as_ref()
            .and_then(|h| h["stereo_side"].as_str())
            .unwrap_or("off")
            .to_string();
        let stereo_partner_id = house
            .as_ref()
            .and_then(|h| h["stereo_partner_id"].as_str())
            .map(str::to_string);
        let is_follower = house
            .as_ref()
            .and_then(|h| h["is_follower"].as_bool())
            .unwrap_or(false);
        let lead_name = house
            .as_ref()
            .and_then(|h| h.get("lead_name").cloned())
            .unwrap_or(Value::Null);
        let sync_volume = house
            .as_ref()
            .and_then(|h| h["sync_volume"].as_bool())
            .unwrap_or(false);
        let house_peers = house
            .as_ref()
            .and_then(|h| h["peers"].as_array())
            .cloned()
            .unwrap_or_default();
        let can_stereo = house
            .as_ref()
            .and_then(|h| h["can_stereo"].as_bool())
            .unwrap_or_else(|| {
                !is_follower
                    && house_peers
                        .iter()
                        .any(|p| p["online"].as_bool().unwrap_or(false))
            });
        let local_channel = match stereo_side.as_str() {
            "left" => json!("L"),
            "right" => json!("R"),
            _ => Value::Null,
        };

        let nodes = self.nodes.read().unwrap();
        let peers = self.peers.read().unwrap();

        let speaker_nodes: Vec<&NodeConfig> = nodes.iter().filter(|n| n.enabled && n.allow_speaker).collect();
        let has_virtual = !speaker_nodes.is_empty();
        let active_virt_count = speaker_nodes
            .iter()
            .filter(|n| peers.contains_key(&n.id) && sel.node_ids.iter().any(|x| x == &n.id))
            .count();
        let local_active = if active_virt_count > 0 {
            sel.local && house_local_active
        } else if house.is_some() {
            house_local_active
        } else {
            sel.local
        };

        let mut physical = vec![json!({
            "id": "station",
            "kind": "station",
            "group": "physical",
            "label": local_name,
            "sub": "эта колонка",
            "model": local_model,
            "online": true,
            "active": local_active,
            "channel": local_channel,
        })];
        let mut virtual_items = Vec::new();
        let mut active_ids = Vec::new();
        let mut active_names = Vec::new();
        let mut active_node_ids = Vec::new();
        let mut all_online_ids = vec!["station".to_string()];
        if local_active {
            active_ids.push("station".to_string());
            active_names.push(local_name.clone());
        }

        for p in &house_peers {
            let id = p["id"].as_str().unwrap_or("");
            if id.is_empty() {
                continue;
            }
            let name = p["name"].as_str().unwrap_or("Колонка").to_string();
            let online = p["online"].as_bool().unwrap_or(false);
            let active = online && p["active"].as_bool().unwrap_or(false);
            let wire_id = format!("house:{id}");
            if online {
                all_online_ids.push(wire_id.clone());
            }
            if active {
                active_ids.push(wire_id.clone());
                active_names.push(name.clone());
            }
            let partner_channel = match (stereo_side.as_str(), stereo_partner_id.as_deref() == Some(id)) {
                ("left", true) => json!("R"),
                ("right", true) => json!("L"),
                _ => Value::Null,
            };
            physical.push(json!({
                "id": wire_id,
                "kind": "house",
                "house_id": id,
                "group": "physical",
                "label": name,
                "sub": "колонка в доме",
                "model": p.get("model").cloned().unwrap_or(Value::Null),
                "online": online,
                "active": active,
                "channel": partner_channel,
            }));
        }

        for n in &speaker_nodes {
            let peer_entry = peers.get(&n.id);
            let online = peer_entry.is_some();
            let nid = format!("node:{}", n.id);
            let active = online && sel.node_ids.iter().any(|x| x == &n.id);
            if online {
                all_online_ids.push(nid.clone());
            }
            if active {
                active_ids.push(nid.clone());
                active_node_ids.push(n.id.clone());
                active_names.push(n.name.clone());
            }
            let icon = n
                .icon
                .as_deref()
                .and_then(parse_node_icon_opt)
                .or_else(|| peer_entry.and_then(|p| p.icon_override))
                .unwrap_or("pc");
            virtual_items.push(json!({
                "id": nid,
                "kind": "node",
                "node_id": n.id,
                "group": "virtual",
                "label": n.name,
                "sub": "виртуальная",
                "icon": icon,
                "online": online,
                "active": active,
                "delay_ms": n.delay_ms,
                "gain_db": n.gain_db,
            }));
        }

        if !output_order.is_empty() {
            let rank = |v: &Value| -> usize {
                let id = v["id"].as_str().unwrap_or("");
                output_order.iter().position(|x| x == id).unwrap_or(usize::MAX)
            };
            physical.sort_by_key(rank);
            virtual_items.sort_by_key(rank);
        }
        let mut outputs = physical;
        outputs.extend(virtual_items);

        let online_count = all_online_ids.len();
        let all_active = online_count >= 2 && active_ids.len() == online_count;
        let mut active_label = if all_active {
            format!("Все колонки ({})", active_ids.len())
        } else if active_names.len() == 1 {
            active_names[0].clone()
        } else if active_names.len() == 2 {
            format!("{} + {}", active_names[0], active_names[1])
        } else if active_names.len() > 2 {
            format!("{} + ещё {}", active_names[0], active_names.len() - 1)
        } else {
            local_name.clone()
        };
        if matches!(stereo_side.as_str(), "left" | "right") {
            active_label.push_str(" · L/R");
        }

        let legacy_active = if all_active {
            "all".to_string()
        } else if sel.local && sel.node_ids.is_empty() && house_peers.iter().all(|p| !p["active"].as_bool().unwrap_or(false)) {
            "station".to_string()
        } else if !sel.local && sel.node_ids.len() == 1 && house_peers.iter().all(|p| !p["active"].as_bool().unwrap_or(false)) {
            format!("node:{}", sel.node_ids[0])
        } else if sel.local && sel.node_ids.len() == 1 && house_peers.iter().all(|p| !p["active"].as_bool().unwrap_or(false)) {
            format!("both:{}", sel.node_ids[0])
        } else {
            "custom".to_string()
        };

        json!({
            "available": true,
            "has_house": house.is_some(),
            "active": legacy_active,
            "active_local": sel.local,
            "active_node_ids": active_node_ids,
            "active_ids": active_ids,
            "active_label": active_label,
            "local_name": local_name,
            "all_active": all_active,
            "online_count": online_count,
            "has_virtual": has_virtual,
            "has_extra": online_count >= 2,
            "sync_buffer_ms": s.sync_buffer_ms,
            "stereo_side": stereo_side,
            "stereo_partner_id": stereo_partner_id,
            "is_follower": is_follower,
            "lead_name": lead_name,
            "sync_volume": sync_volume,
            "output_order": output_order,
            "can_stereo": can_stereo,
            "outputs": outputs,
        })
    }

    pub fn broadcast_outputs(&self) {
        let mut snap = self.outputs_snapshot();
        if let Some(obj) = snap.as_object_mut() {
            obj.insert("type".into(), json!("outputs"));
        }
        self.broadcast_text_all(&snap.to_string());
    }

    fn all_online_selection(&self) -> MusicSelection {
        let nodes = self.nodes.read().unwrap();
        let peers = self.peers.read().unwrap();
        MusicSelection {
            local: true,
            node_ids: nodes
                .iter()
                .filter(|n| n.enabled && n.allow_speaker && peers.contains_key(&n.id))
                .map(|n| n.id.clone())
                .collect(),
        }
    }

    fn add_wire_id_checked(&self, sel: &mut MusicSelection, wire: &str) -> Result<(), String> {
        let clean = wire.trim();
        if clean == "all" {
            *sel = self.all_online_selection();
            return Ok(());
        }
        if clean == "station" || clean == "local" {
            sel.local = true;
            return Ok(());
        }
        if let Some(nid) = clean.strip_prefix("node:") {
            let nodes = self.nodes.read().unwrap();
            let peers = self.peers.read().unwrap();
            let Some(n) = nodes.iter().find(|n| n.id == nid && n.enabled && n.allow_speaker) else {
                return Err("Такая виртуальная колонка не найдена или выключена.".into());
            };
            if !peers.contains_key(nid) {
                return Err(format!("Виртуальная колонка «{}» сейчас не подключена.", n.name));
            }
            if !sel.node_ids.iter().any(|x| x == nid) {
                sel.node_ids.push(nid.to_string());
            }
            return Ok(());
        }
        if let Some(nid) = clean.strip_prefix("both:") {
            sel.local = true;
            return self.add_wire_id_checked(sel, &format!("node:{nid}"));
        }
        Err(format!("Неизвестное устройство: {clean}"))
    }

    pub fn plan_virtual_request(&self, req: &Value, requester_node: Option<&str>) -> Result<MusicSelection, String> {
        if let Some(arr) = req.get("targets").and_then(Value::as_array) {
            let mut sel = MusicSelection { local: false, node_ids: Vec::new() };
            for item in arr {
                if let Some(wire) = item.as_str() {
                    self.add_wire_id_checked(&mut sel, wire)?;
                }
            }
            if sel.is_empty() {
                return Err("Выберите хотя бы одно устройство.".into());
            }
            return Ok(sel);
        }

        if let Some(toggle) = req.get("toggle").and_then(Value::as_str) {
            let mut sel = self.active_music_selection();
            let clean = toggle.trim();
            if clean == "station" {
                sel.local = !sel.local;
            } else if let Some(nid) = clean.strip_prefix("node:") {
                if let Some(pos) = sel.node_ids.iter().position(|x| x == nid) {
                    sel.node_ids.remove(pos);
                } else {
                    self.add_wire_id_checked(&mut sel, clean)?;
                }
            } else {
                return Err("Неизвестное виртуальное устройство.".into());
            }
            if sel.is_empty() {
                return Err("Должно остаться хотя бы одно устройство.".into());
            }
            return Ok(sel);
        }

        let raw = req.get("target").and_then(Value::as_str).unwrap_or("").trim();
        if raw.is_empty() {
            return Err("Не выбрано устройство вывода.".into());
        }
        if raw == "all" {
            return Ok(self.all_online_selection());
        }
        if raw == "station" || raw == "local" {
            return Ok(MusicSelection::default());
        }
        if raw == "remote" || raw == "all_remote" {
            let mut sel = self.all_online_selection();
            sel.local = false;
            if sel.is_empty() {
                sel.local = true;
            }
            return Ok(sel);
        }
        if raw.starts_with("node:") || raw.starts_with("both:") {
            let mut sel = MusicSelection { local: false, node_ids: Vec::new() };
            self.add_wire_id_checked(&mut sel, raw)?;
            return Ok(sel);
        }
        if raw == "self"
            && let Some(nid) = requester_node
        {
            let mut sel = MusicSelection { local: false, node_ids: Vec::new() };
            self.add_wire_id_checked(&mut sel, &format!("node:{nid}"))?;
            return Ok(sel);
        }
        self.resolve_voice_selection(raw)
    }

    pub fn plan_add_remove(&self, raw: &str, add: bool) -> Result<MusicSelection, String> {
        let delta = self.resolve_voice_selection(raw)?;
        let mut cur = self.active_music_selection();
        if add {
            cur.local |= delta.local;
            for nid in delta.node_ids {
                if !cur.node_ids.iter().any(|x| x == &nid) {
                    cur.node_ids.push(nid);
                }
            }
        } else {
            if delta.local {
                cur.local = false;
            }
            cur.node_ids.retain(|id| !delta.node_ids.iter().any(|x| x == id));
            if cur.is_empty() {
                return Err("Должно остаться хотя бы одно устройство.".into());
            }
        }
        Ok(cur)
    }

    pub fn resolve_voice_selection(&self, raw: &str) -> Result<MusicSelection, String> {
        let lower = raw.trim().to_lowercase();
        if matches!(lower.as_str(), "все" | "везде" | "повсюду" | "на всех" | "на всех колонках")
            || lower.contains("везде")
            || lower.contains("повсюду")
            || lower.contains("все колонк")
            || lower.contains("всех колонк")
        {
            return Ok(self.all_online_selection());
        }
        if matches!(lower.as_str(), "оба" | "обе" | "обоих" | "и там и там" | "вместе")
            || lower.contains("там и там")
            || lower.contains("вместе")
            || lower.contains("обоих")
        {
            let all = self.all_online_selection();
            if all.node_ids.is_empty() {
                return Err("Сейчас нет подключённых виртуальных колонок.".into());
            }
            return Ok(all);
        }

        let normalized = lower.replace(" и ", ",").replace('+', ",").replace(';', ",");
        let parts: Vec<&str> = normalized.split(',').map(str::trim).filter(|p| !p.is_empty()).collect();
        if parts.len() > 1 {
            let mut merged = MusicSelection { local: false, node_ids: Vec::new() };
            for part in parts {
                let one = self.resolve_single_voice_target(part)?;
                merged.local |= one.local;
                for nid in one.node_ids {
                    if !merged.node_ids.iter().any(|x| x == &nid) {
                        merged.node_ids.push(nid);
                    }
                }
            }
            if !merged.is_empty() {
                return Ok(merged);
            }
        }
        self.resolve_single_voice_target(&lower)
    }

    fn resolve_single_voice_target(&self, lower: &str) -> Result<MusicSelection, String> {
        let local_name = self.station_name.read().unwrap().clone();
        let local_l = local_name.to_lowercase();
        if !local_l.is_empty() && (lower == local_l || (local_l.len() >= 3 && lower.contains(&local_l))) {
            return Ok(MusicSelection::default());
        }

        let nodes = self.nodes.read().unwrap();
        let peers = self.peers.read().unwrap();
        let speakers: Vec<(&NodeConfig, bool)> = nodes
            .iter()
            .filter(|n| n.enabled && n.allow_speaker)
            .map(|n| (n, peers.contains_key(&n.id)))
            .collect();
        let online_ids: Vec<String> = speakers
            .iter()
            .filter(|(_, on)| *on)
            .map(|(n, _)| n.id.clone())
            .collect();

        if let Some((n, on)) = speakers.iter().find(|(n, _)| n.name.to_lowercase() == lower) {
            if !*on {
                return Err(format!("Виртуальная колонка «{}» сейчас не подключена.", n.name));
            }
            return Ok(MusicSelection { local: false, node_ids: vec![n.id.clone()] });
        }
        if let Some((n, on)) = speakers.iter().find(|(n, _)| {
            let nl = n.name.to_lowercase();
            nl.contains(lower) || (nl.len() >= 2 && lower.contains(&nl))
        }) {
            if !*on {
                return Err(format!("Виртуальная колонка «{}» сейчас не подключена.", n.name));
            }
            return Ok(MusicSelection { local: false, node_ids: vec![n.id.clone()] });
        }

        let pc_words = ["компьютер", "комп", "пк", "pc", "браузер", "виртуальн", "клиент", "это устройство", "сюда"];
        if pc_words.iter().any(|w| lower.contains(w)) {
            if let Some((n, on)) = speakers.iter().find(|(n, _)| {
                let nl = n.name.to_lowercase();
                ["пк", "комп", "веб", "pc", "клиент", "браузер"].iter().any(|k| nl.contains(k))
            }) {
                if !*on {
                    return Err(format!("Виртуальная колонка «{}» сейчас не подключена.", n.name));
                }
                return Ok(MusicSelection { local: false, node_ids: vec![n.id.clone()] });
            }
            if let [one] = online_ids.as_slice() {
                return Ok(MusicSelection { local: false, node_ids: vec![one.clone()] });
            }
            if let [(only, false)] = speakers.as_slice() {
                return Err(format!("Виртуальная колонка «{}» сейчас не подключена.", only.name));
            }
            if speakers.is_empty() {
                return Err("Виртуальные колонки ещё не добавлены.".into());
            }
        }

        let station_words = ["основн", "главн", "станц", "железн", "колонк"];
        if station_words.iter().any(|w| lower.contains(w)) {
            return Ok(MusicSelection::default());
        }

        let names: Vec<String> = std::iter::once(local_name)
            .chain(speakers.iter().map(|(n, on)| {
                format!("{}{}", n.name, if *on { "" } else { " (не в сети)" })
            }))
            .collect();
        Err(format!(
            "Не нашёл колонку «{lower}». Доступны: {}, Все колонки.",
            names.join(", ")
        ))
    }

    fn strip_voice_preposition(raw: &str) -> String {
        let mut s = raw.trim().to_lowercase();
        s = s
            .replace('ё', "е")
            .trim_matches(|c: char| !c.is_alphanumeric() && c != ' ' && c != '-')
            .to_string();
        for p in [
            "на колонку ",
            "в колонку ",
            "колонку ",
            "колонка ",
            "на станцию ",
            "станцию ",
            "в комнату ",
            "комнату ",
            "в ",
            "на ",
            "к ",
            "у ",
            "с ",
            "со ",
            "из ",
        ] {
            if let Some(rest) = s.strip_prefix(p) {
                s = rest.trim().to_string();
                break;
            }
        }
        s
    }

    fn russian_stem(word: &str) -> &str {
        let w = word.trim();
        let chars: Vec<(usize, char)> = w.char_indices().collect();
        if chars.len() < 4 {
            return w;
        }
        let last = chars[chars.len() - 1].1;
        let is_end = |c: char| matches!(c, 'а' | 'я' | 'у' | 'ю' | 'е' | 'и' | 'ы' | 'о' | 'ь' | 'й');
        if is_end(last) {
            if chars.len() >= 5 {
                let prev = chars[chars.len() - 2].1;
                if matches!(prev, 'и' | 'о' | 'е' | 'ы' | 'а' | 'у' | 'ю' | 'я') && matches!(last, 'й' | 'м' | 'х' | 'ю' | 'я' | 'е') {
                    return &w[..chars[chars.len() - 2].0];
                }
            }
            return &w[..chars[chars.len() - 1].0];
        }
        w
    }

    fn name_matches_voice(label: &str, query: &str) -> bool {
        let lbl = label.trim().to_lowercase().replace('ё', "е");
        let q = query.trim().to_lowercase().replace('ё', "е");
        if lbl.is_empty() || q.is_empty() {
            return false;
        }
        if lbl == q {
            return true;
        }
        if lbl.len() >= 2 && q.contains(&lbl) {
            return true;
        }
        if q.len() >= 3 && lbl.contains(&q) {
            return true;
        }
        let lbl_stem = Self::russian_stem(&lbl);
        let q_stem = Self::russian_stem(&q);
        lbl_stem.chars().count() >= 3 && q_stem.chars().count() >= 3 && (lbl_stem == q_stem || lbl_stem.starts_with(q_stem) || q_stem.starts_with(lbl_stem))
    }

    /// Resolve a voice target against the FULL merged outputs snapshot
    /// (local station + physical house speakers + virtual bridge nodes).
    pub fn resolve_voice_targets_merged(&self, raw: &str) -> Result<Vec<(String, String)>, String> {
        let snap = self.outputs_snapshot();
        let outs = snap["outputs"].as_array().cloned().unwrap_or_default();
        let lower = raw.trim().to_lowercase().replace('ё', "е");
        if lower.is_empty() {
            return Err("Укажите колонку, «вместе» или «все колонки».".into());
        }

        let online_all = || -> Vec<(String, String)> {
            outs.iter()
                .filter(|o| o["online"].as_bool().unwrap_or(false))
                .filter_map(|o| {
                    Some((
                        o["id"].as_str()?.to_string(),
                        o["label"].as_str().unwrap_or("Колонка").to_string(),
                    ))
                })
                .collect()
        };

        if matches!(lower.as_str(), "все" | "везде" | "повсюду" | "на всех" | "на всех колонках" | "во всем доме" | "по всему дому")
            || lower.contains("везде")
            || lower.contains("повсюду")
            || lower.contains("все колонк")
            || lower.contains("всех колонк")
            || lower.contains("всем дом")
        {
            let all = online_all();
            if all.is_empty() {
                return Err("Нет доступных колонок.".into());
            }
            return Ok(all);
        }
        if matches!(lower.as_str(), "оба" | "обе" | "обоих" | "обеих" | "и там и там" | "вместе")
            || lower.contains("там и там")
            || lower.contains("вместе")
            || lower.contains("обоих")
            || lower.contains("обеих")
        {
            let all = online_all();
            if all.len() < 2 {
                return Err("Сейчас доступна только одна колонка.".into());
            }
            return Ok(all);
        }

        let normalized = lower.replace(" и ", ",").replace('+', ",").replace(';', ",");
        let parts: Vec<&str> = normalized.split(',').map(str::trim).filter(|p| !p.is_empty()).collect();
        let mut resolved: Vec<(String, String)> = Vec::new();
        for part in parts {
            let one = self.resolve_single_merged_target(part, &outs)?;
            if !resolved.iter().any(|(id, _)| id == &one.0) {
                resolved.push(one);
            }
        }
        if resolved.is_empty() {
            return Err("Не удалось определить колонку.".into());
        }
        Ok(resolved)
    }

    fn resolve_single_merged_target(&self, raw: &str, outs: &[Value]) -> Result<(String, String), String> {
        let q = Self::strip_voice_preposition(raw);

        // Exact / stem / substring match against all outputs (physical + virtual + station).
        if let Some(o) = outs.iter().find(|o| {
            let lbl = o["label"].as_str().unwrap_or("");
            Self::name_matches_voice(lbl, &q)
        }) {
            let id = o["id"].as_str().unwrap_or("station").to_string();
            let lbl = o["label"].as_str().unwrap_or("Колонка").to_string();
            if !o["online"].as_bool().unwrap_or(false) {
                return Err(format!("Колонка «{lbl}» сейчас не в сети."));
            }
            return Ok((id, lbl));
        }

        // Virtual/PC aliases.
        let pc_words = ["компьютер", "комп", "пк", "pc", "браузер", "виртуальн", "клиент", "ноут"];
        if pc_words.iter().any(|w| q.contains(w)) {
            let vnodes: Vec<&Value> = outs.iter().filter(|o| o["kind"] == "node").collect();
            if let Some(o) = vnodes.iter().find(|o| {
                let nl = o["label"].as_str().unwrap_or("").to_lowercase();
                ["пк", "комп", "веб", "pc", "клиент", "браузер"].iter().any(|k| nl.contains(k))
            }) {
                let id = o["id"].as_str().unwrap_or("").to_string();
                let lbl = o["label"].as_str().unwrap_or("ПК").to_string();
                if !o["online"].as_bool().unwrap_or(false) {
                    return Err(format!("Виртуальная колонка «{lbl}» сейчас не подключена."));
                }
                return Ok((id, lbl));
            }
            if let Some(o) = vnodes.iter().find(|o| o["online"].as_bool().unwrap_or(false)) {
                return Ok((
                    o["id"].as_str().unwrap_or("").to_string(),
                    o["label"].as_str().unwrap_or("ПК").to_string(),
                ));
            }
            if let Some(o) = vnodes.first() {
                let lbl = o["label"].as_str().unwrap_or("ПК");
                return Err(format!("Виртуальная колонка «{lbl}» сейчас не подключена."));
            }
            return Err("Виртуальные колонки ещё не добавлены.".into());
        }

        // "Другая / вторая колонка" when there is exactly one other online physical peer.
        if q.contains("друг") || q.contains("втор") {
            let others: Vec<&Value> = outs
                .iter()
                .filter(|o| o["kind"] == "house" && o["online"].as_bool().unwrap_or(false))
                .collect();
            if others.len() == 1 {
                let o = others[0];
                return Ok((
                    o["id"].as_str().unwrap_or("").to_string(),
                    o["label"].as_str().unwrap_or("Колонка").to_string(),
                ));
            }
        }

        // Local station aliases.
        let station_words = ["основн", "главн", "станц", "железн", "эту", "эта", "здесь", "тут", "сюда"];
        if station_words.iter().any(|w| q.contains(w))
            && let Some(o) = outs.iter().find(|o| o["id"] == "station")
        {
            return Ok((
                "station".into(),
                o["label"].as_str().unwrap_or("Колонка").to_string(),
            ));
        }

        let names: Vec<String> = outs
            .iter()
            .map(|o| {
                let lbl = o["label"].as_str().unwrap_or("Колонка");
                let on = o["online"].as_bool().unwrap_or(false);
                format!("{lbl}{}", if on { "" } else { " (не в сети)" })
            })
            .collect();
        Err(format!(
            "Не нашёл колонку «{q}». Доступны: {}, Все колонки.",
            names.join(", ")
        ))
    }

    pub fn plan_merged_voice_tool(&self, action: &str, raw: &str) -> Result<(Vec<String>, String), String> {
        let snap = self.outputs_snapshot();
        let outs = snap["outputs"].as_array().cloned().unwrap_or_default();
        let mut cur_ids: Vec<String> = snap["active_ids"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::to_string)
            .collect();
        let resolved = self.resolve_voice_targets_merged(raw)?;
        let next_ids: Vec<String> = match action {
            "add" => {
                for (id, _) in &resolved {
                    if !cur_ids.iter().any(|x| x == id) {
                        cur_ids.push(id.clone());
                    }
                }
                cur_ids
            }
            "remove" => {
                cur_ids.retain(|id| !resolved.iter().any(|(rid, _)| rid == id));
                if cur_ids.is_empty() {
                    return Err("Должна остаться хотя бы одна колонка.".into());
                }
                cur_ids
            }
            _ => resolved.into_iter().map(|(id, _)| id).collect(),
        };
        let labels: Vec<String> = next_ids
            .iter()
            .map(|id| {
                outs.iter()
                    .find(|o| o["id"].as_str() == Some(id.as_str()))
                    .and_then(|o| o["label"].as_str())
                    .unwrap_or("Колонка")
                    .to_string()
            })
            .collect();
        let online_count = outs.iter().filter(|o| o["online"].as_bool().unwrap_or(false)).count();
        let msg = if online_count >= 2 && next_ids.len() == online_count {
            format!("Музыка теперь играет на всех колонках ({}).", labels.join(", "))
        } else {
            format!("Музыка теперь играет на: {}.", labels.join(", "))
        };
        Ok((next_ids, msg))
    }

    pub fn set_virtual_selection(&self, local: bool, has_physical_peers: bool, node_ids: Vec<String>) -> Value {
        self.has_physical_peers.store(has_physical_peers, Ordering::Release);
        let mut sel = MusicSelection { local, node_ids };
        {
            let nodes = self.nodes.read().unwrap();
            let peers = self.peers.read().unwrap();
            sel.node_ids.retain(|id| {
                peers.contains_key(id) && nodes.iter().any(|n| n.id == *id && n.enabled && n.allow_speaker)
            });
            if sel.is_empty() && !has_physical_peers {
                sel.local = true;
            }
        }
        *self.active_music.write().unwrap() = sel;
        self.push_core_defaults();
        self.broadcast_outputs();
        self.outputs_snapshot()
    }

    pub fn commit_virtual_selection(&self, sel: MusicSelection) -> Value {
        self.set_virtual_selection(
            sel.local,
            self.has_physical_peers.load(Ordering::Acquire),
            sel.node_ids,
        )
    }

    fn music_route_flags(&self) -> CoreRouteFlags {
        let s = self.settings();
        let sel = self.active_music_selection();
        let has_phys = self.has_physical_peers.load(Ordering::Acquire);
        let nodes = self.nodes.read().unwrap();
        let peers = self.peers.read().unwrap();
        let online_nodes = sel
            .node_ids
            .iter()
            .filter(|id| peers.contains_key(*id) && nodes.iter().any(|n| n.id == **id && n.enabled && n.allow_speaker))
            .count();
        let has_bridge = online_nodes > 0;
        let has_local = sel.local || (!has_bridge && !has_phys);
        let sync_timed = s.sync_buffer_ms > 0
            && has_bridge
            && (has_local || has_phys || online_nodes >= 2);
        CoreRouteFlags {
            local: has_local,
            bridge: has_bridge,
            sync_timed,
        }
    }

    pub fn push_core_defaults(&self) {
        let s = self.settings();
        let voice = self.flags_for_target(&s.voice_route_default);
        let cue = s
            .cue_route
            .to_target()
            .map(|t| self.flags_for_target(&t).to_json())
            .unwrap_or(Value::Null);
        let music = self.music_route_flags();
        self.send_core_control(&json!({
            "type": "defaults",
            "sync_buffer_ms": s.sync_buffer_ms,
            "voice": voice.to_json(),
            "cue": cue,
            "music": music.to_json(),
        }));
        let sel = self.active_music_selection();
        if sel.local && sel.node_ids.is_empty() {
            self.send_core_control(&json!({
                "type": "session_music",
                "auto": true,
                "sync_buffer_ms": s.sync_buffer_ms,
            }));
        } else {
            self.send_core_control(&json!({
                "type": "session_music",
                "local": music.local,
                "bridge": music.bridge,
                "sync_timed": music.sync_timed,
                "sync_buffer_ms": s.sync_buffer_ms,
            }));
        }
    }

    pub fn list_views(&self) -> Vec<NodeView> {
        let nodes = self.nodes.read().unwrap();
        let peers = self.peers.read().unwrap();
        nodes
            .iter()
            .map(|n| {
                let p = peers.get(&n.id);
                NodeView {
                    id: n.id.clone(),
                    name: n.name.clone(),
                    token_hint: n.token_hint.clone(),
                    enabled: n.enabled,
                    default_reply: n.default_reply.clone(),
                    mic_mode: n.mic_mode,
                    delay_ms: n.delay_ms,
                    connected: p.is_some(),
                    peer_ip: p.map(|x| x.ip.clone()).unwrap_or_default(),
                }
            })
            .collect()
    }

    pub fn connected_count(&self) -> usize {
        self.peers.read().unwrap().len()
    }

    pub fn authenticate(&self, token: &str) -> Option<NodeConfig> {
        let clean = token.trim();
        if clean.len() < 8 {
            return None;
        }
        let digest = sha256_hex(clean);
        let nodes = self.nodes.read().unwrap();
        let mut found = None;
        for n in nodes.iter() {
            if ct_eq(&n.token_hash, &digest) && n.enabled {
                found = Some(n.clone());
            }
        }
        found
    }

    pub fn register_peer(&self, node_id: &str, ip: String) -> PeerHandle {
        let (tx, rx) = mpsc::channel(PEER_QUEUE_CAP);
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let conn_id = self.next_conn.fetch_add(1, Ordering::Relaxed);
        let prev = self.peers.write().unwrap().insert(
            node_id.to_string(),
            ConnectedPeer {
                conn_id,
                ip,
                tx,
                cancel: cancel_tx,
                reply_override: None,
                mic_mode_override: None,
                icon_override: None,
            },
        );
        if let Some(old) = prev {
            let _ = old.cancel.send(true);
        }
        self.push_core_defaults();
        self.broadcast_outputs();
        PeerHandle {
            node_id: node_id.to_string(),
            rx,
            cancel: cancel_rx,
            conn_id,
        }
    }

    pub fn unregister_peer(&self, handle: &PeerHandle) {
        let removed = {
            let mut peers = self.peers.write().unwrap();
            if peers.get(&handle.node_id).is_some_and(|p| p.conn_id == handle.conn_id) {
                peers.remove(&handle.node_id);
                true
            } else {
                false
            }
        };
        if removed {
            let held_dialog = {
                let active = self.active_dialog_node.read().unwrap();
                active.as_deref() == Some(handle.node_id.as_str())
            };
            if held_dialog {
                let _ = self.send_core_control(&json!({"type": "cancel", "reason": "клиент отключился"}));
                self.force_end_dialog(true);
            }
        }
        self.ensure_active_music_valid();
        self.push_core_defaults();
        self.broadcast_outputs();
    }

    pub fn disconnect_peer(&self, node_id: &str) {
        if let Some(peer) = self.peers.write().unwrap().remove(node_id) {
            let _ = peer.cancel.send(true);
        }
    }

    pub fn set_peer_reply_override(&self, node_id: &str, reply: Option<ReplyTarget>) {
        if let Some(peer) = self.peers.write().unwrap().get_mut(node_id) {
            peer.reply_override = reply;
        }
    }

    pub fn set_peer_mic_mode_override(&self, node_id: &str, mode: Option<MicMode>) {
        if let Some(peer) = self.peers.write().unwrap().get_mut(node_id) {
            peer.mic_mode_override = match mode {
                Some(MicMode::Auto) | None => None,
                other => other,
            };
        }
    }

    pub fn set_peer_icon_override(&self, node_id: &str, icon: Option<&'static str>) {
        let changed = {
            let mut peers = self.peers.write().unwrap();
            if let Some(peer) = peers.get_mut(node_id) {
                if peer.icon_override != icon {
                    peer.icon_override = icon;
                    true
                } else {
                    false
                }
            } else {
                false
            }
        };
        if changed {
            self.broadcast_outputs();
        }
    }

    /// Приоритет режима микрофона: клиент > настройка узла > настройка плагина > raw.
    pub fn effective_mic_mode(&self, node_id: &str) -> MicMode {
        if let Some(ov) = self.peers.read().unwrap().get(node_id).and_then(|p| p.mic_mode_override) {
            return ov;
        }
        if let Some(nm) = self.nodes.read().unwrap().iter().find(|n| n.id == node_id).map(|n| n.mic_mode)
            && nm != MicMode::Auto
        {
            return nm;
        }
        match self.settings.read().unwrap().mic_mode_default {
            MicMode::Auto => MicMode::Raw,
            other => other,
        }
    }

    pub fn send_text_to(&self, node_id: &str, text: String) {
        if let Some(peer) = self.peers.read().unwrap().get(node_id) {
            let _ = peer.tx.try_send(OutboundMsg::Text(text));
        }
    }

    pub fn broadcast_text_all(&self, text: &str) {
        let peers = self.peers.read().unwrap();
        for peer in peers.values() {
            let _ = peer.tx.try_send(OutboundMsg::Text(text.to_string()));
        }
    }

    pub fn on_mic_frame(&self, node_id: &str, _flag: u8, mut raw_frame: Vec<u8>) -> bool {
        let mic_gain_db = {
            let nodes = self.nodes.read().unwrap();
            let Some(node) = nodes.iter().find(|n| n.id == node_id && n.enabled && n.allow_mic) else {
                return false;
            };
            node.mic_gain_db
        };
        // Виртуальный микрофон работает строго по сигналу активации (trigger):
        // вне диалога или для неактивного узла кадры не отправляются в ядро.
        if !self.in_dialog.load(Ordering::Acquire) {
            return true;
        }
        if self.active_dialog_node.read().unwrap().as_deref() != Some(node_id) {
            return true;
        }
        if let Some(pcm) = raw_frame.get_mut(HEADER_LEN..) {
            apply_gain_db(pcm, mic_gain_db);
        }
        self.send_core_audio(raw_frame);
        true
    }

    pub fn active_dialog_node_id(&self) -> Option<String> {
        self.active_dialog_node.read().unwrap().clone()
    }

    pub fn active_dialog_holder_info(&self) -> (Option<String>, Option<String>) {
        if !self.in_dialog.load(Ordering::Acquire) {
            return (None, None);
        }
        match self.active_dialog_node.read().unwrap().clone() {
            Some(id) => {
                let name = self.node_display_name(&id);
                (Some(id), Some(name))
            }
            None => (
                Some("station".to_string()),
                Some(self.station_name.read().unwrap().clone()),
            ),
        }
    }

    pub fn clear_dialog_stale_if_needed(&self) {
        if !self.in_dialog.load(Ordering::Acquire) {
            return;
        }
        let stale = {
            let started = *self.dialog_started_at.read().unwrap();
            let confirmed = self.dialog_confirmed.load(Ordering::Acquire);
            match started {
                Some(t) => {
                    let elapsed = t.elapsed();
                    (!confirmed && elapsed > TRIGGER_CONFIRM_TTL) || elapsed > DIALOG_MAX_TTL
                }
                None => true,
            }
        };
        if stale {
            eprintln!("audio-bridge: clearing stale dialog lock");
            self.force_end_dialog(true);
        }
    }

    pub fn force_end_dialog(&self, broadcast: bool) {
        let was_active = self.in_dialog.swap(false, Ordering::AcqRel);
        let had_owner = self.active_dialog_node.write().unwrap().take().is_some();
        self.dialog_confirmed.store(false, Ordering::Release);
        *self.dialog_started_at.write().unwrap() = None;
        *self.dialog_target.write().unwrap() = None;
        *self.mic_origin.write().unwrap() = None;
        self.dialog_generation.fetch_add(1, Ordering::AcqRel);
        if broadcast && (was_active || had_owner) {
            self.broadcast_text_all(
                &json!({
                    "type": "state",
                    "dialog": "ended",
                    "busy": false,
                    "active_node_id": Value::Null,
                    "by_name": Value::Null,
                })
                .to_string(),
            );
        }
    }

    pub fn rollback_failed_trigger(&self, node_id: &str, dlg_gen: u64, err: String) {
        let should_reset = self.dialog_generation.load(Ordering::Acquire) == dlg_gen
            && !self.dialog_confirmed.load(Ordering::Acquire)
            && self.active_dialog_node.read().unwrap().as_deref() == Some(node_id);
        if should_reset {
            self.force_end_dialog(true);
            if !node_id.is_empty() {
                self.send_text_to(
                    node_id,
                    json!({"type": "error", "message": err}).to_string(),
                );
            }
        }
    }

    pub fn mic_status_for(&self, node_id: &str) -> Value {
        self.clear_dialog_stale_if_needed();
        let in_dialog = self.in_dialog.load(Ordering::Acquire);
        let (active_id, by_name) = self.active_dialog_holder_info();
        let busy_by_other = in_dialog && active_id.as_deref() != Some(node_id);
        json!({
            "type": "mic_status",
            "available": !busy_by_other,
            "busy": busy_by_other,
            "in_dialog": in_dialog,
            "active_node_id": active_id,
            "by_name": by_name,
        })
    }

    fn node_display_name(&self, node_id: &str) -> String {
        self.nodes
            .read()
            .unwrap()
            .iter()
            .find(|n| n.id == node_id)
            .map(|n| n.name.clone())
            .unwrap_or_else(|| node_id.to_string())
    }

    fn send_busy(&self, requester_id: &str, holder_id: &str, holder_name: &str, msg: String) {
        self.send_text_to(
            requester_id,
            json!({
                "type": "busy",
                "reason": "dialog_active",
                "by_node_id": holder_id,
                "by_name": holder_name,
                "message": msg,
            })
            .to_string(),
        );
    }

    pub fn record_trigger_origin(&self, node_id: &str, explicit: Option<ReplyTarget>) -> Option<OutputTarget> {
        self.clear_dialog_stale_if_needed();
        let fallback = {
            let nodes = self.nodes.read().unwrap();
            let node = nodes.iter().find(|n| n.id == node_id && n.enabled && n.allow_mic)?;
            self.peers
                .read()
                .unwrap()
                .get(node_id)
                .and_then(|p| p.reply_override.clone())
                .unwrap_or_else(|| node.default_reply.clone())
        };
        if self.core_tx.read().unwrap().is_none() {
            self.send_text_to(
                node_id,
                json!({"type": "error", "message": "Нет связи с ядром колонки."}).to_string(),
            );
            return None;
        }
        let dlg_gen: u64;
        let busy_holder: Option<(String, String)> = {
            let mut active = self.active_dialog_node.write().unwrap();
            if self.in_dialog.load(Ordering::Acquire) && active.as_deref() != Some(node_id) {
                let (by_id, by_name) = match active.clone() {
                    Some(other_id) => {
                        let name = self.node_display_name(&other_id);
                        (other_id, name)
                    }
                    None => (
                        "station".to_string(),
                        self.station_name.read().unwrap().clone(),
                    ),
                };
                dlg_gen = 0;
                Some((by_id, by_name))
            } else {
                *active = Some(node_id.to_string());
                self.dialog_confirmed.store(false, Ordering::Release);
                *self.dialog_started_at.write().unwrap() = Some(Instant::now());
                dlg_gen = self.dialog_generation.fetch_add(1, Ordering::AcqRel).wrapping_add(1);
                self.in_dialog.store(true, Ordering::Release);
                None
            }
        };
        if let Some((by_id, by_name)) = busy_holder {
            self.send_busy(
                node_id,
                &by_id,
                &by_name,
                format!("Микрофон сейчас занят («{by_name}»)."),
            );
            return None;
        }
        let output = explicit.unwrap_or(fallback).to_output(node_id);
        *self.mic_origin.write().unwrap() = Some(MicOrigin {
            output: output.clone(),
            at: Instant::now(),
        });
        let voice_flags = self.flags_for_target(&output);
        let music_flags = self.music_route_flags();
        let _ = self.send_core_control(&json!({
            "type": "mic_route",
            "voice": voice_flags.to_json(),
            "music": music_flags.to_json(),
        }));
        if !self.send_core_control(&json!({
            "type": "trigger",
            "source": "удалённый микрофон",
            "node_id": node_id,
            "gen": dlg_gen,
        })) {
            self.rollback_failed_trigger(node_id, dlg_gen, "Не удалось отправить активацию ядру колонки.".into());
            return None;
        }
        Some(output)
    }

    pub fn in_dialog(&self) -> bool {
        self.clear_dialog_stale_if_needed();
        self.in_dialog.load(Ordering::Acquire)
    }

    pub fn music_playing(&self) -> bool {
        self.music_playing.load(Ordering::Acquire)
    }

    pub fn set_music_playing(&self, playing: bool) {
        self.music_playing.store(playing, Ordering::Release);
    }

    pub fn request_cancel(&self, node_id: &str) -> bool {
        self.clear_dialog_stale_if_needed();
        let allowed = self
            .nodes
            .read()
            .unwrap()
            .iter()
            .any(|n| n.id == node_id && n.enabled && n.allow_mic);
        if !allowed {
            return false;
        }
        {
            let active = self.active_dialog_node.read().unwrap();
            if let Some(other) = active.as_deref()
                && other != node_id
            {
                let other_id = other.to_string();
                drop(active);
                let name = self.node_display_name(&other_id);
                self.send_busy(
                    node_id,
                    &other_id,
                    &name,
                    format!("Диалог сейчас ведётся с «{name}»."),
                );
                return false;
            }
        }
        let _ = self.send_core_control(&json!({"type": "cancel", "reason": "удалённая кнопка"}));
        self.force_end_dialog(true);
        true
    }

    pub fn request_media(&self, node_id: &str, action: &str) -> bool {
        if !matches!(action, "play_pause" | "next" | "prev") {
            return false;
        }
        let allowed = {
            let nodes = self.nodes.read().unwrap();
            nodes
                .iter()
                .any(|n| n.id == node_id && n.enabled && (n.allow_speaker || n.allow_mic))
        };
        if !allowed {
            return false;
        }
        self.send_core_control(&json!({
            "type": "media",
            "action": action,
            "node_id": node_id,
        }));
        true
    }

    fn is_local_in_current_outputs(&self) -> bool {
        let sel = self.active_music_selection();
        let has_phys = self.has_physical_peers.load(Ordering::Acquire);
        let house = self.house_snapshot.read().unwrap();
        if let Some(h) = house.as_ref() {
            if h.get("is_follower").and_then(Value::as_bool).unwrap_or(false) {
                return true;
            }
            if has_phys {
                let house_local = h.get("local_active").and_then(Value::as_bool).unwrap_or(true);
                let stereo_side = h.get("stereo_side").and_then(Value::as_str).unwrap_or("off");
                let in_stereo = matches!(stereo_side, "left" | "right");
                return house_local || in_stereo;
            }
        }
        sel.local
    }

    fn ensure_local_in_output(&self) {
        if self.is_local_in_current_outputs() {
            return;
        }
        let has_house = self.has_house_snapshot();
        self.set_virtual_selection(true, false, Vec::new());
        if has_house {
            self.send_core_control(&json!({
                "type": "house_action",
                "node_id": "",
                "payload": { "target": "station" },
            }));
        }
    }

    pub fn on_dialog_start(&self, source: &str) {
        if matches!(source, "ready" | "after_reply" | "interrupt" | "resume")
            && self.in_dialog.load(Ordering::Acquire)
        {
            self.dialog_confirmed.store(true, Ordering::Release);
            *self.dialog_started_at.write().unwrap() = Some(Instant::now());
            return;
        }
        self.in_dialog.store(true, Ordering::Release);
        self.dialog_confirmed.store(true, Ordering::Release);
        *self.dialog_started_at.write().unwrap() = Some(Instant::now());
        if source != "удалённый микрофон" {
            *self.active_dialog_node.write().unwrap() = None;
            *self.mic_origin.write().unwrap() = None;
            *self.dialog_target.write().unwrap() = None;
            self.ensure_local_in_output();
            return;
        }
        let next = self.mic_origin.read().unwrap().as_ref().and_then(|m| {
            if m.at.elapsed() <= MIC_ORIGIN_TTL || source == "удалённый микрофон" {
                Some(m.output.clone())
            } else {
                None
            }
        });
        *self.dialog_target.write().unwrap() = next;
    }

    pub fn on_dialog_end(&self) {
        self.force_end_dialog(false);
    }

    pub fn on_music_from_dialog(&self) {
        self.push_core_defaults();
    }

    fn resolve_target_peers(&self, target: &OutputTarget) -> (bool, Vec<String>) {
        let nodes = self.nodes.read().unwrap();
        let peers = self.peers.read().unwrap();
        let usable = |id: &str| {
            peers.contains_key(id) && nodes.iter().any(|n| n.id == id && n.enabled && n.allow_speaker)
        };
        let all_usable = || -> Vec<String> {
            nodes
                .iter()
                .filter(|n| n.enabled && n.allow_speaker && peers.contains_key(&n.id))
                .map(|n| n.id.clone())
                .collect()
        };
        match target {
            OutputTarget::Station => (true, Vec::new()),
            OutputTarget::Node(id) => {
                if usable(id) {
                    (false, vec![id.clone()])
                } else {
                    (true, Vec::new())
                }
            }
            OutputTarget::Both(id) => {
                if usable(id) {
                    (true, vec![id.clone()])
                } else {
                    (true, Vec::new())
                }
            }
            OutputTarget::All => (true, all_usable()),
            OutputTarget::Remote => {
                let active = all_usable();
                if active.is_empty() {
                    (true, Vec::new())
                } else {
                    (false, active)
                }
            }
        }
    }

    pub fn flags_for_target(&self, target: &OutputTarget) -> CoreRouteFlags {
        let (local, remote) = self.resolve_target_peers(target);
        CoreRouteFlags { local, bridge: !remote.is_empty(), sync_timed: false }
    }

    pub fn set_media_in_node(&self, node_id: Option<String>) {
        *self.media_in_node.write().unwrap() = node_id;
    }

    pub fn media_in_node_id(&self) -> Option<String> {
        self.media_in_node.read().unwrap().clone()
    }

    pub fn ensure_speaker_audible_for_media_in(&self, sender_node_id: &str) {
        if self.is_local_in_current_outputs() {
            return;
        }
        let sel = self.active_music_selection();
        let has_phys = self.has_physical_peers.load(Ordering::Acquire);
        let house_has_active_peer = self
            .house_snapshot
            .read()
            .unwrap()
            .as_ref()
            .and_then(|h| h.get("active_peers"))
            .and_then(Value::as_array)
            .is_some_and(|a| !a.is_empty());
        let peers = self.peers.read().unwrap();
        let has_other_online_virtual = sel
            .node_ids
            .iter()
            .any(|id| id != sender_node_id && peers.contains_key(id));
        drop(peers);
        if !has_other_online_virtual && !(has_phys && house_has_active_peer) {
            self.ensure_local_in_output();
        }
    }

    pub fn forward_downstream_kind(&self, kind: StreamKind, msg: OutboundMsg) {
        let peer_ids = match kind {
            StreamKind::Music => {
                let sel = self.active_music_selection();
                let media_in_sender = self.media_in_node.read().unwrap().clone();
                let nodes = self.nodes.read().unwrap();
                let peers = self.peers.read().unwrap();
                sel.node_ids
                    .into_iter()
                    .filter(|id| {
                        media_in_sender.as_deref() != Some(id.as_str())
                            && peers.contains_key(id)
                            && nodes.iter().any(|n| n.id == *id && n.enabled && n.allow_speaker)
                    })
                    .collect::<Vec<_>>()
            }
            StreamKind::Cue => {
                let cue_target = self.settings().cue_route.to_target();
                let target = cue_target.unwrap_or_else(|| {
                    self.dialog_target
                        .read()
                        .unwrap()
                        .clone()
                        .unwrap_or_else(|| self.settings.read().unwrap().voice_route_default.clone())
                });
                self.resolve_target_peers(&target).1
            }
            StreamKind::Voice => {
                let target = self
                    .dialog_target
                    .read()
                    .unwrap()
                    .clone()
                    .unwrap_or_else(|| self.settings.read().unwrap().voice_route_default.clone());
                self.resolve_target_peers(&target).1
            }
        };
        if peer_ids.is_empty() {
            return;
        }
        let node_gains: HashMap<String, i32> = {
            let nodes = self.nodes.read().unwrap();
            nodes.iter().map(|n| (n.id.clone(), n.gain_db)).collect()
        };
        let peers = self.peers.read().unwrap();
        for id in &peer_ids {
            if let Some(peer) = peers.get(id) {
                let db = node_gains.get(id).copied().unwrap_or(0);
                let out_msg = match &msg {
                    OutboundMsg::Binary(bytes) if db != 0 => {
                        if let Some(hlen) = audio_frame_header_len(bytes) {
                            let mut scaled = bytes.clone();
                            apply_gain_db(&mut scaled[hlen..], db);
                            OutboundMsg::Binary(scaled)
                        } else {
                            msg.clone()
                        }
                    }
                    _ => msg.clone(),
                };
                let _ = peer.tx.try_send(out_msg);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn map_of(v: Value) -> Map<String, Value> {
        v.as_object().cloned().unwrap()
    }

    #[test]
    fn frame_codec_validation() {
        let pcm: Vec<u8> = (0i16..160).flat_map(|s| s.to_le_bytes()).collect();
        let mut raw = vec![KIND_MIC, MIC_FLAG_SELF, 1, 0];
        raw.extend_from_slice(&16000u16.to_le_bytes());
        raw.extend_from_slice(&7u16.to_le_bytes());
        raw.extend_from_slice(&pcm);
        let f = decode_frame(&raw).unwrap();
        assert_eq!(f.kind, KIND_MIC);
        assert_eq!(f.rate, 16000);
        assert_eq!(f.seq, 7);
        assert!(decode_frame(&raw[..HEADER_LEN]).is_none());
        assert!(decode_frame(&raw[..raw.len() - 1]).is_none());
    }

    #[test]
    fn per_node_output_gain_scales_pcm_and_preserves_headers() {
        let hub = Hub::new(PluginSettings::default());
        hub.sync_nodes_from_settings(&map_of(json!({
            "nodes": [
                {"name": "Тихая", "token": "tok-quiet-1234", "enabled": true, "gain_db": -6},
                {"name": "Громкая", "token": "tok-loud-5678", "enabled": true, "gain_db": 6}
            ]
        })));
        let quiet = hub.authenticate("tok-quiet-1234").unwrap();
        let loud = hub.authenticate("tok-loud-5678").unwrap();
        let mut p_quiet = hub.register_peer(&quiet.id, "127.0.0.1".into());
        let mut p_loud = hub.register_peer(&loud.id, "127.0.0.1".into());
        hub.set_virtual_selection(false, false, vec![quiet.id.clone(), loud.id.clone()]);
        while p_quiet.rx.try_recv().is_ok() {}
        while p_loud.rx.try_recv().is_ok() {}

        // 16-byte timestamped music frame
        let mut frame = vec![KIND_MUSIC, FLAG_TIMESTAMPED, 2, 0, 0x80, 0xbb, 1, 0];
        frame.extend_from_slice(&12345678i64.to_le_bytes());
        frame.extend_from_slice(&1000i16.to_le_bytes());
        frame.extend_from_slice(&(-1000i16).to_le_bytes());
        let hdr = frame[..TS_HEADER_LEN].to_vec();

        hub.forward_downstream_kind(StreamKind::Music, OutboundMsg::Binary(frame.clone()));

        let OutboundMsg::Binary(q_out) = p_quiet.rx.try_recv().unwrap() else { panic!("expected binary") };
        let OutboundMsg::Binary(l_out) = p_loud.rx.try_recv().unwrap() else { panic!("expected binary") };
        assert_eq!(&q_out[..TS_HEADER_LEN], hdr.as_slice());
        assert_eq!(&l_out[..TS_HEADER_LEN], hdr.as_slice());
        let q_sample = i16::from_le_bytes([q_out[TS_HEADER_LEN], q_out[TS_HEADER_LEN + 1]]);
        let l_sample = i16::from_le_bytes([l_out[TS_HEADER_LEN], l_out[TS_HEADER_LEN + 1]]);
        assert!(q_sample < 600 && q_sample > 450, "got {q_sample}");
        assert!(l_sample > 1900 && l_sample < 2100, "got {l_sample}");

        // 8-byte non-timestamped voice frame
        let mut vframe = vec![KIND_VOICE, 0, 1, 0, 0x80, 0x3e, 2, 0];
        vframe.extend_from_slice(&2000i16.to_le_bytes());
        assert_eq!(audio_frame_header_len(&vframe), Some(HEADER_LEN));
        assert_eq!(audio_frame_header_len(&frame), Some(TS_HEADER_LEN));

        hub.unregister_peer(&p_quiet);
        hub.unregister_peer(&p_loud);
    }

    #[test]
    fn concurrent_trigger_returns_busy_and_releases_on_end() {
        let hub = Hub::new(PluginSettings::default());
        hub.set_station_name("Зал");
        hub.sync_nodes_from_settings(&map_of(json!({
            "nodes": [
                {"name": "ПК", "token": "tok-pc-busy-1234", "enabled": true},
                {"name": "Ноут", "token": "tok-lt-busy-5678", "enabled": true}
            ]
        })));
        let pc = hub.authenticate("tok-pc-busy-1234").unwrap();
        let lt = hub.authenticate("tok-lt-busy-5678").unwrap();
        let (core_tx, mut core_rx) = mpsc::channel(64);
        hub.set_core_tx(Some(core_tx));
        let p_pc = hub.register_peer(&pc.id, "127.0.0.1".into());
        let mut p_lt = hub.register_peer(&lt.id, "127.0.0.1".into());
        while p_lt.rx.try_recv().is_ok() {}

        assert_eq!(hub.mic_status_for(&lt.id)["available"], true);
        assert!(hub.record_trigger_origin(&pc.id, None).is_some());
        assert_eq!(hub.active_dialog_node_id().as_deref(), Some(pc.id.as_str()));
        let st_pc = hub.mic_status_for(&pc.id);
        let st_lt = hub.mic_status_for(&lt.id);
        assert_eq!(st_pc["available"], true);
        assert_eq!(st_pc["busy"], false);
        assert_eq!(st_lt["available"], false);
        assert_eq!(st_lt["busy"], true);
        assert_eq!(st_lt["active_node_id"], pc.id);
        assert_eq!(st_lt["by_name"], "ПК");

        // Second node cannot steal active dialog or cancel it.
        assert!(hub.record_trigger_origin(&lt.id, None).is_none());
        assert_eq!(hub.active_dialog_node_id().as_deref(), Some(pc.id.as_str()));
        let OutboundMsg::Text(busy_json) = p_lt.rx.try_recv().unwrap() else { panic!("expected text") };
        let v: Value = serde_json::from_str(&busy_json).unwrap();
        assert_eq!(v["type"], "busy");
        assert_eq!(v["reason"], "dialog_active");
        assert_eq!(v["by_node_id"], pc.id);

        assert!(!hub.request_cancel(&lt.id));
        assert_eq!(hub.active_dialog_node_id().as_deref(), Some(pc.id.as_str()));
        let OutboundMsg::Text(cancel_busy) = p_lt.rx.try_recv().unwrap() else { panic!("expected text") };
        let vc: Value = serde_json::from_str(&cancel_busy).unwrap();
        assert_eq!(vc["type"], "busy");

        // After dialog ends, second node can trigger cleanly.
        hub.on_dialog_end();
        assert!(hub.active_dialog_node_id().is_none());
        assert_eq!(hub.mic_status_for(&lt.id)["available"], true);
        assert!(hub.record_trigger_origin(&lt.id, None).is_some());
        assert_eq!(hub.active_dialog_node_id().as_deref(), Some(lt.id.as_str()));

        // Cancel immediately clears both owner and in_dialog so next node is never stuck.
        assert!(hub.request_cancel(&lt.id));
        assert!(!hub.in_dialog());
        assert!(hub.active_dialog_node_id().is_none());
        assert_eq!(hub.mic_status_for(&pc.id)["available"], true);

        // Failed RPC rollback clears lock without blocking other nodes.
        assert!(hub.record_trigger_origin(&pc.id, None).is_some());
        let dlg_gen = hub.dialog_generation.load(Ordering::Acquire);
        hub.rollback_failed_trigger(&pc.id, dlg_gen, "core error".into());
        assert!(!hub.in_dialog());
        assert!(hub.active_dialog_node_id().is_none());
        assert_eq!(hub.mic_status_for(&lt.id)["available"], true);

        // Disconnect of active dialog holder clears in_dialog immediately.
        assert!(hub.record_trigger_origin(&pc.id, None).is_some());
        hub.unregister_peer(&p_pc);
        assert!(!hub.in_dialog());
        assert!(hub.active_dialog_node_id().is_none());
        assert_eq!(hub.mic_status_for(&lt.id)["available"], true);

        // Core disconnect clears any stuck dialog lock.
        while core_rx.try_recv().is_ok() {}
        assert!(hub.record_trigger_origin(&lt.id, None).is_some());
        hub.set_core_tx(None);
        assert!(!hub.in_dialog());
        assert!(hub.active_dialog_node_id().is_none());

        hub.unregister_peer(&p_lt);
    }

    #[test]
    fn virtual_only_multiselect_sync_flags_and_delay_live() {
        let hub = Hub::new(PluginSettings::default());
        assert!(hub.set_station_name("Гостиная"));
        hub.sync_nodes_from_settings(&map_of(json!({
            "nodes": [
                {"name": "Компьютер", "token": "tok-pc-online-123", "enabled": true, "delay_ms": 0},
                {"name": "Спальня", "token": "tok-bed-online-456", "enabled": true, "delay_ms": 20}
            ]
        })));
        let pc = hub.authenticate("tok-pc-online-123").unwrap();
        let bed = hub.authenticate("tok-bed-online-456").unwrap();
        let mut p_pc = hub.register_peer(&pc.id, "127.0.0.1".into());
        while p_pc.rx.try_recv().is_ok() {}

        let snap0 = hub.outputs_snapshot();
        assert_eq!(snap0["local_name"], "Гостиная");
        assert_eq!(snap0["online_count"], 2);
        assert_eq!(snap0["outputs"].as_array().unwrap().len(), 3);
        assert_eq!(snap0["has_house"], false);

        // Passthrough from core merges physical stereo pair + virtual nodes.
        hub.set_house_snapshot(Some(json!({
            "local_name": "Зал",
            "local_active": true,
            "is_follower": false,
            "lead_name": null,
            "stereo_side": "left",
            "stereo_partner_id": "p1",
            "sync_volume": true,
            "can_stereo": true,
            "active_peers": ["p1"],
            "peers": [
                { "id": "p1", "name": "Спальня", "online": true, "active": true }
            ]
        })));
        let merged = hub.outputs_snapshot();
        assert_eq!(merged["has_house"], true);
        assert_eq!(merged["stereo_side"], "left");
        assert_eq!(merged["stereo_partner_id"], "p1");
        assert_eq!(merged["sync_volume"], true);
        assert_eq!(merged["active_label"], "Зал + Спальня · L/R");
        let outs = merged["outputs"].as_array().unwrap();
        assert_eq!(outs[0]["channel"], "L");
        assert_eq!(outs[1]["channel"], "R");
        assert_eq!(outs[2]["group"], "virtual");

        // Solo virtual -> sync_timed false (0 ms latency).
        hub.set_virtual_selection(false, false, vec![pc.id.clone()]);
        assert!(!hub.music_route_flags().sync_timed);

        // Local + virtual -> sync_timed true.
        hub.set_virtual_selection(true, false, vec![pc.id.clone()]);
        assert!(hub.music_route_flags().sync_timed);

        // Remote-only virtual WITH physical house peer -> sync_timed true.
        hub.set_virtual_selection(false, true, vec![pc.id.clone()]);
        assert!(hub.music_route_flags().sync_timed);

        // 2 virtual nodes -> sync_timed true.
        let _p_bed = hub.register_peer(&bed.id, "127.0.0.2".into());
        hub.set_virtual_selection(false, false, vec![pc.id.clone(), bed.id.clone()]);
        assert!(hub.music_route_flags().sync_timed);

        // Updating delay_ms sends sync_config without disconnecting.
        hub.sync_nodes_from_settings(&map_of(json!({
            "nodes": [
                {"name": "Компьютер", "token": "tok-pc-online-123", "enabled": true, "delay_ms": -10},
                {"name": "Спальня", "token": "tok-bed-online-456", "enabled": true, "delay_ms": 20}
            ]
        })));
        assert!(!*p_pc.cancel.borrow());
        let mut got_sync_cfg = false;
        while let Ok(msg) = p_pc.rx.try_recv() {
            if let OutboundMsg::Text(t) = msg
                && t.contains("\"sync_config\"")
                && t.contains("-10")
            {
                got_sync_cfg = true;
            }
        }
        assert!(got_sync_cfg);

        // Physical house ids are rejected cleanly by virtual-only planner.
        assert!(hub.plan_virtual_request(&json!({"toggle": "house:abc"}), None).is_err());

        // Unified voice tool planner resolves physical house speakers ("Спальня" / "в спальню"),
        // virtual nodes ("ПК"), combinations, and "везде".
        let (ids_bed, msg_bed) = hub.plan_merged_voice_tool("set", "в спальню").unwrap();
        assert_eq!(ids_bed, vec!["house:p1"]);
        assert!(msg_bed.contains("Спальня"));
        let (ids_other, _) = hub.plan_merged_voice_tool("set", "другую колонку").unwrap();
        assert_eq!(ids_other, vec!["house:p1"]);
        let (ids_combo, _) = hub.plan_merged_voice_tool("set", "спальня и пк").unwrap();
        assert_eq!(ids_combo, vec!["house:p1".to_string(), format!("node:{}", pc.id)]);
        let (ids_all, msg_all) = hub.plan_merged_voice_tool("set", "везде").unwrap();
        assert_eq!(ids_all.len(), 4);
        assert!(msg_all.contains("всех колонках"));
        assert!(hub.plan_merged_voice_tool("set", "гараж").unwrap_err().contains("Спальня"));

        // Loud virtual mic frames do NOT trigger dialog or forward audio without explicit trigger.
        let (core_tx, mut core_rx) = mpsc::channel::<(u8, Vec<u8>)>(16);
        hub.set_core_tx(Some(core_tx));
        *hub.mic_origin.write().unwrap() = None;
        let mut loud = vec![0u8; HEADER_LEN + 320];
        loud[0] = KIND_MIC;
        for chunk in loud[HEADER_LEN..].chunks_exact_mut(2) {
            chunk.copy_from_slice(&10000i16.to_le_bytes());
        }
        assert!(hub.on_mic_frame(&pc.id, MIC_FLAG_SELF, loud.clone()));
        assert!(hub.mic_origin.read().unwrap().is_none());
        assert!(hub.active_dialog_node.read().unwrap().is_none());
        assert!(!hub.in_dialog());
        assert!(core_rx.try_recv().is_err());

        // After explicit trigger from PC, only PC frames are forwarded until dialog end.
        assert!(hub.record_trigger_origin(&pc.id, None).is_some());
        assert!(hub.in_dialog());
        assert_eq!(hub.active_dialog_node.read().unwrap().as_deref(), Some(pc.id.as_str()));
        while core_rx.try_recv().is_ok() {}
        assert!(hub.on_mic_frame(&bed.id, MIC_FLAG_SELF, loud.clone()));
        assert!(core_rx.try_recv().is_err());
        assert!(hub.on_mic_frame(&pc.id, MIC_FLAG_SELF, loud.clone()));
        assert!(core_rx.try_recv().is_ok());

        // Continuation events within the same dialog keep active node and dialog target.
        hub.on_dialog_start("удалённый микрофон");
        for cont in ["ready", "after_reply", "interrupt", "resume"] {
            hub.on_dialog_start(cont);
            assert!(hub.in_dialog());
            assert_eq!(hub.active_dialog_node.read().unwrap().as_deref(), Some(pc.id.as_str()));
            assert!(hub.dialog_target.read().unwrap().is_some(), "dialog_target wiped on {cont}");
        }

        // Cue routing dropdown maps to core defaults and downstream forwarding independently.
        assert_eq!(CueRoute::parse("Вслед за диалогом"), Some(CueRoute::FollowVoice));
        assert_eq!(CueRoute::parse("Как голос"), Some(CueRoute::FollowVoice));
        assert_eq!(CueRoute::parse("Только на колонке"), Some(CueRoute::Station));
        assert_eq!(CueRoute::parse("Колонка + виртуальные"), Some(CueRoute::All));
        assert_eq!(CueRoute::parse("Только виртуальные"), Some(CueRoute::Remote));
        assert_eq!(CueRoute::parse("На всех устройствах"), Some(CueRoute::All));
        assert_eq!(CueRoute::parse("Только на подключённых"), Some(CueRoute::Remote));

        let mut cue_map = Map::new();
        cue_map.insert("cue_route".into(), json!("Только на колонке"));
        hub.update_settings(PluginSettings::from_map(&cue_map));
        let mut saw_station_cue = false;
        while let Ok((mt, payload)) = core_rx.try_recv() {
            if mt == MSG_CONTROL {
                let ev: Value = serde_json::from_slice(&payload).unwrap();
                if ev["type"] == "defaults" && ev["cue"] == json!({"local": true, "bridge": false, "sync_timed": false}) {
                    saw_station_cue = true;
                }
            }
        }
        assert!(saw_station_cue, "defaults must include explicit station cue route");

        let mut follow_map = Map::new();
        follow_map.insert("cue_route".into(), json!("Вслед за диалогом"));
        hub.update_settings(PluginSettings::from_map(&follow_map));
        let mut saw_null_cue = false;
        while let Ok((mt, payload)) = core_rx.try_recv() {
            if mt == MSG_CONTROL {
                let ev: Value = serde_json::from_slice(&payload).unwrap();
                if ev["type"] == "defaults" && ev.get("cue") == Some(&Value::Null) {
                    saw_null_cue = true;
                }
            }
        }
        assert!(saw_null_cue, "defaults must send cue=null when switching back to follow voice");

        // Dialog end clears active node and stops forwarding.
        hub.on_dialog_end();
        assert!(!hub.in_dialog());
        assert!(hub.active_dialog_node.read().unwrap().is_none());
        assert!(hub.on_mic_frame(&pc.id, MIC_FLAG_SELF, loud.clone()));
        assert!(core_rx.try_recv().is_err());

        // Physical dialog clears any stale active_dialog_node so virtual mic cannot bleed in,
        // and switches output back to local speaker if local was not in current outputs.
        hub.set_virtual_selection(false, false, vec![pc.id.clone()]);
        assert!(hub.record_trigger_origin(&pc.id, None).is_some());
        while core_rx.try_recv().is_ok() {}
        hub.on_dialog_start("Джарвис");
        assert!(hub.active_dialog_node.read().unwrap().is_none());
        assert!(hub.active_music_selection().local);
        let mut saw_station_house = false;
        while let Ok((kind, buf)) = core_rx.try_recv() {
            if kind == MSG_CONTROL
                && let Ok(v) = serde_json::from_slice::<Value>(&buf)
                && v["type"] == "house_action"
                && v["payload"]["target"] == "station"
            {
                saw_station_house = true;
            }
        }
        assert!(saw_station_house);
        assert!(hub.on_mic_frame(&pc.id, MIC_FLAG_SELF, loud));
        assert!(core_rx.try_recv().is_err());
        hub.on_dialog_end();

        // Physical dialog does NOT break an active stereo pair where local speaker is included.
        hub.set_house_snapshot(Some(json!({
            "local_name": "Гостиная",
            "local_active": true,
            "is_follower": false,
            "stereo_side": "left",
            "active_peers": ["p1"],
            "peers": [{"id": "p1", "name": "Спальня", "online": true, "active": true}],
        })));
        hub.set_virtual_selection(true, true, vec![]);
        while core_rx.try_recv().is_ok() {}
        hub.on_dialog_start("Джарвис");
        let mut saw_stereo_break = false;
        while let Ok((kind, buf)) = core_rx.try_recv() {
            if kind == MSG_CONTROL
                && let Ok(v) = serde_json::from_slice::<Value>(&buf)
                && v["type"] == "house_action"
            {
                saw_stereo_break = true;
            }
        }
        assert!(!saw_stereo_break);
        hub.on_dialog_end();

        // Physical dialog DOES switch back to local when only remote physical speaker is active.
        hub.set_house_snapshot(Some(json!({
            "local_name": "Гостиная",
            "local_active": false,
            "is_follower": false,
            "stereo_side": "off",
            "active_peers": ["p1"],
            "peers": [{"id": "p1", "name": "Спальня", "online": true, "active": true}],
        })));
        hub.set_virtual_selection(false, true, vec![]);
        while core_rx.try_recv().is_ok() {}
        hub.on_dialog_start("Джарвис");
        assert!(hub.active_music_selection().local);
        let mut saw_remote_return = false;
        while let Ok((kind, buf)) = core_rx.try_recv() {
            if kind == MSG_CONTROL
                && let Ok(v) = serde_json::from_slice::<Value>(&buf)
                && v["type"] == "house_action"
                && v["payload"]["target"] == "station"
            {
                saw_remote_return = true;
            }
        }
        assert!(saw_remote_return);
        hub.on_dialog_end();

        // Restore default house snapshot with local active.
        hub.set_house_snapshot(Some(json!({
            "local_name": "Гостиная",
            "local_active": true,
            "is_follower": false,
            "stereo_side": "off",
            "active_peers": [],
            "peers": [{"id": "p1", "name": "Спальня", "online": true, "active": false}],
        })));

        // Media play_pause forwards the command without hijacking music output.
        hub.set_virtual_selection(true, true, vec![]);
        hub.set_music_playing(false);
        while core_rx.try_recv().is_ok() {}
        assert!(hub.request_media(&pc.id, "play_pause"));
        assert!(hub.active_music_selection().local);
        let mut saw_house = false;
        let mut saw_media_node = false;
        while let Ok((kind, buf)) = core_rx.try_recv() {
            if kind == MSG_CONTROL
                && let Ok(v) = serde_json::from_slice::<Value>(&buf)
            {
                if v["type"] == "house_action" {
                    saw_house = true;
                }
                if v["type"] == "media" && v["action"] == "play_pause" && v["node_id"] == pc.id {
                    saw_media_node = true;
                }
            }
        }
        assert!(!saw_house);
        assert!(saw_media_node);

        // Trigger on a virtual node routes voice replies via mic_route without changing music output.
        let _p_bed = hub.register_peer(&bed.id, "127.0.0.1".into());
        hub.set_virtual_selection(true, false, vec![]);
        while core_rx.try_recv().is_ok() {}
        assert!(hub.record_trigger_origin(&pc.id, None).is_some());
        assert!(hub.active_music_selection().local);
        let mut saw_trig_house = false;
        let mut saw_trig_voice_bridge = false;
        while let Ok((kind, buf)) = core_rx.try_recv() {
            if kind == MSG_CONTROL
                && let Ok(v) = serde_json::from_slice::<Value>(&buf)
            {
                if v["type"] == "house_action" {
                    saw_trig_house = true;
                }
                if v["type"] == "mic_route"
                    && v["voice"]["bridge"] == true
                    && v["music"]["local"] == true
                    && v["music"]["bridge"] == false
                {
                    saw_trig_voice_bridge = true;
                }
            }
        }
        assert!(!saw_trig_house);
        assert!(saw_trig_voice_bridge);
        hub.on_dialog_end();

        // Trigger on another virtual node also leaves music output untouched.
        while core_rx.try_recv().is_ok() {}
        assert!(hub.record_trigger_origin(&bed.id, None).is_some());
        assert!(hub.active_music_selection().local);
        hub.on_dialog_end();
        hub.unregister_peer(&_p_bed);

        hub.set_core_tx(None);

        // Disconnect falls back to local Гостиная.
        hub.set_virtual_selection(false, false, vec![pc.id.clone()]);
        hub.unregister_peer(&p_pc);
        assert!(hub.active_music_selection().local);
        assert!(hub.active_music_selection().node_ids.is_empty());
    }

    #[test]
    fn parse_node_icon_maps_ru_and_en_values() {
        assert_eq!(parse_node_icon("Телефон"), "phone");
        assert_eq!(parse_node_icon("phone"), "phone");
        assert_eq!(parse_node_icon("Ноутбук"), "laptop");
        assert_eq!(parse_node_icon("Планшет"), "tablet");
        assert_eq!(parse_node_icon("Наушники"), "headphones");
        assert_eq!(parse_node_icon("Телевизор"), "tv");
        assert_eq!(parse_node_icon("Колонка"), "speaker");
        assert_eq!(parse_node_icon("Компьютер"), "pc");
        assert_eq!(parse_node_icon("unknown"), "pc");
    }

    #[test]
    fn outputs_snapshot_applies_output_order_and_models() {
        let hub = Hub::new(PluginSettings::default());
        hub.sync_nodes_from_settings(&map_of(json!({
            "nodes": [
                {"name": "ПК", "token": "tok-pc-order-123", "enabled": true, "icon": "pc"},
                {"name": "Телефон", "token": "tok-ph-order-456", "enabled": true, "icon": "phone"}
            ]
        })));
        let pc = hub.authenticate("tok-pc-order-123").unwrap();
        let ph = hub.authenticate("tok-ph-order-456").unwrap();
        let _p_pc = hub.register_peer(&pc.id, "127.0.0.1".into());
        let _p_ph = hub.register_peer(&ph.id, "127.0.0.2".into());
        let id_pc = format!("node:{}", pc.id);
        let id_ph = format!("node:{}", ph.id);
        let want_order = vec!["house:s2".to_string(), "station".to_string(), id_ph.clone(), id_pc.clone()];
        hub.set_house_snapshot(Some(json!({
            "local_name": "Гостиная",
            "model": "midi",
            "local_active": true,
            "output_order": want_order,
            "peers": [
                { "id": "s2", "name": "Спальня", "model": "mini3pro", "online": true, "active": false }
            ],
        })));
        let snap = hub.outputs_snapshot();
        let ids: Vec<&str> = snap["outputs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|o| o["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, vec!["house:s2", "station", id_ph.as_str(), id_pc.as_str()]);
        assert_eq!(snap["outputs"][0]["model"], "mini3pro");
        assert_eq!(snap["outputs"][1]["model"], "midi");
        assert_eq!(snap["output_order"], json!(want_order));
    }

    #[test]
    fn media_in_frame_setting_and_echo_loop_guard() {
        let settings_default = PluginSettings::from_map(&Map::new());
        assert!(!settings_default.allow_media_in);
        let settings_on = PluginSettings::from_map(&map_of(json!({"allow_media_in": true})));
        assert!(settings_on.allow_media_in);

        // 48 kHz stereo 20 ms frame (3840 bytes) with KIND_MEDIA_IN = 0x11
        let mut raw = vec![0u8; HEADER_LEN + 3840];
        raw[0] = KIND_MEDIA_IN;
        raw[2] = 2;
        raw[4..6].copy_from_slice(&48000u16.to_le_bytes());
        raw[6..8].copy_from_slice(&7u16.to_le_bytes());
        let decoded = decode_frame(&raw).expect("valid KIND_MEDIA_IN frame");
        assert_eq!(decoded.kind, KIND_MEDIA_IN);
        assert_eq!(decoded.channels, 2);
        assert_eq!(decoded.rate, 48000);
        assert_eq!(decoded.seq, 7);
        assert_eq!(decoded.pcm.len(), 3840);

        // Echo guard: sender node must NOT receive StreamKind::Music back while streaming.
        let hub = Hub::new(settings_on);
        hub.sync_nodes_from_settings(&map_of(json!({
            "nodes": [
                {"name": "ПК", "token": "tok-pc-media-1234", "enabled": true},
                {"name": "Ноут", "token": "tok-lt-media-5678", "enabled": true}
            ]
        })));
        let pc = hub.authenticate("tok-pc-media-1234").unwrap();
        let lt = hub.authenticate("tok-lt-media-5678").unwrap();
        let mut p_pc = hub.register_peer(&pc.id, "127.0.0.1".into());
        let mut p_lt = hub.register_peer(&lt.id, "127.0.0.2".into());
        while p_pc.rx.try_recv().is_ok() {}
        while p_lt.rx.try_recv().is_ok() {}

        hub.set_virtual_selection(false, false, vec![pc.id.clone(), lt.id.clone()]);
        while p_pc.rx.try_recv().is_ok() {}
        while p_lt.rx.try_recv().is_ok() {}
        hub.set_media_in_node(Some(pc.id.clone()));
        hub.forward_downstream_kind(StreamKind::Music, OutboundMsg::Binary(vec![KIND_MUSIC, 0, 2, 0, 0x80, 0xbb, 0, 0, 1, 2, 3, 4]));
        assert!(p_pc.rx.try_recv().is_err(), "sender must not receive music back");
        assert!(matches!(p_lt.rx.try_recv(), Ok(OutboundMsg::Binary(_))), "other virtual node still receives music");

        // When only sender node was selected as output, ensure_speaker_audible_for_media_in restores local speaker.
        hub.set_media_in_node(None);
        hub.set_virtual_selection(false, false, vec![pc.id.clone()]);
        assert!(!hub.is_local_in_current_outputs());
        hub.ensure_speaker_audible_for_media_in(&pc.id);
        assert!(hub.is_local_in_current_outputs());

        hub.unregister_peer(&p_pc);
        hub.unregister_peer(&p_lt);
    }
}
