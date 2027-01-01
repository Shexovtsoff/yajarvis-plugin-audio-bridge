//! Приём живого стереопотока PCM от клиентов `audio-bridge` (`KIND_MEDIA_IN = 0x11`)
//! и воспроизведение через штатный контракт музыкального плагина YaJarvis (`music.pcm` + `music.state`).

use crate::hub::Hub;
use base64::{Engine, engine::general_purpose::STANDARD as B64};
use jarvis_plugin_sdk::{Value, json, process::HostLink};
use std::{
    path::{Path, PathBuf},
    process::Stdio,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{io::AsyncWriteExt, sync::mpsc};

const OUT_RATE: usize = 48_000;
const CHANNELS: usize = 2;
const FRAME_SAMPLES: usize = 960; // 20 мс @ 48 кГц
const FRAME_BYTES: usize = FRAME_SAMPLES * CHANNELS * 2; // 3840 байт
const BYTES_PER_SEC: f64 = (OUT_RATE * CHANNELS * 2) as f64;
const STREAM_QUEUE_CAP: usize = 32;
const BACKLOG_HIGH_WATER: usize = 12;
const BACKLOG_TRIM_TO: usize = 4;
const IDLE_TIMEOUT: Duration = Duration::from_secs(15);
const STATE_HEARTBEAT: Duration = Duration::from_secs(2);

pub struct MediaChunk {
    pub rate: u16,
    pub channels: u8,
    pub pcm: Vec<u8>,
}

struct MediaState {
    active: bool,
    node_id: String,
    node_name: String,
    title: String,
    artist: String,
    pos: f64,
    error: String,
    generation: u64,
    tx: Option<mpsc::Sender<MediaChunk>>,
    cancel: Option<Arc<AtomicBool>>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl Default for MediaState {
    fn default() -> Self {
        Self {
            active: false,
            node_id: String::new(),
            node_name: String::new(),
            title: String::new(),
            artist: String::new(),
            pos: 0.0,
            error: String::new(),
            generation: 0,
            tx: None,
            cancel: None,
            task: None,
        }
    }
}

fn mini1_helper(data: &Path) -> Option<PathBuf> {
    data.ancestors()
        .skip(1)
        .map(|dir| dir.join("mini1-pcm"))
        .chain([PathBuf::from("/data/opt/jarvisd/mini1-pcm")])
        .find(|path| path.is_file())
}

fn downmix(data: &[u8], out: &mut Vec<u8>) {
    out.clear();
    for frame in data.chunks_exact(4) {
        let left = i16::from_le_bytes([frame[0], frame[1]]) as i32;
        let right = i16::from_le_bytes([frame[2], frame[3]]) as i32;
        out.extend_from_slice(&(((left + right) / 2) as i16).to_le_bytes());
    }
}

fn output_command(helper: Option<&Path>, device: Option<&str>) -> tokio::process::Command {
    let path_env = "/opt/sbin:/opt/bin:/usr/sbin:/usr/bin:/sbin:/bin";
    match (device, helper) {
        (Some(dev), _) => {
            let aplay = if Path::new("/usr/bin/aplay").exists() {
                "/usr/bin/aplay"
            } else {
                "aplay"
            };
            let mut cmd = tokio::process::Command::new(aplay);
            cmd.env("PATH", path_env).args([
                "-q", "-D", dev, "-t", "raw", "-f", "S16_LE", "-r", "48000", "-c", "2",
            ]);
            cmd
        }
        (None, Some(helper)) => {
            let mut cmd = tokio::process::Command::new(helper);
            cmd.env("PATH", path_env)
                .env("LD_LIBRARY_PATH", "/system/vendor/quasar/libs")
                .arg("48000");
            cmd
        }
        (None, None) => {
            let aplay = if Path::new("/usr/bin/aplay").exists() {
                "/usr/bin/aplay"
            } else {
                "aplay"
            };
            let mut cmd = tokio::process::Command::new(aplay);
            cmd.env("PATH", path_env).args([
                "-q", "-D", "default", "-t", "raw", "-f", "S16_LE", "-r", "48000", "-c", "2",
            ]);
            cmd
        }
    }
}

struct Aplay(Option<tokio::process::Child>);

impl Drop for Aplay {
    fn drop(&mut self) {
        let Some(mut child) = self.0.take() else {
            return;
        };
        if child.id().is_none() {
            return;
        }
        // Корректно закрываем ALSA dmix через SIGINT (как в радио-плагине),
        // чтобы SIGKILL не оставил зависший IPC-семафор.
        #[cfg(unix)]
        if let Some(pid) = child.id() {
            unsafe { libc::kill(pid as libc::pid_t, libc::SIGINT) };
        }
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            rt.spawn(async move {
                if tokio::time::timeout(Duration::from_secs(1), child.wait())
                    .await
                    .is_err()
                {
                    let _ = child.kill().await;
                }
            });
        }
    }
}

struct RoomOutput {
    host: HostLink,
    active: bool,
    paced: bool,
    probe: Option<Instant>,
    first: bool,
    logged_ok: bool,
    device: Option<String>,
    available: bool,
}

impl RoomOutput {
    fn new(host: HostLink) -> Self {
        Self {
            host,
            active: false,
            paced: true,
            probe: Some(Instant::now()),
            first: true,
            logged_ok: false,
            device: None,
            available: true,
        }
    }

    async fn route(&mut self, pcm: &[u8]) -> Option<Vec<u8>> {
        if !self.available {
            return None;
        }
        if !self.active && (pcm.is_empty() || self.probe.is_none_or(|t| t > Instant::now())) {
            return None;
        }
        let params = json!({"first": self.first, "pcm": B64.encode(pcm)});
        self.first = false;
        let reply = match self
            .host
            .call("music.pcm", params, Duration::from_secs(2))
            .await
        {
            Ok(v) => {
                if !self.logged_ok {
                    self.logged_ok = true;
                    eprintln!(
                        "audio-bridge: music.pcm active={} paced={} device={:?}",
                        v["active"], v["paced"], v["device"]
                    );
                }
                v
            }
            Err(err) => {
                eprintln!("audio-bridge: music.pcm unavailable ({err}), falling back to local output");
                self.active = false;
                self.paced = true;
                self.probe = None;
                self.device = None;
                self.available = false;
                return None;
            }
        };
        self.device = reply["device"]
            .as_str()
            .map(str::to_string)
            .filter(|s| !s.is_empty());
        self.active = reply["active"].as_bool().unwrap_or(false);
        self.paced = reply["paced"].as_bool().unwrap_or(true);
        if !self.active {
            self.probe = Some(Instant::now() + Duration::from_millis(350));
        }
        let local = B64.decode(reply["pcm"].as_str()?).ok()?;
        (local.len() % 4 == 0).then_some(local)
    }

    async fn drain(&mut self) {
        if !self.available || self.first {
            return;
        }
        let _ = self
            .host
            .call(
                "music.pcm",
                json!({"first": false, "pcm": ""}),
                Duration::from_secs(2),
            )
            .await;
    }
}

struct Resampler {
    src_pos: f64,
    last_l: f32,
    last_r: f32,
    have_prev: bool,
}

impl Resampler {
    fn new() -> Self {
        Self {
            src_pos: 0.0,
            last_l: 0.0,
            last_r: 0.0,
            have_prev: false,
        }
    }

    fn push(&mut self, chunk: &MediaChunk, out: &mut Vec<u8>) {
        let ch = usize::from(chunk.channels);
        let rate = usize::from(chunk.rate);
        if ch == 0 || rate == 0 || chunk.pcm.len() < ch * 2 {
            return;
        }
        if rate == OUT_RATE && ch == CHANNELS {
            let aligned = chunk.pcm.len() - (chunk.pcm.len() % 4);
            out.extend_from_slice(&chunk.pcm[..aligned]);
            self.have_prev = false;
            self.src_pos = 0.0;
            return;
        }
        let frame_bytes = ch * 2;
        let frames = chunk.pcm.len() / frame_bytes;
        if frames == 0 {
            return;
        }
        let read_lr = |idx: usize| -> (f32, f32) {
            let off = idx * frame_bytes;
            let l = i16::from_le_bytes([chunk.pcm[off], chunk.pcm[off + 1]]) as f32 / 32768.0;
            let r = if ch >= 2 {
                i16::from_le_bytes([chunk.pcm[off + 2], chunk.pcm[off + 3]]) as f32 / 32768.0
            } else {
                l
            };
            (l, r)
        };
        let step = rate as f64 / OUT_RATE as f64;
        let mut cursor = self.src_pos;
        while (cursor as usize) < frames {
            let i0 = cursor as usize;
            let frac = (cursor - i0 as f64) as f32;
            let (l0, r0) = read_lr(i0);
            let (l, r) = if i0 == 0 && self.have_prev {
                (
                    self.last_l + (l0 - self.last_l) * frac,
                    self.last_r + (r0 - self.last_r) * frac,
                )
            } else if i0 + 1 < frames {
                let (l1, r1) = read_lr(i0 + 1);
                (l0 + (l1 - l0) * frac, r0 + (r1 - r0) * frac)
            } else {
                (l0, r0)
            };
            let sl = (l.clamp(-1.0, 1.0) * 32767.0).round() as i16;
            let sr = (r.clamp(-1.0, 1.0) * 32767.0).round() as i16;
            out.extend_from_slice(&sl.to_le_bytes());
            out.extend_from_slice(&sr.to_le_bytes());
            cursor += step;
        }
        self.src_pos = cursor - frames as f64;
        let (ll, lr) = read_lr(frames - 1);
        self.last_l = ll;
        self.last_r = lr;
        self.have_prev = true;
    }
}

fn empty_track() -> Value {
    json!({
        "ID": "",
        "Title": "",
        "Author": "",
        "Duration": 0,
        "Art": "",
        "Thumb": ""
    })
}

fn build_track(node_id: &str, title: &str, artist: &str) -> Value {
    json!({
        "ID": format!("bridge:{node_id}"),
        "Title": title,
        "Author": artist,
        "Duration": 0,
        "Live": true,
        "Art": "",
        "Thumb": ""
    })
}

fn build_remote_state(st: &MediaState) -> Value {
    let status = if st.active {
        if st.artist.is_empty() {
            format!("Играет «{}»", st.title)
        } else {
            format!("Играет «{}» — {}", st.title, st.artist)
        }
    } else if !st.error.is_empty() {
        st.error.clone()
    } else {
        "Сейчас ничего не играет".into()
    };
    let cur = if st.active {
        build_track(&st.node_id, &st.title, &st.artist)
    } else {
        empty_track()
    };
    json!({
        "playing": st.active,
        "active": st.active,
        "paused": false,
        "mixed": true,
        "proposal": false,
        "personal_search": false,
        "repeat": false,
        "cur": cur,
        "pos": if st.active { (st.pos * 10.0).round() / 10.0 } else { 0.0 },
        "status": status
    })
}

fn build_snapshot(st: &MediaState, allowed: bool) -> Value {
    let track = if st.active {
        build_track(&st.node_id, &st.title, &st.artist)
    } else {
        empty_track()
    };
    json!({
        "source": "audio-bridge",
        "source_name": "Аудиомост",
        "playing": st.active,
        "paused": false,
        "loading": false,
        "track": track,
        "album": if st.active { "Аудиомост" } else { "" },
        "cover": "",
        "link": "",
        "pos": if st.active { (st.pos * 10.0).round() / 10.0 } else { 0.0 },
        "dur": 0,
        "next": [],
        "queue": 0,
        "wave": false,
        "can_reorder": false,
        "repeat_mode": "off",
        "radio": true,
        "repeat": false,
        "liked": false,
        "can_like": false,
        "liked_ids": [],
        "history": [],
        "error": st.error,
        "hide_in_sources": !(allowed && st.active)
    })
}

pub struct MediaPlayer {
    host: HostLink,
    hub: Arc<Hub>,
    data_dir: PathBuf,
    state: Arc<Mutex<MediaState>>,
    gain: Arc<AtomicU32>,
    generation_seq: AtomicU64,
}

impl MediaPlayer {
    pub fn new(host: HostLink, hub: Arc<Hub>, data_dir: PathBuf) -> Self {
        Self {
            host,
            hub,
            data_dir,
            state: Arc::new(Mutex::new(MediaState::default())),
            gain: Arc::new(AtomicU32::new(1.0f32.to_bits())),
            generation_seq: AtomicU64::new(1),
        }
    }

    pub fn is_active(&self) -> bool {
        self.state.lock().unwrap().active
    }

    pub fn active_title(&self) -> String {
        let st = self.state.lock().unwrap();
        if st.active { st.title.clone() } else { String::new() }
    }

    pub fn set_gain_unit(&self, v: f32) {
        let clamped = if v.is_finite() { v.clamp(0.0, 1.0) } else { 1.0 };
        self.gain.store(clamped.to_bits(), Ordering::Relaxed);
    }

    pub fn set_volume_percent(&self, percent: f32) {
        self.set_gain_unit(percent / 100.0);
    }

    pub fn status_json(&self) -> Value {
        let allowed = self.hub.settings().allow_media_in;
        let st = self.state.lock().unwrap();
        json!({
            "active": st.active,
            "allowed": allowed,
            "node_id": if st.active { Value::String(st.node_id.clone()) } else { Value::Null },
            "by_name": if st.active { Value::String(st.node_name.clone()) } else { Value::Null },
            "title": if st.active { st.title.clone() } else { String::new() },
            "artist": if st.active { st.artist.clone() } else { String::new() },
        })
    }

    pub fn broadcast_status(&self) {
        let mut msg = self.status_json();
        if let Some(obj) = msg.as_object_mut() {
            obj.insert("type".into(), json!("media_in"));
        }
        self.hub.broadcast_text_all(&msg.to_string());
    }

    fn emit_state_async(&self, remote: Value) {
        let host = self.host.clone();
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            rt.spawn(async move {
                let _ = host.call("music.state", remote, Duration::from_secs(2)).await;
            });
        }
    }

    pub fn start(
        &self,
        node_id: &str,
        node_name: &str,
        title: String,
        artist: String,
    ) -> Result<(), String> {
        if !self.hub.settings().allow_media_in {
            return Err("Приём звука с клиентов отключён в настройках плагина «Аудиомост».".into());
        }
        let clean_title = {
            let t = title.trim();
            if t.is_empty() {
                format!("Звук с «{node_name}»")
            } else {
                t.chars().take(120).collect()
            }
        };
        let clean_artist: String = artist.trim().chars().take(120).collect();

        let (already_same, remote_update) = {
            let mut st = self.state.lock().unwrap();
            if st.active && st.node_id != node_id {
                let other = if st.node_name.is_empty() {
                    st.node_id.clone()
                } else {
                    st.node_name.clone()
                };
                return Err(format!("Поток уже занят устройством «{other}»."));
            }
            if st.active && st.node_id == node_id {
                st.title = clean_title.clone();
                st.artist = clean_artist.clone();
                st.node_name = node_name.to_owned();
                (true, Some(build_remote_state(&st)))
            } else {
                (false, None)
            }
        };
        if already_same {
            if let Some(remote) = remote_update {
                self.emit_state_async(remote);
            }
            self.broadcast_status();
            return Ok(());
        }

        // Останавливаем возможный зависший предыдущий поток перед запуском нового.
        self.stop_inner(false, None, false);

        let generation = self.generation_seq.fetch_add(1, Ordering::AcqRel);
        let cancel = Arc::new(AtomicBool::new(false));
        let (tx, rx) = mpsc::channel::<MediaChunk>(STREAM_QUEUE_CAP);

        let remote_start = {
            let mut st = self.state.lock().unwrap();
            st.active = true;
            st.node_id = node_id.to_owned();
            st.node_name = node_name.to_owned();
            st.title = clean_title.clone();
            st.artist = clean_artist.clone();
            st.pos = 0.0;
            st.error.clear();
            st.generation = generation;
            st.tx = Some(tx);
            st.cancel = Some(cancel.clone());
            build_remote_state(&st)
        };

        self.hub.set_media_in_node(Some(node_id.to_owned()));
        self.hub.ensure_speaker_audible_for_media_in(node_id);
        self.emit_state_async(remote_start);
        self.broadcast_status();

        let state_arc = self.state.clone();
        let host = self.host.clone();
        let hub = self.hub.clone();
        let gain = self.gain.clone();
        let helper = mini1_helper(&self.data_dir);
        let owner_id = node_id.to_owned();

        let task = tokio::spawn(async move {
            run_playback_loop(
                owner_id.clone(),
                generation,
                rx,
                cancel.clone(),
                host.clone(),
                hub.clone(),
                state_arc.clone(),
                gain,
                helper,
            )
            .await;
            if cancel.load(Ordering::Relaxed) {
                return;
            }
            let finished_node = {
                let mut st = state_arc.lock().unwrap();
                if st.generation != generation {
                    return;
                }
                let prev = st.node_id.clone();
                st.active = false;
                st.tx = None;
                st.cancel = None;
                st.task = None;
                st.pos = 0.0;
                st.node_id.clear();
                st.node_name.clear();
                st.title.clear();
                st.artist.clear();
                (prev, build_remote_state(&st))
            };
            let (prev_node, remote_idle) = finished_node;
            hub.set_media_in_node(None);
            let _ = host.call("music.state", remote_idle, Duration::from_secs(2)).await;
            if !prev_node.is_empty() {
                hub.send_text_to(
                    &prev_node,
                    json!({
                        "type": "media_in_control",
                        "action": "stop",
                        "reason": "timeout"
                    })
                    .to_string(),
                );
            }
            let allowed = hub.settings().allow_media_in;
            hub.broadcast_text_all(
                &json!({
                    "type": "media_in",
                    "active": false,
                    "allowed": allowed,
                    "node_id": Value::Null,
                    "by_name": Value::Null,
                    "title": "",
                    "artist": ""
                })
                .to_string(),
            );
        });

        {
            let mut st = self.state.lock().unwrap();
            if st.generation == generation {
                st.task = Some(task);
            } else {
                task.abort();
            }
        }
        Ok(())
    }

    pub fn push_frame(&self, node_id: &str, rate: u16, channels: u8, pcm: &[u8]) {
        if pcm.is_empty() {
            return;
        }
        let tx = {
            let st = self.state.lock().unwrap();
            if !st.active || st.node_id != node_id {
                return;
            }
            st.tx.clone()
        };
        if let Some(tx) = tx {
            let _ = tx.try_send(MediaChunk {
                rate,
                channels,
                pcm: pcm.to_vec(),
            });
        }
    }

    pub fn update_meta(&self, node_id: &str, title: Option<&str>, artist: Option<&str>) {
        let remote = {
            let mut st = self.state.lock().unwrap();
            if !st.active || st.node_id != node_id {
                return;
            }
            if let Some(t) = title {
                let t = t.trim();
                if !t.is_empty() {
                    st.title = t.chars().take(120).collect();
                }
            }
            if let Some(a) = artist {
                st.artist = a.trim().chars().take(120).collect();
            }
            build_remote_state(&st)
        };
        self.emit_state_async(remote);
        self.broadcast_status();
    }

    pub fn stop(&self, notify_node: bool, reason: Option<&str>) {
        self.stop_inner(notify_node, reason, true);
    }

    fn stop_inner(&self, notify_node: bool, reason: Option<&str>, emit_idle: bool) {
        let (was_active, prev_node, cancel, task, remote_idle) = {
            let mut st = self.state.lock().unwrap();
            let was = st.active || st.tx.is_some() || st.task.is_some();
            let prev = st.node_id.clone();
            st.generation = self.generation_seq.fetch_add(1, Ordering::AcqRel);
            st.active = false;
            st.pos = 0.0;
            st.error.clear();
            st.node_id.clear();
            st.node_name.clear();
            st.title.clear();
            st.artist.clear();
            st.tx = None;
            let c = st.cancel.take();
            let t = st.task.take();
            (was, prev, c, t, build_remote_state(&st))
        };
        if let Some(c) = cancel {
            c.store(true, Ordering::Relaxed);
        }
        if let Some(t) = task {
            t.abort();
        }
        self.hub.set_media_in_node(None);
        if was_active {
            if emit_idle {
                self.emit_state_async(remote_idle);
            }
            if notify_node && !prev_node.is_empty() {
                self.hub.send_text_to(
                    &prev_node,
                    json!({
                        "type": "media_in_control",
                        "action": "stop",
                        "reason": reason.unwrap_or("stop")
                    })
                    .to_string(),
                );
            }
            self.broadcast_status();
        }
    }

    pub fn stop_if_node(&self, node_id: &str) {
        let matches = {
            let st = self.state.lock().unwrap();
            st.active && st.node_id == node_id
        };
        if matches {
            self.stop(false, None);
        }
    }

    pub fn handle_music_rpc(&self, params: &Value) -> Value {
        let op = params["op"].as_str().unwrap_or("");
        let args = &params["args"];
        let allowed = self.hub.settings().allow_media_in;

        let ok = |val: Value| {
            let st = self.state.lock().unwrap();
            json!({ "value": val, "state": build_remote_state(&st) })
        };
        let err = |msg: String| {
            let st = self.state.lock().unwrap();
            json!({ "error": msg, "state": build_remote_state(&st) })
        };

        match op {
            "state" => {
                let st = self.state.lock().unwrap();
                let r = build_remote_state(&st);
                json!({ "value": r.clone(), "state": r })
            }
            "snapshot" => {
                let st = self.state.lock().unwrap();
                let snap = build_snapshot(&st, allowed);
                let r = build_remote_state(&st);
                json!({ "value": snap, "state": r })
            }
            "volume" => {
                if let Some(v) = args["v"].as_f64() {
                    self.set_gain_unit(v as f32);
                } else if let Some(p) = args["percent"].as_f64() {
                    self.set_volume_percent(p as f32);
                } else if let Some(lvl) = args["level"].as_f64() {
                    self.set_volume_percent((lvl * 10.0) as f32);
                }
                let st = self.state.lock().unwrap();
                let r = build_remote_state(&st);
                json!({ "value": r.clone(), "state": r })
            }
            "stop" | "pause" => {
                self.stop(true, Some(op));
                let st = self.state.lock().unwrap();
                let r = build_remote_state(&st);
                json!({ "value": r.clone(), "state": r })
            }
            "play" | "resume" | "play_id" => {
                let track = {
                    let st = self.state.lock().unwrap();
                    st.active.then(|| build_track(&st.node_id, &st.title, &st.artist))
                };
                if let Some(t) = track {
                    ok(t)
                } else {
                    err("Запустите трансляцию звука с ПК в приложении Yajarvis Hub.".into())
                }
            }
            "search" => ok(json!([])),
            "library" => ok(json!({
                "liked": false,
                "liked_count": 0,
                "sections": [],
                "playlists": [],
                "albums": [],
                "artists": []
            })),
            "playlist" | "playlist_items" => ok(json!({ "title": "Аудиомост", "items": [], "tracks": [] })),
            "next" | "prev" | "previous" => {
                err("Переключение треков управляется на источнике трансляции (ПК).".into())
            }
            _ => {
                let st = self.state.lock().unwrap();
                let r = build_remote_state(&st);
                json!({ "value": r.clone(), "state": r })
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_playback_loop(
    _owner_id: String,
    generation: u64,
    mut rx: mpsc::Receiver<MediaChunk>,
    cancel: Arc<AtomicBool>,
    host: HostLink,
    _hub: Arc<Hub>,
    state_arc: Arc<Mutex<MediaState>>,
    gain: Arc<AtomicU32>,
    helper: Option<PathBuf>,
) {
    let mut output = RoomOutput::new(host.clone());
    let mut resampler = Resampler::new();
    let mut pending = Vec::<u8>::with_capacity(FRAME_BYTES * 4);
    let mut player: Option<Aplay> = None;
    let mut stdin: Option<tokio::process::ChildStdin> = None;
    let mut current_device: Option<String> = None;
    let mut mixed = Vec::new();
    let mut cur_gain = f32::from_bits(gain.load(Ordering::Relaxed));
    let mut played_secs: f64 = 0.0;
    let mut last_heartbeat = Instant::now();

    while !cancel.load(Ordering::Relaxed) {
        let first_chunk = match tokio::time::timeout(IDLE_TIMEOUT, rx.recv()).await {
            Ok(Some(c)) => c,
            Ok(None) => break,
            Err(_) => {
                eprintln!("audio-bridge: media_in idle timeout (15s), stopping");
                break;
            }
        };

        // Если накопилась очередь (например, краткий лаг сети/GC), сбрасываем старые чанки для низкой задержки.
        let mut batch = vec![first_chunk];
        while let Ok(extra) = rx.try_recv() {
            batch.push(extra);
        }
        if batch.len() > BACKLOG_HIGH_WATER {
            let drop_n = batch.len() - BACKLOG_TRIM_TO;
            batch.drain(..drop_n);
        }

        for chunk in batch {
            resampler.push(&chunk, &mut pending);
        }

        let mut drained = 0usize;
        while pending.len() - drained >= FRAME_BYTES && !cancel.load(Ordering::Relaxed) {
            let mut frame = pending[drained..drained + FRAME_BYTES].to_vec();
            drained += FRAME_BYTES;

            let target_gain = f32::from_bits(gain.load(Ordering::Relaxed));
            cur_gain = if target_gain < cur_gain {
                target_gain
            } else {
                cur_gain + (target_gain - cur_gain) * 0.1
            };
            if (cur_gain - 1.0).abs() > 0.005 {
                for sample in frame.chunks_exact_mut(2) {
                    let s = i16::from_le_bytes([sample[0], sample[1]]) as f32 * cur_gain;
                    let clamped = s.round().clamp(-32767.0, 32767.0) as i16;
                    sample.copy_from_slice(&clamped.to_le_bytes());
                }
            }

            let local = output.route(&frame).await;
            // Bluetooth-микшер в ядре играет сам и возвращает пустой PCM: не открываем aplay.
            if output.active && local.as_ref().is_some_and(Vec::is_empty) {
                let _ = stdin.take();
                let _ = player.take();
                current_device = output.device.clone();
            } else {
                if player.is_none() || current_device != output.device {
                    let _ = stdin.take();
                    let _ = player.take();
                    match output_command(helper.as_deref(), output.device.as_deref())
                        .stdin(Stdio::piped())
                        .stdout(Stdio::null())
                        .stderr(Stdio::null())
                        .kill_on_drop(true)
                        .spawn()
                    {
                        Ok(child) => {
                            let mut guard = Aplay(Some(child));
                            stdin = guard.0.as_mut().and_then(|c| c.stdin.take());
                            player = Some(guard);
                            current_device = output.device.clone();
                        }
                        Err(e) => {
                            eprintln!("audio-bridge: ошибка запуска вывода звука: {e}");
                            {
                                let mut st = state_arc.lock().unwrap();
                                if st.generation == generation {
                                    st.error = format!("Ошибка вывода звука: {e}");
                                }
                            }
                            cancel.store(false, Ordering::Relaxed);
                            drop(stdin);
                            drop(player);
                            output.drain().await;
                            return;
                        }
                    }
                }
                let mono = helper.is_some() && current_device.is_none();
                let bytes = local.as_deref().unwrap_or(&frame);
                if let Some(pipe) = stdin.as_mut() {
                    let write_result = if mono {
                        downmix(bytes, &mut mixed);
                        tokio::time::timeout(Duration::from_secs(3), pipe.write_all(&mixed)).await
                    } else {
                        tokio::time::timeout(Duration::from_secs(3), pipe.write_all(bytes)).await
                    };
                    if !matches!(write_result, Ok(Ok(()))) {
                        eprintln!("audio-bridge: ошибка записи media_in в ALSA");
                        break;
                    }
                }
            }

            played_secs += FRAME_BYTES as f64 / BYTES_PER_SEC;
            if let Ok(mut st) = state_arc.lock()
                && st.generation == generation
            {
                st.pos = played_secs;
            }
            if last_heartbeat.elapsed() >= STATE_HEARTBEAT {
                last_heartbeat = Instant::now();
                let remote = {
                    let st = state_arc.lock().unwrap();
                    if st.generation == generation && st.active {
                        Some(build_remote_state(&st))
                    } else {
                        None
                    }
                };
                if let Some(remote) = remote {
                    let h = host.clone();
                    tokio::spawn(async move {
                        let _ = h.call("music.state", remote, Duration::from_secs(2)).await;
                    });
                }
            }
        }
        if drained > 0 {
            pending.drain(..drained);
        }
    }

    drop(stdin);
    drop(player);
    output.drain().await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resampler_passthrough_and_mono_upmix() {
        let mut r = Resampler::new();
        let mut out = Vec::new();
        let pcm_48k: Vec<u8> = [100i16, -200, 300, -400]
            .into_iter()
            .flat_map(i16::to_le_bytes)
            .collect();
        r.push(
            &MediaChunk {
                rate: 48000,
                channels: 2,
                pcm: pcm_48k.clone(),
            },
            &mut out,
        );
        assert_eq!(out, pcm_48k);

        out.clear();
        let mono_16k: Vec<u8> = [1000i16; 160]
            .into_iter()
            .flat_map(i16::to_le_bytes)
            .collect();
        r.push(
            &MediaChunk {
                rate: 16000,
                channels: 1,
                pcm: mono_16k,
            },
            &mut out,
        );
        assert!(out.len() >= 160 * 3 * 4 - 8);
        assert_eq!(out.len() % 4, 0);
    }

    #[test]
    fn snapshot_hide_in_sources_reflects_setting_and_activity() {
        let st_idle = MediaState::default();
        assert_eq!(build_snapshot(&st_idle, false)["hide_in_sources"], true);
        assert_eq!(build_snapshot(&st_idle, true)["hide_in_sources"], true);

        let st_active = MediaState {
            active: true,
            node_id: "dev_1".into(),
            node_name: "ПК".into(),
            title: "Звук с «ПК»".into(),
            artist: "Системный звук".into(),
            ..MediaState::default()
        };
        assert_eq!(build_snapshot(&st_active, false)["hide_in_sources"], true);
        assert_eq!(build_snapshot(&st_active, true)["hide_in_sources"], false);
        assert_eq!(build_snapshot(&st_active, true)["playing"], true);
    }
}
