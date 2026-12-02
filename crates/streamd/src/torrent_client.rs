use anyhow::{anyhow, Result};
use base64::Engine as _;
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use tokio::time::{sleep, timeout, Duration};
use tracing::{info, warn};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TorrentFileInfo {
    pub index: i32,
    pub path: String,
    pub length: i64,
    #[serde(default)] pub offset: i64,
    #[serde(default)] pub completed: i64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TorrentStatus {
    pub info_hash: String,
    #[serde(default)] pub has_metadata: bool,
    #[serde(default)] pub checking: bool,
    #[serde(default)] pub piece_length: i64,
    #[serde(default)] pub num_pieces: i32,
    #[serde(default)] pub download_bps: i64,
    #[serde(default)] pub files: Vec<TorrentFileInfo>,
    #[serde(default)] pub bitfield_b64: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PingInfo {
    pub version: String,
    pub listen_port: u16,
    pub active: usize,
    pub probes: usize,
    pub storage_paused: bool,
}

#[derive(Debug, Clone)]
pub struct PieceMap {
    pub piece_length: i64,
    pub num_pieces: usize,
    pub bits: Vec<u8>,
}

impl PieceMap {
    pub fn from_b64(piece_length: i64, num_pieces: usize, b64: &str) -> Self {
        let mut bits = base64::engine::general_purpose::STANDARD.decode(b64).unwrap_or_default();
        bits.resize(bits.len().max(num_pieces.div_ceil(8)), 0);
        Self { piece_length, num_pieces, bits }
    }

    pub fn empty(piece_length: i64, num_pieces: usize) -> Self {
        Self { piece_length, num_pieces, bits: vec![0; num_pieces.div_ceil(8)] }
    }

    pub fn set_piece(&mut self, idx: usize) {
        if idx < self.num_pieces && idx / 8 < self.bits.len() { self.bits[idx / 8] |= 0x80 >> (idx % 8); }
    }

    pub fn has_piece(&self, idx: usize) -> bool {
        idx < self.num_pieces && idx / 8 < self.bits.len() && (self.bits[idx / 8] & (0x80 >> (idx % 8))) != 0
    }

    pub fn available_end(&self, file_offset: i64, file_len: i64, offset: i64) -> i64 {
        if self.piece_length <= 0 || offset < 0 || offset >= file_len { return -1; }
        let (mut piece, limit) = (((file_offset + offset) / self.piece_length) as usize, file_offset + file_len);
        if !self.has_piece(piece) { return -1; }
        while ((piece + 1) as i64) * self.piece_length < limit && self.has_piece(piece + 1) { piece += 1; }
        limit.min(((piece + 1) as i64) * self.piece_length) - file_offset - 1
    }
}

#[derive(Debug, Clone)]
pub enum TorrentEvent {
    MetadataReady { info_hash: String, piece_length: i64, files: Vec<TorrentFileInfo> },
    Stats(Vec<TorrentStatus>),
    Finished(String),
    Error { info_hash: String, message: String },
    ListenPort(u16),
    StoragePaused { paused: bool, free_bytes: u64 },
}

#[derive(Deserialize)]
#[serde(tag = "event")]
enum WireEvent {
    #[serde(rename = "pieces")]
    Pieces { info_hash: String, #[serde(default)] pieces: Vec<usize> },
    #[serde(rename = "metadata_ready")]
    MetadataReady { info_hash: String, #[serde(default)] piece_length: i64, #[serde(default)] num_pieces: i32, #[serde(default)] files: Vec<TorrentFileInfo> },
    #[serde(rename = "stats")]
    Stats { #[serde(default)] torrents: Vec<TorrentStatus> },
    #[serde(rename = "torrent_finished")]
    Finished { info_hash: String },
    #[serde(rename = "error")]
    Error { info_hash: String, #[serde(default)] message: String },
    #[serde(rename = "listen_port")]
    ListenPort { port: u16 },
    #[serde(rename = "storage_paused")]
    StoragePaused { #[serde(default)] paused: bool, #[serde(default)] free_bytes: u64 },
}

#[derive(Clone)]
pub struct TorrentClient {
    sock_path: PathBuf,
    next_id: Arc<AtomicU64>,
    connected: Arc<AtomicBool>,
    tx: Arc<tokio::sync::RwLock<Option<mpsc::Sender<String>>>>,
    pending: Arc<DashMap<u64, oneshot::Sender<Result<Value>>>>,
    events_tx: broadcast::Sender<TorrentEvent>,
    pieces: Arc<DashMap<String, watch::Sender<PieceMap>>>,
}

impl TorrentClient {
    pub fn new(sock_path: PathBuf, shutdown: tokio_util::sync::CancellationToken) -> Self {
        let client = Self {
            sock_path, next_id: Arc::new(AtomicU64::new(1)), connected: Arc::new(AtomicBool::new(false)),
            tx: Arc::new(tokio::sync::RwLock::new(None)), pending: Arc::new(DashMap::new()),
            events_tx: broadcast::channel(512).0, pieces: Arc::new(DashMap::new()),
        };
        let bg = client.clone();
        tokio::spawn(async move { shutdown.run_until_cancelled(bg.connection_loop()).await; });
        client
    }

    pub fn is_connected(&self) -> bool { self.connected.load(Ordering::Relaxed) }
    pub fn subscribe(&self) -> broadcast::Receiver<TorrentEvent> { self.events_tx.subscribe() }
    pub fn piece_watcher(&self, info_hash: &str) -> Option<watch::Receiver<PieceMap>> { self.pieces.get(info_hash).map(|s| s.subscribe()) }
    pub fn available_end(&self, info_hash: &str, file_offset: i64, file_len: i64, offset: i64) -> i64 {
        self.pieces.get(info_hash).map_or(-1, |tx| tx.borrow().available_end(file_offset, file_len, offset))
    }

    fn update_piece_map(&self, info_hash: &str, piece_length: i64, num_pieces: usize, b64: Option<&str>) {
        if piece_length <= 0 || num_pieces == 0 { return; }
        let map = b64.map_or_else(|| PieceMap::empty(piece_length, num_pieces), |s| PieceMap::from_b64(piece_length, num_pieces, s));
        if let Some(tx) = self.pieces.get(info_hash) { let _ = tx.send(map); }
        else { self.pieces.insert(info_hash.into(), watch::channel(map).0); }
    }

    async fn connection_loop(&self) {
        loop {
            match UnixStream::connect(&self.sock_path).await {
                Ok(stream) => {
                    info!("connected to torrentd at {}", self.sock_path.display());
                    let (reader, mut writer) = stream.into_split();
                    let (out_tx, mut out_rx) = mpsc::channel::<String>(512);
                    *self.tx.write().await = Some(out_tx.clone());
                    self.connected.store(true, Ordering::Relaxed);
                    let _ = out_tx.send("{\"id\":0,\"cmd\":\"subscribe\"}\n".into()).await;
                    let write_task = tokio::spawn(async move {
                        while let Some(msg) = out_rx.recv().await { if writer.write_all(msg.as_bytes()).await.is_err() { break; } }
                    });
                    let mut lines = BufReader::new(reader).lines();
                    while let Ok(Some(line)) = lines.next_line().await { if !line.is_empty() { self.handle_incoming(&line); } }
                    write_task.abort();
                    self.connected.store(false, Ordering::Relaxed);
                    *self.tx.write().await = None;
                    for k in self.pending.iter().map(|e| *e.key()).collect::<Vec<_>>() {
                        if let Some((_, ch)) = self.pending.remove(&k) { let _ = ch.send(Err(anyhow!("torrentd disconnected"))); }
                    }
                    warn!("torrentd connection closed; reconnecting");
                }
                Err(e) => {
                    self.connected.store(false, Ordering::Relaxed);
                    tracing::debug!("waiting for torrentd ({}): {e}", self.sock_path.display());
                }
            }
            sleep(Duration::from_secs(1)).await;
        }
    }

    fn handle_incoming(&self, line: &str) {
        if let Ok(ev) = serde_json::from_str::<WireEvent>(line) {
            match ev {
                WireEvent::Pieces { info_hash, pieces } => if let Some(tx) = self.pieces.get(&info_hash) {
                    tx.send_modify(|pm| for &p in &pieces { pm.set_piece(p); });
                },
                WireEvent::MetadataReady { info_hash, piece_length, num_pieces, files } => {
                    if !self.pieces.contains_key(&info_hash) && piece_length > 0 && num_pieces > 0 {
                        self.update_piece_map(&info_hash, piece_length, num_pieces as usize, None);
                    }
                    let _ = self.events_tx.send(TorrentEvent::MetadataReady { info_hash, piece_length, files });
                }
                WireEvent::Stats { torrents } => { let _ = self.events_tx.send(TorrentEvent::Stats(torrents)); }
                WireEvent::Finished { info_hash } => { let _ = self.events_tx.send(TorrentEvent::Finished(info_hash)); }
                WireEvent::Error { info_hash, message } => {
                    let _ = self.events_tx.send(TorrentEvent::Error { info_hash, message: if message.is_empty() { "torrent error".into() } else { message } });
                }
                WireEvent::ListenPort { port } => { let _ = self.events_tx.send(TorrentEvent::ListenPort(port)); }
                WireEvent::StoragePaused { paused, free_bytes } => { let _ = self.events_tx.send(TorrentEvent::StoragePaused { paused, free_bytes }); }
            }
            return;
        }
        let Ok(v) = serde_json::from_str::<Value>(line) else { return };
        if let Some(id) = v.get("id").and_then(Value::as_u64) {
            if let Some((_, ch)) = self.pending.remove(&id) {
                let res = if v["ok"].as_bool().unwrap_or(false) { Ok(v["result"].clone()) }
                    else { Err(anyhow!("{}", v["error"].as_str().unwrap_or("torrentd error"))) };
                let _ = ch.send(res);
            }
        }
    }

    async fn call(&self, mut req: Value) -> Result<Value> {
        let tx = self.tx.read().await.clone().ok_or_else(|| anyhow!("torrentd not connected"))?;
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        req["id"] = json!(id);
        let (res_tx, res_rx) = oneshot::channel();
        self.pending.insert(id, res_tx);
        if tx.send(format!("{}\n", serde_json::to_string(&req)?)).await.is_err() {
            self.pending.remove(&id);
            return Err(anyhow!("torrentd write failed"));
        }
        match timeout(Duration::from_secs(12), res_rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => Err(anyhow!("torrentd channel closed")),
            Err(_) => { self.pending.remove(&id); Err(anyhow!("torrentd call timed out")) }
        }
    }

    async fn call_status(&self, req: Value, sync_pieces: bool) -> Result<TorrentStatus> {
        let st: TorrentStatus = serde_json::from_value(self.call(req).await?)?;
        if sync_pieces && st.has_metadata && st.piece_length > 0 && st.num_pieces > 0 {
            self.update_piece_map(&st.info_hash, st.piece_length, st.num_pieces as usize, st.bitfield_b64.as_deref());
        }
        Ok(st)
    }

    pub async fn ping(&self) -> Result<PingInfo> { Ok(serde_json::from_value(self.call(json!({"cmd": "ping"})).await?)?) }
    pub async fn probe_metadata(&self, info_hash: &str, trackers: &[String], timeout_s: u64) -> Result<String> {
        Ok(self.call(json!({"cmd": "probe_metadata", "info_hash": info_hash, "trackers": trackers, "timeout_s": timeout_s})).await?["phase"].as_str().unwrap_or("failed").into())
    }
    pub async fn add_torrent(&self, info_hash: &str, file_indexes: &[i32], primary: i32, trackers: &[String]) -> Result<TorrentStatus> {
        self.call_status(json!({"cmd": "add_torrent", "info_hash": info_hash, "file_indexes": file_indexes, "primary": primary, "trackers": trackers}), true).await
    }
    pub async fn get_status(&self, info_hash: &str, bitfield: bool) -> Result<TorrentStatus> {
        self.call_status(json!({"cmd": "get_status", "info_hash": info_hash, "bitfield": bitfield}), bitfield).await
    }
    pub async fn select_files(&self, info_hash: &str, file_indexes: &[i32], primary: i32) -> Result<()> {
        self.call(json!({"cmd": "select_files", "info_hash": info_hash, "file_indexes": file_indexes, "primary": primary})).await.map(|_| ())
    }
    pub async fn set_window(&self, info_hash: &str, file_index: i32, offset: i64, ahead_bytes: i64) -> Result<()> {
        self.call(json!({"cmd": "set_window", "info_hash": info_hash, "file_index": file_index, "offset": offset, "ahead_bytes": ahead_bytes})).await.map(|_| ())
    }
    pub async fn set_focus(&self, hashes: &[String], bg_limit_bps: i32) -> Result<()> {
        self.call(json!({"cmd": "set_focus", "hashes": hashes, "bg_limit_bps": bg_limit_bps})).await.map(|_| ())
    }
    pub async fn resume(&self, info_hash: &str) -> Result<()> { self.call(json!({"cmd": "resume", "info_hash": info_hash})).await.map(|_| ()) }
    pub async fn discard_file(&self, info_hash: &str, file_index: i32) -> Result<()> {
        self.call(json!({"cmd": "discard_file", "info_hash": info_hash, "file_index": file_index})).await.map(|_| ())
    }
    pub async fn remove_torrent(&self, info_hash: &str, delete_files: bool) -> Result<()> {
        self.call(json!({"cmd": "remove_torrent", "info_hash": info_hash, "delete_files": delete_files})).await?;
        self.pieces.remove(info_hash);
        Ok(())
    }
}
