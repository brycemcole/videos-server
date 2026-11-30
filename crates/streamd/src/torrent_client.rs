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
    #[serde(default)]
    pub offset: i64,
    #[serde(default)]
    pub completed: i64,
    #[serde(default)]
    pub selected: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TorrentStatus {
    pub info_hash: String,
    pub status: String,
    #[serde(default)]
    pub error: String,
    #[serde(default)]
    pub has_metadata: bool,
    #[serde(default)]
    pub checking: bool,
    #[serde(default)]
    pub piece_length: i64,
    #[serde(default)]
    pub num_pieces: i32,
    #[serde(default)]
    pub total_bytes: i64,
    #[serde(default)]
    pub completed_bytes: i64,
    #[serde(default)]
    pub download_bps: i64,
    #[serde(default)]
    pub peers: i32,
    #[serde(default)]
    pub seeds: i32,
    #[serde(default)]
    pub primary: i32,
    #[serde(default)]
    pub files: Vec<TorrentFileInfo>,
    #[serde(default)]
    pub bitfield_b64: Option<String>,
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
    pub generation: u64,
}

impl PieceMap {
    pub fn from_b64(piece_length: i64, num_pieces: usize, b64: &str) -> Self {
        let mut bits = base64::engine::general_purpose::STANDARD
            .decode(b64)
            .unwrap_or_default();
        let need = num_pieces.div_ceil(8);
        if bits.len() < need {
            bits.resize(need, 0);
        }
        Self {
            piece_length,
            num_pieces,
            bits,
            generation: 1,
        }
    }

    pub fn empty(piece_length: i64, num_pieces: usize) -> Self {
        Self {
            piece_length,
            num_pieces,
            bits: vec![0; num_pieces.div_ceil(8)],
            generation: 1,
        }
    }

    pub fn set_piece(&mut self, idx: usize) {
        if idx < self.num_pieces {
            let byte = idx / 8;
            if byte < self.bits.len() {
                self.bits[byte] |= 0x80 >> (idx % 8);
                self.generation += 1;
            }
        }
    }

    pub fn has_piece(&self, idx: usize) -> bool {
        if idx >= self.num_pieces {
            return false;
        }
        let byte = idx / 8;
        byte < self.bits.len() && (self.bits[byte] & (0x80 >> (idx % 8))) != 0
    }

    /// Highest contiguous available byte offset within a file starting at `offset`, or -1 if `offset` isn't cached yet.
    pub fn available_end(&self, file_offset: i64, file_len: i64, offset: i64) -> i64 {
        if self.piece_length <= 0 || offset < 0 || offset >= file_len {
            return -1;
        }
        let mut piece = ((file_offset + offset) / self.piece_length) as usize;
        let limit = file_offset + file_len;
        if !self.has_piece(piece) {
            return -1;
        }
        while ((piece + 1) as i64) * self.piece_length < limit && self.has_piece(piece + 1) {
            piece += 1;
        }
        let end_abs = limit.min(((piece + 1) as i64) * self.piece_length);
        end_abs - file_offset - 1
    }
}

#[derive(Debug, Clone)]
pub enum TorrentEvent {
    MetadataReady {
        info_hash: String,
        piece_length: i64,
        num_pieces: i32,
        files: Vec<TorrentFileInfo>,
    },
    Pieces {
        info_hash: String,
        pieces: Vec<usize>,
    },
    Stats(Vec<TorrentStatus>),
    Finished(String),
    Error {
        info_hash: String,
        message: String,
    },
    ListenPort(u16),
    StoragePaused {
        paused: bool,
        free_bytes: u64,
    },
}

struct Outgoing {
    payload: String,
}

#[derive(Clone)]
pub struct TorrentClient {
    sock_path: PathBuf,
    next_id: Arc<AtomicU64>,
    connected: Arc<AtomicBool>,
    tx: Arc<tokio::sync::RwLock<Option<mpsc::Sender<Outgoing>>>>,
    pending: Arc<DashMap<u64, oneshot::Sender<Result<Value>>>>,
    events_tx: broadcast::Sender<TorrentEvent>,
    pieces: Arc<DashMap<String, watch::Sender<PieceMap>>>,
}

impl TorrentClient {
    pub fn new(sock_path: PathBuf) -> Self {
        let (events_tx, _) = broadcast::channel(512);
        let client = Self {
            sock_path,
            next_id: Arc::new(AtomicU64::new(1)),
            connected: Arc::new(AtomicBool::new(false)),
            tx: Arc::new(tokio::sync::RwLock::new(None)),
            pending: Arc::new(DashMap::new()),
            events_tx,
            pieces: Arc::new(DashMap::new()),
        };
        let bg = client.clone();
        tokio::spawn(async move {
            bg.connection_loop().await;
        });
        client
    }

    pub fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Relaxed)
    }

    pub fn subscribe(&self) -> broadcast::Receiver<TorrentEvent> {
        self.events_tx.subscribe()
    }

    pub fn piece_watcher(&self, info_hash: &str) -> Option<watch::Receiver<PieceMap>> {
        self.pieces.get(info_hash).map(|s| s.subscribe())
    }

    pub fn available_end(&self, info_hash: &str, file_offset: i64, file_len: i64, offset: i64) -> i64 {
        if let Some(tx) = self.pieces.get(info_hash) {
            tx.borrow().available_end(file_offset, file_len, offset)
        } else {
            -1
        }
    }

    pub fn update_piece_map(&self, info_hash: &str, piece_length: i64, num_pieces: usize, b64: Option<&str>) {
        if piece_length <= 0 || num_pieces == 0 {
            return;
        }
        let map = match b64 {
            Some(s) => PieceMap::from_b64(piece_length, num_pieces, s),
            None => PieceMap::empty(piece_length, num_pieces),
        };
        if let Some(tx) = self.pieces.get(info_hash) {
            let _ = tx.send(map);
        } else {
            let (tx, _rx) = watch::channel(map);
            self.pieces.insert(info_hash.to_string(), tx);
        }
    }

    pub fn forget_piece_map(&self, info_hash: &str) {
        self.pieces.remove(info_hash);
    }

    async fn connection_loop(&self) {
        loop {
            match UnixStream::connect(&self.sock_path).await {
                Ok(stream) => {
                    info!("connected to torrentd at {}", self.sock_path.display());
                    let (reader, mut writer) = stream.into_split();
                    let (out_tx, mut out_rx) = mpsc::channel::<Outgoing>(512);
                    *self.tx.write().await = Some(out_tx.clone());
                    self.connected.store(true, Ordering::Relaxed);

                    let _ = out_tx
                        .send(Outgoing {
                            payload: "{\"id\":0,\"cmd\":\"subscribe\"}\n".into(),
                        })
                        .await;

                    let write_task = tokio::spawn(async move {
                        while let Some(msg) = out_rx.recv().await {
                            if writer.write_all(msg.payload.as_bytes()).await.is_err() {
                                break;
                            }
                        }
                    });

                    let mut lines = BufReader::new(reader).lines();
                    while let Ok(Some(line)) = lines.next_line().await {
                        if line.is_empty() {
                            continue;
                        }
                        self.handle_incoming(&line);
                    }

                    write_task.abort();
                    self.connected.store(false, Ordering::Relaxed);
                    *self.tx.write().await = None;

                    let keys: Vec<u64> = self.pending.iter().map(|e| *e.key()).collect();
                    for k in keys {
                        if let Some((_, ch)) = self.pending.remove(&k) {
                            let _ = ch.send(Err(anyhow!("torrentd disconnected")));
                        }
                    }
                    warn!("torrentd connection closed; reconnecting");
                }
                Err(e) => {
                    self.connected.store(false, Ordering::Relaxed);
                    tracing::debug!("waiting for torrentd ({}): {e}", self.sock_path.display());
                }
            }
            sleep(Duration::from_millis(1000)).await;
        }
    }

    fn handle_incoming(&self, line: &str) {
        let Ok(v) = serde_json::from_str::<Value>(line) else {
            return;
        };
        if let Some(ev) = v.get("event").and_then(|x| x.as_str()) {
            match ev {
                "pieces" => {
                    if let (Some(hash), Some(arr)) = (
                        v.get("info_hash").and_then(|x| x.as_str()),
                        v.get("pieces").and_then(|x| x.as_array()),
                    ) {
                        let pieces: Vec<usize> = arr
                            .iter()
                            .filter_map(|x| x.as_u64().map(|n| n as usize))
                            .collect();
                        if let Some(tx) = self.pieces.get(hash) {
                            tx.send_modify(|pm| {
                                for &p in &pieces {
                                    pm.set_piece(p);
                                }
                            });
                        }
                        let _ = self.events_tx.send(TorrentEvent::Pieces {
                            info_hash: hash.to_string(),
                            pieces,
                        });
                    }
                }
                "metadata_ready" => {
                    if let Some(hash) = v.get("info_hash").and_then(|x| x.as_str()) {
                        let piece_length = v.get("piece_length").and_then(|x| x.as_i64()).unwrap_or(0);
                        let num_pieces = v.get("num_pieces").and_then(|x| x.as_i64()).unwrap_or(0) as i32;
                        let files: Vec<TorrentFileInfo> = v
                            .get("files")
                            .and_then(|f| serde_json::from_value(f.clone()).ok())
                            .unwrap_or_default();
                        if !self.pieces.contains_key(hash) && piece_length > 0 && num_pieces > 0 {
                            self.update_piece_map(hash, piece_length, num_pieces as usize, None);
                        }
                        let _ = self.events_tx.send(TorrentEvent::MetadataReady {
                            info_hash: hash.to_string(),
                            piece_length,
                            num_pieces,
                            files,
                        });
                    }
                }
                "stats" => {
                    if let Some(list) = v
                        .get("torrents")
                        .and_then(|x| serde_json::from_value::<Vec<TorrentStatus>>(x.clone()).ok())
                    {
                        let _ = self.events_tx.send(TorrentEvent::Stats(list));
                    }
                }
                "torrent_finished" => {
                    if let Some(hash) = v.get("info_hash").and_then(|x| x.as_str()) {
                        let _ = self.events_tx.send(TorrentEvent::Finished(hash.to_string()));
                    }
                }
                "error" => {
                    if let Some(hash) = v.get("info_hash").and_then(|x| x.as_str()) {
                        let message = v
                            .get("message")
                            .and_then(|x| x.as_str())
                            .unwrap_or("torrent error")
                            .to_string();
                        let _ = self.events_tx.send(TorrentEvent::Error {
                            info_hash: hash.to_string(),
                            message,
                        });
                    }
                }
                "listen_port" => {
                    if let Some(port) = v.get("port").and_then(|x| x.as_u64()) {
                        let _ = self.events_tx.send(TorrentEvent::ListenPort(port as u16));
                    }
                }
                "storage_paused" => {
                    let paused = v.get("paused").and_then(|x| x.as_bool()).unwrap_or(false);
                    let free_bytes = v.get("free_bytes").and_then(|x| x.as_u64()).unwrap_or(0);
                    let _ = self
                        .events_tx
                        .send(TorrentEvent::StoragePaused { paused, free_bytes });
                }
                _ => {}
            }
            return;
        }

        if let Some(id) = v.get("id").and_then(|x| x.as_u64()) {
            if let Some((_, ch)) = self.pending.remove(&id) {
                if v.get("ok").and_then(|x| x.as_bool()).unwrap_or(false) {
                    let _ = ch.send(Ok(v.get("result").cloned().unwrap_or(Value::Null)));
                } else {
                    let msg = v
                        .get("error")
                        .and_then(|x| x.as_str())
                        .unwrap_or("torrentd error");
                    let _ = ch.send(Err(anyhow!("{msg}")));
                }
            }
        }
    }

    pub async fn call(&self, mut req: Value) -> Result<Value> {
        let tx = self
            .tx
            .read()
            .await
            .clone()
            .ok_or_else(|| anyhow!("torrentd not connected"))?;
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        req["id"] = json!(id);
        let mut payload = serde_json::to_string(&req)?;
        payload.push('\n');
        let (res_tx, res_rx) = oneshot::channel();
        self.pending.insert(id, res_tx);
        if tx.send(Outgoing { payload }).await.is_err() {
            self.pending.remove(&id);
            return Err(anyhow!("torrentd write failed"));
        }
        match timeout(Duration::from_secs(12), res_rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => Err(anyhow!("torrentd channel closed")),
            Err(_) => {
                self.pending.remove(&id);
                Err(anyhow!("torrentd call timed out"))
            }
        }
    }

    pub async fn ping(&self) -> Result<PingInfo> {
        let val = self.call(json!({"cmd": "ping"})).await?;
        Ok(serde_json::from_value(val)?)
    }

    pub async fn probe_metadata(&self, info_hash: &str, trackers: &[String], timeout_s: u64) -> Result<String> {
        let val = self
            .call(json!({
                "cmd": "probe_metadata",
                "info_hash": info_hash,
                "trackers": trackers,
                "timeout_s": timeout_s
            }))
            .await?;
        Ok(val
            .get("phase")
            .and_then(|x| x.as_str())
            .unwrap_or("failed")
            .to_string())
    }

    pub async fn add_torrent(
        &self,
        info_hash: &str,
        file_indexes: &[i32],
        primary: i32,
        trackers: &[String],
        warm: Option<(i64, i64, u64, i32)>,
    ) -> Result<TorrentStatus> {
        let mut req = json!({
            "cmd": "add_torrent",
            "info_hash": info_hash,
            "file_indexes": file_indexes,
            "primary": primary,
            "trackers": trackers,
        });
        if let Some((head, max_b, secs, prio)) = warm {
            req["warm"] = json!(true);
            req["warm_head_bytes"] = json!(head);
            req["warm_max_bytes"] = json!(max_b);
            req["warm_seconds"] = json!(secs);
            req["priority"] = json!(prio);
        }
        let val = self.call(req).await?;
        let st: TorrentStatus = serde_json::from_value(val)?;
        if st.has_metadata && st.piece_length > 0 && st.num_pieces > 0 {
            self.update_piece_map(
                &st.info_hash,
                st.piece_length,
                st.num_pieces as usize,
                st.bitfield_b64.as_deref(),
            );
        }
        Ok(st)
    }

    pub async fn get_status(&self, info_hash: &str, bitfield: bool) -> Result<TorrentStatus> {
        let val = self
            .call(json!({"cmd": "get_status", "info_hash": info_hash, "bitfield": bitfield}))
            .await?;
        let st: TorrentStatus = serde_json::from_value(val)?;
        if bitfield && st.has_metadata && st.piece_length > 0 && st.num_pieces > 0 {
            self.update_piece_map(
                &st.info_hash,
                st.piece_length,
                st.num_pieces as usize,
                st.bitfield_b64.as_deref(),
            );
        }
        Ok(st)
    }

    pub async fn select_files(&self, info_hash: &str, file_indexes: &[i32], primary: i32) -> Result<()> {
        self.call(json!({
            "cmd": "select_files",
            "info_hash": info_hash,
            "file_indexes": file_indexes,
            "primary": primary
        }))
        .await?;
        Ok(())
    }

    pub async fn set_window(&self, info_hash: &str, file_index: i32, offset: i64, ahead_bytes: i64) -> Result<()> {
        self.call(json!({
            "cmd": "set_window",
            "info_hash": info_hash,
            "file_index": file_index,
            "offset": offset,
            "ahead_bytes": ahead_bytes
        }))
        .await?;
        Ok(())
    }

    pub async fn set_focus(&self, hashes: &[String], bg_limit_bps: i32) -> Result<()> {
        self.call(json!({
            "cmd": "set_focus",
            "hashes": hashes,
            "bg_limit_bps": bg_limit_bps
        }))
        .await?;
        Ok(())
    }

    pub async fn pause(&self, info_hash: &str) -> Result<()> {
        self.call(json!({"cmd": "pause", "info_hash": info_hash})).await?;
        Ok(())
    }

    pub async fn resume(&self, info_hash: &str) -> Result<()> {
        self.call(json!({"cmd": "resume", "info_hash": info_hash})).await?;
        Ok(())
    }

    pub async fn recheck(&self, info_hash: &str) -> Result<()> {
        self.call(json!({"cmd": "recheck", "info_hash": info_hash})).await?;
        Ok(())
    }

    pub async fn discard_file(&self, info_hash: &str, file_index: i32) -> Result<()> {
        self.call(json!({"cmd": "discard_file", "info_hash": info_hash, "file_index": file_index})).await?;
        Ok(())
    }

    pub async fn remove_torrent(&self, info_hash: &str, delete_files: bool) -> Result<()> {
        self.call(json!({
            "cmd": "remove_torrent",
            "info_hash": info_hash,
            "delete_files": delete_files
        }))
        .await?;
        self.forget_piece_map(info_hash);
        Ok(())
    }

    pub async fn list_torrents(&self) -> Result<Vec<TorrentStatus>> {
        let val = self.call(json!({"cmd": "list_torrents"})).await?;
        Ok(serde_json::from_value(val)?)
    }
}
