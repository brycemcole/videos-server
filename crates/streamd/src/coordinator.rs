use crate::channels::Channels;
use crate::cinemeta::{aired, episodes, parse_series_id, CinemetaClient};
use crate::config::Config;
use crate::db::{now_ms, Db, MediaRecord, ProgressEntry};
use crate::events::EventHub;
use crate::incidents::IncidentManager;
use crate::media::{probe_file, MediaPackager};
use crate::providers::{
    audio_hint, audio_quality, has_audio_hint, has_japanese_signal, playability, rank_candidates, tier_of,
    undesirable, vet_candidates, AudioHint, Candidate, ProviderAggregator, RankOptions,
};
use crate::torrent_client::{TorrentClient, TorrentEvent, TorrentFileInfo, TorrentStatus};
use dashmap::DashMap;
use once_cell::sync::Lazy;
use regex::Regex;
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tracing::{info, warn};

const WATCHED_FRACTION: f64 = 0.92;
const WATCHED_TAIL_S: f64 = 120.0;

#[derive(Debug, Clone)]
pub struct LiveRuntime {
    pub active_readers: usize,
    pub playback_until_ms: i64,
    pub speed_bps: i64,
    pub ewma_bps: f64,
    pub peers: i32,
    pub seeds: i32,
    pub ladder: Vec<Candidate>,
    pub attempt: usize,
    pub content_started_ms: Option<i64>,
    pub slow_streak: u32,
}

impl Default for LiveRuntime {
    fn default() -> Self {
        Self {
            active_readers: 0,
            playback_until_ms: 0,
            speed_bps: 0,
            ewma_bps: 0.0,
            peers: 0,
            seeds: 0,
            ladder: vec![],
            attempt: 0,
            content_started_ms: None,
            slow_streak: 0,
        }
    }
}

#[derive(Clone, Default)]
pub struct SourcePreferences {
    pub quality: Option<u32>,
    pub audio: Option<String>,
    pub retry: bool,
    pub rebuild: bool,
}

impl SourcePreferences {
    pub fn quality_rank(&self, resolution: Option<u32>) -> (u8, u32) {
        match (self.quality, resolution) {
            (Some(target), Some(height)) if height <= target => (0, target - height),
            (Some(target), Some(height)) => (2, height - target),
            (Some(_), None) => (1, 0),
            _ => (0, 0),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct PrepareResponse {
    pub phase: String,
    pub percent: u8,
    #[serde(rename = "playbackPath")]
    pub playback_path: Option<String>,
    pub code: Option<String>,
}

#[derive(Clone)]
pub struct Coordinator {
    pub config: Arc<Config>,
    pub db: Db,
    pub torrent: TorrentClient,
    pub providers: ProviderAggregator,
    pub cinemeta: CinemetaClient,
    pub channels: Channels,
    pub media: MediaPackager,
    pub events: EventHub,
    pub incidents: IncidentManager,
    pub items: Arc<DashMap<String, MediaRecord>>,
    pub aliases: Arc<DashMap<String, String>>,
    pub runtime: Arc<DashMap<String, LiveRuntime>>,
    pub source_failures: Arc<DashMap<String, (i64, String)>>,
    pub next_of: Arc<DashMap<String, String>>,
    pub playback_next: Arc<DashMap<String, (Option<(String, String)>, i64)>>,
    pub channel_programs: Arc<DashMap<String, ((String, String), i64)>>,
    pub ensure_locks: Arc<DashMap<String, Arc<Mutex<()>>>>,
    pub packaging_tasks: Arc<DashMap<String, ()>>,
    preparing: Arc<DashMap<String, ()>>,
    preparation_misses: Arc<DashMap<String, Instant>>,
    pub warm_recent: Arc<DashMap<String, (Instant, bool)>>,
    pub predict_recent: Arc<DashMap<String, Instant>>,
    pub prefetch_missed: Arc<DashMap<String, Instant>>,
    pub replan: Arc<tokio::sync::Notify>,
    pub free_bytes: Arc<AtomicU64>,
    pub metrics_requests: Arc<AtomicU64>,
    pub metrics_cache_hits: Arc<AtomicU64>,
    pub metrics_cache_misses: Arc<AtomicU64>,
    pub last_listen_port: Arc<AtomicU64>,
    pub storage_paused: Arc<std::sync::atomic::AtomicBool>,
}

impl Coordinator {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        config: Arc<Config>,
        db: Db,
        torrent: TorrentClient,
        providers: ProviderAggregator,
        cinemeta: CinemetaClient,
        channels: Channels,
        media: MediaPackager,
        events: EventHub,
        incidents: IncidentManager,
    ) -> Self {
        let items = Arc::new(DashMap::new());
        let aliases = Arc::new(DashMap::new());
        let source_failures = Arc::new(DashMap::new());

        if let Ok(list) = db.list_media() {
            for mut rec in list {
                if requires_episode_title(&rec.id) && !rec.episode_title_verified {
                    media.drop_vod(&rec.id);
                    continue;
                }
                // Mark incomplete records from prior run as fetching so they cleanly reattach if requested
                if rec.state != "complete" && rec.state != "error" {
                    rec.state = "fetching".into();
                }
                if media.is_vod_ready(&rec.id, &rec.info_hash, rec.file_index) {
                    rec.vod_ready = true;
                }
                items.insert(rec.id.clone(), rec);
            }
        }
        if let Ok(al) = db.list_aliases() {
            for (a, t) in al {
                if a.starts_with("series:") || t.starts_with("series:") {
                    if let Err(err) = db.delete_alias(&a) {
                        warn!("could not remove unsafe episode alias {a}: {err}");
                    }
                    continue;
                }
                if items.contains_key(&t) {
                    aliases.insert(a, t);
                }
            }
        }
        if let Ok(fails) = db.list_active_failures(now_ms()) {
            for (h, until, reason) in fails {
                if h.contains('|') || !matches!(reason.as_str(),
                    "no unambiguous episode file in torrent" | "no English audio track" |
                    "missing required audio" | "unverified non-English audio" | "slow swarm")
                {
                    source_failures.insert(h, (until, reason));
                }
            }
        }

        let coord = Self {
            config,
            db,
            torrent,
            providers,
            cinemeta,
            channels,
            media,
            events,
            incidents,
            items,
            aliases,
            runtime: Arc::new(DashMap::new()),
            source_failures,
            next_of: Arc::new(DashMap::new()),
            playback_next: Arc::new(DashMap::new()),
            channel_programs: Arc::new(DashMap::new()),
            ensure_locks: Arc::new(DashMap::new()),
            packaging_tasks: Arc::new(DashMap::new()),
            preparing: Arc::new(DashMap::new()),
            preparation_misses: Arc::new(DashMap::new()),
            warm_recent: Arc::new(DashMap::new()),
            predict_recent: Arc::new(DashMap::new()),
            prefetch_missed: Arc::new(DashMap::new()),
            replan: Arc::new(tokio::sync::Notify::new()),
            free_bytes: Arc::new(AtomicU64::new(0)),
            metrics_requests: Arc::new(AtomicU64::new(0)),
            metrics_cache_hits: Arc::new(AtomicU64::new(0)),
            metrics_cache_misses: Arc::new(AtomicU64::new(0)),
            last_listen_port: Arc::new(AtomicU64::new(0)),
            storage_paused: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        };
        coord.sync_restored_vod_records();
        coord.refresh_free_bytes();
        coord
    }

    /// Registers complete restored VOD HLS packages (including read-only packages on the
    /// fallback library drive) in `items` so playback hits them instantaneously instead of
    /// re-searching and re-downloading from torrent providers.
    pub fn sync_restored_vod_records(&self) {
        let now = now_ms();
        let packages: Vec<_> = self
            .media
            .vod_sessions
            .iter()
            .filter(|e| e.complete && !e.failed && e.dir.is_dir())
            .map(|e| e.value().clone())
            .collect();
        let mut adopted = 0usize;
        for pkg in packages {
            if requires_episode_title(&pkg.id) && !pkg.episode_title_verified {
                continue;
            }
            if let Some(mut existing) = self.items.get_mut(&pkg.id) {
                if existing.state == "complete" && existing.info_hash == pkg.info_hash && existing.file_index == pkg.file_index {
                    if !existing.vod_ready {
                        existing.vod_ready = true;
                        let _ = self.db.upsert_media(&existing);
                    }
                    continue;
                }
                if existing.state != "error" && !self.is_unavailable(&existing) {
                    continue;
                }
            }
            let Some((media_type, rest)) = pkg.id.split_once(':') else {
                continue;
            };
            if !matches!(media_type, "movie" | "series") {
                continue;
            }
            let imdb_id = rest.split(':').next().unwrap_or(rest).to_string();
            let rec = MediaRecord {
                id: pkg.id.clone(),
                media_type: media_type.to_string(),
                imdb_id,
                info_hash: pkg.info_hash.clone(),
                file_index: pkg.file_index,
                filename: format!("cached-vod-{}", rest),
                provider: "library".to_string(),
                seeders: 0,
                resolution: None,
                source_path: None,
                mp4_path: None,
                srt_path: None,
                srt_lang: None,
                vod_dir: Some(pkg.dir.to_string_lossy().into_owned()),
                vod_ready: true,
                source_dropped: true,
                verified_audio: None,
                state: "complete".to_string(),
                reason: "library".to_string(),
                bytes: 0,
                total_bytes: 0,
                file_offset: 0,
                piece_length: 0,
                pinned: false,
                pin_rank: None,
                staged_at: now,
                ready_at: Some(now),
                last_touched_at: Some(now),
                watched_at: None,
                evict_at: None,
                error: None,
                error_at: None,
                probe_json: None,
                episode_title_verified: pkg.episode_title_verified,
            };
            self.items.insert(pkg.id.clone(), rec);
            adopted += 1;
        }
        if adopted > 0 {
            info!("indexed {adopted} restored VOD HLS package(s) for instant playback");
        }
    }

    pub fn spawn_background_tasks(&self) {
        let c0 = self.clone();
        tokio::spawn(async move {
            c0.purge_avoided_releases().await;
        });

        let c1 = self.clone();
        tokio::spawn(async move {
            c1.torrent_event_loop().await;
        });

        let c2 = self.clone();
        tokio::spawn(async move {
            c2.janitor_loop().await;
        });
    }

    async fn purge_avoided_releases(&self) {
        let avoided: Vec<String> = self
            .items
            .iter()
            .filter(|e| {
                let show = e.imdb_id.split(':').next().unwrap_or(&e.imdb_id);
                self.config
                    .policy
                    .avoid_releases
                    .get(show)
                    .is_some_and(|re| re.is_match(&e.filename))
            })
            .map(|e| e.id.clone())
            .collect();
        for key in avoided {
            self.evict(&key, "release now avoided by policy").await;
        }
    }

    pub fn refresh_free_bytes(&self) -> u64 {
        let free = statvfs_free(&self.config.cache_dir);
        self.free_bytes.store(free, Ordering::Relaxed);
        free
    }

    pub fn resolve_key(&self, key: &str) -> Option<String> {
        let mut cur = key.to_string();
        let mut seen = HashSet::new();
        while let Some(next) = self.aliases.get(&cur) {
            if !seen.insert(cur.clone()) {
                break;
            }
            cur = next.clone();
        }
        if self.items.contains_key(&cur) {
            Some(cur)
        } else {
            None
        }
    }

    pub fn get_record(&self, media_type: &str, id: &str) -> Option<MediaRecord> {
        let k = self.resolve_key(&format!("{media_type}:{id}"))?;
        let rec = self.items.get(&k).map(|r| r.clone())?;
        // Files on an unplugged fallback drive count as not cached, so they are fetched again.
        (!self.is_unavailable(&rec)).then_some(rec)
    }

    pub fn is_playback_protected(&self, id: &str) -> bool {
        let now = now_ms();
        self.runtime
            .get(id)
            .map(|rt| rt.active_readers > 0 || rt.playback_until_ms > now)
            .unwrap_or(false)
    }

    pub fn is_next_of_playing(&self, id: &str) -> bool {
        if let Some(cur) = self.next_of.get(id) {
            let resolved = self.resolve_key(&cur).unwrap_or_else(|| cur.clone());
            return self.is_playback_protected(&resolved);
        }
        false
    }

    pub fn heartbeat(&self, media_type: &str, id: &str) {
        let Some(k) = self.resolve_key(&format!("{media_type}:{id}")) else {
            return;
        };
        let now = now_ms();
        self.runtime.entry(k.clone()).or_default().playback_until_ms = now + 180_000;
        if let Some(mut rec) = self.items.get_mut(&k) {
            rec.last_touched_at = Some(now);
            rec.reason = "play".into();
            let _ = self.db.upsert_media(&rec);
        }
    }

    pub fn adjust_reader(&self, key: &str, delta: isize) {
        let mut entry = self.runtime.entry(key.to_string()).or_default();
        if delta > 0 {
            entry.active_readers += delta as usize;
            entry.playback_until_ms = now_ms() + 180_000;
        } else {
            entry.active_readers = entry.active_readers.saturating_sub((-delta) as usize);
        }
        drop(entry);
        self.sync_focus_async();
    }

    fn sync_focus_async(&self) {
        let hashes: Vec<String> = self
            .items
            .iter()
            .filter_map(|e| {
                let rt = self.runtime.get(e.key());
                if rt.map(|r| r.active_readers > 0).unwrap_or(false) {
                    Some(e.info_hash.clone())
                } else {
                    None
                }
            })
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        let torrent = self.torrent.clone();
        tokio::spawn(async move {
            let _ = torrent.set_focus(&hashes, 0).await;
        });
    }

    pub fn mark_watched(&self, media_type: &str, id: &str) {
        let Some(k) = self.resolve_key(&format!("{media_type}:{id}")) else {
            return;
        };
        let now = now_ms();
        if let Some(mut rec) = self.items.get_mut(&k) {
            rec.watched_at = Some(now);
            rec.evict_at = Some(now + (self.config.policy.retention_secs as i64) * 1000);
            let _ = self.db.upsert_media(&rec);
        }
        self.replan.notify_one();
    }

    pub fn is_source_failed(&self, info_hash: &str) -> bool {
        let now = now_ms();
        if let Some(e) = self.source_failures.get(info_hash) {
            if e.0 > now {
                return true;
            }
        }
        self.source_failures.remove(info_hash);
        false
    }

    fn source_failed_for(&self, key: &str, hash: &str) -> bool {
        self.is_source_failed(hash) || self.is_source_failed(&format!("{key}|{hash}"))
    }

    fn fail_source(&self, failure_key: &str, reason: &str) {
        let until = now_ms() + 30 * 60 * 1000;
        self.source_failures.insert(failure_key.to_string(), (until, reason.to_string()));
        let _ = self.db.set_source_failure(failure_key, until, reason);
    }

    /// Event-driven handler for alerts pushed by C++ torrentd (zero polling!).
    async fn torrent_event_loop(&self) {
        let mut rx = self.torrent.subscribe();
        loop {
            match rx.recv().await {
                Ok(TorrentEvent::MetadataReady {
                    info_hash,
                    piece_length,
                    files,
                    ..
                }) => {
                    self.on_metadata_ready(&info_hash, piece_length, &files).await;
                }
                Ok(TorrentEvent::Stats(list)) => {
                    for st in list {
                        self.on_torrent_stats(&st).await;
                    }
                }
                Ok(TorrentEvent::Finished(info_hash)) => {
                    if let Ok(st) = self.torrent.get_status(&info_hash, true).await {
                        self.on_torrent_stats(&st).await;
                    }
                }
                Ok(TorrentEvent::Error { info_hash, message }) => {
                    self.on_torrent_error(&info_hash, &message).await;
                }
                Ok(TorrentEvent::ListenPort(port)) => {
                    self.last_listen_port.store(port as u64, Ordering::Relaxed);
                    info!("torrentd live-updated forwarded port: {port}");
                }
                Ok(TorrentEvent::StoragePaused { paused, free_bytes }) => {
                    let was_paused = self.storage_paused.swap(paused, Ordering::Relaxed);
                    warn!("torrentd storage_paused={paused} (free={free_bytes} bytes)");
                    if paused {
                        if self.config.is_current_release() {
                            self.incidents.report(
                                "server",
                                None,
                                "STORAGE_LOW",
                                &format!("Disk reserve hit ({free_bytes} bytes free); downloads paused"),
                                None,
                                None,
                                Some("server"),
                                json!({ "freeBytes": free_bytes }),
                            );
                            let coord = self.clone();
                            tokio::spawn(async move {
                                coord.enforce_storage_limits().await;
                            });
                        }
                    } else if was_paused {
                        // Reset metadata/slow grace timers so downloads paused by storage reserve
                        // are not falsely failed immediately upon resuming.
                        let now = now_ms();
                        for mut item in self.items.iter_mut() {
                            if item.state != "complete" && item.state != "error" {
                                if item.state == "fetching" {
                                    item.staged_at = now;
                                }
                                if let Some(mut rt) = self.runtime.get_mut(item.key()) {
                                    rt.content_started_ms = None;
                                    rt.slow_streak = 0;
                                }
                            }
                        }
                    }
                }
                Ok(_) => {}
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            }
        }
    }

    async fn on_metadata_ready(&self, info_hash: &str, piece_length: i64, files: &[TorrentFileInfo]) {
        let matching_keys: Vec<String> = self
            .items
            .iter()
            .filter(|e| e.info_hash == info_hash && e.state != "complete" && e.state != "error")
            .map(|e| e.key().clone())
            .collect();

        for key in matching_keys {
            let title = self.unverified_episode_title(&key).await;
            let Some(mut rec) = self.items.get_mut(&key) else {
                continue;
            };
            if rec.info_hash != info_hash || matches!(rec.state.as_str(), "complete" | "error") {
                continue;
            }
            if let Some(chosen) = match_record_file(&rec, title.as_deref(), files) {
                let changed = rec.file_index != chosen.index;
                rec.file_index = chosen.index;
                rec.source_path = Some(chosen.path.clone());
                if requires_episode_title(&key) {
                    rec.episode_title_verified = true;
                    rec.filename = file_basename(&chosen.path).to_string();
                }
                rec.total_bytes = chosen.length;
                rec.file_offset = chosen.offset;
                rec.piece_length = piece_length;
                rec.bytes = chosen.completed;
                rec.state = if chosen.completed >= chosen.length && chosen.length > 0 {
                    "complete".into()
                } else {
                    "downloading".into()
                };
                let rec_clone = rec.clone();
                drop(rec);
                let _ = self.db.upsert_media(&rec_clone);
                if changed {
                    self.select_episode_file(info_hash, chosen.index).await;
                }
                if rec_clone.state == "complete" {
                    self.trigger_vod_packaging(rec_clone, false);
                }
            } else {
                drop(rec);
                self.advance_candidate(&key, "no unambiguous episode file in torrent", false)
                    .await;
            }
        }
    }

    async fn on_torrent_stats(&self, st: &TorrentStatus) {
        let now = now_ms();
        let matching_keys: Vec<String> = self
            .items
            .iter()
            .filter(|e| e.info_hash == st.info_hash && e.state != "complete" && e.state != "error")
            .map(|e| e.key().clone())
            .collect();

        for key in matching_keys {
            let title = if st.has_metadata {
                self.unverified_episode_title(&key).await
            } else {
                None
            };
            let Some(mut rec) = self.items.get_mut(&key) else {
                continue;
            };
            if rec.info_hash != st.info_hash || matches!(rec.state.as_str(), "complete" | "error") {
                continue;
            }
            if !st.has_metadata {
                if self.storage_paused.load(Ordering::Relaxed) {
                    continue;
                }
                let timeout_ms = if rec.reason == "play" {
                    (self.config.fg_metadata_timeout_secs as i64) * 1000
                } else {
                    (self.config.metadata_timeout_secs as i64) * 1000
                };
                if now - rec.staged_at > timeout_ms {
                    drop(rec);
                    self.advance_candidate(&key, "metadata timeout", true).await;
                }
                continue;
            }

            if let Some(f) = match_record_file(&rec, title.as_deref(), &st.files) {
                let changed = rec.file_index != f.index;
                rec.file_index = f.index;
                rec.source_path = Some(f.path.clone());
                if requires_episode_title(&key) && !rec.episode_title_verified {
                    rec.episode_title_verified = true;
                    rec.filename = file_basename(&f.path).to_string();
                }
                rec.total_bytes = f.length;
                rec.file_offset = f.offset;
                rec.piece_length = st.piece_length;
                rec.bytes = f.completed;

                let mut rt = self.runtime.entry(key.clone()).or_default();
                rt.speed_bps = st.download_bps;
                rt.ewma_bps = if rt.ewma_bps <= 1.0 {
                    st.download_bps as f64
                } else {
                    rt.ewma_bps * 0.7 + (st.download_bps as f64) * 0.3
                };
                rt.peers = st.peers;
                rt.seeds = st.seeds;
                if rt.content_started_ms.is_none() {
                    rt.content_started_ms = Some(now);
                }

                let file_complete = !st.checking && f.length > 0 && f.completed >= f.length;
                if file_complete {
                    rec.state = "complete".into();
                    rec.ready_at = Some(now);
                    let rec_clone = rec.clone();
                    drop(rt);
                    drop(rec);
                    let _ = self.db.upsert_media(&rec_clone);
                    if changed {
                        self.select_episode_file(&st.info_hash, f.index).await;
                    }
                    info!("download complete for {key} ({} bytes)", rec_clone.total_bytes);
                    self.events.publish("library", &json!({}));
                    self.trigger_vod_packaging(rec_clone.clone(), rec_clone.reason == "play");
                    continue;
                }

                rec.state = if st.checking {
                    "checking".into()
                } else {
                    "downloading".into()
                };

                // Slow-source fallback detection (only before playback starts delivering,
                // and never while torrentd has paused downloads for storage reserve)
                let paused = self.storage_paused.load(Ordering::Relaxed);
                let elapsed_s = (now - rt.content_started_ms.unwrap_or(now)) / 1000;
                let is_slow = !paused
                    && elapsed_s > self.config.slow_grace_secs as i64
                    && st.download_bps < self.config.min_speed_bps as i64
                    && rt.active_readers == 0
                    && f.completed < 4 * 1024 * 1024;
                if is_slow {
                    rt.slow_streak += 1;
                    if rt.slow_streak >= 15 {
                        drop(rt);
                        drop(rec);
                        self.advance_candidate(&key, "slow swarm", false).await;
                        continue;
                    }
                } else {
                    rt.slow_streak = 0;
                }
                let rec_clone = rec.clone();
                drop(rt);
                drop(rec);
                let _ = self.db.upsert_media(&rec_clone);
                if changed {
                    self.select_episode_file(&st.info_hash, f.index).await;
                }
            } else if !st.files.is_empty() {
                drop(rec);
                self.advance_candidate(&key, "no unambiguous episode file in torrent", false).await;
            }
        }
    }

    async fn unverified_episode_title(&self, key: &str) -> Option<String> {
        if self.items.get(key).is_some_and(|record| record.episode_title_verified) {
            return None;
        }
        self.episode_title(key).await
    }

    async fn episode_title(&self, key: &str) -> Option<String> {
        if !requires_episode_title(key) {
            return None;
        }
        let parsed = parse_series_id(key.strip_prefix("series:")?)?;
        let meta = self.cinemeta.get_meta("series", &parsed.imdb_id).await?;
        meta.videos.as_deref()?.iter()
            .find(|video| video.season == Some(parsed.season) && video.episode == Some(parsed.episode))?
            .display_name()
            .map(str::to_string)
    }

    async fn select_episode_file(&self, info_hash: &str, index: i32) {
        let mut indexes: Vec<i32> = self.items.iter()
            .filter(|e| e.info_hash == info_hash && e.state != "error" && !e.source_dropped)
            .map(|e| e.file_index)
            .collect();
        indexes.push(index);
        let primary = self.primary_for(info_hash, index);
        let _ = self.torrent.select_files(info_hash, &indexes, primary).await;
    }

    async fn on_torrent_error(&self, info_hash: &str, message: &str) {
        let keys: Vec<String> = self
            .items
            .iter()
            .filter(|e| e.info_hash == info_hash && e.state != "complete")
            .map(|e| e.key().clone())
            .collect();
        for key in keys {
            self.advance_candidate(&key, message, true).await;
        }
    }

    pub fn trigger_vod_packaging(&self, rec: MediaRecord, urgent: bool) {
        let key = rec.id.clone();
        if self.media.is_vod_ready(&key, &rec.info_hash, rec.file_index) {
            return;
        }
        if self.packaging_tasks.insert(key.clone(), ()).is_some() {
            return;
        }
        let Some(src) = rec.mp4_path.clone().or(rec.source_path.clone()) else {
            self.packaging_tasks.remove(&key);
            return;
        };
        let coord = self.clone();
        tokio::spawn(async move {
            let src_path = PathBuf::from(&src);
            if let Ok(probe) = probe_file(&src_path).await {
                if let Some(mut entry) = coord.items.get_mut(&key) {
                    entry.probe_json = serde_json::to_string(&probe).ok();
                    entry.verified_audio = Some(if probe.has_language("en") {
                        "en".into()
                    } else {
                        "fallback".into()
                    });
                    let _ = coord.db.upsert_media(&entry);
                }
            }

            match coord
                .media
                .ensure_vod(
                    &key,
                    &rec.imdb_id,
                    &rec.info_hash,
                    rec.file_index,
                    &src_path,
                    urgent,
                    rec.episode_title_verified,
                )
                .await
            {
                Ok(probe) => {
                    if let Some(mut entry) = coord.items.get_mut(&key) {
                        entry.vod_ready = true;
                        entry.probe_json = serde_json::to_string(&probe).ok();
                        let _ = coord.db.upsert_media(&entry);
                    }
                    coord.events.publish("library", &json!({}));
                    coord.events.publish(
                        "prepare",
                        &json!({
                            "type": rec.media_type,
                            "id": key.split_once(':').map(|x| x.1).unwrap_or(&key),
                            "phase": "ready",
                            "percent": 100,
                            "playbackPath": crate::http_api::playback_path(coord.config.release.as_deref(), "vod", &key, "/index.m3u8"),
                            "code": Value::Null
                        }),
                    );
                    // Drop original raw file if single_copy enabled and no sibling active
                    if coord.config.policy.single_copy {
                        coord.maybe_drop_source(&key).await;
                    }
                }
                Err(e) => {
                    if !e.to_string().contains("already in progress") {
                        coord.incidents.note(format!("VOD HLS failed for {key}: {e}"));
                        coord.incidents.report(
                            "server",
                            None,
                            "HLS_PACKAGING_FAILED",
                            &e.to_string(),
                            Some(&rec.media_type),
                            Some(key.split_once(':').map(|x| x.1).unwrap_or(&key)),
                            Some("server"),
                            json!({ "filename": rec.filename, "provider": rec.provider }),
                        );
                        coord.events.publish(
                            "prepare",
                            &json!({
                                "type": rec.media_type,
                                "id": key.split_once(':').map(|x| x.1).unwrap_or(&key),
                                "phase": "failed",
                                "percent": 100,
                                "playbackPath": Value::Null,
                                "code": "HLS_PACKAGING_FAILED"
                            }),
                        );
                    }
                }
            }
            coord.packaging_tasks.remove(&key);
        });
    }

    async fn maybe_drop_source(&self, key: &str) {
        let Some(rec) = self.items.get(key).map(|r| r.clone()) else {
            return;
        };
        let in_library = rec.source_path.as_deref().is_some_and(|p| !Path::new(p).starts_with(&self.config.cache_dir));
        if !rec.vod_ready
            || in_library
            || rec.source_dropped
            || self.is_playback_protected(key)
            || self.media.live_sessions.contains_key(key)
        {
            return;
        }
        let active_siblings = self.items.iter().any(|e| {
            e.key() != key && e.info_hash == rec.info_hash && e.state != "complete" && e.state != "error"
        });
        if active_siblings {
            return;
        }
        // Never drop if another record shares the same file
        let shared_file = rec.source_path.as_deref().map(|sp| {
            self.items
                .iter()
                .any(|e| e.key() != key && e.source_path.as_deref() == Some(sp))
        }).unwrap_or(false);
        if shared_file {
            return;
        }
        let has_other_hash_users = self
            .items
            .iter()
            .any(|e| e.key() != key && e.info_hash == rec.info_hash);
        if has_other_hash_users {
            let _ = self.torrent.discard_file(&rec.info_hash, rec.file_index).await;
        } else {
            let _ = self.torrent.remove_torrent(&rec.info_hash, false).await;
        }
        if let Some(sp) = &rec.source_path {
            let p = Path::new(sp);
            if self.owns_path(p) {
                let _ = std::fs::remove_file(p);
            }
        }
        if let Some(mp) = &rec.mp4_path {
            let p = Path::new(mp);
            if self.owns_path(p) {
                let _ = std::fs::remove_file(p);
            }
        }
        if let Some(mut entry) = self.items.get_mut(key) {
            entry.source_dropped = true;
            entry.source_path = None;
            entry.mp4_path = None;
            let _ = self.db.upsert_media(&entry);
        }
        info!("single-copy: dropped raw source for {key}; serving directly from VOD HLS");
    }

    pub async fn build_ladder(
        &self,
        media_type: &str,
        id: &str,
        candidates: Vec<Candidate>,
        prefer_providers: &[String],
        away: bool,
        preferences: &SourcePreferences,
    ) -> Vec<Candidate> {
        let key = format!("{media_type}:{id}");
        let vetted = vet_candidates(&self.config.policy, &self.cinemeta, media_type, id, candidates).await;
        let has_req_audio = vetted.iter().any(|c| c.required_audio.is_some());
        let show = id.split(':').next().unwrap_or(id);
        let foreign_origin = self
            .cinemeta
            .get_meta(media_type, show)
            .await
            .map(|m| m.is_foreign_origin())
            .unwrap_or(false);
        let filtered: Vec<Candidate> = vetted
            .into_iter()
            .filter(|c| preferences.retry || !self.source_failed_for(&key, &c.info_hash))
            .collect();
        let opts = RankOptions {
            min_seeders: if has_req_audio {
                1
            } else {
                self.config.min_seeders.max(1)
            },
            max_size_bytes: self.config.max_size_bytes,
            prefer_playable: self.config.prefer_playable,
            prefer_small: if away { true } else { self.config.prefer_small },
            well_seeded: self.config.well_seeded,
            max_resolution: if away {
                Some(self.config.away_max_resolution)
            } else {
                None
            },
        };
        let mut ranked = rank_candidates(filtered, &opts);
        if ranked.is_empty() {
            return vec![];
        }

        let has_jpn_candidates = ranked.iter().any(has_japanese_signal);
        let has_eng_candidates = ranked
            .iter()
            .any(|c| matches!(audio_hint(c), AudioHint::English | AudioHint::EnglishMultiForeign));
        let prefer_english_tagged =
            has_req_audio || foreign_origin || (has_jpn_candidates && has_eng_candidates);

        // Boost cached .torrent metadata and English audio
        let cache_dir = &self.config.cache_dir;
        let healthy_hashes: HashSet<String> = self
            .items
            .iter()
            .filter(|e| {
                (e.state == "complete" || (e.state == "downloading" && e.bytes > 0))
                    && !self.is_source_failed(&e.info_hash)
            })
            .map(|e| e.info_hash.clone())
            .collect();

        let audio = preferences.audio.as_deref().unwrap_or("en");
        let audio_rank = |c: &Candidate| -> u8 {
            if audio != "en" {
                return u8::from(!audio.is_empty() && !has_audio_hint(c, audio));
            }
            let hint = audio_hint(c);
            if prefer_english_tagged {
                match hint {
                    AudioHint::English => 0,
                    AudioHint::EnglishMultiForeign => 1,
                    AudioHint::Unknown => 2,
                    AudioHint::NonEnglish => 3,
                }
            } else {
                match hint {
                    AudioHint::English | AudioHint::Unknown => 0,
                    AudioHint::EnglishMultiForeign => 1,
                    AudioHint::NonEnglish => 2,
                }
            }
        };

        let top_seeders = ranked.iter().map(|c| c.seeders).max().unwrap_or(0);
        let seeder_floor = 1.max(opts.well_seeded.min(top_seeders.div_ceil(2)));

        ranked.sort_by(|a, b| {
            let suitability = |c: &Candidate| (
                undesirable(c),
                c.seeders < opts.min_seeders,
                c.size_bytes.is_some_and(|size| size > opts.max_size_bytes),
                opts.max_resolution.zip(c.resolution).is_some_and(|(max, height)| height > max),
                c.filename.to_ascii_lowercase().contains("remux") || c.title.to_ascii_lowercase().contains("remux"),
            );
            let pref_a = if prefer_providers.contains(&a.provider) { 0 } else { 1 };
            let pref_b = if prefer_providers.contains(&b.provider) { 0 } else { 1 };
            let transcode_a = if playability(a) >= 2 { 1 } else { 0 };
            let transcode_b = if playability(b) >= 2 { 1 } else { 0 };
            let well_a = if a.seeders >= seeder_floor { 0 } else { 1 };
            let well_b = if b.seeders >= seeder_floor { 0 } else { 1 };
            preferences.quality_rank(a.resolution).cmp(&preferences.quality_rank(b.resolution))
                .then_with(|| audio_rank(a).cmp(&audio_rank(b)))
                .then_with(|| suitability(a).cmp(&suitability(b)))
                .then_with(|| transcode_a.cmp(&transcode_b))
                .then_with(|| well_a.cmp(&well_b))
                .then_with(|| {
                    if opts.prefer_small {
                        let ha = if healthy_hashes.contains(&a.info_hash) { 0 } else { 1 };
                        let hb = if healthy_hashes.contains(&b.info_hash) { 0 } else { 1 };
                        ha.cmp(&hb)
                    } else {
                        tier_of(a.resolution)
                            .cmp(&tier_of(b.resolution))
                            .then_with(|| playability(a).cmp(&playability(b)))
                    }
                })
                .then_with(|| audio_quality(a).cmp(&audio_quality(b)))
                .then_with(|| pref_a.cmp(&pref_b))
                .then_with(|| {
                    let ma = if cache_dir.join(format!("{}.torrent", a.info_hash)).exists() { 0 } else { 1 };
                    let mb = if cache_dir.join(format!("{}.torrent", b.info_hash)).exists() { 0 } else { 1 };
                    ma.cmp(&mb)
                })
        });
        if let Some(title) = self.episode_title(&key).await {
            ranked.sort_by_cached_key(|candidate| {
                !filename_has_episode_title(&key, &title, &candidate.filename)
            });
        }

        let mut seen = HashSet::new();
        ranked
            .into_iter()
            .filter(|c| seen.insert((c.info_hash.clone(), c.file_index)))
            .take(self.config.fallback_max_attempts.max(1))
            .collect()
    }

    /// Torrents of this title that the fallback library already holds, so other episodes of
    /// a season pack on that drive are found even when a search does not return the pack.
    fn library_candidates(&self, imdb_id: &str) -> Vec<Candidate> {
        let Some(dir) = self.config.fallback_cache_dir.as_deref() else {
            return Vec::new();
        };
        let mut known: Vec<(String, String, Option<i32>)> = self
            .items
            .iter()
            .filter(|item| item.imdb_id == imdb_id && !item.info_hash.is_empty())
            .map(|item| (item.info_hash.to_ascii_lowercase(), item.provider.clone(), item.resolution))
            .collect();
        known.extend(self.db.known_torrents(imdb_id));
        let mut seen = HashSet::new();
        known
            .into_iter()
            .filter(|(hash, _, _)| seen.insert(hash.clone()))
            .filter(|(hash, _, _)| dir.join(format!("{hash}.torrent")).is_file())
            .map(|(info_hash, provider, resolution)| Candidate {
                provider,
                info_hash,
                file_index: -1,
                filename: String::new(),
                title: String::new(),
                seeders: 0,
                size_bytes: None,
                source: None,
                resolution: resolution.and_then(|r| u32::try_from(r).ok()),
                required_audio: None,
            })
            .collect()
    }

    /// Plays an episode straight from the fallback library when a found source is already
    /// fully on that drive, so it is neither searched for again nor downloaded to the SSD.
    async fn adopt_from_library(
        &self,
        key: &str,
        media_type: &str,
        imdb_id: &str,
        mut pool: Vec<Candidate>,
        reason: &str,
        previous: Option<&MediaRecord>,
    ) -> Option<MediaRecord> {
        let dir = self.config.fallback_cache_dir.clone()?;
        pool.retain(|c| dir.join(format!("{}.torrent", c.info_hash.to_ascii_lowercase())).is_file());
        if pool.is_empty() {
            return None;
        }
        pool.sort_by_key(|c| std::cmp::Reverse(c.resolution.unwrap_or(0)));
        let title_required = requires_episode_title(key);
        let title = if title_required { self.episode_title(key).await } else { None };

        for candidate in pool {
            let (lookup_dir, hash) = (dir.clone(), candidate.info_hash.clone());
            let Ok(Some(files)) = tokio::task::spawn_blocking(move || {
                crate::fallback_library::torrent_files(&lookup_dir, &hash)
            })
            .await
            else {
                continue;
            };
            let matched = if title_required {
                title.as_deref().and_then(|title| match_titled_episode(key, title, candidate.file_index, &files))
            } else {
                match_episode_file_raw(key, candidate.file_index, &candidate.filename, &files)
            };
            let Some(file) = matched.filter(|f| f.length > 0 && f.completed >= f.length) else {
                continue;
            };
            if candidate.file_index < 0 && !title_required && media_type == "series" {
                let Some(parsed) = key.strip_prefix("series:").and_then(parse_series_id) else {
                    continue;
                };
                let pattern = format!(
                    r"(?i)(?:^|[ ._\[(\-])(?:s0*{s}[ ._-]*e0*{e}|0*{s}x0*{e})(?:[^0-9]|$)",
                    s = parsed.season,
                    e = parsed.episode
                );
                if !Regex::new(&pattern).is_ok_and(|re| re.is_match(file_basename(&file.path))) {
                    continue;
                }
            }

            let now = now_ms();
            let rec = MediaRecord {
                id: key.to_string(),
                media_type: media_type.to_string(),
                imdb_id: imdb_id.to_string(),
                info_hash: candidate.info_hash.to_ascii_lowercase(),
                file_index: file.index,
                filename: file_basename(&file.path).to_string(),
                provider: candidate.provider.clone(),
                seeders: candidate.seeders as i32,
                resolution: candidate.resolution.map(|r| r as i32),
                source_path: Some(file.path.clone()),
                mp4_path: None,
                srt_path: None,
                srt_lang: None,
                vod_dir: None,
                vod_ready: false,
                source_dropped: false,
                verified_audio: None,
                state: "complete".to_string(),
                reason: reason.to_string(),
                bytes: file.length,
                total_bytes: file.length,
                file_offset: file.offset,
                piece_length: 0,
                pinned: previous.is_some_and(|record| record.pinned),
                pin_rank: previous.and_then(|record| record.pin_rank),
                staged_at: now,
                ready_at: Some(now),
                last_touched_at: Some(now),
                watched_at: previous.and_then(|record| record.watched_at),
                evict_at: previous.and_then(|record| record.evict_at),
                error: None,
                error_at: None,
                probe_json: None,
                episode_title_verified: title_required,
            };
            if let Some(old) = previous {
                self.media.drop_live(&old.id);
                self.media.drop_vod(&old.id);
            }
            self.items.insert(key.to_string(), rec.clone());
            let _ = self.db.upsert_media(&rec);
            if let Some(old) = previous {
                if old.info_hash != rec.info_hash && !self.items.iter().any(|item| item.info_hash == old.info_hash) {
                    let _ = self.torrent.remove_torrent(&old.info_hash, false).await;
                }
            }
            info!("library {key} ({reason}): playing {} from the fallback drive", rec.filename);
            self.trigger_vod_packaging(rec.clone(), reason == "play");
            return Some(rec);
        }
        None
    }

    pub async fn ensure(
        &self,
        media_type: &str,
        id: &str,
        reason: &str,
        away: bool,
        explicit: Option<Candidate>,
    ) -> Option<MediaRecord> {
        self.ensure_with_preferences(media_type, id, reason, away, explicit, &SourcePreferences::default()).await
    }

    async fn ensure_with_preferences(
        &self,
        media_type: &str,
        id: &str,
        reason: &str,
        away: bool,
        explicit: Option<Candidate>,
        preferences: &SourcePreferences,
    ) -> Option<MediaRecord> {
        if reason == "predict" && !self.config.prefetch_enabled {
            return None;
        }
        let key = format!("{media_type}:{id}");
        let lock = self
            .ensure_locks
            .entry(key.clone())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone();
        let _guard = lock.lock().await;

        let previous = self.get_record(media_type, id);
        let reselect = previous.as_ref().is_some_and(|record| {
            reason == "download" && self.can_reselect_for_download(record, preferences)
        });
        let library_eligible = !reselect
            && previous.as_ref().is_none_or(|record| {
                record.state == "error" || (record.state != "complete" && !self.is_playback_protected(&record.id))
            });
        if library_eligible {
            let imdb_id = id.split(':').next().unwrap_or(id);
            let pool = self.library_candidates(imdb_id);
            if let Some(rec) = self.adopt_from_library(&key, media_type, imdb_id, pool, reason, previous.as_ref()).await {
                return Some(rec);
            }
        }
        if let Some(existing) = &previous {
            let same = explicit.as_ref().is_none_or(|candidate| {
                candidate.info_hash == existing.info_hash && candidate.file_index == existing.file_index
            });
            if existing.state != "error" && !reselect && (same || self.is_playback_protected(&existing.id)) {
                self.reattach(&existing.id, reason == "play").await;
                if existing.state == "complete" && !existing.vod_ready {
                    self.trigger_vod_packaging(existing.clone(), reason == "play");
                }
                return Some(existing.clone());
            }
        }

        let imdb_id = id.split(':').next().unwrap_or(id).to_string();
        let prefer = self.db.provider_affinity(&imdb_id);
        let search = self.providers.search(media_type, id, away).await;
        if library_eligible {
            let pool: Vec<Candidate> = explicit.iter().cloned().chain(search.all.iter().cloned()).collect();
            if let Some(rec) = self.adopt_from_library(&key, media_type, &imdb_id, pool, reason, previous.as_ref()).await {
                return Some(rec);
            }
        }
        let mut ladder = self.build_ladder(media_type, id, search.all, &prefer, away, preferences).await;
        if let Some(sel) = explicit {
            ladder.retain(|c| c.info_hash != sel.info_hash || c.file_index != sel.file_index);
            ladder.insert(0, sel);
        }
        if reselect {
            let previous = previous.as_ref()?;
            let current = preferences.quality_rank(previous.resolution.and_then(|r| u32::try_from(r).ok()));
            ladder.retain(|candidate| preferences.quality_rank(candidate.resolution) < current
                && candidate.info_hash != previous.info_hash);
            if ladder.is_empty() {
                return Some(previous.clone());
            }
        }
        let mut candidate = ladder.first()?.clone();

        if let Some(dup) = self.items.iter().find(|e| {
            previous.is_none()
                && media_type != "series"
                && e.media_type != "series"
                && e.info_hash == candidate.info_hash
                && e.file_index == candidate.file_index
                && e.state != "error"
        }) {
            let target_id = dup.id.clone();
            let rec = dup.clone();
            drop(dup);
            self.aliases.insert(key.clone(), target_id.clone());
            let _ = self.db.set_alias(&key, &target_id);
            return Some(rec);
        }

        let mut attempt = 0;
        let st = loop {
            match self.attach_candidate(&key, &candidate, reason == "play").await {
                Ok(status) => break status,
                Err(error) => warn!("add_torrent failed for {key}: {error}"),
            }
            attempt += 1;
            let Some(next) = ladder.get(attempt) else {
                return previous.filter(|record| record.state != "error");
            };
            candidate = next.clone();
        };

        // Foreground metadata racing: probe up to 2 backup candidates in parallel
        if reason == "play" && !st.has_metadata && ladder.len() > 1 {
            for extra in ladder.iter().skip(attempt + 1).take(self.config.fg_race_candidates.saturating_sub(1)) {
                let tc = self.torrent.clone();
                let ih = extra.info_hash.clone();
                let tr = self.config.trackers.clone();
                tokio::spawn(async move {
                    let _ = tc.probe_metadata(&ih, &tr, 12).await;
                });
            }
        }

        let now = now_ms();
        let title_required = requires_episode_title(&key);
        let matched = if st.has_metadata {
            let title = self.episode_title(&key).await;
            if title_required {
                title.as_deref().and_then(|title| {
                    match_titled_episode(&key, title, candidate.file_index, &st.files)
                })
            } else {
                match_episode_file_raw(&key, candidate.file_index, &candidate.filename, &st.files)
            }
        } else {
            None
        };
        let (source_path, bytes, total_bytes, file_offset, state) = if let Some(f) = matched {
            let complete = !st.checking && f.length > 0 && f.completed >= f.length;
            (
                Some(f.path.clone()),
                f.completed,
                f.length,
                f.offset,
                if complete { "complete" } else { "downloading" },
            )
        } else {
            (
                None,
                0,
                candidate.size_bytes.unwrap_or(0) as i64,
                0,
                if st.has_metadata { "downloading" } else { "fetching" },
            )
        };

        let rec = MediaRecord {
            id: key.clone(),
            media_type: media_type.to_string(),
            imdb_id,
            info_hash: candidate.info_hash.clone(),
            file_index: matched.map_or(candidate.file_index, |f| f.index),
            filename: matched.filter(|_| title_required)
                .map_or_else(|| candidate.filename.clone(), |file| file_basename(&file.path).to_string()),
            provider: candidate.provider.clone(),
            seeders: candidate.seeders as i32,
            resolution: candidate.resolution.map(|r| r as i32),
            source_path,
            mp4_path: None,
            srt_path: None,
            srt_lang: None,
            vod_dir: None,
            vod_ready: false,
            source_dropped: false,
            verified_audio: None,
            state: state.to_string(),
            reason: reason.to_string(),
            bytes,
            total_bytes,
            file_offset,
            piece_length: st.piece_length,
            pinned: previous.as_ref().is_some_and(|record| record.pinned),
            pin_rank: previous.as_ref().and_then(|record| record.pin_rank),
            staged_at: now,
            ready_at: if state == "complete" { Some(now) } else { None },
            last_touched_at: Some(now),
            watched_at: previous.as_ref().and_then(|record| record.watched_at),
            evict_at: previous.as_ref().and_then(|record| record.evict_at),
            error: None,
            error_at: None,
            probe_json: None,
            episode_title_verified: title_required && matched.is_some(),
        };

        if let Some(old) = &previous {
            if old.id != key || (old.state != "error" && (self.is_playback_protected(&old.id)
                || self.items.get(&old.id).is_some_and(|item| item.state == "complete")))
            {
                if candidate.info_hash != old.info_hash && !self.items.iter().any(|item| item.info_hash == candidate.info_hash) {
                    let _ = self.torrent.remove_torrent(&candidate.info_hash, false).await;
                }
                return self.get_record(media_type, id).or_else(|| Some(old.clone()));
            }
            self.media.drop_live(&old.id);
            self.media.drop_vod(&old.id);
        }
        self.items.insert(key.clone(), rec.clone());
        let mut rt = self.runtime.entry(key.clone()).or_default();
        rt.ladder = ladder;
        rt.attempt = attempt;
        rt.content_started_ms = None;
        rt.slow_streak = 0;
        rt.speed_bps = 0;
        rt.ewma_bps = 0.0;
        if reason == "play" {
            rt.playback_until_ms = now + 180_000;
        }
        drop(rt);
        let _ = self.db.upsert_media(&rec);
        if let Some(old) = previous {
            if old.info_hash != rec.info_hash && !self.items.iter().any(|item| item.info_hash == old.info_hash) {
                let _ = self.torrent.remove_torrent(&old.info_hash, false).await;
            }
        }
        if rec.file_index != candidate.file_index {
            self.select_episode_file(&rec.info_hash, rec.file_index).await;
        }
        info!(
            "staged {key} ({reason}): {} seeders, {}",
            candidate.seeders, rec.filename
        );
        if rec.state == "complete" {
            self.trigger_vod_packaging(rec.clone(), reason == "play");
        }
        Some(rec)
    }

    async fn attach_candidate(&self, key: &str, candidate: &Candidate, foreground: bool) -> anyhow::Result<TorrentStatus> {
        let mut indexes: Vec<i32> = self.items.iter()
            .filter(|item| {
                item.key() != key
                    && item.info_hash == candidate.info_hash
                    && item.state != "error"
                    && !item.source_dropped
            })
            .map(|item| item.file_index)
            .collect();
        indexes.push(candidate.file_index);
        let primary = if foreground { candidate.file_index } else { self.primary_for(&candidate.info_hash, candidate.file_index) };
        self.torrent.add_torrent(&candidate.info_hash, &indexes, primary, &self.config.trackers, None).await
    }

    async fn advance_candidate(&self, key: &str, reason: &str, torrent_wide: bool) {
        let Some(original) = self.items.get(key).map(|r| r.clone()) else {
            return;
        };
        let lock = self.ensure_locks.entry(key.to_string()).or_insert_with(|| Arc::new(Mutex::new(()))).clone();
        let _guard = lock.lock().await;
        let Some(rec) = self.items.get(key).map(|r| r.clone()).filter(|r| {
            r.state != "error" && r.info_hash == original.info_hash && r.staged_at == original.staged_at
        }) else {
            return;
        };
        let failure_key = if torrent_wide { rec.info_hash.clone() } else { format!("{key}|{}", rec.info_hash) };
        self.fail_source(&failure_key, reason);

        let alternatives = self.runtime.get(key).map(|rt| {
            rt.ladder.iter().enumerate().skip(rt.attempt + 1)
                .filter(|(_, candidate)| !self.source_failed_for(key, &candidate.info_hash))
                .map(|(index, candidate)| (index, candidate.clone()))
                .collect::<Vec<_>>()
        }).unwrap_or_default();

        let others = self.items.iter().any(|e| e.key() != key && e.info_hash == rec.info_hash);
        if !others {
            let _ = self.torrent.remove_torrent(&rec.info_hash, torrent_wide).await;
        }

        let mut next = None;
        for (index, candidate) in alternatives {
            match self.attach_candidate(key, &candidate, rec.reason == "play").await {
                Ok(status) => {
                    next = Some((index, candidate, status));
                    break;
                }
                Err(error) => warn!("fallback source for {key} could not be opened: {error}"),
            }
        }

        let Some((attempt, cand, st)) = next else {
            if let Some(mut entry) = self.items.get_mut(key) {
                entry.state = "error".into();
                entry.error = Some(reason.to_string());
                entry.error_at = Some(now_ms());
                let _ = self.db.upsert_media(&entry);
            }
            self.incidents.note(format!("all candidates failed for {key}: {reason}"));
            if rec.reason == "play" {
                let mid = key.split_once(':').map(|x| x.1).unwrap_or(key);
                self.incidents.report(
                    "server",
                    None,
                    "SOURCE_FAILED",
                    &format!("All candidates failed for {key}: {reason}"),
                    Some(&rec.media_type),
                    Some(mid),
                    Some("server"),
                    json!({
                        "lastFilename": rec.filename,
                        "lastProvider": rec.provider,
                        "seeders": rec.seeders,
                        "providerHealth": self.providers.health_snapshot()
                    }),
                );
            }
            warn!("all candidates failed for {key}: {reason}");
            return;
        };

        // Reset per-candidate slow/start counters so fallback sources get their full grace window!
        if let Some(mut rt) = self.runtime.get_mut(key) {
            rt.attempt = attempt;
            rt.content_started_ms = None;
            rt.slow_streak = 0;
            rt.speed_bps = 0;
            rt.ewma_bps = 0.0;
        }
        self.incidents.note(format!("fallback for {key} ({reason}) -> {}", cand.filename));
        info!("fallback for {key} ({reason}): {}", cand.filename);
        self.media.drop_live(key);
        self.media.drop_vod(key);
        if let Some(mut entry) = self.items.get_mut(key) {
            entry.info_hash = cand.info_hash;
            entry.file_index = cand.file_index;
            entry.filename = cand.filename;
            entry.episode_title_verified = false;
            entry.provider = cand.provider;
            entry.seeders = cand.seeders as i32;
            entry.resolution = cand.resolution.map(|r| r as i32);
            entry.source_path = None;
            entry.mp4_path = None;
            entry.srt_path = None;
            entry.srt_lang = None;
            entry.vod_dir = None;
            entry.vod_ready = false;
            entry.source_dropped = false;
            entry.probe_json = None;
            entry.verified_audio = None;
            entry.ready_at = None;
            entry.error_at = None;
            entry.file_offset = 0;
            entry.bytes = 0;
            entry.total_bytes = cand.size_bytes.unwrap_or(0) as i64;
            entry.piece_length = st.piece_length;
            entry.state = if st.has_metadata { "downloading".into() } else { "fetching".into() };
            entry.staged_at = now_ms();
            entry.error = None;
            let _ = self.db.upsert_media(&entry);
        }
    }

    fn can_reselect_for_download(&self, record: &MediaRecord, preferences: &SourcePreferences) -> bool {
        preferences.quality.is_some()
            && preferences.quality_rank(record.resolution.and_then(|r| u32::try_from(r).ok())) != (0, 0)
            && record.reason == "predict"
            && record.state != "complete"
            && record.state != "error"
            && !self.packaging_tasks.contains_key(&record.id)
            && !self.is_playback_protected(&record.id)
    }

    pub async fn prepare_status(
        &self,
        media_type: &str,
        id: &str,
        format: &str,
        away: bool,
        preferences: SourcePreferences,
    ) -> PrepareResponse {
        let offline = format == "download";
        let key = format!("{media_type}:{id}");
        if self.preparing.contains_key(&key) {
            return PrepareResponse { phase: "resolving".into(), percent: 0, playback_path: None, code: None };
        }
        let record = self.get_record(media_type, id);
        if preferences.retry {
            self.preparation_misses.remove(&key);
            let prefix = format!("{key}|");
            self.source_failures.retain(|k, _| !k.starts_with(&prefix));
            if let Some(rec) = &record {
                if self.media.vod_sessions.get(&rec.id).is_some_and(|session| session.failed) {
                    self.media.drop_vod(&rec.id);
                }
            }
        }
        if preferences.rebuild {
            if let Some(rec) = &record {
                // On client playback recovery, drop any existing live session so we either
                // upgrade cleanly to completed VOD or start a fresh live HLS remux.
                if !self.media.is_vod_ready(&rec.id, &rec.info_hash, rec.file_index) {
                    self.media.drop_live(&rec.id);
                }
            }
        }
        let should_start = record.as_ref().is_none_or(|record| {
            preferences.retry && (record.state == "error" || (offline && self.can_reselect_for_download(record, &preferences)))
        });
        if should_start {
            if self.preparation_misses.get(&key).is_some_and(|miss| miss.elapsed() < Duration::from_secs(180)) {
                return PrepareResponse { phase: "failed".into(), percent: 0, playback_path: None, code: Some("NO_PLAYABLE_SOURCE".into()) };
            }
            if let dashmap::mapref::entry::Entry::Vacant(entry) = self.preparing.entry(key.clone()) {
                entry.insert(());
                self.metrics_cache_misses.fetch_add(1, Ordering::Relaxed);
                let coord = self.clone();
                let mt = media_type.to_string();
                let mid = id.to_string();
                tokio::spawn(async move {
                    let reason = if offline { "download" } else { "play" };
                    if coord.ensure_with_preferences(&mt, &mid, reason, away, None, &preferences).await.is_none() {
                        coord.preparation_misses.insert(key.clone(), Instant::now());
                        if coord.preparation_misses.len() > 512 {
                            coord.preparation_misses.retain(|_, time| time.elapsed() < Duration::from_secs(180));
                        }
                    }
                    coord.preparing.remove(&key);
                });
            }
            return PrepareResponse {
                phase: "resolving".into(),
                percent: 0,
                playback_path: None,
                code: None,
            };
        }
        let r = record.expect("a preparation without a record starts above");
        if !offline && r.state != "error" {
            self.heartbeat(media_type, id);
        }
        self.reattach(&r.id, false).await;

        let pct = if r.total_bytes > 0 {
            ((r.bytes.max(0) as f64 / r.total_bytes as f64) * 100.0).min(100.0) as u8
        } else {
            0
        };

        if r.state == "error" {
            return PrepareResponse {
                phase: "failed".into(),
                percent: pct,
                playback_path: None,
                code: Some("SOURCE_FAILED".into()),
            };
        }

        let want_hls = offline || format == "hls" || self.config.policy.tv_always_hls;

        // 1. Instant VOD HLS if already packaged
        if want_hls && self.media.is_vod_ready(&r.id, &r.info_hash, r.file_index) {
            self.metrics_cache_hits.fetch_add(1, Ordering::Relaxed);
            if offline { self.heartbeat(media_type, id); }
            else { self.predict_next(media_type, id, Some(&r.provider)); }
            return PrepareResponse {
                phase: "ready".into(),
                percent: 100,
                playback_path: Some(crate::http_api::playback_path(self.config.release.as_deref(), "vod", &r.id, "/index.m3u8")),
                code: None,
            };
        }

        if r.state == "complete" {
            self.metrics_cache_hits.fetch_add(1, Ordering::Relaxed);
            if !offline { self.predict_next(media_type, id, Some(&r.provider)); }
            if want_hls {
                if !offline && self.media.is_live_ready(&r.id, &r.info_hash, r.file_index) {
                    return PrepareResponse {
                        phase: "ready".into(),
                        percent: 100,
                        playback_path: Some(crate::http_api::playback_path(self.config.release.as_deref(), "live", &r.id, "/index.m3u8")),
                        code: None,
                    };
                }
                if let Some(s) = self.media.vod_sessions.get(&r.id) {
                    if s.failed {
                        return PrepareResponse {
                            phase: "failed".into(),
                            percent: 100,
                            playback_path: None,
                            code: Some("HLS_PACKAGING_FAILED".into()),
                        };
                    }
                }
                self.trigger_vod_packaging(r, true);
                return PrepareResponse {
                    phase: "converting".into(),
                    percent: 100,
                    playback_path: None,
                    code: None,
                };
            }
            return PrepareResponse {
                phase: "ready".into(),
                percent: 100,
                playback_path: None,
                code: None,
            };
        }

        // 2. Progressive Live HLS in tmpfs while downloading (no waiting for 100% completion!)
        if !offline && want_hls && r.state == "downloading" && r.total_bytes > 0 {
            if let Some(live) = self.media.live_sessions.get(&r.id) {
                let stale_or_failed = live.failed.load(std::sync::atomic::Ordering::Relaxed)
                    || (live.exited.load(std::sync::atomic::Ordering::Relaxed)
                        && !live.complete.load(std::sync::atomic::Ordering::Relaxed));
                drop(live);
                if stale_or_failed {
                    self.media.drop_live(&r.id);
                }
            }
            if self.media.is_live_ready(&r.id, &r.info_hash, r.file_index) {
                // Only start predicting next episode once current one is already ready to play
                self.predict_next(media_type, id, Some(&r.provider));
                return PrepareResponse {
                    phase: "ready".into(),
                    percent: pct,
                    playback_path: Some(crate::http_api::playback_path(self.config.release.as_deref(), "live", &r.id, "/index.m3u8")),
                    code: None,
                };
            }
            if let Some(src) = &r.source_path {
                // Focus all torrent bandwidth on this foreground episode while buffering
                let _ = self
                    .torrent
                    .set_focus(&[r.info_hash.clone()], 128 * 1024)
                    .await;
                let _ = self
                    .torrent
                    .set_window(&r.info_hash, r.file_index, 0, 32 * 1024 * 1024)
                    .await;
                let ext = Path::new(src)
                    .extension()
                    .and_then(|e| e.to_str())
                    .map(|s| s.to_lowercase())
                    .unwrap_or_default();
                let needs_tail = matches!(ext.as_str(), "mp4" | "m4v" | "mov");
                let opening = r.total_bytes.min(4 * 1024 * 1024);
                let tail_start = (r.total_bytes - 1024 * 1024).max(0);
                let mut head_ok = self
                    .torrent
                    .available_end(&r.info_hash, r.file_offset, r.total_bytes, 0)
                    >= opening - 1;
                let mut tail_ok = !needs_tail
                    || self
                        .torrent
                        .available_end(&r.info_hash, r.file_offset, r.total_bytes, tail_start)
                        >= r.total_bytes - 1;

                // If bytes are arriving but PieceMap hasn't caught up yet, sync exact bitfield once
                if (!head_ok || !tail_ok) && r.bytes >= opening {
                    let _ = self.torrent.get_status(&r.info_hash, true).await;
                    head_ok = self
                        .torrent
                        .available_end(&r.info_hash, r.file_offset, r.total_bytes, 0)
                        >= opening - 1;
                    tail_ok = !needs_tail
                        || self
                            .torrent
                            .available_end(&r.info_hash, r.file_offset, r.total_bytes, tail_start)
                            >= r.total_bytes - 1;
                }

                if head_ok && tail_ok {
                    let rt = self.runtime.get(&r.id);
                    let speed = rt.as_ref().map(|x| x.ewma_bps.max(x.speed_bps as f64)).unwrap_or(0.0);
                    if speed >= 250_000.0 || r.bytes >= 8 * 1024 * 1024 || pct >= 15 {
                        self.media.ensure_live(
                            &r.id,
                            &r.imdb_id,
                            &r.info_hash,
                            r.file_index,
                            Path::new(src),
                            r.file_offset,
                            r.total_bytes,
                            self.torrent.clone(),
                        );
                        return PrepareResponse {
                            phase: "converting".into(),
                            percent: pct,
                            playback_path: None,
                            code: None,
                        };
                    }
                }
            }
        }

        let phase = if r.state == "fetching" {
            "resolving"
        } else {
            "downloading"
        };
        PrepareResponse {
            phase: phase.into(),
            percent: pct,
            playback_path: None,
            code: None,
        }
    }

    pub fn predict_next(&self, media_type: &str, id: &str, provider: Option<&str>) {
        if !self.config.prefetch_enabled {
            return;
        }
        let key = format!("{media_type}:{id}");
        if let Some(last) = self.predict_recent.get(&key) {
            if last.elapsed() < Duration::from_secs(120) {
                return;
            }
        }
        self.predict_recent.insert(key.clone(), Instant::now());
        if self.predict_recent.len() > 256 {
            self.predict_recent.retain(|_, t| t.elapsed() < Duration::from_secs(120));
        }
        let now = now_ms();
        let explicit = self
            .playback_next
            .get(&key)
            .filter(|e| e.1 > now)
            .map(|e| e.0.clone());
        let airing = self
            .channel_programs
            .get(&key)
            .filter(|e| e.1 > now)
            .map(|e| e.0.clone());

        let coord = self.clone();
        let mt = media_type.to_string();
        let mid = id.to_string();
        let _prov = provider.map(str::to_string);

        tokio::spawn(async move {
            let next = match explicit {
                Some(None) => return,
                Some(Some(pair)) => Some(pair),
                None => match airing {
                    Some(pair) => Some(pair),
                    None => {
                        if mt == "series" {
                            coord
                                .cinemeta
                                .next_episode(&mid)
                                .await
                                .map(|n| ("series".to_string(), n.id))
                        } else {
                            None
                        }
                    }
                },
            };
            let Some((nt, nid)) = next else { return };
            let next_key = format!("{nt}:{nid}");
            coord.next_of.insert(next_key.clone(), key);
            let recently_failed = coord
                .get_record(&nt, &nid)
                .is_some_and(|r| r.state == "error" && now_ms() - r.error_at.unwrap_or(0) < 600_000);
            if !recently_failed {
                let _ = coord.ensure(&nt, &nid, "predict", false, None).await;
            }
        });
    }

    pub fn enqueue_warm(&self, media_type: &str, id: &str, discovery_only: bool) {
        if !self.config.prefetch_enabled {
            return;
        }
        let key = format!("{media_type}:{id}");
        // A metadata-only warm must not swallow the full download requested when the title is opened.
        if let Some(last) = self.warm_recent.get(&key) {
            if last.0.elapsed() < Duration::from_secs(600) && (discovery_only || !last.1) {
                return;
            }
        }
        self.warm_recent.insert(key.clone(), (Instant::now(), discovery_only));
        if self.warm_recent.len() > 512 {
            let oldest = self.warm_recent.iter().next().map(|e| e.key().clone());
            if let Some(k) = oldest {
                self.warm_recent.remove(&k);
            }
        }
        let coord = self.clone();
        let mt = media_type.to_string();
        let mid = id.to_string();
        tokio::spawn(async move {
            if !discovery_only {
                if let Some(rec) = coord.get_record(&mt, &mid).filter(|r| r.state != "error") {
                    let _ = coord.ensure(&mt, &mid, "predict", false, None).await;
                    info!("warm {}: already {}", rec.id, rec.state);
                    return;
                }
            }
            let res = coord.providers.search(&mt, &mid, false).await;
            let ladder = coord.build_ladder(&mt, &mid, res.all, &[], false, &SourcePreferences::default()).await;
            let Some(top) = ladder.first() else {
                coord.warm_recent.remove(&key);
                return;
            };
            let _ = coord
                .torrent
                .probe_metadata(&top.info_hash, &coord.config.trackers, 12)
                .await;
            if discovery_only || coord.get_record(&mt, &mid).is_some_and(|r| r.state != "error") {
                return;
            }
            // An opened title may borrow two slots beyond the background limit.
            if !coord.has_headroom(1.0, coord.config.max_concurrent_downloads + 2)
                || coord.ensure(&mt, &mid, "predict", false, Some(top.clone())).await.is_none()
            {
                coord.warm_recent.remove(&key);
            }
        });
    }

    pub fn ready_episodes_for(&self, show_id: &str) -> Vec<String> {
        let mut list: Vec<(u8, String)> = Vec::new();
        for rec in self.items.iter() {
            if rec.media_type != "series"
                || rec.imdb_id != show_id
                || rec.state != "complete"
                || self.is_unavailable(&rec)
            {
                continue;
            }
            let Some(ep_id) = rec.id.strip_prefix("series:") else {
                continue;
            };
            let rank = if self.media.is_vod_ready(&rec.id, &rec.info_hash, rec.file_index) {
                0
            } else {
                1
            };
            list.push((rank, ep_id.to_string()));
        }
        list.sort();
        list.into_iter().map(|(_, id)| id).collect()
    }

    pub fn cache_state_json(&self, media_type: &str, id: &str) -> Value {
        let Some(rec) = self.get_record(media_type, id) else {
            return json!({ "state": "none", "percent": 0, "ready": false });
        };
        let pct = if rec.total_bytes > 0 {
            ((rec.bytes.max(0) as f64 / rec.total_bytes as f64) * 100.0).min(100.0) as u8
        } else {
            0
        };
        if rec.state == "complete" {
            let ready = self.media.is_vod_ready(&rec.id, &rec.info_hash, rec.file_index)
                || (!self.config.policy.tv_always_hls && rec.mp4_path.is_some());
            return json!({
                "state": if ready { "complete" } else { "converting" },
                "percent": 100,
                "ready": ready
            });
        }
        json!({
            "state": rec.state,
            "percent": pct.min(99),
            "ready": false
        })
    }

    pub async fn describe_title(&self, media_type: &str, id: &str, name_hint: Option<&str>, poster_hint: Option<&str>) -> Value {
        let meta = self.cinemeta.get_meta(media_type, id).await;
        let progress_list = self.db.progress_for_show(id);
        let in_list = self.db.has_mylist(id);

        let next = if media_type == "movie" {
            let p = progress_list.iter().find(|e| e.id == id);
            if p.map(|e| e.watched).unwrap_or(false) {
                None
            } else {
                Some(json!({
                    "type": "movie",
                    "id": id,
                    "season": Value::Null,
                    "episode": Value::Null,
                    "name": meta.as_ref().and_then(|m| m.name.clone()),
                    "resume": p.map(|e| e.position).unwrap_or(0.0),
                    "duration": p.map(|e| e.duration).unwrap_or(0.0),
                    "cache": self.cache_state_json("movie", id)
                }))
            }
        } else {
            let last = progress_list.iter().find(|e| !e.reset);
            let ordered = meta.as_ref().map(episodes).unwrap_or_default();
            let now = now_ms();
            let mut chosen: Option<(i32, i32, Option<String>, f64, f64)> = None;
            if let Some(l) = last {
                if !l.watched {
                    if let Some(p) = parse_series_id(&l.id) {
                        let ename = ordered
                            .iter()
                            .find(|v| v.season == Some(p.season) && v.episode == Some(p.episode))
                            .and_then(|v| v.display_name().map(str::to_string));
                        chosen = Some((p.season, p.episode, ename, l.position, l.duration));
                    }
                } else if let Some(p) = parse_series_id(&l.id) {
                    if let Some(pos) = ordered
                        .iter()
                        .position(|v| v.season == Some(p.season) && v.episode == Some(p.episode))
                    {
                        for v in ordered.iter().skip(pos + 1) {
                            if !aired(v, now) {
                                continue;
                            }
                            let s = v.season.unwrap_or(1);
                            let e = v.episode.unwrap_or(1);
                            let eid = format!("{id}:{s}:{e}");
                            if progress_list.iter().any(|pr| pr.id == eid && pr.watched) {
                                continue;
                            }
                            chosen = Some((s, e, v.display_name().map(str::to_string), 0.0, 0.0));
                            break;
                        }
                    }
                }
            } else if let Some(first) = ordered.iter().find(|v| v.season.unwrap_or(0) > 0 && aired(v, now)) {
                chosen = Some((
                    first.season.unwrap_or(1),
                    first.episode.unwrap_or(1),
                    first.display_name().map(str::to_string),
                    0.0,
                    0.0,
                ));
            }
            chosen.map(|(s, e, ename, resume, dur)| {
                let eid = format!("{id}:{s}:{e}");
                json!({
                    "type": "series",
                    "id": eid,
                    "season": s,
                    "episode": e,
                    "name": ename,
                    "resume": resume,
                    "duration": dur,
                    "cache": self.cache_state_json("series", &eid)
                })
            })
        };

        json!({
            "type": media_type,
            "id": id,
            "name": name_hint.map(str::to_string).or_else(|| meta.as_ref().and_then(|m| m.name.clone())).unwrap_or_else(|| id.to_string()),
            "poster": poster_hint.map(str::to_string).or_else(|| meta.as_ref().and_then(|m| m.poster.clone())),
            "background": meta.as_ref().and_then(|m| m.background.clone()),
            "inList": in_list,
            "completed": meta.is_some() && next.is_none(),
            "next": next
        })
    }

    pub fn record_progress_payload(&self, body: &Value) -> Option<ProgressEntry> {
        let mtype = body.get("type")?.as_str()?;
        let id = body.get("id")?.as_str()?;
        let show_id = id.split(':').next().unwrap_or(id).to_string();
        let pos = body.get("position").and_then(|v| v.as_f64()).unwrap_or(0.0).max(0.0);
        let dur = body.get("duration").and_then(|v| v.as_f64()).unwrap_or(0.0).max(0.0);
        let reset = body.get("reset").and_then(|v| v.as_bool()).unwrap_or(false);
        let explicit_watched = body.get("watched").and_then(|v| v.as_bool());
        let watched = if reset {
            false
        } else if let Some(w) = explicit_watched {
            w
        } else {
            dur > 0.0 && (pos / dur >= WATCHED_FRACTION || dur - pos <= WATCHED_TAIL_S)
        };
        let updated_at = body
            .get("updatedAt")
            .and_then(|v| v.as_i64())
            .filter(|t| *t > 0)
            .map(|t| t.min(now_ms()))
            .unwrap_or_else(now_ms);

        let entry = ProgressEntry {
            media_type: mtype.to_string(),
            id: id.to_string(),
            show_id,
            position: if watched || reset { 0.0 } else { pos },
            duration: dur,
            watched,
            reset,
            updated_at,
        };
        let saved = self.db.record_progress(&entry);
        if !saved.watched && !saved.reset {
            self.heartbeat(mtype, id);
            self.predict_next(mtype, id, None);
        } else if saved.watched {
            self.mark_watched(mtype, id);
        }
        self.events.publish("library", &json!({}));
        Some(saved)
    }

    pub async fn evict(&self, key: &str, reason: &str) {
        if self.is_playback_protected(key)
            || self.is_next_of_playing(key)
            || self.packaging_tasks.contains_key(key)
            || self.media.live_sessions.contains_key(key)
        {
            return;
        }
        let Some((_, rec)) = self.items.remove(key) else {
            return;
        };
        self.runtime.remove(key);
        let alias_keys: Vec<String> = self
            .aliases
            .iter()
            .filter(|e| e.value() == key)
            .map(|e| e.key().clone())
            .collect();
        for ak in alias_keys {
            self.aliases.remove(&ak);
        }
        self.media.drop_vod(key);

        let siblings = self.items.iter().any(|e| e.info_hash == rec.info_hash);
        if !siblings && !rec.info_hash.is_empty() {
            let _ = self.torrent.remove_torrent(&rec.info_hash, false).await;
        } else if !rec.info_hash.is_empty() {
            let _ = self.torrent.discard_file(&rec.info_hash, rec.file_index).await;
        }
        for path_opt in [&rec.source_path, &rec.mp4_path, &rec.srt_path] {
            if let Some(p) = path_opt {
                let pb = Path::new(p);
                if self.owns_path(&pb) {
                    let _ = std::fs::remove_file(pb);
                }
            }
        }
        let _ = self.db.delete_media(key);
        info!("evicted {key} ({reason})");
    }

    pub fn used_bytes(&self) -> u64 {
        let mut total = 0u64;
        let mut seen = HashSet::new();
        for rec in self.items.iter() {
            if !self.is_local(&rec) {
                continue;
            }
            let ident = rec.source_path.clone().unwrap_or_else(|| rec.id.clone());
            if seen.insert(ident) {
                total = total.saturating_add(rec.bytes.max(0) as u64);
            }
        }
        total
    }

    async fn janitor_loop(&self) {
        let mut tick = tokio::time::interval(Duration::from_secs(30));
        loop {
            tick.tick().await;
            self.media.sweep_live();
            if !self.config.is_current_release() {
                continue;
            }
            let now = now_ms();
            let retention_ms = (self.config.policy.retention_secs as i64) * 1000;

            // Retention expiry
            let expired: Vec<String> = self
                .items
                .iter()
                .filter(|e| {
                    if e.pinned
                        || !self.is_local(e.value())
                        || self.is_unavailable(e.value())
                        || self.is_playback_protected(e.key())
                        || self.is_next_of_playing(e.key())
                        || self.media.live_sessions.contains_key(e.key())
                    {
                        return false;
                    }
                    let last = e
                        .last_touched_at
                        .or(e.watched_at)
                        .or(e.ready_at)
                        .unwrap_or(e.staged_at);
                    now - last >= retention_ms
                })
                .map(|e| e.key().clone())
                .collect();
            for k in expired {
                self.evict(&k, "retention expired").await;
            }

            self.enforce_storage_limits().await;
        }
    }

    async fn enforce_storage_limits(&self) {
        if !self.config.is_current_release() {
            return;
        }
        const RESUME_HEADROOM_BYTES: u64 = 1_000_000_000;
        let free = self.refresh_free_bytes();
        let target_free = self.config.policy.min_free_bytes.saturating_add(RESUME_HEADROOM_BYTES);
        let low_disk = free < target_free;
        if !low_disk && self.used_bytes() <= self.config.policy.max_bytes {
            return;
        }
        let mut candidates: Vec<(i64, String)> = self
            .items
            .iter()
            .filter(|e| {
                self.is_local(e.value())
                    && !self.is_playback_protected(e.key())
                    && !self.is_next_of_playing(e.key())
                    && !self.media.live_sessions.contains_key(e.key())
                    && (!e.pinned || low_disk)
            })
            .map(|e| {
                let ts = e.last_touched_at.unwrap_or(e.staged_at);
                (ts, e.key().clone())
            })
            .collect();
        candidates.sort_by_key(|(ts, _)| *ts);
        let mut no_gain_streak = 0u32;
        for (_, k) in candidates {
            let over_cap = self.used_bytes() > self.config.policy.max_bytes;
            let free_before = self.refresh_free_bytes();
            let still_low = free_before < target_free;
            if !still_low && !over_cap {
                break;
            }
            self.evict(&k, if still_low { "storage reserve" } else { "cache cap" }).await;
            let free_after = self.refresh_free_bytes();
            if free_after >= target_free && self.used_bytes() <= self.config.policy.max_bytes {
                break;
            }
            // Guard against Btrfs reflinks or external disk usage: if evicting items frees
            // zero host bytes while we're under our cache cap, stop wiping out the cache.
            if still_low && !over_cap {
                if free_after <= free_before.saturating_add(1_048_576) {
                    no_gain_streak += 1;
                    if no_gain_streak >= 3 {
                        warn!(
                            "stopping low-disk eviction after {no_gain_streak} evictions freed <1MB (free={} bytes); external/retained storage is holding disk space",
                            free_after
                        );
                        break;
                    }
                } else {
                    no_gain_streak = 0;
                }
            }
        }
    }
}

pub(crate) fn requires_episode_title(key: &str) -> bool {
    key.starts_with("series:tt0149460:")
}

fn file_basename(path: &str) -> &str {
    Path::new(path).file_name().and_then(|name| name.to_str()).unwrap_or("")
}

fn match_record_file<'a>(
    rec: &MediaRecord,
    title: Option<&str>,
    files: &'a [TorrentFileInfo],
) -> Option<&'a TorrentFileInfo> {
    if !requires_episode_title(&rec.id) {
        return match_episode_file_raw(&rec.id, rec.file_index, &rec.filename, files);
    }
    if rec.episode_title_verified {
        let source = rec.source_path.as_deref()?;
        return files.iter().find(|file| file.index == rec.file_index && file.path == source);
    }
    match_titled_episode(&rec.id, title?, rec.file_index, files)
}

fn match_titled_episode<'a>(
    key: &str,
    title: &str,
    file_index: i32,
    files: &'a [TorrentFileInfo],
) -> Option<&'a TorrentFileInfo> {
    let mut matches = files.iter().filter(|file| {
        is_video_file(&file.path) && filename_has_episode_title(key, title, &file.path)
    });
    let first = matches.next()?;
    if first.index == file_index {
        return Some(first);
    }
    let Some(second) = matches.next() else {
        return Some(first);
    };
    std::iter::once(second).chain(matches).find(|file| file.index == file_index)
}

fn filename_has_episode_title(key: &str, title: &str, path: &str) -> bool {
    static NUMBER: Lazy<Regex> = Lazy::new(|| {
        Regex::new(r"(?i)(?:^|[ ._\[(\-])(?:s\d+[ ._-]*e\d+|\d+x\d+)(?:[ ._\[(\-]|$)").unwrap()
    });
    static PART: Lazy<Regex> = Lazy::new(|| {
        Regex::new(r"(?i)(?:^|[^a-z0-9])(?:part|pt|cd|disc)[ ._-]*[0-9ivx]+(?:[^a-z0-9]|$)").unwrap()
    });
    fn compact(text: &str) -> String {
        text.chars().filter(|ch| ch.is_ascii_alphanumeric()).map(|ch| ch.to_ascii_lowercase()).collect()
    }

    let expected = compact(title);
    if expected.is_empty() {
        return false;
    }
    let feature = key.starts_with("series:tt0149460:6:");
    let stem = if is_video_file(path) {
        Path::new(path).file_stem().and_then(|stem| stem.to_str()).unwrap_or("")
    } else {
        file_basename(path)
    };
    if feature {
        return !PART.is_match(stem) && compact(stem).contains(&expected);
    }
    let name = NUMBER.find(stem).map_or(stem, |number| &stem[number.end()..]);
    let name = compact(name);
    let name = name.strip_prefix("futurama").unwrap_or(&name);
    name.starts_with(&expected)
        || title.strip_prefix("The ").is_some_and(|short| name.starts_with(&compact(short)))
}

fn match_episode_file_raw<'a>(
    record_id: &str,
    file_index: i32,
    filename_hint: &str,
    files: &'a [TorrentFileInfo],
) -> Option<&'a TorrentFileInfo> {
    let indexed = files.iter().find(|f| f.index == file_index);
    let Some(ep_str) = record_id.strip_prefix("series:") else {
        return indexed.or_else(|| if files.len() == 1 { files.first() } else { None });
    };
    let Some(parsed) = parse_series_id(ep_str) else {
        return indexed.or_else(|| if files.len() == 1 { files.first() } else { None });
    };
    let pat = format!(
        r"(?i)(?:^|[ ._\[(\-])(?:s0*{}[ ._-]*e0*{}|0*{}x0*{})(?:[^0-9]|$)",
        parsed.season, parsed.episode, parsed.season, parsed.episode
    );
    let Ok(re) = Regex::new(&pat) else {
        return indexed;
    };
    let video_matches: Vec<&TorrentFileInfo> = files
        .iter()
        .filter(|f| {
            let base = Path::new(&f.path)
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("");
            is_video_file(base) && re.is_match(base)
        })
        .collect();

    if let Some(idx_f) = indexed {
        if video_matches.iter().any(|m| m.index == idx_f.index) {
            return Some(idx_f);
        }
    }
    let hint_base = Path::new(filename_hint)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("");
    if !hint_base.is_empty() {
        if let Some(exact) = video_matches.iter().find(|m| {
            Path::new(&m.path)
                .file_name()
                .and_then(|s| s.to_str())
                == Some(hint_base)
        }) {
            return Some(*exact);
        }
    }
    if video_matches.len() == 1 {
        return Some(video_matches[0]);
    }
    if video_matches.is_empty() {
        static EPISODE_NUMBER: once_cell::sync::Lazy<Regex> = once_cell::sync::Lazy::new(|| {
            Regex::new(r"(?i)(?:^|[ ._\[(\-])(?:s\d+[ ._-]*e\d+|\d+x\d+)(?:[^0-9]|$)").unwrap()
        });
        let file = indexed.or_else(|| if files.len() == 1 { files.first() } else { None })?;
        let name = Path::new(&file.path).file_name()?.to_str()?;
        if EPISODE_NUMBER.is_match(name)
            || (EPISODE_NUMBER.is_match(hint_base) && !re.is_match(hint_base))
        {
            return None;
        }
        let video_files = files.iter().filter(|candidate| is_video_file(&candidate.path)).count();
        if is_video_file(name) && (video_files == 1 || re.is_match(hint_base)) {
            return Some(file);
        }
    }
    None
}

fn is_video_file(path: &str) -> bool {
    Path::new(path).extension().and_then(|ext| ext.to_str())
        .is_some_and(|ext| matches!(ext.to_ascii_lowercase().as_str(),
            "mp4" | "mkv" | "m4v" | "mov" | "webm" | "avi" | "ts" | "m2ts"))
}

pub fn statvfs_free(path: &Path) -> u64 {
    use std::ffi::CString;
    let Ok(cpath) = CString::new(path.to_string_lossy().as_bytes()) else {
        return 0;
    };
    let mut sv: libc::statvfs = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::statvfs(cpath.as_ptr(), &mut sv) };
    if rc == 0 {
        (sv.f_bavail as u64).saturating_mul(sv.f_frsize as u64)
    } else {
        0
    }
}
