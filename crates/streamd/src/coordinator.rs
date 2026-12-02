use crate::cache_audit;
use crate::channels::Channels;
use crate::cinemeta::{aired, episodes, parse_series_id, CinemetaClient};
use crate::config::Config;
use crate::db::{now_ms, Db, MediaRecord};
use crate::events::EventHub;
use crate::incidents::IncidentManager;
use crate::media::MediaPackager;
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
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, Notify, OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

#[derive(Debug, Clone, Default)]
pub struct LiveRuntime {
    pub active_readers: usize,
    pub playback_until_ms: i64,
    pub speed_bps: i64,
    pub ewma_bps: f64,
    pub ladder: Vec<Candidate>,
    pub attempt: usize,
    pub content_started_ms: Option<i64>,
    pub slow_streak: u32,
}

impl LiveRuntime {
    fn reset_progress(&mut self) {
        self.content_started_ms = None;
        self.slow_streak = 0;
        self.speed_bps = 0;
        self.ewma_bps = 0.0;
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
    pub fn quality_rank(&self, res: Option<u32>) -> (u8, u32) {
        match (self.quality, res) {
            (Some(target), Some(h)) if h <= target => (0, target - h),
            (Some(target), Some(h)) => (2, h - target),
            (Some(_), None) => (1, 0),
            _ => (0, 0),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PrepareResponse {
    pub phase: String,
    pub percent: u8,
    pub playback_path: Option<String>,
    pub code: Option<String>,
}

impl PrepareResponse {
    fn status(phase: &str, percent: u8, playback_path: Option<String>, code: Option<&str>) -> Self {
        Self { phase: phase.into(), percent, playback_path, code: code.map(str::to_string) }
    }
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
    pub runtime: Arc<DashMap<String, LiveRuntime>>,
    pub source_failures: Arc<DashMap<String, (i64, String)>>,
    pub next_of: Arc<DashMap<String, String>>,
    pub playback_next: Arc<DashMap<String, (Option<(String, String)>, i64)>>,
    pub channel_programs: Arc<DashMap<String, ((String, String), i64)>>,
    pub ensure_locks: Arc<DashMap<String, Arc<Mutex<()>>>>,
    playback_leases: Arc<DashMap<String, Arc<RwLock<()>>>>,
    torrent_leases: Arc<DashMap<String, Arc<RwLock<()>>>>,
    // Serialize publishing an asset owner with the final ownership check and filesystem unlink.
    asset_catalog: Arc<std::sync::Mutex<()>>,
    recent_playback_next: Arc<DashMap<String, i64>>,
    pub packaging_tasks: Arc<DashMap<String, ()>>,
    preparing: Arc<DashMap<String, ()>>,
    preparation_misses: Arc<DashMap<String, Instant>>,
    pub warm_recent: Arc<DashMap<String, (Instant, bool)>>,
    pub predict_recent: Arc<DashMap<String, Instant>>,
    pub prefetch_missed: Arc<DashMap<String, Instant>>,
    pub replan: Arc<Notify>,
    pub free_bytes: Arc<AtomicU64>,
    pub storage_paused: Arc<AtomicBool>,
}

const CACHE_FILE_MISSING: &str = "CACHE_FILE_MISSING";

impl Coordinator {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        config: Arc<Config>, db: Db, torrent: TorrentClient, providers: ProviderAggregator,
        cinemeta: CinemetaClient, channels: Channels, media: MediaPackager, events: EventHub,
        incidents: IncidentManager,
    ) -> Self {
        let items = Arc::new(DashMap::new());
        let source_failures = Arc::new(DashMap::new());
        for mut rec in db.list_media() {
            if requires_episode_title(&rec.id) && !rec.episode_title_verified { media.drop_vod(&rec.id, "unverified episode identity on startup"); continue; }
            if rec.state != "complete" && rec.state != "error" { rec.state = "fetching".into(); }
            items.insert(rec.id.clone(), rec);
        }
        for (h, until, reason) in db.list_active_failures(now_ms()) {
            if h.contains('|') || !matches!(reason.as_str(),
                "no unambiguous episode file in torrent" | "no English audio track" |
                "missing required audio" | "unverified non-English audio" | "slow swarm")
            {
                source_failures.insert(h, (until, reason));
            }
        }
        let coord = Self {
            config, db, torrent, providers, cinemeta, channels, media, events, incidents, items,
            runtime: Arc::new(DashMap::new()), source_failures,
            next_of: Arc::new(DashMap::new()), playback_next: Arc::new(DashMap::new()),
            channel_programs: Arc::new(DashMap::new()), ensure_locks: Arc::new(DashMap::new()),
            playback_leases: Arc::new(DashMap::new()),
            torrent_leases: Arc::new(DashMap::new()),
            asset_catalog: Arc::new(std::sync::Mutex::new(())),
            recent_playback_next: Arc::new(DashMap::new()),
            packaging_tasks: Arc::new(DashMap::new()), preparing: Arc::new(DashMap::new()),
            preparation_misses: Arc::new(DashMap::new()), warm_recent: Arc::new(DashMap::new()),
            predict_recent: Arc::new(DashMap::new()), prefetch_missed: Arc::new(DashMap::new()),
            replan: Arc::new(Notify::new()), free_bytes: Arc::new(AtomicU64::new(0)),
            storage_paused: Arc::new(AtomicBool::new(false)),
        };
        coord.reconcile_cache();
        coord.sync_restored_vod_records();
        coord.refresh_free_bytes();
        coord
    }

    pub fn sync_restored_vod_records(&self) {
        let now = now_ms();
        let _catalog = self.lock_asset_catalog();
        let packages: Vec<_> = self.media.vod_sessions.iter()
            .filter(|e| e.complete && !e.failed && e.dir.is_dir()).map(|e| e.value().clone()).collect();
        let mut adopted = 0usize;
        for pkg in packages {
            if requires_episode_title(&pkg.id) && !pkg.episode_title_verified { continue; }
            if let Some(mut ex) = self.items.get_mut(&pkg.id) {
                if ex.state == "complete" && ex.info_hash == pkg.info_hash && ex.file_index == pkg.file_index {
                    if !ex.vod_ready { ex.vod_ready = true; let _ = self.db.upsert_media(&ex); }
                    continue;
                }
                if ex.state != "error" && !self.is_unavailable(&ex) { continue; }
            }
            let Some((mt, rest)) = pkg.id.split_once(':').filter(|(t, _)| matches!(*t, "movie" | "series")) else { continue };
            self.items.insert(pkg.id.clone(), MediaRecord {
                id: pkg.id.clone(), media_type: mt.into(), imdb_id: rest.split(':').next().unwrap_or(rest).into(),
                info_hash: pkg.info_hash, file_index: pkg.file_index, filename: format!("cached-vod-{rest}"),
                provider: "library".into(), vod_ready: true, source_dropped: true, state: "complete".into(),
                reason: "library".into(), staged_at: now, ready_at: Some(now), last_touched_at: Some(now),
                episode_title_verified: pkg.episode_title_verified, ..Default::default()
            });
            adopted += 1;
        }
        if adopted > 0 { info!("indexed {adopted} restored VOD HLS package(s) for instant playback"); }
    }

    pub fn spawn_background_tasks(&self, shutdown: CancellationToken) {
        let (c0, c1, c2) = (self.clone(), self.clone(), self.clone());
        let (s1, s2) = (shutdown.clone(), shutdown);
        tokio::spawn(async move {
            let avoided: Vec<String> = c0.items.iter()
                .filter(|e| c0.config.policy.avoid_releases.get(e.imdb_id.split(':').next().unwrap_or(&e.imdb_id)).is_some_and(|re| re.is_match(&e.filename)))
                .map(|e| e.id.clone()).collect();
            for key in avoided { c0.evict(&key, "release now avoided by policy").await; }
        });
        tokio::spawn(async move { s1.run_until_cancelled(c1.torrent_event_loop()).await; });
        tokio::spawn(async move { s2.run_until_cancelled(c2.janitor_loop()).await; });
    }

    pub fn refresh_free_bytes(&self) -> u64 {
        let free = statvfs_free(&self.config.cache_dir);
        self.free_bytes.store(free, Ordering::Relaxed);
        free
    }

    // Physical checks never unlink a potentially in-use package. They're an input to
    // readiness and the next prepare request retries packaging or source selection.
    pub(crate) fn reconcile_vod_asset(&self, key: &str, manifest: &Arc<crate::media::VodManifest>) {
        if self.media.invalidate_vod(key, manifest) {
            let _ = cache_audit::record(&self.config, "cache_invalidation", Some(key),
                "a referenced HLS asset is missing or unreadable", json!({"vod": self.media.vod_dir(key)}));
            warn!("VOD cache for {key} is incomplete; preparation will repair it");
            self.reconcile_cache_record(key);
            self.events.publish("library", &json!({}));
        }
    }

    fn reconcile_cache(&self) {
        for (key, manifest) in self.media.invalid_vods() {
            self.reconcile_vod_asset(&key, &manifest);
        }
        let keys: Vec<_> = self.items.iter().filter(|r| r.state == "complete").map(|r| r.key().clone()).collect();
        for key in keys { self.reconcile_cache_record(&key); }
    }

    fn reconcile_cache_record(&self, key: &str) {
        let lock = self.ensure_locks.entry(key.into()).or_insert_with(|| Arc::new(Mutex::new(()))).clone();
        let Ok(_guard) = lock.try_lock() else { return };
        let Some(mut rec) = self.items.get_mut(key).filter(|r| r.state == "complete") else { return };
        let vod = self.media.is_vod_ready(key, &rec.info_hash, rec.file_index);
        let raw = rec.source_path.as_deref().is_some_and(|p| crate::media::intact_media_file(Path::new(p)));
        let mp4 = rec.mp4_path.as_deref().is_some_and(|p| crate::media::intact_media_file(Path::new(p)));
        if rec.vod_ready == vod && (vod || raw || mp4)
            && (raw || rec.source_path.is_none()) && (mp4 || rec.mp4_path.is_none()) { return; }
        let missing: Vec<&str> = [(raw, rec.source_path.as_deref()), (mp4, rec.mp4_path.as_deref())]
            .into_iter().filter_map(|(ok, path)| (!ok).then_some(path).flatten()).collect();
        if !missing.is_empty() {
            let _ = cache_audit::record(&self.config, "cache_reconciliation", Some(key),
                "a previously indexed source is missing, empty or unreadable", json!({"paths": missing}));
        }
        if !raw { rec.source_path = None; }
        if !mp4 { rec.mp4_path = None; }
        rec.vod_ready = vod;
        if !(vod || raw || mp4) {
            rec.state = "error".into();
            rec.error = Some(CACHE_FILE_MISSING.into());
            rec.error_at = Some(now_ms());
            rec.bytes = 0;
            rec.ready_at = None;
            rec.source_dropped = false;
            warn!("completed cache record {key} has no playable assets");
        }
        if let Err(e) = self.db.upsert_media(&rec) { warn!("could not persist repaired cache state for {key}: {e}"); }
    }

    pub fn get_record(&self, media_type: &str, id: &str) -> Option<MediaRecord> {
        let rec = self.items.get(&format!("{media_type}:{id}")).map(|r| r.clone())?;
        (!self.is_unavailable(&rec)).then_some(rec)
    }

    pub fn is_playback_protected(&self, id: &str) -> bool {
        let now = now_ms();
        self.runtime.get(id).is_some_and(|rt| rt.active_readers > 0 || rt.playback_until_ms > now)
    }

    pub fn is_next_of_playing(&self, id: &str) -> bool {
        self.next_of.get(id).is_some_and(|cur| self.is_playback_protected(&cur))
    }

    pub fn try_playback_lease(&self, key: &str) -> Option<OwnedRwLockReadGuard<()>> {
        let entry = self.playback_leases.entry(key.into()).or_default().clone();
        entry.try_read_owned().ok()
    }

    pub(crate) fn try_exclusive_playback(&self, key: &str) -> Option<OwnedRwLockWriteGuard<()>> {
        let entry = self.playback_leases.entry(key.into()).or_default().clone();
        entry.try_write_owned().ok()
    }

    pub(crate) fn try_torrent_selection(&self, hash: &str) -> Option<OwnedRwLockReadGuard<()>> {
        self.torrent_leases.entry(hash.into()).or_default().clone().try_read_owned().ok()
    }

    fn try_torrent_detach(&self, hash: &str) -> Option<OwnedRwLockWriteGuard<()>> {
        self.torrent_leases.entry(hash.into()).or_default().clone().try_write_owned().ok()
    }

    fn lock_asset_catalog(&self) -> std::sync::MutexGuard<'_, ()> {
        self.asset_catalog.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn heartbeat(&self, media_type: &str, id: &str) {
        let k = format!("{media_type}:{id}");
        let Some(_lease) = self.try_playback_lease(&k) else { return; };
        if !self.items.contains_key(&k) { return; }
        let now = now_ms();
        self.recent_playback_next.insert(k.clone(), now + 24 * 60 * 60 * 1000);
        self.runtime.entry(k.clone()).or_default().playback_until_ms = now + 180_000;
        if let Some(mut rec) = self.items.get_mut(&k) {
            rec.last_touched_at = Some(now);
            rec.reason = "play".into();
            let _ = self.db.upsert_media(&rec);
        }
    }

    pub fn adjust_reader(&self, key: &str, delta: isize) {
        let mut rt = self.runtime.entry(key.into()).or_default();
        if delta > 0 { rt.active_readers += delta as usize; rt.playback_until_ms = now_ms() + 180_000; }
        else { rt.active_readers = rt.active_readers.saturating_sub((-delta) as usize); }
        drop(rt);
        let hashes: Vec<String> = self.items.iter()
            .filter(|e| self.runtime.get(e.key()).is_some_and(|r| r.active_readers > 0))
            .map(|e| e.info_hash.clone()).collect::<HashSet<_>>().into_iter().collect();
        let torrent = self.torrent.clone();
        tokio::spawn(async move { let _ = torrent.set_focus(&hashes, 0).await; });
    }

    pub fn mark_watched(&self, media_type: &str, id: &str) {
        let now = now_ms();
        if let Some(mut rec) = self.items.get_mut(&format!("{media_type}:{id}")) {
            rec.watched_at = Some(now);
            rec.evict_at = Some(now + (self.config.policy.retention_secs as i64) * 1000);
            let _ = self.db.upsert_media(&rec);
            drop(rec);
            self.replan.notify_one();
        }
    }

    pub fn is_source_failed(&self, info_hash: &str) -> bool {
        if self.source_failures.get(info_hash).is_some_and(|e| e.0 > now_ms()) { return true; }
        self.source_failures.remove(info_hash);
        false
    }

    fn source_failed_for(&self, key: &str, hash: &str) -> bool {
        self.is_source_failed(hash) || self.is_source_failed(&format!("{key}|{hash}"))
    }

    fn fail_source(&self, failure_key: &str, reason: &str) {
        let until = now_ms() + 30 * 60 * 1000;
        self.source_failures.insert(failure_key.into(), (until, reason.into()));
        self.db.set_source_failure(failure_key, until, reason);
    }

    async fn torrent_event_loop(&self) {
        let mut rx = self.torrent.subscribe();
        loop {
            match rx.recv().await {
                Ok(TorrentEvent::MetadataReady { info_hash, piece_length, files }) => {
                    self.on_torrent_update(&info_hash, true, false, piece_length, &files, None).await;
                }
                Ok(TorrentEvent::Stats(list)) => {
                    for st in &list {
                        self.on_torrent_update(&st.info_hash, st.has_metadata, st.checking, st.piece_length, &st.files, Some(st.download_bps)).await;
                    }
                }
                Ok(TorrentEvent::Finished(info_hash)) => {
                    if let Ok(st) = self.torrent.get_status(&info_hash, true).await {
                        self.on_torrent_update(&st.info_hash, st.has_metadata, st.checking, st.piece_length, &st.files, Some(st.download_bps)).await;
                    }
                }
                Ok(TorrentEvent::Error { info_hash, message }) => {
                    let keys: Vec<_> = self.items.iter().filter(|e| e.info_hash == info_hash && e.state != "complete").map(|e| e.key().clone()).collect();
                    for key in keys { self.advance_candidate(&key, &message, true).await; }
                }
                Ok(TorrentEvent::ListenPort(port)) => info!("torrentd live-updated forwarded port: {port}"),
                Ok(TorrentEvent::StoragePaused { paused, free_bytes }) => {
                    let was_paused = self.storage_paused.swap(paused, Ordering::Relaxed);
                    warn!("torrentd storage_paused={paused} (free={free_bytes} bytes)");
                    if paused && self.config.is_current_release() {
                        self.incidents.report("server", None, "STORAGE_LOW", &format!("Disk reserve hit ({free_bytes} bytes free); downloads paused"), None, None, Some("server"), json!({ "freeBytes": free_bytes }));
                        let c = self.clone();
                        tokio::spawn(async move { c.enforce_storage_limits().await; });
                    } else if !paused && was_paused {
                        let now = now_ms();
                        for mut item in self.items.iter_mut().filter(|i| i.state != "complete" && i.state != "error") {
                            if item.state == "fetching" { item.staged_at = now; }
                            if let Some(mut rt) = self.runtime.get_mut(item.key()) { rt.content_started_ms = None; rt.slow_streak = 0; }
                        }
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            }
        }
    }

    async fn on_torrent_update(&self, info_hash: &str, has_metadata: bool, checking: bool, piece_length: i64, files: &[TorrentFileInfo], download_bps: Option<i64>) {
        let now = now_ms();
        let keys: Vec<String> = self.items.iter()
            .filter(|e| e.info_hash == info_hash && e.state != "complete" && e.state != "error")
            .map(|e| e.key().clone()).collect();
        for key in keys {
            let title = if has_metadata && !self.items.get(&key).is_some_and(|r| r.episode_title_verified) { self.episode_title(&key).await } else { None };
            let catalog = self.lock_asset_catalog();
            let Some(mut rec) = self.items.get_mut(&key) else { continue };
            if rec.info_hash != info_hash || matches!(rec.state.as_str(), "complete" | "error") { continue; }
            if !has_metadata {
                if !self.storage_paused.load(Ordering::Relaxed) {
                    let secs = if rec.reason == "play" { self.config.fg_metadata_timeout_secs } else { self.config.metadata_timeout_secs };
                    if now - rec.staged_at > (secs as i64) * 1000 { drop((rec, catalog)); self.advance_candidate(&key, "metadata timeout", true).await; }
                }
                continue;
            }
            let Some(f) = match_record_file(&rec, title.as_deref(), files) else {
                if !files.is_empty() || download_bps.is_none() {
                    drop((rec, catalog));
                    self.advance_candidate(&key, "no unambiguous episode file in torrent", false).await;
                }
                continue;
            };
            let changed = rec.file_index != f.index;
            rec.file_index = f.index;
            rec.source_path = Some(f.path.clone());
            if requires_episode_title(&key) && !rec.episode_title_verified {
                rec.episode_title_verified = true;
                rec.filename = file_basename(&f.path).into();
            }
            rec.total_bytes = f.length;
            rec.file_offset = f.offset;
            rec.piece_length = piece_length;
            rec.bytes = f.completed;

            let reports_complete = !checking && f.length > 0 && f.completed >= f.length;
            if reports_complete && !crate::media::intact_media_file(Path::new(&f.path)) {
                rec.state = "error".into();
                rec.error = Some(CACHE_FILE_MISSING.into());
                rec.source_path = None;
                rec.error_at = Some(now);
                rec.bytes = 0;
                let _ = self.db.upsert_media(&rec);
                continue;
            }
            let complete = reports_complete;
            if let Some(bps) = download_bps {
                let mut rt = self.runtime.entry(key.clone()).or_default();
                rt.speed_bps = bps;
                rt.ewma_bps = if rt.ewma_bps <= 1.0 { bps as f64 } else { rt.ewma_bps * 0.7 + (bps as f64) * 0.3 };
                rt.content_started_ms.get_or_insert(now);
                if !complete {
                    let elapsed_s = (now - rt.content_started_ms.unwrap_or(now)) / 1000;
                    let is_slow = !self.storage_paused.load(Ordering::Relaxed) && elapsed_s > self.config.slow_grace_secs as i64
                        && bps < self.config.min_speed_bps as i64 && rt.active_readers == 0 && f.completed < 4 * 1024 * 1024;
                    if is_slow {
                        rt.slow_streak += 1;
                        if rt.slow_streak >= 15 { drop((rt, rec, catalog)); self.advance_candidate(&key, "slow swarm", false).await; continue; }
                    } else {
                        rt.slow_streak = 0;
                    }
                }
            }
            rec.state = if complete { "complete" } else if checking { "checking" } else { "downloading" }.into();
            if complete { rec.ready_at = Some(now); }
            let clone = rec.clone();
            let _ = self.db.upsert_media(&clone);
            drop((rec, catalog));
            if changed { self.select_episode_file(info_hash, f.index).await; }
            if complete {
                if download_bps.is_some() {
                    info!("download complete for {key} ({} bytes)", clone.total_bytes);
                    self.events.publish("library", &json!({}));
                }
                self.trigger_vod_packaging(clone.clone(), download_bps.is_some() && clone.reason == "play");
            }
        }
    }

    async fn episode_title(&self, key: &str) -> Option<String> {
        if !requires_episode_title(key) { return None; }
        let p = parse_series_id(key.strip_prefix("series:")?)?;
        self.cinemeta.get_meta("series", &p.imdb_id).await?.videos.as_deref()?.iter()
            .find(|v| v.season == Some(p.season) && v.episode == Some(p.episode))?.display_name().map(str::to_string)
    }

    async fn select_episode_file(&self, info_hash: &str, index: i32) {
        let Some(_selection) = self.try_torrent_selection(info_hash) else { return; };
        let mut indexes: Vec<i32> = self.items.iter()
            .filter(|e| e.info_hash == info_hash && e.state != "error" && !e.source_dropped).map(|e| e.file_index).collect();
        indexes.push(index);
        let _ = self.torrent.select_files(info_hash, &indexes, self.primary_for(info_hash, index)).await;
    }

    pub fn trigger_vod_packaging(&self, rec: MediaRecord, urgent: bool) {
        let key = rec.id.clone();
        if self.media.is_vod_ready(&key, &rec.info_hash, rec.file_index) || self.packaging_tasks.insert(key.clone(), ()).is_some() { return; }
        let Some(src) = [rec.mp4_path.clone(), rec.source_path.clone()].into_iter().flatten().find(|p| crate::media::intact_media_file(Path::new(p))) else { self.packaging_tasks.remove(&key); return; };
        let coord = self.clone();
        tokio::spawn(async move {
            let mid = key.split_once(':').map_or(key.as_str(), |x| x.1);
            match coord.media.ensure_vod(&key, &rec.imdb_id, &rec.info_hash, rec.file_index, Path::new(&src), urgent, rec.episode_title_verified, || coord.try_exclusive_playback(&key)).await {
                Ok(()) => {
                    if let Some(mut e) = coord.items.get_mut(&key) { e.vod_ready = true; let _ = coord.db.upsert_media(&e); }
                    coord.events.publish("library", &json!({}));
                    coord.events.publish("prepare", &json!({
                        "type": rec.media_type, "id": mid, "phase": "ready", "percent": 100,
                        "playbackPath": crate::http_api::playback_path(coord.config.release.as_deref(), "vod", &key, "/index.m3u8"),
                        "code": Value::Null
                    }));
                    if coord.config.policy.single_copy { coord.maybe_drop_source(&key).await; }
                }
                Err(e) if !e.is::<crate::media::VodPlaybackBusy>() && !e.to_string().contains("already in progress") && !e.to_string().contains("cancelled") => {
                    coord.incidents.note(format!("VOD HLS failed for {key}: {e}"));
                    coord.incidents.report("server", None, "HLS_PACKAGING_FAILED", &e.to_string(), Some(&rec.media_type), Some(mid), Some("server"),
                        json!({ "filename": rec.filename, "provider": rec.provider }));
                    coord.events.publish("prepare", &json!({
                        "type": rec.media_type, "id": mid, "phase": "failed", "percent": 100,
                        "playbackPath": Value::Null, "code": "HLS_PACKAGING_FAILED"
                    }));
                }
                Err(_) => {}
            }
            coord.packaging_tasks.remove(&key);
        });
    }

    async fn maybe_drop_source(&self, key: &str) {
        let Some(_lease) = self.try_exclusive_playback(key) else { return; };
        let Some(rec) = self.items.get(key).map(|r| r.clone()) else { return };
        let Some(_torrent) = self.try_torrent_detach(&rec.info_hash) else { return; };
        let blocked = !rec.vod_ready || rec.source_dropped || self.is_playback_protected(key)
            || self.media.live_sessions.contains_key(key)
            || [&rec.source_path, &rec.mp4_path].into_iter().flatten().any(|p| !self.owns_path(Path::new(p))
                || self.items.iter().any(|e| e.key() != key && [&e.source_path, &e.mp4_path, &e.srt_path].into_iter().flatten().any(|path| path == p)))
            || self.items.iter().any(|e| e.key() != key && e.info_hash == rec.info_hash && e.file_index == rec.file_index)
            || self.items.iter().any(|e| e.key() != key && e.info_hash == rec.info_hash && e.state != "complete" && e.state != "error");
        if blocked { return; }
        let reason = "single-copy: completed VOD replaces raw source";
        if !self.media.is_vod_ready(key, &rec.info_hash, rec.file_index)
            || cache_audit::record(&self.config, "source_replacement_started", Some(key), reason,
                json!({"source": rec.source_path, "mp4": rec.mp4_path, "vod": self.media.vod_dir(key)})).is_err() { return; }
        // The worker's file-discard calls can unlink media; only the coordinator may authorize a physical unlink.
        let shared_torrent = self.items.iter().any(|e| e.key() != key && e.info_hash == rec.info_hash);
        let detached = if shared_torrent { self.torrent.discard_file(&rec.info_hash, rec.file_index).await }
            else { self.torrent.remove_torrent(&rec.info_hash).await };
        if let Err(e) = detached {
            warn!("source replacement for {key} could not detach torrent: {e}");
            return;
        }
        if crate::db::blocking(|| {
            let _catalog = self.lock_asset_catalog();
            if self.has_other_asset_owner(&rec) { return Err(std::io::Error::other("source is shared")); }
            [&rec.source_path, &rec.mp4_path].into_iter().flatten().map(Path::new).filter(|p| self.owns_path(p) && !self.has_other_path_owner(key, p))
                .try_for_each(|p| cache_audit::remove(&self.config, Some(key), reason, p, false))
        }).is_err() { return; }
        if let Some(mut e) = self.items.get_mut(key) {
            e.source_dropped = true; e.source_path = None; e.mp4_path = None;
            let _ = self.db.upsert_media(&e);
        }
        info!("single-copy: dropped raw source for {key}; serving directly from VOD HLS");
    }

    pub async fn build_ladder(
        &self, media_type: &str, id: &str, candidates: Vec<Candidate>,
        prefer_providers: &[String], away: bool, preferences: &SourcePreferences,
    ) -> Vec<Candidate> {
        let key = format!("{media_type}:{id}");
        let vetted = vet_candidates(&self.config.policy, &self.cinemeta, media_type, id, candidates).await;
        let has_req_audio = vetted.iter().any(|c| c.required_audio.is_some());
        let foreign = self.cinemeta.get_meta(media_type, id.split(':').next().unwrap_or(id)).await.is_some_and(|m| m.is_foreign_origin());
        let filtered: Vec<_> = vetted.into_iter().filter(|c| preferences.retry || !self.source_failed_for(&key, &c.info_hash)).collect();
        let opts = RankOptions {
            min_seeders: if has_req_audio { 1 } else { self.config.min_seeders.max(1) },
            max_size_bytes: self.config.max_size_bytes, prefer_playable: self.config.prefer_playable,
            prefer_small: away || self.config.prefer_small, well_seeded: self.config.well_seeded,
            max_resolution: away.then_some(self.config.away_max_resolution),
        };
        let mut ranked = rank_candidates(filtered, &opts);
        if ranked.is_empty() { return vec![]; }

        let prefer_en = has_req_audio || foreign
            || (ranked.iter().any(has_japanese_signal) && ranked.iter().any(|c| matches!(audio_hint(c), AudioHint::English | AudioHint::EnglishMultiForeign)));
        let healthy: HashSet<String> = self.items.iter()
            .filter(|e| (e.state == "complete" || (e.state == "downloading" && e.bytes > 0)) && !self.is_source_failed(&e.info_hash))
            .map(|e| e.info_hash.clone()).collect();
        let audio = preferences.audio.as_deref().unwrap_or("en");
        let audio_rank = |c: &Candidate| -> u8 {
            if audio != "en" { return u8::from(!audio.is_empty() && !has_audio_hint(c, audio)); }
            match (prefer_en, audio_hint(c)) {
                (_, AudioHint::English) | (false, AudioHint::Unknown) => 0,
                (_, AudioHint::EnglishMultiForeign) => 1,
                (true, AudioHint::Unknown) | (false, AudioHint::NonEnglish) => 2,
                (true, AudioHint::NonEnglish) => 3,
            }
        };
        let floor = 1.max(opts.well_seeded.min(ranked.iter().map(|c| c.seeders).max().unwrap_or(0).div_ceil(2)));
        ranked.sort_by_key(|c| (
            preferences.quality_rank(c.resolution), audio_rank(c),
            (
                undesirable(c), c.seeders < opts.min_seeders,
                c.size_bytes.is_some_and(|s| s > opts.max_size_bytes),
                opts.max_resolution.zip(c.resolution).is_some_and(|(m, h)| h > m),
                c.filename.to_ascii_lowercase().contains("remux") || c.title.to_ascii_lowercase().contains("remux"),
            ),
            playability(c) >= 2, c.seeders < floor,
            if opts.prefer_small { (u8::from(!healthy.contains(&c.info_hash)), 0) } else { (tier_of(c.resolution), playability(c)) },
            audio_quality(c), !prefer_providers.contains(&c.provider),
            !self.config.cache_dir.join(format!("{}.torrent", c.info_hash)).exists(),
        ));
        if let Some(title) = self.episode_title(&key).await {
            ranked.sort_by_cached_key(|c| !filename_has_episode_title(&key, &title, &c.filename));
        }
        let mut seen = HashSet::new();
        ranked.into_iter().filter(|c| seen.insert((c.info_hash.clone(), c.file_index))).take(self.config.fallback_max_attempts.max(1)).collect()
    }

    fn library_candidates(&self, imdb_id: &str) -> Vec<Candidate> {
        let Some(dir) = self.config.fallback_cache_dir.as_deref() else { return vec![] };
        let mut known: Vec<_> = self.items.iter().filter(|i| i.imdb_id == imdb_id && !i.info_hash.is_empty())
            .map(|i| (i.info_hash.to_ascii_lowercase(), i.provider.clone(), i.resolution)).collect();
        known.extend(self.db.known_torrents(imdb_id));
        let mut seen = HashSet::new();
        known.into_iter().filter(|(h, _, _)| seen.insert(h.clone()) && dir.join(format!("{h}.torrent")).is_file())
            .map(|(info_hash, provider, resolution)| Candidate {
                provider, info_hash, file_index: -1, filename: String::new(), title: String::new(),
                seeders: 0, size_bytes: None, source: None, resolution: resolution.and_then(|r| u32::try_from(r).ok()), required_audio: None,
            }).collect()
    }

    async fn adopt_from_library(&self, key: &str, media_type: &str, imdb_id: &str, mut pool: Vec<Candidate>, reason: &str, previous: Option<&MediaRecord>) -> Option<MediaRecord> {
        let dir = self.config.fallback_cache_dir.clone()?;
        pool.retain(|c| dir.join(format!("{}.torrent", c.info_hash.to_ascii_lowercase())).is_file());
        if pool.is_empty() { return None; }
        pool.sort_by_key(|c| std::cmp::Reverse(c.resolution.unwrap_or(0)));
        let title_req = requires_episode_title(key);
        let title = if title_req { self.episode_title(key).await } else { None };

        for cand in pool {
            let (d, h) = (dir.clone(), cand.info_hash.clone());
            let Ok(Some(files)) = tokio::task::spawn_blocking(move || crate::fallback_library::torrent_files(&d, &h)).await else { continue };
            let Some(file) = match_candidate_file(key, title.as_deref(), cand.file_index, &cand.filename, &files).filter(|f| f.length > 0 && f.completed >= f.length) else { continue };
            if cand.file_index < 0 && !title_req && media_type == "series" {
                let Some(p) = key.strip_prefix("series:").and_then(parse_series_id) else { continue };
                if !episode_regex(p.season, p.episode).is_some_and(|re| re.is_match(file_basename(&file.path))) { continue; }
            }
            let now = now_ms();
            let rec = MediaRecord {
                id: key.into(), media_type: media_type.into(), imdb_id: imdb_id.into(),
                info_hash: cand.info_hash.to_ascii_lowercase(), file_index: file.index,
                filename: file_basename(&file.path).into(), provider: cand.provider, seeders: cand.seeders as i32,
                resolution: cand.resolution.map(|r| r as i32), source_path: Some(file.path.clone()),
                state: "complete".into(), reason: reason.into(), bytes: file.length, total_bytes: file.length,
                file_offset: file.offset, pinned: previous.is_some_and(|r| r.pinned),
                staged_at: now, ready_at: Some(now), last_touched_at: Some(now),
                watched_at: previous.and_then(|r| r.watched_at), evict_at: previous.and_then(|r| r.evict_at),
                episode_title_verified: title_req, ..Default::default()
            };
            let _lease = match previous {
                Some(old) => Some(self.try_exclusive_playback(&old.id)?),
                None => None,
            };
            {
                let _catalog = self.lock_asset_catalog();
                if let Some(old) = previous { self.media.drop_live(&old.id); self.media.drop_vod(&old.id, "replaced by verified library source"); }
                self.items.insert(key.into(), rec.clone());
                let _ = self.db.upsert_media(&rec);
            }
            self.cleanup_replaced_hash(previous, &rec.info_hash).await;
            info!("library {key} ({reason}): playing {} from the fallback drive", rec.filename);
            self.trigger_vod_packaging(rec.clone(), reason == "play");
            return Some(rec);
        }
        None
    }

    async fn detach_unshared_torrent(&self, hash: &str, except: Option<&str>) {
        if hash.is_empty() { return; }
        let Some(_detach) = self.try_torrent_detach(hash) else { return; };
        if !self.items.iter().any(|item| item.info_hash == hash && Some(item.key().as_str()) != except) {
            let _ = self.torrent.remove_torrent(hash).await;
        }
    }

    async fn cleanup_replaced_hash(&self, previous: Option<&MediaRecord>, new_hash: &str) {
        if let Some(old) = previous.filter(|o| o.info_hash != new_hash) {
            self.detach_unshared_torrent(&old.info_hash, None).await;
        }
    }

    pub async fn ensure(&self, media_type: &str, id: &str, reason: &str, away: bool, explicit: Option<Candidate>) -> Option<MediaRecord> {
        self.ensure_with_preferences(media_type, id, reason, away, explicit, &SourcePreferences::default()).await
    }

    async fn ensure_with_preferences(&self, media_type: &str, id: &str, reason: &str, away: bool, explicit: Option<Candidate>, preferences: &SourcePreferences) -> Option<MediaRecord> {
        if reason == "predict" && !self.config.prefetch_enabled { return None; }
        let key = format!("{media_type}:{id}");
        let lock = self.ensure_locks.entry(key.clone()).or_insert_with(|| Arc::new(Mutex::new(()))).clone();
        let _guard = lock.lock().await;

        let previous = self.items.get(&key).map(|r| r.clone());
        let unusable = previous.as_ref().is_some_and(|r| self.is_unavailable(r));
        let reselect = previous.as_ref().is_some_and(|r| reason == "download" && self.can_reselect_for_download(r, preferences));
        let lib_ok = !reselect && (unusable || previous.as_ref().is_none_or(|r| r.state == "error" || (r.state != "complete" && !self.is_playback_protected(&r.id))));
        let imdb_id = id.split(':').next().unwrap_or(id).to_string();

        if lib_ok {
            if let Some(rec) = self.adopt_from_library(&key, media_type, &imdb_id, self.library_candidates(&imdb_id), reason, previous.as_ref()).await {
                return Some(rec);
            }
        }
        if let Some(ex) = &previous {
            let same = explicit.as_ref().is_none_or(|c| c.info_hash == ex.info_hash && c.file_index == ex.file_index);
            if !unusable && ex.state != "error" && !reselect && (same || self.is_playback_protected(&ex.id)) {
                self.reattach(&ex.id, reason == "play").await;
                if ex.state == "complete" && !ex.vod_ready { self.trigger_vod_packaging(ex.clone(), reason == "play"); }
                return Some(ex.clone());
            }
        }

        let prefer = self.db.provider_affinity(&imdb_id);
        let search = self.providers.search(media_type, id, away).await;
        if lib_ok {
            let pool: Vec<_> = explicit.iter().cloned().chain(search.all.iter().cloned()).collect();
            if let Some(rec) = self.adopt_from_library(&key, media_type, &imdb_id, pool, reason, previous.as_ref()).await { return Some(rec); }
        }
        let mut ladder = self.build_ladder(media_type, id, search.all, &prefer, away, preferences).await;
        if let Some(sel) = explicit {
            ladder.retain(|c| c.info_hash != sel.info_hash || c.file_index != sel.file_index);
            ladder.insert(0, sel);
        }
        if reselect {
            let prev = previous.as_ref()?;
            let cur = preferences.quality_rank(prev.resolution.and_then(|r| u32::try_from(r).ok()));
            ladder.retain(|c| preferences.quality_rank(c.resolution) < cur && c.info_hash != prev.info_hash);
            if ladder.is_empty() { return Some(prev.clone()); }
        }
        let (mut candidate, mut attempt) = (ladder.first()?.clone(), 0usize);
        let (st, selection) = loop {
            match self.attach_candidate(&key, &candidate, reason == "play").await {
                Ok(s) => break s,
                Err(e) => warn!("add_torrent failed for {key}: {e}"),
            }
            attempt += 1;
            let Some(next) = ladder.get(attempt) else { return previous.filter(|r| !unusable && r.state != "error"); };
            candidate = next.clone();
        };

        if reason == "play" && !st.has_metadata && ladder.len() > 1 {
            for extra in ladder.iter().skip(attempt + 1).take(self.config.fg_race_candidates.saturating_sub(1)) {
                let (tc, ih, tr) = (self.torrent.clone(), extra.info_hash.clone(), self.config.trackers.clone());
                tokio::spawn(async move { let _ = tc.probe_metadata(&ih, &tr, 12).await; });
            }
        }

        let (now, title_req) = (now_ms(), requires_episode_title(&key));
        let title = if st.has_metadata && title_req { self.episode_title(&key).await } else { None };
        let matched = st.has_metadata.then(|| match_candidate_file(&key, title.as_deref(), candidate.file_index, &candidate.filename, &st.files)).flatten();
        let (source_path, bytes, total_bytes, file_offset, state) = match matched {
            Some(f) => {
                let complete = !st.checking && f.length > 0 && f.completed >= f.length;
                let missing = complete && !crate::media::intact_media_file(Path::new(&f.path));
                if missing { (None, 0, f.length, f.offset, "error") }
                else { (Some(f.path.clone()), f.completed, f.length, f.offset, if complete { "complete" } else { "downloading" }) }
            },
            None => (None, 0, candidate.size_bytes.unwrap_or(0) as i64, 0, if st.has_metadata { "downloading" } else { "fetching" }),
        };

        let rec = MediaRecord {
            id: key.clone(), media_type: media_type.into(), imdb_id, info_hash: candidate.info_hash.clone(),
            file_index: matched.map_or(candidate.file_index, |f| f.index),
            filename: matched.filter(|_| title_req).map_or_else(|| candidate.filename.clone(), |f| file_basename(&f.path).into()),
            provider: candidate.provider.clone(), seeders: candidate.seeders as i32,
            resolution: candidate.resolution.map(|r| r as i32), source_path, state: state.into(), reason: reason.into(),
            bytes, total_bytes, file_offset, piece_length: st.piece_length,
            pinned: previous.as_ref().is_some_and(|r| r.pinned), staged_at: now,
            ready_at: (state == "complete").then_some(now), last_touched_at: Some(now),
            error: (state == "error").then(|| CACHE_FILE_MISSING.into()), error_at: (state == "error").then_some(now),
            watched_at: previous.as_ref().and_then(|r| r.watched_at), evict_at: previous.as_ref().and_then(|r| r.evict_at),
            episode_title_verified: title_req && matched.is_some(), ..Default::default()
        };

        let _lease = if let Some(old) = &previous {
            let Some(lease) = self.try_exclusive_playback(&old.id) else { return self.get_record(media_type, id); };
            Some(lease)
        } else { None };
        if let Some(old) = &previous {
            if old.id != key || (!unusable && old.state != "error" && (self.is_playback_protected(&old.id) || self.items.get(&old.id).is_some_and(|i| i.state == "complete"))) {
                if candidate.info_hash != old.info_hash {
                    drop(selection);
                    self.detach_unshared_torrent(&candidate.info_hash, None).await;
                }
                return self.get_record(media_type, id).or_else(|| Some(old.clone()));
            }
            self.media.drop_live(&old.id);
            self.media.drop_vod(&old.id, "replaced by a different source");
        }
        let catalog = self.lock_asset_catalog();
        self.items.insert(key.clone(), rec.clone());
        let mut rt = self.runtime.entry(key.clone()).or_default();
        rt.ladder = ladder; rt.attempt = attempt; rt.reset_progress();
        if reason == "play" { rt.playback_until_ms = now + 180_000; }
        drop(rt);
        let _ = self.db.upsert_media(&rec);
        drop(catalog);
        drop(selection);
        self.cleanup_replaced_hash(previous.as_ref(), &rec.info_hash).await;
        if rec.file_index != candidate.file_index { self.select_episode_file(&rec.info_hash, rec.file_index).await; }
        info!("staged {key} ({reason}): {} seeders, {}", candidate.seeders, rec.filename);
        if rec.state == "complete" { self.trigger_vod_packaging(rec.clone(), reason == "play"); }
        if rec.error.as_deref() == Some(CACHE_FILE_MISSING) {
            self.detach_unshared_torrent(&rec.info_hash, Some(&key)).await;
            return None;
        }
        Some(rec)
    }

    async fn attach_candidate(&self, key: &str, c: &Candidate, foreground: bool) -> anyhow::Result<(TorrentStatus, OwnedRwLockReadGuard<()>)> {
        let selection = self.try_torrent_selection(&c.info_hash).ok_or_else(|| anyhow::anyhow!("torrent eviction in progress"))?;
        let mut indexes: Vec<i32> = self.items.iter()
            .filter(|i| i.key() != key && i.info_hash == c.info_hash && i.state != "error" && !i.source_dropped)
            .map(|i| i.file_index).collect();
        indexes.push(c.file_index);
        let primary = if foreground { c.file_index } else { self.primary_for(&c.info_hash, c.file_index) };
        let status = self.torrent.add_torrent(&c.info_hash, &indexes, primary, &self.config.trackers).await?;
        Ok((status, selection))
    }

    async fn advance_candidate(&self, key: &str, reason: &str, torrent_wide: bool) {
        let Some(orig) = self.items.get(key).map(|r| r.clone()) else { return };
        let lock = self.ensure_locks.entry(key.into()).or_insert_with(|| Arc::new(Mutex::new(()))).clone();
        let _guard = lock.lock().await;
        let Some(_lease) = self.try_exclusive_playback(key) else { return; };
        let Some(rec) = self.items.get(key).map(|r| r.clone()).filter(|r| r.state != "error" && r.info_hash == orig.info_hash && r.staged_at == orig.staged_at) else { return };
        self.fail_source(&if torrent_wide { rec.info_hash.clone() } else { format!("{key}|{}", rec.info_hash) }, reason);

        let alts: Vec<_> = self.runtime.get(key).map(|rt| {
            rt.ladder.iter().enumerate().skip(rt.attempt + 1)
                .filter(|(_, c)| !self.source_failed_for(key, &c.info_hash)).map(|(i, c)| (i, c.clone())).collect()
        }).unwrap_or_default();
        self.detach_unshared_torrent(&rec.info_hash, Some(key)).await;
        let mut next = None;
        for (i, c) in alts {
            match self.attach_candidate(key, &c, rec.reason == "play").await {
                Ok(st) => { next = Some((i, c, st)); break; }
                Err(e) => warn!("fallback source for {key} could not be opened: {e}"),
            }
        }
        let Some((attempt, cand, (st, _selection))) = next else {
            if let Some(mut e) = self.items.get_mut(key) {
                e.state = "error".into(); e.error = Some(reason.into()); e.error_at = Some(now_ms());
                let _ = self.db.upsert_media(&e);
            }
            self.incidents.note(format!("all candidates failed for {key}: {reason}"));
            if rec.reason == "play" {
                let mid = key.split_once(':').map_or(key, |x| x.1);
                self.incidents.report("server", None, "SOURCE_FAILED", &format!("All candidates failed for {key}: {reason}"),
                    Some(&rec.media_type), Some(mid), Some("server"),
                    json!({ "lastFilename": rec.filename, "lastProvider": rec.provider, "seeders": rec.seeders, "providerHealth": self.providers.health_snapshot() }));
            }
            warn!("all candidates failed for {key}: {reason}");
            return;
        };

        if let Some(mut rt) = self.runtime.get_mut(key) { rt.attempt = attempt; rt.reset_progress(); }
        self.incidents.note(format!("fallback for {key} ({reason}) -> {}", cand.filename));
        info!("fallback for {key} ({reason}): {}", cand.filename);
        self.media.drop_live(key);
        self.media.drop_vod(key, "source fallback");
        let _catalog = self.lock_asset_catalog();
        if let Some(mut e) = self.items.get_mut(key) {
            *e = MediaRecord {
                id: e.id.clone(), media_type: e.media_type.clone(), imdb_id: e.imdb_id.clone(),
                reason: e.reason.clone(), pinned: e.pinned, last_touched_at: e.last_touched_at,
                watched_at: e.watched_at, evict_at: e.evict_at,
                info_hash: cand.info_hash, file_index: cand.file_index, filename: cand.filename,
                provider: cand.provider, seeders: cand.seeders as i32, resolution: cand.resolution.map(|r| r as i32),
                total_bytes: cand.size_bytes.unwrap_or(0) as i64, piece_length: st.piece_length,
                state: if st.has_metadata { "downloading" } else { "fetching" }.into(), staged_at: now_ms(), ..Default::default()
            };
            let _ = self.db.upsert_media(&e);
        }
    }

    fn can_reselect_for_download(&self, r: &MediaRecord, p: &SourcePreferences) -> bool {
        p.quality.is_some() && p.quality_rank(r.resolution.and_then(|x| u32::try_from(x).ok())) != (0, 0)
            && r.reason == "predict" && r.state != "complete" && r.state != "error"
            && !self.packaging_tasks.contains_key(&r.id) && !self.is_playback_protected(&r.id)
    }

    pub async fn prepare_status(&self, media_type: &str, id: &str, format: &str, away: bool, preferences: SourcePreferences) -> PrepareResponse {
        let (offline, key) = (format == "download", format!("{media_type}:{id}"));
        let Some(_lease) = self.try_playback_lease(&key) else { return PrepareResponse::status("resolving", 0, None, None); };
        if self.preparing.contains_key(&key) { return PrepareResponse::status("resolving", 0, None, None); }
        // Also repair a raw file that disappeared between scheduled checks.
        self.reconcile_cache_record(&key);
        let record = self.get_record(media_type, id);
        if preferences.retry {
            self.preparation_misses.remove(&key);
            self.source_failures.retain(|k, _| !k.starts_with(&format!("{key}|")));
            if let Some(rec) = &record {
                if self.media.vod_sessions.get(&rec.id).is_some_and(|s| s.failed) { self.media.drop_vod(&rec.id, "retry failed VOD package"); }
            }
        }
        if preferences.rebuild {
            if let Some(rec) = &record {
                if !self.media.is_vod_ready(&rec.id, &rec.info_hash, rec.file_index) { self.media.drop_live(&rec.id); }
            }
        }
        let should_start = record.as_ref().is_none_or(|r| {
            r.error.as_deref() == Some(CACHE_FILE_MISSING)
                || (preferences.retry && (r.state == "error" || (offline && self.can_reselect_for_download(r, &preferences))))
        });
        if should_start {
            if self.preparation_misses.get(&key).is_some_and(|m| m.elapsed() < Duration::from_secs(180)) {
                return PrepareResponse::status("failed", 0, None, Some("NO_PLAYABLE_SOURCE"));
            }
            if let dashmap::mapref::entry::Entry::Vacant(e) = self.preparing.entry(key.clone()) {
                e.insert(());
                let (coord, mt, mid) = (self.clone(), media_type.to_string(), id.to_string());
                tokio::spawn(async move {
                    if coord.ensure_with_preferences(&mt, &mid, if offline { "download" } else { "play" }, away, None, &preferences).await.is_none() {
                        coord.preparation_misses.insert(key.clone(), Instant::now());
                        if coord.preparation_misses.len() > 512 { coord.preparation_misses.retain(|_, t| t.elapsed() < Duration::from_secs(180)); }
                    }
                    coord.preparing.remove(&key);
                });
            }
            return PrepareResponse::status("resolving", 0, None, None);
        }

        let r = record.unwrap();
        if !offline && r.state != "error" { self.heartbeat(media_type, id); }
        self.reattach(&r.id, false).await;

        let pct = if r.total_bytes > 0 { ((r.bytes.max(0) as f64 / r.total_bytes as f64) * 100.0).min(100.0) as u8 } else { 0 };
        if r.state == "error" { return PrepareResponse::status("failed", pct, None, Some("SOURCE_FAILED")); }
        let want_hls = offline || format == "hls" || self.config.policy.tv_always_hls;
        let hls_path = |kind: &str| Some(crate::http_api::playback_path(self.config.release.as_deref(), kind, &r.id, "/index.m3u8"));

        if want_hls && self.media.is_vod_ready(&r.id, &r.info_hash, r.file_index) {
            if offline { self.heartbeat(media_type, id); } else { self.predict_next(media_type, id); }
            return PrepareResponse::status("ready", 100, hls_path("vod"), None);
        }
        if r.state == "complete" {
            if !offline { self.predict_next(media_type, id); }
            if !want_hls { return PrepareResponse::status("ready", 100, None, None); }
            if !offline && self.media.is_live_ready(&r.id, &r.info_hash, r.file_index) { return PrepareResponse::status("ready", 100, hls_path("live"), None); }
            if self.media.vod_sessions.get(&r.id).is_some_and(|s| s.failed) { return PrepareResponse::status("failed", 100, None, Some("HLS_PACKAGING_FAILED")); }
            self.trigger_vod_packaging(r, true);
            return PrepareResponse::status("converting", 100, None, None);
        }
        if !offline && want_hls && r.state == "downloading" && r.total_bytes > 0 {
            if let Some(live) = self.media.live_sessions.get(&r.id) {
                let dead = live.failed.load(Ordering::Relaxed) || (live.exited.load(Ordering::Relaxed) && !live.complete.load(Ordering::Relaxed));
                drop(live);
                if dead { self.media.drop_live(&r.id); }
            }
            if self.media.is_live_ready(&r.id, &r.info_hash, r.file_index) {
                self.predict_next(media_type, id);
                return PrepareResponse::status("ready", pct, hls_path("live"), None);
            }
            if let Some(src) = &r.source_path {
                let _ = self.torrent.set_focus(&[r.info_hash.clone()], 128 * 1024).await;
                let _ = self.torrent.set_window(&r.info_hash, r.file_index, 0, 32 * 1024 * 1024).await;
                let needs_tail = Path::new(src).extension().and_then(|e| e.to_str()).is_some_and(|e| matches!(e.to_ascii_lowercase().as_str(), "mp4" | "m4v" | "mov"));
                let (opening, tail_start) = (r.total_bytes.min(4 * 1024 * 1024), (r.total_bytes - 1024 * 1024).max(0));
                let ready_bounds = || self.torrent.available_end(&r.info_hash, r.file_offset, r.total_bytes, 0) >= opening - 1
                    && (!needs_tail || self.torrent.available_end(&r.info_hash, r.file_offset, r.total_bytes, tail_start) >= r.total_bytes - 1);
                let mut ok = ready_bounds();
                if !ok && r.bytes >= opening { let _ = self.torrent.get_status(&r.info_hash, true).await; ok = ready_bounds(); }
                if ok && (self.runtime.get(&r.id).map_or(0.0, |x| x.ewma_bps.max(x.speed_bps as f64)) >= 250_000.0 || r.bytes >= 8 * 1024 * 1024 || pct >= 15) {
                    self.media.ensure_live(&r.id, &r.imdb_id, &r.info_hash, r.file_index, Path::new(src), r.file_offset, r.total_bytes, self.torrent.clone());
                    return PrepareResponse::status("converting", pct, None, None);
                }
            }
        }
        PrepareResponse::status(if r.state == "fetching" { "resolving" } else { "downloading" }, pct, None, None)
    }

    pub fn predict_next(&self, media_type: &str, id: &str) {
        if !self.config.prefetch_enabled { return; }
        let key = format!("{media_type}:{id}");
        if self.predict_recent.get(&key).is_some_and(|t| t.elapsed() < Duration::from_secs(120)) { return; }
        self.predict_recent.insert(key.clone(), Instant::now());
        if self.predict_recent.len() > 256 { self.predict_recent.retain(|_, t| t.elapsed() < Duration::from_secs(120)); }
        let now = now_ms();
        let explicit = self.playback_next.get(&key).filter(|e| e.1 > now).map(|e| e.0.clone());
        let airing = self.channel_programs.get(&key).filter(|e| e.1 > now).map(|e| e.0.clone());
        let (coord, mt, mid) = (self.clone(), media_type.to_string(), id.to_string());
        tokio::spawn(async move {
            let next = match explicit {
                Some(None) => return,
                Some(Some(p)) => Some(p),
                None => match airing {
                    Some(p) => Some(p),
                    None if mt == "series" => coord.cinemeta.next_episode(&mid).await.map(|n| ("series".into(), n)),
                    None => None,
                },
            };
            let Some((nt, nid)) = next else { return };
            coord.next_of.insert(format!("{nt}:{nid}"), key);
            if !coord.get_record(&nt, &nid).is_some_and(|r| r.state == "error" && now_ms() - r.error_at.unwrap_or(0) < 600_000) {
                let _ = coord.ensure(&nt, &nid, "predict", false, None).await;
            }
        });
    }

    pub fn enqueue_warm(&self, media_type: &str, id: &str, discovery_only: bool) {
        if !self.config.prefetch_enabled { return; }
        let key = format!("{media_type}:{id}");
        if self.warm_recent.get(&key).is_some_and(|l| l.0.elapsed() < Duration::from_secs(600) && (discovery_only || !l.1)) { return; }
        self.warm_recent.insert(key.clone(), (Instant::now(), discovery_only));
        if self.warm_recent.len() > 512 {
            if let Some(k) = self.warm_recent.iter().next().map(|e| e.key().clone()) { self.warm_recent.remove(&k); }
        }
        let (coord, mt, mid) = (self.clone(), media_type.to_string(), id.to_string());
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
            let Some(top) = ladder.first() else { coord.warm_recent.remove(&key); return; };
            let _ = coord.torrent.probe_metadata(&top.info_hash, &coord.config.trackers, 12).await;
            if discovery_only || coord.get_record(&mt, &mid).is_some_and(|r| r.state != "error") { return; }
            if !coord.has_headroom(1.0, coord.config.max_concurrent_downloads + 2)
                || coord.ensure(&mt, &mid, "predict", false, Some(top.clone())).await.is_none()
            {
                coord.warm_recent.remove(&key);
            }
        });
    }

    pub fn ready_episodes_for(&self, show_id: &str) -> Vec<String> {
        let mut list: Vec<(u8, String)> = self.items.iter()
            .filter(|r| r.media_type == "series" && r.imdb_id == show_id && r.state == "complete" && !self.is_unavailable(&r))
            .filter_map(|r| Some((u8::from(!self.media.is_vod_ready(&r.id, &r.info_hash, r.file_index)), r.id.strip_prefix("series:")?.into())))
            .collect();
        list.sort();
        list.into_iter().map(|(_, id)| id).collect()
    }

    pub fn cache_state_json(&self, media_type: &str, id: &str) -> Value {
        let Some(rec) = self.get_record(media_type, id) else { return json!({ "state": "none", "percent": 0, "ready": false }); };
        if rec.state == "complete" {
            let ready = self.media.is_vod_ready(&rec.id, &rec.info_hash, rec.file_index) || (!self.config.policy.tv_always_hls && rec.mp4_path.is_some());
            return json!({ "state": if ready { "complete" } else { "converting" }, "percent": 100, "ready": ready });
        }
        let pct = if rec.total_bytes > 0 { ((rec.bytes.max(0) as f64 / rec.total_bytes as f64) * 100.0).min(99.0) as u8 } else { 0 };
        json!({ "state": rec.state, "percent": pct, "ready": false })
    }

    pub async fn describe_title(&self, media_type: &str, id: &str, name_hint: Option<&str>, poster_hint: Option<&str>) -> Value {
        let meta = self.cinemeta.get_meta(media_type, id).await;
        let progress = self.db.progress_for_show(id);
        let next = if media_type == "movie" {
            let p = progress.iter().find(|e| e.id == id);
            (!p.is_some_and(|e| e.watched)).then(|| json!({
                "type": "movie", "id": id, "season": Value::Null, "episode": Value::Null,
                "name": meta.as_ref().and_then(|m| m.name.clone()),
                "resume": p.map_or(0.0, |e| e.position), "duration": p.map_or(0.0, |e| e.duration),
                "cache": self.cache_state_json("movie", id)
            }))
        } else {
            let (ordered, now) = (meta.as_ref().map(episodes).unwrap_or_default(), now_ms());
            let chosen = match progress.iter().find(|e| !e.reset) {
                Some(l) if !l.watched => parse_series_id(&l.id).map(|p| {
                    let n = ordered.iter().find(|v| v.season == Some(p.season) && v.episode == Some(p.episode)).and_then(|v| v.display_name().map(str::to_string));
                    (p.season, p.episode, n, l.position, l.duration)
                }),
                Some(l) => parse_series_id(&l.id).and_then(|p| {
                    let pos = ordered.iter().position(|v| v.season == Some(p.season) && v.episode == Some(p.episode))?;
                    ordered.iter().skip(pos + 1).find_map(|v| {
                        let (s, e) = (v.season.unwrap_or(1), v.episode.unwrap_or(1));
                        let eid = format!("{id}:{s}:{e}");
                        (aired(v, now) && !progress.iter().any(|pr| pr.id == eid && pr.watched)).then(|| (s, e, v.display_name().map(str::to_string), 0.0, 0.0))
                    })
                }),
                None => ordered.iter().find(|v| v.season.unwrap_or(0) > 0 && aired(v, now))
                    .map(|v| (v.season.unwrap_or(1), v.episode.unwrap_or(1), v.display_name().map(str::to_string), 0.0, 0.0)),
            };
            chosen.map(|(s, e, ename, resume, dur)| {
                let eid = format!("{id}:{s}:{e}");
                json!({ "type": "series", "id": eid, "season": s, "episode": e, "name": ename, "resume": resume, "duration": dur, "cache": self.cache_state_json("series", &eid) })
            })
        };
        json!({
            "type": media_type, "id": id,
            "name": name_hint.map(str::to_string).or_else(|| meta.as_ref().and_then(|m| m.name.clone())).unwrap_or_else(|| id.into()),
            "poster": poster_hint.map(str::to_string).or_else(|| meta.as_ref().and_then(|m| m.poster.clone())),
            "background": meta.as_ref().and_then(|m| m.background.clone()),
            "inList": self.db.has_mylist(id), "completed": meta.is_some() && next.is_none(), "next": next
        })
    }

    fn recently_played(&self, rec: &MediaRecord) -> bool {
        rec.reason == "play" && now_ms().saturating_sub(rec.last_touched_at.unwrap_or(rec.staged_at)) < 24 * 60 * 60 * 1000
    }

    fn is_evictable(&self, key: &str, rec: &MediaRecord, emergency: bool) -> bool {
        self.is_local(rec) && (emergency || (!rec.pinned && !self.recently_played(rec)
            && !self.next_of.get(key).is_some_and(|cur| self.recent_playback_next.get(cur.value()).is_some_and(|until| *until > now_ms()))))
            && !self.is_playback_protected(key) && !self.is_next_of_playing(key) && !self.media.live_sessions.contains_key(key)
    }

    fn has_other_asset_owner(&self, rec: &MediaRecord) -> bool {
        !rec.info_hash.is_empty() && rec.file_index >= 0 && self.items.iter().any(|e| {
            e.key() != &rec.id && e.info_hash == rec.info_hash && e.file_index == rec.file_index
        })
    }

    fn has_other_path_owner(&self, key: &str, path: &Path) -> bool {
        let canonical = path.canonicalize().ok();
        self.items.iter().any(|e| e.key() != key && [&e.source_path, &e.mp4_path, &e.srt_path]
            .into_iter().flatten().map(Path::new).any(|other| other == path ||
                canonical.as_ref().is_some_and(|p| other.canonicalize().is_ok_and(|o| o == *p))))
    }

    fn unowned_paths<'a>(&self, rec: &'a MediaRecord) -> HashSet<&'a Path> {
        let shared = self.has_other_asset_owner(rec);
        [&rec.source_path, &rec.mp4_path, &rec.srt_path].into_iter().flatten().map(Path::new)
            .filter(|p| !shared && self.owns_path(p) && !self.has_other_path_owner(&rec.id, p))
            .collect()
    }

    pub async fn evict(&self, key: &str, reason: &str) {
        let busy = || self.is_playback_protected(key) || self.is_next_of_playing(key) || self.packaging_tasks.contains_key(key) || self.media.live_sessions.contains_key(key);
        if busy() { return; }
        let lock = self.ensure_locks.entry(key.into()).or_insert_with(|| Arc::new(Mutex::new(()))).clone();
        let Ok(_guard) = lock.try_lock() else { return };
        let Some(_lease) = self.try_exclusive_playback(key) else { return; };
        if busy() { return; }
        let Some(rec) = self.items.get(key).map(|r| r.clone()) else { return };
        let _torrent = if rec.info_hash.is_empty() { None } else {
            let Some(guard) = self.try_torrent_detach(&rec.info_hash) else { return; };
            Some(guard)
        };
        // Policy rejection (wrong episode/release) may override a resume grace period, never active playback.
        if reason != "release now avoided by policy" && !self.is_evictable(key, &rec, reason == "storage reserve") { return; }
        if cache_audit::record(&self.config, "eviction_started", Some(key), reason, json!({
            "state": rec.state, "files": self.unowned_paths(&rec), "vod": self.media.vod_dir(key), "bytes": rec.bytes,
            "lastTouchedAt": rec.last_touched_at, "recentlyPlayed": self.recently_played(&rec)
        })).is_err() { return; }
        if !rec.info_hash.is_empty() {
            let shared: Vec<_> = self.items.iter().filter(|e| e.key() != key && e.info_hash == rec.info_hash)
                .map(|e| (e.key().clone(), e.file_index)).collect();
            let detached = if shared.iter().any(|(_, index)| *index == rec.file_index) { Ok(()) } else if !shared.is_empty() {
                let mut sibling_leases = Vec::new();
                for (sibling, _) in &shared {
                    let Some(lease) = self.try_exclusive_playback(sibling) else { return; };
                    if self.is_playback_protected(sibling) || self.media.live_sessions.contains_key(sibling) { return; }
                    sibling_leases.push(lease);
                }
                self.torrent.discard_file(&rec.info_hash, rec.file_index).await
            } else { self.torrent.remove_torrent(&rec.info_hash).await };
            if let Err(e) = detached {
                // A seeded file may have no worker job. For any other failure, keep the file.
                if !e.to_string().contains("download not found") {
                    let _ = cache_audit::record(&self.config, "eviction_deferred", Some(key), reason,
                        json!({"why": "torrent detach did not complete", "error": e.to_string()}));
                    return;
                }
            }
        }
        if busy() || (reason != "release now avoided by policy"
            && !self.items.get(key).is_some_and(|r| self.is_evictable(key, &r, reason == "storage reserve"))) { return; }
        let removed = crate::db::blocking(|| {
            let _catalog = self.lock_asset_catalog();
            let Some(current) = self.items.get(key).map(|r| r.clone()) else { return false; };
            // A torrent event may have published a resolved file index during the detach.
            if current.info_hash != rec.info_hash || current.file_index != rec.file_index { return false; }
            if self.unowned_paths(&current).into_iter().try_for_each(|p| {
                cache_audit::remove(&self.config, Some(key), reason, p, false)
            }).is_err() { return false; }
            if let Err(e) = self.db.delete_media(key) {
                warn!("could not remove cache record for {key}: {e}");
                return false;
            }
            self.items.remove(key);
            true
        });
        if !removed { return; }
        self.runtime.remove(key);
        self.media.drop_vod(key, reason);
        let _ = cache_audit::record(&self.config, "eviction_finished", Some(key), reason, json!({}));
        info!("evicted {key} ({reason})");
    }

    pub fn used_bytes(&self) -> u64 {
        let mut seen = HashSet::new();
        self.items.iter().filter(|r| self.is_local(r) && !r.source_dropped).fold(self.media.local_vod_bytes(), |acc, r| {
            if seen.insert(r.source_path.clone().unwrap_or_else(|| r.id.clone())) { acc.saturating_add(r.bytes.max(0) as u64) } else { acc }
        })
    }

    async fn janitor_loop(&self) {
        let mut tick = tokio::time::interval(Duration::from_secs(30));
        let mut integrity_checked = Instant::now();
        loop {
            tick.tick().await;
            if integrity_checked.elapsed() >= Duration::from_secs(120) {
                let coord = self.clone();
                if let Err(e) = tokio::task::spawn_blocking(move || coord.reconcile_cache()).await {
                    warn!("cache integrity sweep failed: {e}");
                }
                integrity_checked = Instant::now();
            }
            self.media.sweep_live();
            self.prune_caches();
            if !self.config.is_current_release() { continue; }
            let (now, ret_ms) = (now_ms(), (self.config.policy.retention_secs as i64) * 1000);
            let expired: Vec<String> = self.items.iter()
                .filter(|e| self.is_evictable(e.key(), e.value(), false) && !self.is_unavailable(e.value())
                    && now - e.last_touched_at.or(e.watched_at).or(e.ready_at).unwrap_or(e.staged_at) >= ret_ms)
                .map(|e| e.key().clone()).collect();
            for k in expired { self.evict(&k, "retention expired").await; }
            self.enforce_storage_limits().await;
        }
    }

    /// Drops expired or orphaned entries from the in-memory coordination maps. Entries that an
    /// ensure, packaging task, reader or playback window still depends on are left alone.
    pub fn prune_caches(&self) {
        let (now, instant_ttl) = (now_ms(), |t: &Instant, secs: u64| t.elapsed() < Duration::from_secs(secs));
        self.recent_playback_next.retain(|_, until| *until > now);
        self.playback_next.retain(|_, v| v.1 > now);
        self.channel_programs.retain(|_, v| v.1 > now);
        self.source_failures.retain(|_, v| v.0 > now);
        self.preparation_misses.retain(|_, t| instant_ttl(t, 180));
        self.predict_recent.retain(|_, t| instant_ttl(t, 120));
        self.warm_recent.retain(|_, v| instant_ttl(&v.0, 600));
        self.prefetch_missed.retain(|_, t| instant_ttl(t, 6 * 3600));
        self.next_of.retain(|_, cur| self.items.contains_key(cur.as_str()));
        self.runtime.retain(|k, rt| {
            self.items.contains_key(k) || rt.active_readers > 0 || rt.playback_until_ms > now
                || self.packaging_tasks.contains_key(k) || self.preparing.contains_key(k)
        });
        // strong_count == 1 means nobody holds or is waiting on this lock; dashmap serialises this with entry().
        self.ensure_locks.retain(|_, l| Arc::strong_count(l) > 1);
        self.playback_leases.retain(|_, l| Arc::strong_count(l) > 1);
        self.torrent_leases.retain(|_, l| Arc::strong_count(l) > 1);
    }

    async fn enforce_storage_limits(&self) {
        if !self.config.is_current_release() { return; }
        let target_free = self.config.policy.min_free_bytes.saturating_add(1_000_000_000);
        let low_disk = self.refresh_free_bytes() < target_free;
        if !low_disk && self.used_bytes() <= self.config.policy.max_bytes { return; }
        let mut cands: Vec<_> = self.items.iter()
            .filter(|e| self.is_evictable(e.key(), e.value(), low_disk))
            .map(|e| (e.last_touched_at.unwrap_or(e.staged_at), e.key().clone())).collect();
        cands.sort_by_key(|(ts, _)| *ts);
        let mut no_gain = 0u32;
        for (_, k) in cands {
            let (over_cap, before) = (self.used_bytes() > self.config.policy.max_bytes, self.refresh_free_bytes());
            let still_low = before < target_free;
            if !still_low && !over_cap { break; }
            self.evict(&k, if still_low { "storage reserve" } else { "cache cap" }).await;
            let after = self.refresh_free_bytes();
            if after >= target_free && self.used_bytes() <= self.config.policy.max_bytes { break; }
            if still_low && !over_cap {
                if after <= before.saturating_add(1_048_576) {
                    no_gain += 1;
                    if no_gain >= 3 { warn!("stopping low-disk eviction after {no_gain} evictions freed <1MB (free={after} bytes)"); break; }
                } else { no_gain = 0; }
            }
        }
    }
}

pub(crate) fn requires_episode_title(key: &str) -> bool { key.starts_with("series:tt0149460:") }
fn file_basename(path: &str) -> &str { Path::new(path).file_name().and_then(|n| n.to_str()).unwrap_or("") }
fn episode_regex(s: i32, e: i32) -> Option<Regex> {
    Regex::new(&format!(r"(?i)(?:^|[ ._\[(\-])(?:s0*{s}[ ._-]*e0*{e}|0*{s}x0*{e})(?:[^0-9]|$)")).ok()
}

fn match_candidate_file<'a>(key: &str, title: Option<&str>, file_index: i32, filename: &str, files: &'a [TorrentFileInfo]) -> Option<&'a TorrentFileInfo> {
    if requires_episode_title(key) { match_titled_episode(key, title?, file_index, files) }
    else { match_episode_file_raw(key, file_index, filename, files) }
}

fn match_record_file<'a>(rec: &MediaRecord, title: Option<&str>, files: &'a [TorrentFileInfo]) -> Option<&'a TorrentFileInfo> {
    if requires_episode_title(&rec.id) && rec.episode_title_verified {
        let src = rec.source_path.as_deref()?;
        return files.iter().find(|f| f.index == rec.file_index && f.path == src);
    }
    match_candidate_file(&rec.id, title, rec.file_index, &rec.filename, files)
}

fn match_titled_episode<'a>(key: &str, title: &str, file_index: i32, files: &'a [TorrentFileInfo]) -> Option<&'a TorrentFileInfo> {
    let mut m = files.iter().filter(|f| is_video_file(&f.path) && filename_has_episode_title(key, title, &f.path));
    let first = m.next()?;
    if first.index == file_index { return Some(first); }
    let Some(second) = m.next() else { return Some(first) };
    std::iter::once(second).chain(m).find(|f| f.index == file_index)
}

fn filename_has_episode_title(key: &str, title: &str, path: &str) -> bool {
    static NUMBER: Lazy<Regex> = Lazy::new(|| Regex::new(r"(?i)(?:^|[ ._\[(\-])(?:s\d+[ ._-]*e\d+|\d+x\d+)(?:[ ._\[(\-]|$)").unwrap());
    static PART: Lazy<Regex> = Lazy::new(|| Regex::new(r"(?i)(?:^|[^a-z0-9])(?:part|pt|cd|disc)[ ._-]*[0-9ivx]+(?:[^a-z0-9]|$)").unwrap());
    let compact = |t: &str| -> String { t.chars().filter(|c| c.is_ascii_alphanumeric()).map(|c| c.to_ascii_lowercase()).collect() };
    let expected = compact(title);
    if expected.is_empty() { return false; }
    let stem = if is_video_file(path) { Path::new(path).file_stem().and_then(|s| s.to_str()).unwrap_or("") } else { file_basename(path) };
    if key.starts_with("series:tt0149460:6:") { return !PART.is_match(stem) && compact(stem).contains(&expected); }
    let name = compact(NUMBER.find(stem).map_or(stem, |m| &stem[m.end()..]));
    let name = name.strip_prefix("futurama").unwrap_or(&name);
    name.starts_with(&expected) || title.strip_prefix("The ").is_some_and(|s| name.starts_with(&compact(s)))
}

fn match_episode_file_raw<'a>(record_id: &str, file_index: i32, filename_hint: &str, files: &'a [TorrentFileInfo]) -> Option<&'a TorrentFileInfo> {
    let indexed = files.iter().find(|f| f.index == file_index);
    let fallback = || indexed.or_else(|| (files.len() == 1).then(|| &files[0]));
    let Some(p) = record_id.strip_prefix("series:").and_then(parse_series_id) else { return fallback(); };
    let Some(re) = episode_regex(p.season, p.episode) else { return indexed };
    let matches: Vec<_> = files.iter().filter(|f| { let b = file_basename(&f.path); is_video_file(b) && re.is_match(b) }).collect();
    if let Some(i) = indexed.filter(|i| matches.iter().any(|m| m.index == i.index)) { return Some(i); }
    let hint = file_basename(filename_hint);
    if !hint.is_empty() { if let Some(exact) = matches.iter().find(|m| file_basename(&m.path) == hint) { return Some(*exact); } }
    if matches.len() == 1 { return Some(matches[0]); }
    if matches.is_empty() {
        static EP_NUM: Lazy<Regex> = Lazy::new(|| Regex::new(r"(?i)(?:^|[ ._\[(\-])(?:s\d+[ ._-]*e\d+|\d+x\d+)(?:[^0-9]|$)").unwrap());
        let file = fallback()?;
        let name = file_basename(&file.path);
        if name.is_empty() || EP_NUM.is_match(name) || (EP_NUM.is_match(hint) && !re.is_match(hint)) { return None; }
        if is_video_file(name) && (files.iter().filter(|f| is_video_file(&f.path)).count() == 1 || re.is_match(hint)) { return Some(file); }
    }
    None
}

fn is_video_file(path: &str) -> bool {
    Path::new(path).extension().and_then(|e| e.to_str())
        .is_some_and(|e| matches!(e.to_ascii_lowercase().as_str(), "mp4" | "mkv" | "m4v" | "mov" | "webm" | "avi" | "ts" | "m2ts"))
}

pub fn statvfs_free(path: &Path) -> u64 {
    let Ok(cpath) = std::ffi::CString::new(path.to_string_lossy().as_bytes()) else { return 0 };
    let mut sv: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(cpath.as_ptr(), &mut sv) } == 0 { (sv.f_bavail as u64).saturating_mul(sv.f_frsize as u64) } else { 0 }
}

#[cfg(test)]
mod tests {
    use super::*;

    static ENV: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn coordinator(tag: &str) -> (Coordinator, std::path::PathBuf) {
        let root = std::env::temp_dir().join(format!("streamd-coord-{tag}-{}-{}", std::process::id(), now_ms()));
        let _g = ENV.lock().unwrap_or_else(|e| e.into_inner());
        for (k, v) in [("CACHE_DIR", "cache"), ("LIVE_DIR", "live"), ("STATE_DIR", "state"), ("CHANNELS_FILE", "none.json"), ("TORRENTD_SOCK", "sock"), ("POLICY_FILE", "none.toml")] {
            std::env::set_var(k, root.join(v));
        }
        std::env::set_var("PREFETCH", "0");
        let config = Arc::new(Config::load());
        std::fs::create_dir_all(&config.cache_dir).unwrap();
        let db = Db::open(&config.state_dir, None).unwrap();
        let torrent = TorrentClient::new(config.torrentd_sock.clone(), CancellationToken::new());
        let cinemeta = CinemetaClient::new("http://127.0.0.1:9".into(), db.clone());
        let providers = ProviderAggregator::new(config.clone(), db.clone(), cinemeta.clone());
        let channels = Channels::load(&config.channels_file, &config.channels_tz, cinemeta.clone(), db.clone());
        let media = MediaPackager::new(config.clone());
        let incidents = IncidentManager::new(db.clone(), None, None);
        (Coordinator::new(config, db, torrent, providers, cinemeta, channels, media, EventHub::new(), incidents), root)
    }

    fn record(coord: &Coordinator, id: &str, file: &str) -> MediaRecord {
        let path = coord.config.cache_dir.join(file);
        std::fs::write(&path, b"x").unwrap();
        let rec = MediaRecord {
            id: id.into(), media_type: "movie".into(), imdb_id: "tt1".into(), state: "complete".into(), staged_at: 1,
            source_path: Some(path.to_string_lossy().into()), ..Default::default()
        };
        coord.items.insert(id.into(), rec.clone());
        rec
    }

    #[tokio::test]
    async fn prune_drops_expired_state_but_keeps_in_flight_entries() {
        let (c, root) = coordinator("prune");
        let now = now_ms();
        c.playback_next.insert("old".into(), (None, now - 1));
        c.playback_next.insert("live".into(), (None, now + 60_000));
        c.channel_programs.insert("old".into(), (("a".into(), "b".into()), now - 1));
        c.source_failures.insert("old".into(), (now - 1, "x".into()));
        c.source_failures.insert("live".into(), (now + 60_000, "x".into()));
        c.preparation_misses.insert("old".into(), Instant::now() - Duration::from_secs(400));
        c.preparation_misses.insert("live".into(), Instant::now());
        record(&c, "movie:tt1", "a.mkv");
        c.next_of.insert("movie:tt2".into(), "movie:tt1".into());
        c.next_of.insert("movie:tt9".into(), "movie:gone".into());
        c.runtime.insert("movie:orphan".into(), LiveRuntime::default());
        c.runtime.insert("movie:tt1".into(), LiveRuntime::default());
        c.runtime.insert("movie:reader".into(), LiveRuntime { active_readers: 1, ..Default::default() });
        c.runtime.insert("movie:packaging".into(), LiveRuntime::default());
        c.packaging_tasks.insert("movie:packaging".into(), ());
        let held = c.ensure_locks.entry("held".into()).or_insert_with(|| Arc::new(Mutex::new(()))).clone();
        c.ensure_locks.insert("idle".into(), Arc::new(Mutex::new(())));

        c.prune_caches();

        assert_eq!(c.playback_next.len(), 1);
        assert!(c.channel_programs.is_empty());
        assert!(c.source_failures.contains_key("live") && !c.source_failures.contains_key("old"));
        assert!(c.preparation_misses.contains_key("live") && !c.preparation_misses.contains_key("old"));
        assert!(c.next_of.contains_key("movie:tt2") && !c.next_of.contains_key("movie:tt9"));
        assert!(!c.runtime.contains_key("movie:orphan"));
        assert!(["movie:tt1", "movie:reader", "movie:packaging"].iter().all(|k| c.runtime.contains_key(*k)));
        assert!(c.ensure_locks.contains_key("held") && !c.ensure_locks.contains_key("idle"));
        drop(held);
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn evict_waits_out_an_in_flight_ensure() {
        let (c, root) = coordinator("evict-busy");
        let rec = record(&c, "movie:tt1", "a.mkv");
        let lock = c.ensure_locks.entry(rec.id.clone()).or_insert_with(|| Arc::new(Mutex::new(()))).clone();
        let guard = lock.lock().await;
        c.evict(&rec.id, "test").await;
        assert!(c.items.contains_key(&rec.id), "record must survive while an ensure holds the key");
        assert!(Path::new(rec.source_path.as_deref().unwrap()).exists());
        drop(guard);
        c.evict(&rec.id, "test").await;
        assert!(!c.items.contains_key(&rec.id));
        assert!(!Path::new(rec.source_path.as_deref().unwrap()).exists());
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn evict_keeps_files_still_used_by_another_record() {
        let (c, root) = coordinator("evict-shared");
        let first = record(&c, "movie:tt1", "shared.mkv");
        let mut second = first.clone();
        second.id = "movie:tt2".into();
        c.items.insert(second.id.clone(), second);
        c.evict("movie:tt1", "test").await;
        assert!(Path::new(first.source_path.as_deref().unwrap()).exists(), "shared file must remain");
        c.evict("movie:tt2", "test").await;
        assert!(!Path::new(first.source_path.as_deref().unwrap()).exists());
        let _ = std::fs::remove_dir_all(root);
    }
    #[tokio::test]
    async fn recently_played_and_next_survive_ordinary_pressure_but_not_disk_emergency() {
        let (c, root) = coordinator("resume-grace");
        let current = record(&c, "series:tt1:9:2", "current.mkv");
        let next = record(&c, "series:tt1:9:3", "next.mkv");
        c.heartbeat("series", "tt1:9:2");
        c.next_of.insert(next.id.clone(), current.id.clone());
        c.runtime.remove(&current.id); // The short live heartbeat expired.
        c.evict(&current.id, "cache cap").await;
        c.evict(&next.id, "cache cap").await;
        assert!(Path::new(current.source_path.as_deref().unwrap()).exists());
        assert!(Path::new(next.source_path.as_deref().unwrap()).exists());
        assert!(!c.config.state_dir.join("cache-audit.jsonl").exists());

        c.evict(&current.id, "storage reserve").await;
        let log = std::fs::read_to_string(c.config.state_dir.join("cache-audit.jsonl")).unwrap();
        let entries: Vec<Value> = log.lines().map(|l| serde_json::from_str(l).unwrap()).collect();
        assert_eq!(entries[0]["event"], "eviction_started");
        assert_eq!(entries[0]["mediaId"], current.id);
        assert_eq!(entries[0]["reason"], "storage reserve");
        assert_eq!(entries[0]["details"]["recentlyPlayed"], true);
        assert_eq!(entries[2]["event"], "remove_path_finished");
        assert_eq!(entries[2]["details"]["status"], "removed");
        assert_eq!(entries[3]["event"], "eviction_finished");
        assert!(!Path::new(current.source_path.as_deref().unwrap()).exists());
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn eviction_keeps_payload_if_audit_cannot_be_written() {
        let (c, root) = coordinator("evict-no-audit");
        let rec = record(&c, "movie:tt1", "a.mkv");
        std::fs::create_dir(c.config.state_dir.join("cache-audit.jsonl")).unwrap();
        c.evict(&rec.id, "retention expired").await;
        assert!(c.items.contains_key(&rec.id));
        assert!(Path::new(rec.source_path.as_deref().unwrap()).is_file());
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn torrent_identity_is_shared_even_without_a_matching_path_string() {
        let (c, root) = coordinator("evict-shared-identity");
        let mut first = record(&c, "movie:tt1", "shared.mkv");
        first.info_hash = "same-torrent".into();
        first.file_index = 4;
        c.items.insert(first.id.clone(), first.clone());
        let mut second = first.clone();
        second.id = "movie:tt2".into();
        // Torrent metadata knows its selection, but has not populated a path on this record yet.
        second.source_path = None;
        c.items.insert(second.id.clone(), second);
        c.evict(&first.id, "test").await;
        assert!(Path::new(first.source_path.as_deref().unwrap()).is_file());
        assert!(!c.items.contains_key(&first.id));
        assert!(c.items.contains_key("movie:tt2"));
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn exclusive_eviction_refuses_new_leases_and_a_reader_refuses_eviction() {
        let (c, root) = coordinator("lease-exclusion");
        let rec = record(&c, "movie:tt1", "episode.mp4");
        let reader = c.try_playback_lease(&rec.id).unwrap();
        let other = c.try_playback_lease(&rec.id).unwrap();
        c.evict(&rec.id, "storage reserve").await;
        assert!(Path::new(rec.source_path.as_deref().unwrap()).is_file());
        assert!(c.try_exclusive_playback(&rec.id).is_none());
        drop((reader, other));
        let evicting = c.try_exclusive_playback(&rec.id).unwrap();
        c.heartbeat("movie", "tt1");
        assert!(!c.runtime.contains_key(&rec.id));
        assert!(c.try_playback_lease(&rec.id).is_none());
        drop(evicting);
        c.evict(&rec.id, "storage reserve").await;
        assert!(!Path::new(rec.source_path.as_deref().unwrap()).exists());
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn direct_playback_keeps_lease_until_http_body_finishes() {
        use axum::{body::{Body, to_bytes}, http::{Request, StatusCode}};
        use tower::ServiceExt;
        let (c, root) = coordinator("http-playback-lease");
        let rec = record(&c, "movie:tt1", "episode.mp4");
        std::fs::write(rec.source_path.as_deref().unwrap(), b"sample-media").unwrap();
        let router = crate::http_api::build_router(crate::http_api::ListenerContext {
            coord: c.clone(),
            relay: crate::relay::Relay::new(None),
            base_url: "http://127.0.0.1".into(),
            away: false,
            playback_gate: crate::deployment::PlaybackGate::new(),
            shutdown: CancellationToken::new(),
        });
        let url = format!("/{}", crate::http_api::playback_path(None, "play", &rec.id, ""));
        let range = || Request::builder().uri(&url).header("range", "bytes=0-5").body(Body::empty()).unwrap();

        let evicting = c.try_exclusive_playback(&rec.id).unwrap();
        let busy = router.clone().oneshot(range()).await.unwrap();
        assert_eq!(busy.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(busy.headers().contains_key("retry-after"));
        drop(evicting);

        let response = router.oneshot(range()).await.unwrap();
        assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
        assert!(c.try_exclusive_playback(&rec.id).is_none(), "body owns the read lease");
        assert_eq!(&to_bytes(response.into_body(), 100).await.unwrap()[..], b"sample");
        assert!(c.try_exclusive_playback(&rec.id).is_some(), "draining the body releases the lease");
        let _ = std::fs::remove_dir_all(root);
    }

    fn vod_fixture(c: &Coordinator, key: &str, hash: &str) -> std::path::PathBuf {
        let dir = crate::media::vod_hash_dir(&c.config.cache_dir.join("vod"), key);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("index.m3u8"), "#EXTM3U\n#EXT-X-MAP:URI=\"init.mp4\"\n#EXTINF:6,\nseg00000.m4s\n#EXT-X-ENDLIST\n").unwrap();
        std::fs::write(dir.join("init.mp4"), b"test init").unwrap();
        std::fs::write(dir.join("seg00000.m4s"), b"test segment").unwrap();
        std::fs::write(dir.join("session.json"), json!({
            "id":key, "infoHash": hash, "fileIndex":0, "startedAt":0, "v":3
        }).to_string()).unwrap();
        dir
    }

    fn restore(c: &Coordinator) -> Coordinator {
        Coordinator::new(c.config.clone(), c.db.clone(), c.torrent.clone(), c.providers.clone(),
            c.cinemeta.clone(), c.channels.clone(), MediaPackager::new(c.config.clone()),
            c.events.clone(), c.incidents.clone())
    }

    #[tokio::test]
    async fn startup_reconciles_missing_source_without_fallback_drive() {
        let (c, root) = coordinator("missing-raw");
        let mut rec = record(&c, "movie:tt1", "vanished.mkv");
        rec.pinned = true;
        rec.vod_ready = true;
        c.db.upsert_media(&rec).unwrap();
        std::fs::remove_file(rec.source_path.unwrap()).unwrap();
        let restored = restore(&c);
        let repaired = restored.db.list_media().into_iter().find(|r| r.id == rec.id).unwrap();
        assert!(repaired.pinned);
        assert_eq!(repaired.state, "error");
        assert_eq!(repaired.error.as_deref(), Some(CACHE_FILE_MISSING));
        assert!(repaired.source_path.is_none());
        assert!(!repaired.vod_ready);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn missing_referenced_segment_invalidates_ready_but_unknown_url_does_not() {
        use axum::body::Body;
        use axum::http::{Request, StatusCode};
        use tower::ServiceExt;

        let (c, root) = coordinator("missing-segment");
        let mut rec = record(&c, "movie:tt1", "source.mkv");
        rec.info_hash = "source-hash".into();
        rec.vod_ready = true;
        c.db.upsert_media(&rec).unwrap();
        let dir = vod_fixture(&c, &rec.id, &rec.info_hash);
        let restored = restore(&c);
        let app = crate::http_api::build_router(crate::http_api::ListenerContext {
            coord: restored.clone(),
            relay: crate::relay::Relay::new(None),
            base_url: "http://127.0.0.1".into(),
            away: false,
            playback_gate: crate::deployment::PlaybackGate::new(),
            shutdown: CancellationToken::new(),
        });
        let path = |name: &str| crate::http_api::playback_path(None, "vod", &rec.id, &format!("/{name}"));
        assert!(restored.media.is_vod_ready(&rec.id, &rec.info_hash, 0));
        let request = |name: &str| Request::builder().uri(format!("/{}", path(name).trim_start_matches('/'))).body(Body::empty()).unwrap();

        let unknown = app.clone().oneshot(request("unknown.m4s")).await.unwrap();
        assert_eq!(unknown.status(), StatusCode::NOT_FOUND);
        assert!(restored.media.is_vod_ready(&rec.id, &rec.info_hash, 0));

        let before = app.clone().oneshot(request("seg00000.m4s")).await.unwrap();
        assert_eq!(before.status(), StatusCode::OK);
        drop(before);
        std::fs::remove_file(dir.join("seg00000.m4s")).unwrap();
        let missing = app.oneshot(request("seg00000.m4s")).await.unwrap();
        assert_eq!(missing.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(!restored.media.is_vod_ready(&rec.id, &rec.info_hash, 0));
        let updated = restored.db.list_media().into_iter().find(|r| r.id == rec.id).unwrap();
        assert_eq!(updated.state, "complete", "the original source is still present");
        assert!(!updated.vod_ready);
        assert!(dir.join("init.mp4").is_file(), "invalidation does not delete an active package");
        drop(missing);

        let after_restart = restore(&restored);
        assert!(!after_restart.media.is_vod_ready(&rec.id, &rec.info_hash, 0));
        assert_eq!(after_restart.get_record("movie", "tt1").unwrap().state, "complete");
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn periodic_reconciliation_downgrades_vod_only_package_when_init_disappears() {
        let (c, root) = coordinator("missing-init");
        let dir = vod_fixture(&c, "movie:tt1", "source-hash");
        let restored = restore(&c);
        assert!(restored.get_record("movie", "tt1").unwrap().vod_ready);
        std::fs::remove_file(dir.join("init.mp4")).unwrap();
        restored.reconcile_cache();
        let updated = restored.db.list_media().into_iter().find(|r| r.id == "movie:tt1").unwrap();
        assert!(!updated.vod_ready);
        assert_eq!(updated.error.as_deref(), Some(CACHE_FILE_MISSING));
        assert!(updated.ready_at.is_none());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    #[ignore = "requires local ffmpeg and ffprobe"]
    async fn generated_vod_repairs_a_missing_segment_through_prepare() {
        let _ = tracing_subscriber::fmt().with_test_writer().try_init();
        use axum::{body::{Body, to_bytes}, http::{Request, StatusCode}};
        use tower::ServiceExt;
        let (c, root) = coordinator("ffmpeg-cache-repair");
        let mut rec = record(&c, "movie:tt1", "source.mp4");
        rec.info_hash = "test-owned-source".into();
        let src = rec.source_path.as_deref().unwrap();
        let output = std::process::Command::new("ffmpeg").args([
            "-v", "error", "-y", "-f", "lavfi", "-i", "testsrc2=size=160x96:rate=15",
            "-f", "lavfi", "-i", "sine=frequency=440", "-f", "lavfi", "-i", "sine=frequency=550",
            "-map", "0:v", "-map", "1:a", "-map", "2:a", "-t", "2",
            "-c:v", "libx264", "-c:a", "aac", src
        ]).output().unwrap();
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        rec.bytes = std::fs::metadata(src).unwrap().len() as i64;
        rec.total_bytes = rec.bytes;
        c.items.insert(rec.id.clone(), rec.clone());
        c.db.upsert_media(&rec).unwrap();
        let router = crate::http_api::build_router(crate::http_api::ListenerContext {
            coord: c.clone(), relay: crate::relay::Relay::new(None), base_url: "http://127.0.0.1".into(),
            away: false, playback_gate: crate::deployment::PlaybackGate::new(), shutdown: CancellationToken::new()
        });
        let prepare = || Request::post("/api/playback/prepare").header("content-type", "application/json")
            .body(Body::from(r#"{"type":"movie","id":"tt1","format":"hls"}"#)).unwrap();
        let request = |rest: &str| Request::get(format!("/{}", crate::http_api::playback_path(None, "vod", &rec.id, rest)))
            .body(Body::empty()).unwrap();
        async fn wait_ready(app: &axum::Router, prep: impl Fn() -> Request<Body>) {
            for _ in 0..80 {
                let resp = app.clone().oneshot(prep()).await.unwrap();
                let bytes = to_bytes(resp.into_body(), 16_384).await.unwrap();
                let body: Value = serde_json::from_slice(&bytes).unwrap();
                match body["phase"].as_str() {
                    Some("ready") => return,
                    Some("failed") => panic!("{body}"),
                    Some("converting" | "resolving") => tokio::time::sleep(Duration::from_millis(100)).await,
                    other => panic!("unexpected prepare phase {other:?}: {body}"),
                }
            }
            panic!("VOD did not become ready");
        }

        wait_ready(&router, prepare).await;
        let playlist = router.clone().oneshot(request("/v/index.m3u8")).await.unwrap();
        assert_eq!(playlist.status(), StatusCode::OK);
        let body = to_bytes(playlist.into_body(), 16_384).await.unwrap();
        let segment = std::str::from_utf8(&body).unwrap().lines().find(|s| s.ends_with(".m4s")).unwrap();
        let file = c.media.vod_dir(&rec.id).unwrap().join("v").join(segment);
        assert!(file.is_file());
        std::fs::remove_file(&file).unwrap();
        let path = format!("/v/{segment}");
        let broken = router.clone().oneshot(request(&path)).await.unwrap();
        assert_eq!(broken.status(), StatusCode::SERVICE_UNAVAILABLE);
        drop(broken);
        assert!(!c.media.is_vod_ready(&rec.id, &rec.info_hash, rec.file_index));
        wait_ready(&router, prepare).await;
        let fixed = router.oneshot(request(&path)).await.unwrap();
        assert_eq!(fixed.status(), StatusCode::OK);
        assert!(!to_bytes(fixed.into_body(), 2_000_000).await.unwrap().is_empty());
        assert!(Path::new(src).is_file());
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn an_in_flight_torrent_selection_prevents_deletion() {
        let (c, root) = coordinator("torrent-selection-lease");
        let mut episode = record(&c, "movie:tt1", "episode.mp4");
        episode.info_hash = "fixture-torrent".into();
        c.items.insert(episode.id.clone(), episode.clone());
        let selection = c.try_torrent_selection(&episode.info_hash).unwrap();
        c.evict(&episode.id, "storage reserve").await;
        assert!(Path::new(episode.source_path.as_deref().unwrap()).is_file());
        assert!(c.try_torrent_detach(&episode.info_hash).is_none());
        drop(selection);
        assert!(c.try_torrent_detach(&episode.info_hash).is_some());
        let _ = std::fs::remove_dir_all(root);
    }

}
