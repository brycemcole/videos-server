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
use tokio::sync::{Mutex, Notify};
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
            if media.is_vod_ready(&rec.id, &rec.info_hash, rec.file_index) { rec.vod_ready = true; }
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
            recent_playback_next: Arc::new(DashMap::new()),
            packaging_tasks: Arc::new(DashMap::new()), preparing: Arc::new(DashMap::new()),
            preparation_misses: Arc::new(DashMap::new()), warm_recent: Arc::new(DashMap::new()),
            predict_recent: Arc::new(DashMap::new()), prefetch_missed: Arc::new(DashMap::new()),
            replan: Arc::new(Notify::new()), free_bytes: Arc::new(AtomicU64::new(0)),
            storage_paused: Arc::new(AtomicBool::new(false)),
        };
        coord.sync_restored_vod_records();
        coord.refresh_free_bytes();
        coord
    }

    pub fn sync_restored_vod_records(&self) {
        let now = now_ms();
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

    pub fn heartbeat(&self, media_type: &str, id: &str) {
        let k = format!("{media_type}:{id}");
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
            let Some(mut rec) = self.items.get_mut(&key) else { continue };
            if rec.info_hash != info_hash || matches!(rec.state.as_str(), "complete" | "error") { continue; }
            if !has_metadata {
                if !self.storage_paused.load(Ordering::Relaxed) {
                    let secs = if rec.reason == "play" { self.config.fg_metadata_timeout_secs } else { self.config.metadata_timeout_secs };
                    if now - rec.staged_at > (secs as i64) * 1000 { drop(rec); self.advance_candidate(&key, "metadata timeout", true).await; }
                }
                continue;
            }
            let Some(f) = match_record_file(&rec, title.as_deref(), files) else {
                if !files.is_empty() || download_bps.is_none() {
                    drop(rec);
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

            let complete = !checking && f.length > 0 && f.completed >= f.length;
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
                        if rt.slow_streak >= 15 { drop((rt, rec)); self.advance_candidate(&key, "slow swarm", false).await; continue; }
                    } else {
                        rt.slow_streak = 0;
                    }
                }
            }
            rec.state = if complete { "complete" } else if checking { "checking" } else { "downloading" }.into();
            if complete { rec.ready_at = Some(now); }
            let clone = rec.clone();
            drop(rec);
            let _ = self.db.upsert_media(&clone);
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
        let mut indexes: Vec<i32> = self.items.iter()
            .filter(|e| e.info_hash == info_hash && e.state != "error" && !e.source_dropped).map(|e| e.file_index).collect();
        indexes.push(index);
        let _ = self.torrent.select_files(info_hash, &indexes, self.primary_for(info_hash, index)).await;
    }

    pub fn trigger_vod_packaging(&self, rec: MediaRecord, urgent: bool) {
        let key = rec.id.clone();
        if self.media.is_vod_ready(&key, &rec.info_hash, rec.file_index) || self.packaging_tasks.insert(key.clone(), ()).is_some() { return; }
        let Some(src) = rec.mp4_path.clone().or(rec.source_path.clone()) else { self.packaging_tasks.remove(&key); return; };
        let coord = self.clone();
        tokio::spawn(async move {
            let mid = key.split_once(':').map_or(key.as_str(), |x| x.1);
            match coord.media.ensure_vod(&key, &rec.imdb_id, &rec.info_hash, rec.file_index, Path::new(&src), urgent, rec.episode_title_verified).await {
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
                Err(e) if !e.to_string().contains("already in progress") && !e.to_string().contains("cancelled") => {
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
        let Some(rec) = self.items.get(key).map(|r| r.clone()) else { return };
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
            [&rec.source_path, &rec.mp4_path].into_iter().flatten().map(Path::new).filter(|p| self.owns_path(p))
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
            if let Some(old) = previous { self.media.drop_live(&old.id); self.media.drop_vod(&old.id, "replaced by verified library source"); }
            self.items.insert(key.into(), rec.clone());
            let _ = self.db.upsert_media(&rec);
            self.cleanup_replaced_hash(previous, &rec.info_hash).await;
            info!("library {key} ({reason}): playing {} from the fallback drive", rec.filename);
            self.trigger_vod_packaging(rec.clone(), reason == "play");
            return Some(rec);
        }
        None
    }

    async fn cleanup_replaced_hash(&self, previous: Option<&MediaRecord>, new_hash: &str) {
        if let Some(old) = previous.filter(|o| o.info_hash != new_hash && !self.items.iter().any(|i| i.info_hash == o.info_hash)) {
            let _ = self.torrent.remove_torrent(&old.info_hash).await;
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

        let previous = self.get_record(media_type, id);
        let reselect = previous.as_ref().is_some_and(|r| reason == "download" && self.can_reselect_for_download(r, preferences));
        let lib_ok = !reselect && previous.as_ref().is_none_or(|r| r.state == "error" || (r.state != "complete" && !self.is_playback_protected(&r.id)));
        let imdb_id = id.split(':').next().unwrap_or(id).to_string();

        if lib_ok {
            if let Some(rec) = self.adopt_from_library(&key, media_type, &imdb_id, self.library_candidates(&imdb_id), reason, previous.as_ref()).await {
                return Some(rec);
            }
        }
        if let Some(ex) = &previous {
            let same = explicit.as_ref().is_none_or(|c| c.info_hash == ex.info_hash && c.file_index == ex.file_index);
            if ex.state != "error" && !reselect && (same || self.is_playback_protected(&ex.id)) {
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
        let st = loop {
            match self.attach_candidate(&key, &candidate, reason == "play").await {
                Ok(s) => break s,
                Err(e) => warn!("add_torrent failed for {key}: {e}"),
            }
            attempt += 1;
            let Some(next) = ladder.get(attempt) else { return previous.filter(|r| r.state != "error"); };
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
            Some(f) => (Some(f.path.clone()), f.completed, f.length, f.offset, if !st.checking && f.length > 0 && f.completed >= f.length { "complete" } else { "downloading" }),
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
            watched_at: previous.as_ref().and_then(|r| r.watched_at), evict_at: previous.as_ref().and_then(|r| r.evict_at),
            episode_title_verified: title_req && matched.is_some(), ..Default::default()
        };

        if let Some(old) = &previous {
            if old.id != key || (old.state != "error" && (self.is_playback_protected(&old.id) || self.items.get(&old.id).is_some_and(|i| i.state == "complete"))) {
                if candidate.info_hash != old.info_hash && !self.items.iter().any(|i| i.info_hash == candidate.info_hash) {
                    let _ = self.torrent.remove_torrent(&candidate.info_hash).await;
                }
                return self.get_record(media_type, id).or_else(|| Some(old.clone()));
            }
            self.media.drop_live(&old.id);
            self.media.drop_vod(&old.id, "replaced by a different source");
        }
        self.items.insert(key.clone(), rec.clone());
        let mut rt = self.runtime.entry(key.clone()).or_default();
        rt.ladder = ladder; rt.attempt = attempt; rt.reset_progress();
        if reason == "play" { rt.playback_until_ms = now + 180_000; }
        drop(rt);
        let _ = self.db.upsert_media(&rec);
        self.cleanup_replaced_hash(previous.as_ref(), &rec.info_hash).await;
        if rec.file_index != candidate.file_index { self.select_episode_file(&rec.info_hash, rec.file_index).await; }
        info!("staged {key} ({reason}): {} seeders, {}", candidate.seeders, rec.filename);
        if rec.state == "complete" { self.trigger_vod_packaging(rec.clone(), reason == "play"); }
        Some(rec)
    }

    async fn attach_candidate(&self, key: &str, c: &Candidate, foreground: bool) -> anyhow::Result<TorrentStatus> {
        let mut indexes: Vec<i32> = self.items.iter()
            .filter(|i| i.key() != key && i.info_hash == c.info_hash && i.state != "error" && !i.source_dropped)
            .map(|i| i.file_index).collect();
        indexes.push(c.file_index);
        let primary = if foreground { c.file_index } else { self.primary_for(&c.info_hash, c.file_index) };
        self.torrent.add_torrent(&c.info_hash, &indexes, primary, &self.config.trackers).await
    }

    async fn advance_candidate(&self, key: &str, reason: &str, torrent_wide: bool) {
        let Some(orig) = self.items.get(key).map(|r| r.clone()) else { return };
        let lock = self.ensure_locks.entry(key.into()).or_insert_with(|| Arc::new(Mutex::new(()))).clone();
        let _guard = lock.lock().await;
        let Some(rec) = self.items.get(key).map(|r| r.clone()).filter(|r| r.state != "error" && r.info_hash == orig.info_hash && r.staged_at == orig.staged_at) else { return };
        self.fail_source(&if torrent_wide { rec.info_hash.clone() } else { format!("{key}|{}", rec.info_hash) }, reason);

        let alts: Vec<_> = self.runtime.get(key).map(|rt| {
            rt.ladder.iter().enumerate().skip(rt.attempt + 1)
                .filter(|(_, c)| !self.source_failed_for(key, &c.info_hash)).map(|(i, c)| (i, c.clone())).collect()
        }).unwrap_or_default();
        if !self.items.iter().any(|e| e.key() != key && e.info_hash == rec.info_hash) {
            let _ = self.torrent.remove_torrent(&rec.info_hash).await;
        }
        let mut next = None;
        for (i, c) in alts {
            match self.attach_candidate(key, &c, rec.reason == "play").await {
                Ok(st) => { next = Some((i, c, st)); break; }
                Err(e) => warn!("fallback source for {key} could not be opened: {e}"),
            }
        }
        let Some((attempt, cand, st)) = next else {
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
        if self.preparing.contains_key(&key) { return PrepareResponse::status("resolving", 0, None, None); }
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
            preferences.retry && (r.state == "error" || (offline && self.can_reselect_for_download(r, &preferences)))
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

    pub async fn evict(&self, key: &str, reason: &str) {
        let busy = || self.is_playback_protected(key) || self.is_next_of_playing(key) || self.packaging_tasks.contains_key(key) || self.media.live_sessions.contains_key(key);
        if busy() { return; }
        let lock = self.ensure_locks.entry(key.into()).or_insert_with(|| Arc::new(Mutex::new(()))).clone();
        let Ok(_guard) = lock.try_lock() else { return };
        if busy() { return; }
        let Some(rec) = self.items.get(key).map(|r| r.clone()) else { return };
        // Policy rejection (wrong episode/release) may override a resume grace period, never active playback.
        if reason != "release now avoided by policy" && !self.is_evictable(key, &rec, reason == "storage reserve") { return; }
        let doomed: HashSet<&Path> = [&rec.source_path, &rec.mp4_path, &rec.srt_path].into_iter().flatten().map(Path::new)
            .filter(|p| self.owns_path(p) && !self.items.iter().any(|e| e.key() != key
                && [&e.source_path, &e.mp4_path, &e.srt_path].into_iter().flatten().any(|o| Path::new(o) == *p)))
            .collect();
        if cache_audit::record(&self.config, "eviction_started", Some(key), reason, json!({
            "state": rec.state, "files": doomed, "vod": self.media.vod_dir(key), "bytes": rec.bytes,
            "lastTouchedAt": rec.last_touched_at, "recentlyPlayed": self.recently_played(&rec)
        })).is_err() { return; }
        if !rec.info_hash.is_empty() {
            let shared: Vec<bool> = self.items.iter().filter(|e| e.key() != key && e.info_hash == rec.info_hash)
                .map(|e| e.file_index == rec.file_index).collect();
            let detached = if shared.contains(&true) { Ok(()) } else if !shared.is_empty() {
                self.torrent.discard_file(&rec.info_hash, rec.file_index).await
            } else { self.torrent.remove_torrent(&rec.info_hash).await };
            if let Err(e) = detached {
                // An already missing torrent is benign (for example a seeded completed file).
                warn!("torrent detach at eviction for {key}: {e}");
            }
        }
        if busy() || (reason != "release now avoided by policy"
            && !self.items.get(key).is_some_and(|r| self.is_evictable(key, &r, reason == "storage reserve"))) { return; }
        if crate::db::blocking(|| doomed.into_iter().try_for_each(|p| cache_audit::remove(&self.config, Some(key), reason, p, false))).is_err() {
            return;
        }
        if let Err(e) = self.db.delete_media(key) {
            warn!("could not remove cache record for {key}: {e}");
            return;
        }
        self.items.remove(key);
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
        loop {
            tick.tick().await;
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

}
