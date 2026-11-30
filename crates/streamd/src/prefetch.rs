use crate::coordinator::Coordinator;
use crate::db::{now_ms, MediaRecord};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use tracing::{info, warn};

const PLAN_INTERVAL: Duration = Duration::from_secs(300);
const REPLAN_DEBOUNCE: Duration = Duration::from_secs(30);
const MISS_COOLDOWN: Duration = Duration::from_secs(6 * 3600);
const CONTINUE_RECENT_MS: i64 = 14 * 86_400_000;
const CONTINUE_STAGED: usize = 4;
const CONTINUE_WARMED: usize = 8;
const CONTINUE_SHARE: f64 = 0.9;
const MYLIST_SHARE: f64 = 0.75;
const HEADROOM_BYTES: u64 = 2_000_000_000;

fn incomplete(state: &str) -> bool {
    state != "complete" && state != "error"
}

impl Coordinator {
    pub fn spawn_prefetch_tasks(&self) {
        let coord = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(5)).await;
            let mut tick = tokio::time::interval(Duration::from_secs(60));
            loop {
                tick.tick().await;
                coord.media.restore_fallback_vod();
                coord.sync_restored_vod_records();
                coord.reattach_all().await;
            }
        });

        if !self.config.prefetch_enabled {
            return;
        }
        let coord = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(20)).await;
            loop {
                if coord.config.is_current_release() {
                    coord.plan_prefetch().await;
                }
                tokio::select! {
                    _ = tokio::time::sleep(PLAN_INTERVAL) => {}
                    _ = coord.replan.notified() => tokio::time::sleep(REPLAN_DEBOUNCE).await,
                }
            }
        });
    }

    pub fn owns_path(&self, path: &Path) -> bool {
        path.starts_with(&self.config.cache_dir)
    }

    /// Whether the record takes up space in the primary cache, which the size cap applies to.
    pub fn is_local(&self, rec: &MediaRecord) -> bool {
        let primary = |p: &Path| p.starts_with(&self.config.cache_dir);
        self.config.fallback_cache_dir.is_none()
            || (rec.state != "complete" && rec.source_path.is_none())
            || rec.source_path.as_deref().is_some_and(|p| primary(Path::new(p)))
            || self.media.vod_dir(&rec.id).is_some_and(|p| primary(&p))
    }

    pub fn is_unavailable(&self, rec: &MediaRecord) -> bool {
        self.config.fallback_cache_dir.is_some()
            && rec.state == "complete"
            && !self.media.is_vod_ready(&rec.id, &rec.info_hash, rec.file_index)
            && ![&rec.source_path, &rec.mp4_path]
                .into_iter()
                .flatten()
                .any(|p| Path::new(p).exists())
    }

    /// File that must stay top priority in a shared season pack.
    pub fn primary_for(&self, info_hash: &str, fallback: i32) -> i32 {
        self.items
            .iter()
            .find(|e| e.info_hash == info_hash && incomplete(&e.state) && self.is_playback_protected(e.key()))
            .map(|e| e.file_index)
            .unwrap_or_else(|| {
                // Nothing is playing: the earliest unfinished episode downloads first.
                self.items
                    .iter()
                    .filter(|e| e.info_hash == info_hash && incomplete(&e.state))
                    .map(|e| e.file_index)
                    .fold(fallback, i32::min)
            })
    }

    /// torrentd forgets every download when it restarts; hand unfinished ones back to it.
    pub async fn reattach(&self, key: &str, playing: bool) {
        let Some(rec) = self.items.get(key).map(|r| r.clone()) else {
            return;
        };
        if !incomplete(&rec.state) || rec.source_dropped || rec.info_hash.is_empty() {
            return;
        }
        let detached = match self.torrent.get_status(&rec.info_hash, false).await {
            Ok(_) => false,
            Err(e) if e.to_string().contains("download not found") => true,
            Err(_) => return,
        };
        if !detached && !playing {
            return;
        }
        let mut indexes: Vec<i32> = self
            .items
            .iter()
            .filter(|e| e.info_hash == rec.info_hash && e.state != "error" && !e.source_dropped)
            .map(|e| e.file_index)
            .collect();
        indexes.sort_unstable();
        indexes.dedup();
        let primary = if playing {
            rec.file_index
        } else {
            self.primary_for(&rec.info_hash, rec.file_index)
        };
        if detached {
            let shared: Vec<String> = self
                .items
                .iter()
                .filter(|e| e.info_hash == rec.info_hash && incomplete(&e.state))
                .map(|e| e.key().clone())
                .collect();
            for sibling in shared {
                if let Some(mut entry) = self.items.get_mut(&sibling) {
                    entry.state = "fetching".into();
                    entry.staged_at = now_ms();
                    let _ = self.db.upsert_media(&entry);
                }
                if let Some(mut rt) = self.runtime.get_mut(&sibling) {
                    rt.content_started_ms = None;
                    rt.slow_streak = 0;
                }
            }
        }
        match self
            .torrent
            .add_torrent(&rec.info_hash, &indexes, primary, &self.config.trackers, None)
            .await
        {
            Ok(_) => {
                if detached {
                    info!("reattached unfinished download for {key}");
                }
                if playing {
                    let _ = self.torrent.resume(&rec.info_hash).await;
                }
            }
            Err(e) => warn!("reattach failed for {key}: {e}"),
        }
    }

    async fn reattach_all(&self) {
        let keys: Vec<String> = self
            .items
            .iter()
            .filter(|e| incomplete(&e.state))
            .map(|e| e.key().clone())
            .collect();
        let mut foreground = false;
        for key in keys {
            foreground |= self.is_playback_protected(&key);
            self.reattach(&key, false).await;
        }
        // An abandoned start must not leave background downloads throttled.
        if !foreground {
            let _ = self.torrent.set_focus(&[], 0).await;
        }
    }

    pub fn has_headroom(&self, share: f64, slots: usize) -> bool {
        if !self.config.prefetch_enabled || self.storage_paused.load(Ordering::Relaxed) {
            return false;
        }
        let (mut active, mut pending) = (0usize, 0u64);
        for rec in self.items.iter() {
            if incomplete(&rec.state) {
                active += 1;
                pending = pending.saturating_add((rec.total_bytes - rec.bytes).max(0) as u64);
            }
        }
        active < slots
            && self.free_bytes.load(Ordering::Relaxed)
                > self.config.policy.min_free_bytes + pending + HEADROOM_BYTES
            && ((self.used_bytes() + pending) as f64) < self.config.policy.max_bytes as f64 * share
    }

    async fn stage(&self, media_type: &str, id: &str, share: f64) -> Option<MediaRecord> {
        if let Some(rec) = self.get_record(media_type, id) {
            if rec.state != "error" {
                self.reattach(&rec.id, false).await;
                return Some(rec);
            }
            let age = now_ms() - rec.error_at.unwrap_or(0);
            if age < MISS_COOLDOWN.as_millis() as i64 {
                return None;
            }
        }
        let key = format!("{media_type}:{id}");
        if self.prefetch_missed.get(&key).is_some_and(|at| at.elapsed() < MISS_COOLDOWN) {
            return None;
        }
        if !self.has_headroom(share, self.config.max_concurrent_downloads) {
            return None;
        }
        let rec = self.ensure(media_type, id, "predict", false, None).await;
        if rec.is_none() {
            self.prefetch_missed.insert(key, Instant::now());
        }
        rec
    }

    async fn plan_prefetch(&self) {
        let now = now_ms();
        let mut latest: HashMap<String, (String, i64)> = HashMap::new();
        for p in self.db.all_progress() {
            if p.reset {
                continue;
            }
            let entry = latest.entry(p.show_id).or_insert((p.media_type.clone(), p.updated_at));
            if p.updated_at > entry.1 {
                *entry = (p.media_type, p.updated_at);
            }
        }

        let mut recent: Vec<(&String, &(String, i64))> = latest.iter().collect();
        recent.sort_by(|a, b| b.1 .1.cmp(&a.1 .1));
        let mut upcoming = Vec::new();
        for (show, (media_type, updated_at)) in recent.into_iter().take(20) {
            let desc = self.describe_title(media_type, show, None, None).await;
            if let Some(next) = next_target(&desc) {
                upcoming.push((next, *updated_at));
            }
        }
        for ((media_type, id), _) in upcoming
            .iter()
            .filter(|(_, at)| now - at < CONTINUE_RECENT_MS)
            .take(CONTINUE_STAGED)
        {
            self.stage(media_type, id, CONTINUE_SHARE).await;
        }

        self.plan_mylist(&latest).await;

        for ((media_type, id), _) in upcoming.iter().take(CONTINUE_WARMED) {
            self.enqueue_warm(media_type, id, true);
        }
        for channel in self.channels.summary(2).await {
            if !channel.on_air {
                continue;
            }
            for slot in &channel.slots {
                self.enqueue_warm(&slot.media_type, &slot.id, true);
            }
        }
    }

    async fn plan_mylist(&self, latest: &HashMap<String, (String, i64)>) {
        let mut shows = self.db.list_mylist_for_prefetch();
        shows.sort_by_key(|item| {
            std::cmp::Reverse(latest.get(&item.id).map(|l| l.1).unwrap_or(item.added_at))
        });

        let mut plans: Vec<(String, Vec<(String, String)>)> = Vec::new();
        for item in &shows {
            let desc = self.describe_title(&item.media_type, &item.id, None, None).await;
            let Some(first) = next_target(&desc) else {
                if desc.get("completed").and_then(Value::as_bool) == Some(true) {
                    plans.push((item.id.clone(), vec![]));
                }
                continue;
            };
            let mut targets = vec![first];
            while item.media_type == "series" && targets.len() < self.config.mylist_ahead {
                let Some(next) = self.cinemeta.next_episode(&targets[targets.len() - 1].1).await else {
                    break;
                };
                targets.push(("series".to_string(), next.id));
            }
            plans.push((item.id.clone(), targets));
        }

        let mut keep = HashSet::new();
        // Every show's next-up comes before any show's look-ahead.
        for rank in 0..self.config.mylist_ahead {
            for (_, targets) in &plans {
                let Some((media_type, id)) = targets.get(rank) else {
                    continue;
                };
                let Some(rec) = self.stage(media_type, id, MYLIST_SHARE).await else {
                    continue;
                };
                keep.insert(rec.id.clone());
                if let Some(mut entry) = self.items.get_mut(&rec.id) {
                    entry.pinned = true;
                    entry.pin_rank = Some(rank as _);
                    let _ = self.db.upsert_media(&entry);
                }
            }
        }

        let listed: HashSet<&str> = shows.iter().map(|s| s.id.as_str()).collect();
        let planned: HashSet<&str> = plans.iter().map(|p| p.0.as_str()).collect();
        let stale: Vec<String> = self
            .items
            .iter()
            .filter(|e| {
                e.pinned
                    && !keep.contains(e.key())
                    && (planned.contains(e.imdb_id.as_str()) || !listed.contains(e.imdb_id.as_str()))
            })
            .map(|e| e.key().clone())
            .collect();
        for key in stale {
            if let Some(mut entry) = self.items.get_mut(&key) {
                entry.pinned = false;
                entry.pin_rank = None;
                entry.last_touched_at = Some(now_ms());
                let _ = self.db.upsert_media(&entry);
            }
        }
        let _ = self.events.publish("library", &json!({}));
    }
}

fn next_target(desc: &Value) -> Option<(String, String)> {
    let next = desc.get("next")?;
    Some((
        next.get("type")?.as_str()?.to_string(),
        next.get("id")?.as_str()?.to_string(),
    ))
}
