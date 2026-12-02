use crate::coordinator::Coordinator;
use crate::db::{now_ms, MediaRecord};
use futures_util::{stream, StreamExt};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

const PLAN_INTERVAL: Duration = Duration::from_secs(300);
const REPLAN_DEBOUNCE: Duration = Duration::from_secs(30);
const MISS_COOLDOWN: Duration = Duration::from_secs(6 * 3600);
const CONTINUE_RECENT_MS: i64 = 14 * 86_400_000;
const HEADROOM_BYTES: u64 = 2_000_000_000;

fn incomplete(state: &str) -> bool {
    state != "complete" && state != "error"
}

impl Coordinator {
    pub fn spawn_prefetch_tasks(&self, shutdown: CancellationToken) {
        let coord = self.clone();
        let stop = shutdown.clone();
        tokio::spawn(async move {
            stop.run_until_cancelled(async {
                tokio::time::sleep(Duration::from_secs(5)).await;
                let mut tick = tokio::time::interval(Duration::from_secs(60));
                loop {
                    tick.tick().await;
                    coord.media.restore_fallback_vod();
                    coord.sync_restored_vod_records();
                    coord.reattach_all().await;
                }
            }).await;
        });
        if !self.config.prefetch_enabled { return; }
        let coord = self.clone();
        tokio::spawn(async move {
            shutdown.run_until_cancelled(async {
                tokio::time::sleep(Duration::from_secs(20)).await;
                loop {
                    if coord.config.is_current_release() { coord.plan_prefetch().await; }
                    tokio::select! {
                        _ = tokio::time::sleep(PLAN_INTERVAL) => {}
                        _ = coord.replan.notified() => tokio::time::sleep(REPLAN_DEBOUNCE).await,
                    }
                }
            }).await;
        });
    }

    pub fn owns_path(&self, path: &Path) -> bool {
        let Ok(relative) = path.strip_prefix(&self.config.cache_dir) else { return false; };
        if relative.as_os_str().is_empty() || relative.components().any(|part| !matches!(part, std::path::Component::Normal(_))) {
            return false;
        }
        self.config.cache_dir.canonicalize().ok().zip(path.canonicalize().ok())
            .is_some_and(|(root, actual)| actual != root && actual.starts_with(root))
    }

    pub fn is_local(&self, rec: &MediaRecord) -> bool {
        let primary = |p: &Path| p.starts_with(&self.config.cache_dir);
        self.config.fallback_cache_dir.is_none()
            || (rec.state != "complete" && rec.source_path.is_none())
            || rec.source_path.as_deref().is_some_and(|p| primary(Path::new(p)))
            || self.media.vod_dir(&rec.id).is_some_and(|p| primary(&p))
    }

    pub fn is_unavailable(&self, rec: &MediaRecord) -> bool {
        rec.state == "complete"
            && !self.media.is_vod_ready(&rec.id, &rec.info_hash, rec.file_index)
            && ![&rec.source_path, &rec.mp4_path].into_iter().flatten().any(|p| crate::media::intact_media_file(Path::new(p)))
    }

    pub fn primary_for(&self, info_hash: &str, fallback: i32) -> i32 {
        self.items.iter()
            .find(|e| e.info_hash == info_hash && incomplete(&e.state) && self.is_playback_protected(e.key()))
            .map(|e| e.file_index)
            .unwrap_or_else(|| {
                self.items.iter()
                    .filter(|e| e.info_hash == info_hash && incomplete(&e.state))
                    .map(|e| e.file_index)
                    .fold(fallback, i32::min)
            })
    }

    pub async fn reattach(&self, key: &str, playing: bool) {
        let Some(_playback) = self.try_playback_lease(key) else { return; };
        let Some(rec) = self.items.get(key).map(|r| r.clone()) else { return };
        if !incomplete(&rec.state) || rec.source_dropped || rec.info_hash.is_empty() { return; }
        let Some(_selection) = self.try_torrent_selection(&rec.info_hash) else { return; };
        let detached = match self.torrent.get_status(&rec.info_hash, false).await {
            Ok(_) => false,
            Err(e) if e.to_string().contains("download not found") => true,
            Err(_) => return,
        };
        if !detached && !playing { return; }

        let mut indexes: Vec<i32> = self.items.iter()
            .filter(|e| e.info_hash == rec.info_hash && e.state != "error" && !e.source_dropped)
            .map(|e| e.file_index)
            .collect();
        indexes.sort_unstable();
        indexes.dedup();
        let primary = if playing { rec.file_index } else { self.primary_for(&rec.info_hash, rec.file_index) };

        if detached {
            let shared: Vec<String> = self.items.iter()
                .filter(|e| e.info_hash == rec.info_hash && incomplete(&e.state))
                .map(|e| e.key().clone())
                .collect();
            for sibling in shared {
                if let Some(mut e) = self.items.get_mut(&sibling) {
                    e.state = "fetching".into();
                    e.staged_at = now_ms();
                    let _ = self.db.upsert_media(&e);
                }
                if let Some(mut rt) = self.runtime.get_mut(&sibling) {
                    rt.content_started_ms = None;
                    rt.slow_streak = 0;
                }
            }
        }
        match self.torrent.add_torrent(&rec.info_hash, &indexes, primary, &self.config.trackers).await {
            Ok(_) => {
                if detached { info!("reattached unfinished download for {key}"); }
                if playing { let _ = self.torrent.resume(&rec.info_hash).await; }
            }
            Err(e) => warn!("reattach failed for {key}: {e}"),
        }
    }

    async fn reattach_all(&self) {
        let keys: Vec<String> = self.items.iter().filter(|e| incomplete(&e.state)).map(|e| e.key().clone()).collect();
        let mut foreground = false;
        for key in keys {
            foreground |= self.is_playback_protected(&key);
            self.reattach(&key, false).await;
        }
        if !foreground { let _ = self.torrent.set_focus(&[], 0).await; }
    }

    pub fn has_headroom(&self, share: f64, slots: usize) -> bool {
        if !self.config.prefetch_enabled || self.storage_paused.load(Ordering::Relaxed) { return false; }
        let (mut active, mut pending) = (0usize, 0u64);
        for rec in self.items.iter().filter(|r| incomplete(&r.state)) {
            active += 1;
            pending = pending.saturating_add((rec.total_bytes - rec.bytes).max(0) as u64);
        }
        active < slots
            && self.free_bytes.load(Ordering::Relaxed) > self.config.policy.min_free_bytes + pending + HEADROOM_BYTES
            && ((self.used_bytes() + pending) as f64) < self.config.policy.max_bytes as f64 * share
    }

    async fn stage(&self, media_type: &str, id: &str, share: f64) -> Option<MediaRecord> {
        if let Some(rec) = self.get_record(media_type, id) {
            if rec.state != "error" {
                self.reattach(&rec.id, false).await;
                return Some(rec);
            }
            if now_ms() - rec.error_at.unwrap_or(0) < MISS_COOLDOWN.as_millis() as i64 { return None; }
        }
        let key = format!("{media_type}:{id}");
        if self.prefetch_missed.get(&key).is_some_and(|at| at.elapsed() < MISS_COOLDOWN)
            || !self.has_headroom(share, self.config.max_concurrent_downloads)
        {
            return None;
        }
        let rec = self.ensure(media_type, id, "predict", false, None).await;
        if rec.is_none() { self.prefetch_missed.insert(key, Instant::now()); }
        rec
    }

    async fn plan_prefetch(&self) {
        let now = now_ms();
        let mut latest: HashMap<String, (String, i64)> = HashMap::new();
        for p in self.db.all_progress().into_iter().filter(|p| !p.reset) {
            let e = latest.entry(p.show_id).or_insert((p.media_type.clone(), p.updated_at));
            if p.updated_at > e.1 { *e = (p.media_type, p.updated_at); }
        }
        let mut recent: Vec<_> = latest.iter().collect();
        recent.sort_by(|a, b| b.1 .1.cmp(&a.1 .1));
        let owned: Vec<(String, String, i64)> = recent.into_iter().take(20).map(|(show, (mt, at))| (show.clone(), mt.clone(), *at)).collect();
        let upcoming: Vec<_> = stream::iter(owned)
            .map(|(show, mt, at)| async move { next_target(&self.describe_title(&mt, &show, None, None).await).map(|n| (n, at)) })
            .buffered(4).collect::<Vec<_>>().await.into_iter().flatten().collect();
        for ((mt, id), _) in upcoming.iter().filter(|(_, at)| now - at < CONTINUE_RECENT_MS).take(4) {
            self.stage(mt, id, 0.9).await;
        }
        self.plan_mylist(&latest).await;
        for ((mt, id), _) in upcoming.iter().take(8) {
            self.enqueue_warm(mt, id, true);
        }
        for ch in self.channels.summary(2).await.into_iter().filter(|c| c.on_air) {
            for slot in &ch.slots { self.enqueue_warm(&slot.media_type, &slot.id, true); }
        }
    }

    async fn plan_mylist(&self, latest: &HashMap<String, (String, i64)>) {
        let mut shows = self.db.list_mylist_for_prefetch();
        shows.sort_by_key(|it| std::cmp::Reverse(latest.get(&it.id).map_or(it.added_at, |l| l.1)));

        let plans: Vec<(String, Vec<(String, String)>)> = stream::iter(shows.iter().cloned())
            .map(|item| async move {
                let desc = self.describe_title(&item.media_type, &item.id, None, None).await;
                let Some(first) = next_target(&desc) else {
                    return (desc.get("completed").and_then(Value::as_bool) == Some(true)).then(|| (item.id.clone(), vec![]));
                };
                let mut targets = vec![first];
                while item.media_type == "series" && targets.len() < self.config.mylist_ahead {
                    let Some(next) = self.cinemeta.next_episode(&targets.last().unwrap().1).await else { break };
                    targets.push(("series".into(), next));
                }
                Some((item.id.clone(), targets))
            })
            .buffered(4).collect::<Vec<_>>().await.into_iter().flatten().collect();

        let mut keep = HashSet::new();
        for rank in 0..self.config.mylist_ahead {
            for (_, targets) in &plans {
                let Some((mt, id)) = targets.get(rank) else { continue };
                if let Some(rec) = self.stage(mt, id, 0.75).await {
                    keep.insert(rec.id.clone());
                    if let Some(mut e) = self.items.get_mut(&rec.id) {
                        e.pinned = true;
                        let _ = self.db.upsert_media(&e);
                    }
                }
            }
        }

        let listed: HashSet<&str> = shows.iter().map(|s| s.id.as_str()).collect();
        let planned: HashSet<&str> = plans.iter().map(|p| p.0.as_str()).collect();
        let stale: Vec<String> = self.items.iter()
            .filter(|e| e.pinned && !keep.contains(e.key()) && (planned.contains(e.imdb_id.as_str()) || !listed.contains(e.imdb_id.as_str())))
            .map(|e| e.key().clone())
            .collect();
        for key in stale {
            if let Some(mut e) = self.items.get_mut(&key) {
                e.pinned = false;
                e.last_touched_at = Some(now_ms());
                let _ = self.db.upsert_media(&e);
            }
        }
        self.events.publish("library", &json!({}));
    }
}

fn next_target(desc: &Value) -> Option<(String, String)> {
    let next = desc.get("next")?;
    Some((next.get("type")?.as_str()?.into(), next.get("id")?.as_str()?.into()))
}
