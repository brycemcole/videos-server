use crate::db::{blocking, now_ms, Db};
use dashmap::{mapref::entry::Entry, DashMap};
use once_cell::sync::Lazy;
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, Semaphore};

const USER_AGENT: &str =
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125 Safari/537.36";
const MAX_INFLIGHT: usize = 32;
const TTL_MS: i64 = 6 * 3600 * 1000;

static SERIES_ID_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"^(tt\d+):(\d+):(\d+)$").unwrap());

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CinemetaVideo {
    #[serde(default)] pub id: Option<String>,
    #[serde(default)] pub season: Option<i32>,
    #[serde(default)] pub episode: Option<i32>,
    #[serde(default)] pub name: Option<String>,
    #[serde(default)] pub title: Option<String>,
    #[serde(default)] pub released: Option<String>,
}

impl CinemetaVideo {
    pub fn display_name(&self) -> Option<&str> {
        self.name.as_deref().or(self.title.as_deref())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CinemetaMeta {
    pub id: String,
    #[serde(default)] pub name: Option<String>,
    #[serde(default)] pub poster: Option<String>,
    #[serde(default)] pub background: Option<String>,
    #[serde(default)] pub year: Option<serde_json::Value>,
    #[serde(default, rename = "releaseInfo")] pub release_info: Option<String>,
    #[serde(default)] pub runtime: Option<String>,
    #[serde(default)] pub country: Option<String>,
    #[serde(default)] pub genres: Option<Vec<String>>,
    #[serde(default)] pub videos: Option<Vec<CinemetaVideo>>,
}

impl CinemetaMeta {
    pub fn is_foreign_origin(&self) -> bool {
        let Some(country) = self.country.as_deref() else { return false };
        let parts: Vec<String> = country.split(',').map(|s| s.trim().to_lowercase()).filter(|s| !s.is_empty()).collect();
        if parts.is_empty() { return false; }
        let is_jp = parts.iter().any(|p| p == "japan" || p == "jp");
        let is_anim = self.genres.as_deref().unwrap_or(&[]).iter()
            .any(|g| g.eq_ignore_ascii_case("animation") || g.eq_ignore_ascii_case("anime"));
        if is_jp && is_anim { return true; }
        const EN: &[&str] = &["united states", "usa", "us", "united kingdom", "uk", "canada", "australia", "new zealand", "ireland"];
        !parts.iter().any(|p| EN.contains(&p.as_str()))
    }
}

#[derive(Debug, Clone)]
pub struct ParsedSeriesId {
    pub imdb_id: String,
    pub season: i32,
    pub episode: i32,
}

pub fn parse_series_id(id: &str) -> Option<ParsedSeriesId> {
    let caps = SERIES_ID_RE.captures(id)?;
    Some(ParsedSeriesId { imdb_id: caps[1].into(), season: caps[2].parse().ok()?, episode: caps[3].parse().ok()? })
}

pub fn aired(video: &CinemetaVideo, now: i64) -> bool {
    video.released.as_deref().filter(|s| !s.is_empty())
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .is_none_or(|dt| dt.timestamp_millis() <= now)
}

pub fn episodes(meta: &CinemetaMeta) -> Vec<CinemetaVideo> {
    let mut seen = HashSet::new();
    let mut list: Vec<CinemetaVideo> = meta.videos.as_deref().unwrap_or(&[]).iter()
        .filter(|v| matches!((v.season, v.episode), (Some(s), Some(e)) if s >= 0 && e >= 0 && seen.insert((s, e))))
        .cloned()
        .collect();
    list.sort_by_key(|v| (v.season.unwrap_or(0), v.episode.unwrap_or(0)));
    list
}

#[derive(Clone)]
pub struct CinemetaClient {
    base_url: String,
    http: reqwest::Client,
    db: Db,
    mem: Arc<DashMap<String, (CinemetaMeta, i64)>>,
    inflight: Arc<DashMap<String, broadcast::Sender<Option<CinemetaMeta>>>>,
    inflight_slots: Arc<Semaphore>,
}

impl CinemetaClient {
    pub fn new(base_url: String, db: Db) -> Self {
        let http = reqwest::Client::builder()
            .user_agent(USER_AGENT)
            .timeout(Duration::from_secs(10))
            .pool_max_idle_per_host(8)
            .build()
            .expect("reqwest client");
        Self { base_url, http, db, mem: Arc::new(DashMap::new()), inflight: Arc::new(DashMap::new()), inflight_slots: Arc::new(Semaphore::new(MAX_INFLIGHT)) }
    }

    pub async fn get_meta(&self, media_type: &str, id: &str) -> Option<CinemetaMeta> {
        let key = format!("{media_type}/{id}");
        let now = now_ms();
        let fresh = |m: &CinemetaMeta, ts: i64| now - ts < TTL_MS && (m.country.is_some() || m.genres.is_some());

        if let Some(hit) = self.mem.get(&key) {
            if fresh(&hit.0, hit.1) { return Some(hit.0.clone()); }
        }
        let db_hit = blocking(|| self.db.get_cinemeta(&key))
            .and_then(|(json, ts)| serde_json::from_str::<CinemetaMeta>(&json).ok().map(|m| (m, ts)));
        if let Some((meta, ts)) = &db_hit {
            if fresh(meta, *ts) {
                self.mem.insert(key.clone(), (meta.clone(), *ts));
                return Some(meta.clone());
            }
        }
        let fallback = || db_hit.as_ref().map(|(m, _)| m.clone());
        let ticket = match self.inflight.entry(key.clone()) {
            Entry::Occupied(e) => Err(e.get().subscribe()),
            Entry::Vacant(e) => {
                let Ok(slot) = self.inflight_slots.try_acquire() else { return fallback(); };
                let (tx, _) = broadcast::channel(1);
                e.insert(tx.clone());
                Ok((tx, slot))
            }
        };
        let (tx, _slot) = match ticket {
            Ok(ticket) => ticket,
            Err(mut rx) => return rx.recv().await.ok().flatten().or_else(fallback),
        };
        let _guard = InflightGuard { map: self.inflight.clone(), key: key.clone() };

        let url = format!("{}/meta/{}/{}.json", self.base_url, urlencoding(media_type), urlencoding(id));
        let fetched = async {
            let resp = self.http.get(&url).send().await.ok().filter(|r| r.status().is_success())?;
            let meta: CinemetaMeta = serde_json::from_value(resp.json::<serde_json::Value>().await.ok()?.get("meta")?.clone()).ok()?;
            let ts = now_ms();
            if let Ok(s) = serde_json::to_string(&meta) { blocking(|| self.db.put_cinemeta(&key, &s, ts)); }
            self.mem.insert(key.clone(), (meta.clone(), ts));
            if self.mem.len() > 512 {
                if let Some(k) = self.mem.iter().next().map(|e| e.key().clone()) { self.mem.remove(&k); }
            }
            Some(meta)
        }.await;

        let result = fetched.or_else(|| db_hit.map(|(m, _)| m));
        let _ = tx.send(result.clone());
        result
    }

    pub async fn next_episode(&self, id: &str) -> Option<String> {
        let p = parse_series_id(id)?;
        let ordered = episodes(&self.get_meta("series", &p.imdb_id).await?);
        let idx = ordered.iter().position(|v| v.season == Some(p.season) && v.episode == Some(p.episode))?;
        let next = ordered.get(idx + 1).filter(|v| aired(v, now_ms()))?;
        Some(format!("{}:{}:{}", p.imdb_id, next.season?, next.episode?))
    }

    pub async fn episode_released_ms(&self, media_type: &str, id: &str) -> Option<i64> {
        if media_type != "series" { return None; }
        let p = parse_series_id(id)?;
        let meta = self.get_meta("series", &p.imdb_id).await?;
        meta.videos.as_deref()?.iter()
            .find(|v| v.season == Some(p.season) && v.episode == Some(p.episode))?
            .released.as_deref()
            .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
            .map(|dt| dt.timestamp_millis())
    }
}

pub struct InflightGuard<T> {
    pub map: Arc<DashMap<String, broadcast::Sender<T>>>,
    pub key: String,
}

impl<T> Drop for InflightGuard<T> {
    fn drop(&mut self) {
        self.map.remove(&self.key);
    }
}

fn urlencoding(s: &str) -> String {
    url::form_urlencoded::byte_serialize(s.as_bytes()).collect()
}
