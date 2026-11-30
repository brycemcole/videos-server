use crate::db::{now_ms, Db};
use dashmap::DashMap;
use once_cell::sync::Lazy;
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast;

const USER_AGENT: &str =
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125 Safari/537.36";
const TTL_MS: i64 = 6 * 3600 * 1000;

static SERIES_ID_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"^(tt\d+):(\d+):(\d+)$").unwrap());

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CinemetaVideo {
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub season: Option<i32>,
    #[serde(default)]
    pub episode: Option<i32>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub released: Option<String>,
}

impl CinemetaVideo {
    pub fn display_name(&self) -> Option<&str> {
        self.name.as_deref().or(self.title.as_deref())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CinemetaMeta {
    pub id: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub poster: Option<String>,
    #[serde(default)]
    pub background: Option<String>,
    #[serde(default)]
    pub year: Option<serde_json::Value>,
    #[serde(default, rename = "releaseInfo")]
    pub release_info: Option<String>,
    #[serde(default)]
    pub runtime: Option<String>,
    #[serde(default)]
    pub country: Option<String>,
    #[serde(default)]
    pub genres: Option<Vec<String>>,
    #[serde(default)]
    pub videos: Option<Vec<CinemetaVideo>>,
}

impl CinemetaMeta {
    /// True for anime and other non-English-origin titles where untagged torrents
    /// are usually in the original language unless explicitly marked Dual Audio / English.
    pub fn is_foreign_origin(&self) -> bool {
        let Some(country) = self.country.as_deref() else {
            return false;
        };
        let parts: Vec<String> = country
            .split(',')
            .map(|s| s.trim().to_lowercase())
            .filter(|s| !s.is_empty())
            .collect();
        if parts.is_empty() {
            return false;
        }
        let is_japanese = parts.iter().any(|p| p == "japan" || p == "jp");
        let is_animation = self
            .genres
            .as_deref()
            .unwrap_or(&[])
            .iter()
            .any(|g| g.eq_ignore_ascii_case("animation") || g.eq_ignore_ascii_case("anime"));
        if is_japanese && is_animation {
            return true;
        }
        let english_countries = [
            "united states",
            "usa",
            "us",
            "united kingdom",
            "uk",
            "canada",
            "australia",
            "new zealand",
            "ireland",
        ];
        !parts.iter().any(|p| english_countries.contains(&p.as_str()))
    }
}

#[derive(Debug, Clone)]
pub struct ParsedSeriesId {
    pub imdb_id: String,
    pub season: i32,
    pub episode: i32,
}

#[derive(Debug, Clone)]
pub struct NextEpisodeInfo {
    pub id: String,
    pub season: i32,
    pub episode: i32,
    pub name: String,
}

pub fn parse_series_id(id: &str) -> Option<ParsedSeriesId> {
    let caps = SERIES_ID_RE.captures(id)?;
    Some(ParsedSeriesId {
        imdb_id: caps[1].to_string(),
        season: caps[2].parse().ok()?,
        episode: caps[3].parse().ok()?,
    })
}

pub fn aired(video: &CinemetaVideo, now: i64) -> bool {
    match video.released.as_deref() {
        None | Some("") => true,
        Some(s) => match chrono::DateTime::parse_from_rfc3339(s) {
            Ok(dt) => dt.timestamp_millis() <= now,
            Err(_) => true,
        },
    }
}

pub fn episodes(meta: &CinemetaMeta) -> Vec<CinemetaVideo> {
    let mut seen = HashSet::new();
    let mut list: Vec<CinemetaVideo> = meta
        .videos
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .filter_map(|v| {
            let s = v.season?;
            let e = v.episode?;
            if s < 0 || e < 0 {
                return None;
            }
            if !seen.insert((s, e)) {
                return None;
            }
            Some(v.clone())
        })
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
}

impl CinemetaClient {
    pub fn new(base_url: String, db: Db) -> Self {
        let http = reqwest::Client::builder()
            .user_agent(USER_AGENT)
            .timeout(Duration::from_secs(10))
            .pool_max_idle_per_host(8)
            .build()
            .expect("reqwest client");
        Self {
            base_url,
            http,
            db,
            mem: Arc::new(DashMap::new()),
            inflight: Arc::new(DashMap::new()),
        }
    }

    pub async fn get_meta(&self, media_type: &str, id: &str) -> Option<CinemetaMeta> {
        let key = format!("{media_type}/{id}");
        let now = now_ms();

        if let Some(hit) = self.mem.get(&key) {
            if now - hit.1 < TTL_MS && (hit.0.country.is_some() || hit.0.genres.is_some()) {
                return Some(hit.0.clone());
            }
        }

        let db_hit = self.db.get_cinemeta(&key).and_then(|(json, ts)| {
            serde_json::from_str::<CinemetaMeta>(&json).ok().map(|m| (m, ts))
        });
        if let Some((meta, ts)) = &db_hit {
            if now - *ts < TTL_MS && (meta.country.is_some() || meta.genres.is_some()) {
                self.mem.insert(key.clone(), (meta.clone(), *ts));
                return Some(meta.clone());
            }
        }

        if let Some(tx) = self.inflight.get(&key) {
            let mut rx = tx.subscribe();
            drop(tx);
            if let Ok(res) = rx.recv().await {
                return res.or_else(|| db_hit.map(|(m, _)| m));
            }
        }

        let (tx, _) = broadcast::channel(1);
        self.inflight.insert(key.clone(), tx.clone());
        let guard = InflightGuard { map: self.inflight.clone(), key: key.clone() };

        let url = format!(
            "{}/meta/{}/{}.json",
            self.base_url,
            urlencoding(media_type),
            urlencoding(id)
        );
        let fetched = async {
            let resp = self.http.get(&url).send().await.ok()?;
            if !resp.status().is_success() {
                return None;
            }
            let body: serde_json::Value = resp.json().await.ok()?;
            let meta_val = body.get("meta")?.clone();
            let meta: CinemetaMeta = serde_json::from_value(meta_val).ok()?;
            if let Ok(s) = serde_json::to_string(&meta) {
                self.db.put_cinemeta(&key, &s, now_ms());
            }
            self.mem.insert(key.clone(), (meta.clone(), now_ms()));
            if self.mem.len() > 512 {
                let oldest = self.mem.iter().next().map(|e| e.key().clone());
                if let Some(k) = oldest {
                    self.mem.remove(&k);
                }
            }
            Some(meta)
        }
        .await;

        drop(guard);
        let result = fetched.or_else(|| db_hit.map(|(m, _)| m));
        let _ = tx.send(result.clone());
        result
    }

    pub async fn next_episode(&self, id: &str) -> Option<NextEpisodeInfo> {
        let parsed = parse_series_id(id)?;
        let meta = self.get_meta("series", &parsed.imdb_id).await?;
        let ordered = episodes(&meta);
        let idx = ordered
            .iter()
            .position(|v| v.season == Some(parsed.season) && v.episode == Some(parsed.episode))?;
        let next = ordered.get(idx + 1)?;
        if !aired(next, now_ms()) {
            return None;
        }
        let s = next.season?;
        let e = next.episode?;
        Some(NextEpisodeInfo {
            id: format!("{}:{s}:{e}", parsed.imdb_id),
            season: s,
            episode: e,
            name: next
                .display_name()
                .map(str::to_string)
                .unwrap_or_else(|| format!("S{s}E{e}")),
        })
    }

    pub async fn episode_released_ms(&self, media_type: &str, id: &str) -> Option<i64> {
        if media_type == "series" {
            if let Some(parsed) = parse_series_id(id) {
                let meta = self.get_meta("series", &parsed.imdb_id).await?;
                let vid = meta
                    .videos
                    .as_deref()?
                    .iter()
                    .find(|v| v.season == Some(parsed.season) && v.episode == Some(parsed.episode))?;
                return vid
                    .released
                    .as_deref()
                    .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
                    .map(|dt| dt.timestamp_millis());
            }
        }
        None
    }
}

/// Clears an in-flight entry even if the request that owns it is cancelled, so later callers never wait on it forever.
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
