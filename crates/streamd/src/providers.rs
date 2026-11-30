use crate::cinemeta::{parse_series_id, CinemetaClient, InflightGuard};
use crate::config::{Config, Policy, ProviderConfig};
use crate::db::{now_ms, Db};
use dashmap::DashMap;
use once_cell::sync::Lazy;
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::broadcast;

const USER_AGENT: &str =
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125 Safari/537.36";

macro_rules! re {
    ($name:ident, $pat:literal) => {
        static $name: Lazy<Regex> = Lazy::new(|| Regex::new($pat).unwrap());
    };
}

re!(SEEDER_EMOJI_RE, r"👤\s*([\d,]+)");
re!(SEEDER_LABEL_RE, r"(?i)seeders?[:\s]+([\d,]+)");
re!(SOURCE_RE, r"⚙️\s*(.+)");
re!(SIZE_RE, r"(?i)(\d+(?:\.\d+)?)\s*(tb|gb|mb|kb|gib|mib|kib)\b");
re!(RES_RE, r"(?i)(^|[^0-9a-z])(2160p|4k|uhd|1080[pi]|720p|576p|480p|360p|240p)([^0-9a-z]|$)");
re!(VIDEO_FILE_RE, r"(?i)\.(mkv|mp4|m4v|avi|mov|webm|ts)$");
re!(PLAYABLE_EXT_RE, r"(?i)\.(mp4|m4v|mov)$");
re!(APPLE_FRIENDLY_RE, r"(?i)\.(mp4|m4v)$");
re!(HARD_VIDEO_RE, r"(?i)hi10p|(?:x264|h264|avc).*10[- ]?bit|10[- ]?bit.*(?:x264|h264|avc)|(?:^|[^a-z0-9])(?:av1|vp9|xvid|divx)(?:[^a-z0-9]|$)");
re!(HARD_AUDIO_RE, r"(?i)(dts|truehd)");
re!(DOLBY_SURROUND_RE, r"(?i)(?:^|[^a-z0-9])(?:ddp?|dd\+|e-?ac-?3|ac-?3)[ ._+-]*(?:[57][ ._]1|atmos)|(?:^|[^a-z0-9])atmos(?:[^a-z0-9]|$)");
re!(SURROUND_RE, r"(?i)(?:^|[^0-9]|aac|ddp|dd)[57]\.1(?:[^0-9]|$)|(?:^|[^a-z0-9])[68]ch(?:[^a-z0-9]|$)");
re!(MEGAPACK_RE, r"(?i)seasons?\s*1\s*(to|-)\s*\d+|S0*1\s*-\s*S?\d+|complete series|megapack");
re!(NOTICE_RE, r"(?i)configure|install|expired|invalid (api )?key|error");
re!(HASH_RE, r"^[a-fA-F0-9]{40}$");
re!(BAD_RELEASE_RE, r"(?i)(?:^|[^a-z0-9])(?:(?:ai[ ._-]*)?up[ ._-]?scal(?:e|ed|ing)|ai[ ._-]*(?:enhanced|remaster(?:ed)?)|hc[ ._-]*(?:hdrip|webrip|web-?dl)|hardsubs?|hardsubbed|korsub|h?-?sbs|half[ ._-]?sbs)(?:[^a-z0-9]|$)");
re!(LOW_QUALITY_RE, r"(?i)(?:^|[^a-z0-9])(?:cam|camrip|hdcam|hd-?ts|telesync|telecine|hdtc|scr|screener|dvdscr)(?:[^a-z0-9]|$)");
re!(FOREIGN_ONLY_RE, r"(?i)(?:^|[^a-z0-9])(?:vostfr|vff|vfq|vf2|truefrench|french|latino|castellano|italian|german|deutsch|russian|rus|sezon|serija|lostfilm|novafilm|rutracker|studioband|anilibria|anidub|mvo|dvo|avo|hindi|dublado|legendado|subtitulado|polish|turkish|xvid|divx)(?:[^a-z0-9]|$)");
re!(SUB_STRIP_RE, r"(?i)(?:eng(?:lish)?|multi(?:ple)?|e)[ ._-]*(?:soft[ ._-]*)?sub(?:title|bed)?s?");
re!(ENG_AUDIO_RE, r"(?i)(?:^|[^a-z])eng(?:lish)?(?:[^a-z]|$)");
re!(DUAL_AUDIO_RE, r"(?i)(?:^|[^a-z])dual(?:[ ._-]*audio)?(?:[^a-z]|$)");
re!(DUB_AUDIO_RE, r"(?i)(?:^|[^a-z])(?:eng(?:lish)?[ ._-]*)?dub(?:bed)?(?:[^a-z]|$)");
re!(MULTI_EXPLICIT_AUDIO_RE, r"(?i)(?:^|[^a-z])multi[ ._-]*audio(?:[^a-z]|$)");
re!(FOREIGN_TAG_RE, r"(?i)\b(?:vf|vf2|ger|deu|ita|fra|fre|rus|spa|esp|por|hin|kor|chi|kaz)\b");
re!(JPN_ONLY_RE, r"(?i)(?:^|[^a-z0-9])(?:jpn|jap|japanese|subsplease|erai-raws|horriblesubs|vostfr|deadfish|minimtbb|mtbb|sofcj-raws)(?:[^a-z0-9]|$)");
re!(EPISODE_MARK_RE, r"(?i)(?:^|[ ._-])(?:s\d{1,2}[ ._-]*e\d{1,3}|\d{1,2}x\d{1,3}|season[ ._-]*\d+|-[ ._]+\d{2,4})");
re!(BRACKET_RE, r"\[[^\]]*\]|\([^)]*\)|\{[^}]*\}");

const ENG_FLAGS: &[&str] = &["🇬🇧", "🇺🇸"];
const NON_ENG_NON_JP_FLAGS: &[&str] = &[
    "🇩🇪", "🇷🇺", "🇫🇷", "🇮🇹", "🇪🇸", "🇲🇽", "🇧🇷", "🇵🇹", "🇵🇱", "🇮🇳",
    "🇰🇷", "🇨🇳", "🇹🇷", "🇺🇦", "🇸🇦", "🇹🇭", "🇻🇳", "🇮🇩", "🇨🇿", "🇭🇺",
    "🇳🇱", "🇸🇪", "🇳🇴", "🇩🇰", "🇫🇮", "🇬🇷", "🇮🇱", "🇷🇴",
];
const JP_FLAG: &str = "🇯🇵";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AudioHint { English, EnglishMultiForeign, Unknown, NonEnglish }

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Candidate {
    pub provider: String,
    pub info_hash: String,
    pub file_index: i32,
    pub filename: String,
    pub title: String,
    pub seeders: u32,
    pub size_bytes: Option<u64>,
    pub source: Option<String>,
    pub resolution: Option<u32>,
    #[serde(default)]
    pub required_audio: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DirectStream {
    pub provider: String,
    pub name: String,
    pub title: String,
    pub url: String,
    #[serde(default)]
    pub headers: HashMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchResult {
    pub all: Vec<Candidate>,
    pub direct: Vec<DirectStream>,
    pub providers: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderHealthSnap {
    pub ok: u64,
    pub empty: u64,
    pub junk: u64,
    pub error: u64,
    pub consecutive_failures: u32,
    pub last_error: Option<String>,
    pub avg_latency_ms: Option<u64>,
    pub skipped: bool,
    pub skipped_until: Option<i64>,
}

#[derive(Debug, Clone, Default)]
struct HealthEntry {
    ok: u64, empty: u64, junk: u64, error: u64,
    consecutive_failures: u32, last_error: Option<String>,
    latency_total_ms: u64, latency_count: u64, skipped_until: i64,
}

#[derive(Debug, Clone, Default)]
pub struct RankOptions {
    pub min_seeders: u32,
    pub max_size_bytes: u64,
    pub prefer_playable: bool,
    pub prefer_small: bool,
    pub well_seeded: u32,
    pub max_resolution: Option<u32>,
}

pub fn parse_size(text: &str) -> Option<u64> {
    let caps = SIZE_RE.captures(text)?;
    let n: f64 = caps[1].parse().ok()?;
    let mult = match caps[2].to_ascii_lowercase().as_str() {
        "tb" => 1e12, "gb" | "gib" => 1e9, "mb" | "mib" => 1e6, "kb" | "kib" => 1e3, _ => 1.0,
    };
    Some((n * mult) as u64)
}

pub fn resolution_of(text: &str) -> Option<u32> {
    let tok = RES_RE.captures(text)?[2].to_ascii_lowercase();
    if matches!(tok.as_str(), "2160p" | "4k" | "uhd") { return Some(2160); }
    tok.trim_end_matches(|c: char| !c.is_ascii_digit()).parse().ok()
}

pub fn tier_of(res: Option<u32>) -> u8 {
    match res { Some(1080) | Some(720) => 1, Some(r) if r >= 2160 => 3, _ => 2 }
}

pub fn playability(c: &Candidate) -> u8 {
    let text = format!("{} {}", c.filename, c.title);
    let name = if c.filename.is_empty() { &c.title } else { &c.filename };
    if name.to_ascii_lowercase().ends_with(".avi") || HARD_VIDEO_RE.is_match(&text) { return 2; }
    if !PLAYABLE_EXT_RE.is_match(name) || HARD_AUDIO_RE.is_match(&text) { return 1; }
    0
}

pub fn audio_quality(c: &Candidate) -> u8 {
    let text = format!("{} {}", c.filename, c.title);
    if HARD_AUDIO_RE.is_match(&text) { 2 }
    else if DOLBY_SURROUND_RE.is_match(&text) { 0 }
    else if SURROUND_RE.is_match(&text) { 1 }
    else { 2 }
}

fn pack_cost(c: &Candidate) -> u8 {
    if c.file_index >= 40 || MEGAPACK_RE.is_match(&format!("{} {}", c.title, c.filename)) { 2 }
    else if c.file_index >= 10 { 1 }
    else { 0 }
}

pub fn bad_release(c: &Candidate) -> bool {
    BAD_RELEASE_RE.is_match(&format!("{} {}", c.filename, c.title.lines().next().unwrap_or("")))
}

fn has_cyrillic(text: &str) -> bool {
    text.chars().any(|ch| ('\u{0400}'..='\u{04FF}').contains(&ch))
}

fn contains_any(text: &str, needles: &[&str]) -> bool {
    needles.iter().any(|n| text.contains(n))
}

fn strip_subtitle_segments(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for line in text.lines() {
        for part in line.split('|').filter(|p| !p.contains("💬")) {
            out.push_str(part);
            out.push(' ');
        }
    }
    SUB_STRIP_RE.replace_all(&out, " ").into_owned()
}

fn classify_flag_segment(seg: &str) -> Option<AudioHint> {
    let seg = seg.split("💬").next().unwrap_or(seg);
    let has_en = contains_any(seg, ENG_FLAGS);
    let has_other = contains_any(seg, NON_ENG_NON_JP_FLAGS);
    let has_jp = seg.contains(JP_FLAG);
    if has_en {
        Some(if has_other && !has_jp { AudioHint::EnglishMultiForeign } else { AudioHint::English })
    } else if has_jp || has_other {
        Some(AudioHint::NonEnglish)
    } else {
        None
    }
}

pub fn audio_hint(c: &Candidate) -> AudioHint {
    for markers in [&["🎙️", "🔊"][..], &["🌐"][..]] {
        for part in c.title.lines().flat_map(|l| l.split('|')) {
            if let Some(idx) = markers.iter().filter_map(|m| part.find(m)).min() {
                if let Some(hint) = classify_flag_segment(&part[idx..]) {
                    return hint;
                }
            }
        }
    }
    let non_sub = strip_subtitle_segments(&format!("{} {}", c.filename, c.title));
    let has_foreign = FOREIGN_ONLY_RE.is_match(&non_sub)
        || FOREIGN_TAG_RE.is_match(&non_sub)
        || contains_any(&non_sub, NON_ENG_NON_JP_FLAGS)
        || has_cyrillic(&c.filename)
        || has_cyrillic(c.title.lines().next().unwrap_or(""));

    if ENG_AUDIO_RE.is_match(&non_sub) || contains_any(&non_sub, ENG_FLAGS) {
        return if has_foreign { AudioHint::EnglishMultiForeign } else { AudioHint::English };
    }
    if has_foreign { return AudioHint::NonEnglish; }
    if DUAL_AUDIO_RE.is_match(&non_sub) || DUB_AUDIO_RE.is_match(&non_sub) || MULTI_EXPLICIT_AUDIO_RE.is_match(&non_sub) {
        return AudioHint::English;
    }
    if JPN_ONLY_RE.is_match(&non_sub) || non_sub.contains(JP_FLAG) { return AudioHint::NonEnglish; }
    AudioHint::Unknown
}

pub fn has_audio_hint(c: &Candidate, language: &str) -> bool {
    let tags: &[&str] = match language {
        "en" => return english_audio(c),
        "es" => &["🇪🇸", "🇲🇽", "spanish", "español", "castellano", "latino"],
        "fr" => &["🇫🇷", "french", "français", "vff", "vfq"],
        "de" => &["🇩🇪", "german", "deutsch"],
        "it" => &["🇮🇹", "italian", "italiano"],
        "pt" => &["🇵🇹", "🇧🇷", "portuguese", "português"],
        "ja" => &["🇯🇵", "japanese", "jpn", "jap"],
        "ko" => &["🇰🇷", "korean", "kor"],
        "zh" => &["🇨🇳", "🇹🇼", "chinese", "mandarin", "cantonese"],
        "hi" => &["🇮🇳", "hindi"],
        _ => return false,
    };
    let text = strip_subtitle_segments(&format!("{} {}", c.filename, c.title)).to_lowercase();
    tags.iter().any(|t| {
        if t.starts_with(char::is_alphabetic) {
            text.split(|ch: char| !ch.is_alphanumeric()).any(|w| w == *t)
        } else {
            text.contains(t)
        }
    }) || (language == "ja" && has_japanese_signal(c))
}

pub fn has_japanese_signal(c: &Candidate) -> bool {
    let non_sub = strip_subtitle_segments(&format!("{} {}", c.filename, c.title));
    non_sub.contains(JP_FLAG) || JPN_ONLY_RE.is_match(&non_sub) || DUAL_AUDIO_RE.is_match(&non_sub)
}

pub fn undesirable(c: &Candidate) -> bool {
    let first_line = c.title.lines().next().unwrap_or("");
    if LOW_QUALITY_RE.is_match(&format!("{} {first_line}", c.filename)) { return true; }
    let non_sub = strip_subtitle_segments(&format!("{} {}", c.filename, c.title));
    let non_jp_foreign = FOREIGN_ONLY_RE.is_match(&non_sub)
        || FOREIGN_TAG_RE.is_match(&non_sub)
        || contains_any(&non_sub, NON_ENG_NON_JP_FLAGS)
        || has_cyrillic(&c.filename)
        || has_cyrillic(first_line);
    non_jp_foreign && !english_audio(c)
}

pub fn english_audio(c: &Candidate) -> bool {
    matches!(audio_hint(c), AudioHint::English | AudioHint::EnglishMultiForeign)
}

fn words_clean(text: &str) -> Vec<String> {
    const STOP: &[&str] = &["the", "a", "an", "and", "of", "to", "in", "for", "part"];
    text.to_ascii_lowercase()
        .split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|w| !w.is_empty() && !STOP.contains(w))
        .map(str::to_string)
        .collect()
}

pub fn wrong_show(show_name: &str, filename: &str) -> bool {
    static NOISE: Lazy<HashSet<&'static str>> = Lazy::new(|| [
        "us", "uk", "au", "nz", "ca", "tv", "show", "series", "season", "seasons", "complete",
        "collection", "batch", "remastered", "remaster", "extended", "uncut", "final", "dub",
        "dubbed", "dual", "audio", "multi", "english", "eng", "hd", "sd", "uhd", "bluray",
        "bdrip", "brrip", "webrip", "web", "dl", "hdtv", "dvdrip", "dvd", "x264", "x265",
        "hevc", "h264", "h265", "10bit", "aac", "repack", "proper", "anime",
    ].into_iter().collect());
    let cleaned = BRACKET_RE.replace_all(filename, " ");
    let Some(m) = EPISODE_MARK_RE.find(&cleaned) else { return false };
    let (want, got) = (words_clean(show_name), words_clean(&cleaned[..m.start()]));
    if want.is_empty() || got.len() <= want.len() || !want.iter().zip(&got).all(|(a, b)| a == b) {
        return false;
    }
    got[want.len()..].iter().any(|w| !NOISE.contains(w.as_str()) && !w.bytes().all(|b| b.is_ascii_digit()) && !w.ends_with('p'))
}

pub fn rank_candidates(mut items: Vec<Candidate>, opts: &RankOptions) -> Vec<Candidate> {
    let floor = 1.max(opts.well_seeded.min(items.iter().map(|c| c.seeders).max().unwrap_or(0).div_ceil(2)));
    let pref = |c: &Candidate| (
        c.seeders < opts.min_seeders,
        c.size_bytes.is_some_and(|s| s > opts.max_size_bytes),
        opts.max_resolution.zip(c.resolution).is_some_and(|(m, h)| h > m),
    );
    let play = |c: &Candidate| if opts.prefer_playable { playability(c) } else { 0 };
    if opts.prefer_small {
        items.sort_by_key(|c| (pref(c), c.seeders < floor, pack_cost(c), play(c), c.size_bytes.unwrap_or(u64::MAX), std::cmp::Reverse(c.seeders)));
    } else {
        items.sort_by_key(|c| (pref(c), tier_of(c.resolution), play(c), pack_cost(c), std::cmp::Reverse(c.seeders), !APPLE_FRIENDLY_RE.is_match(&c.filename), c.size_bytes.unwrap_or(u64::MAX)));
    }
    items
}

pub async fn vet_candidates(
    policy: &Policy,
    cinemeta: &CinemetaClient,
    media_type: &str,
    id: &str,
    mut candidates: Vec<Candidate>,
) -> Vec<Candidate> {
    if candidates.is_empty() { return candidates; }
    let show = id.split(':').next().unwrap_or(id);
    candidates.retain(|c| !bad_release(c));
    if let Some(re) = policy.avoid_releases.get(show) {
        candidates.retain(|c| !re.is_match(&format!("{} {}", c.filename, c.title)));
    }
    if policy.required_audio.get(show).map(String::as_str) == Some("en") {
        for c in &mut candidates { c.required_audio = Some("en".into()); }
    }
    if media_type == "series" && !candidates.is_empty() {
        if let Some(name) = cinemeta.get_meta("series", show).await.and_then(|m| m.name) {
            let right: Vec<_> = candidates.iter().filter(|c| !wrong_show(&name, &c.filename)).cloned().collect();
            if !right.is_empty() { candidates = right; }
        }
    }
    candidates
}

#[derive(Clone)]
pub struct ProviderAggregator {
    config: Arc<Config>,
    db: Db,
    cinemeta: CinemetaClient,
    http: reqwest::Client,
    health: Arc<DashMap<String, HealthEntry>>,
    inflight: Arc<DashMap<String, broadcast::Sender<SearchResult>>>,
}

impl ProviderAggregator {
    pub fn new(config: Arc<Config>, db: Db, cinemeta: CinemetaClient) -> Self {
        let http = reqwest::Client::builder().user_agent(USER_AGENT).pool_max_idle_per_host(8).build().expect("reqwest client");
        Self { config, db, cinemeta, http, health: Arc::new(DashMap::new()), inflight: Arc::new(DashMap::new()) }
    }

    pub fn health_snapshot(&self) -> HashMap<String, ProviderHealthSnap> {
        let now = now_ms();
        self.config.providers.iter().map(|p| {
            let snap = self.health.get(&p.name).map(|e| ProviderHealthSnap {
                ok: e.ok, empty: e.empty, junk: e.junk, error: e.error,
                consecutive_failures: e.consecutive_failures, last_error: e.last_error.clone(),
                avg_latency_ms: (e.latency_count > 0).then(|| e.latency_total_ms / e.latency_count),
                skipped: e.skipped_until > now,
                skipped_until: (e.skipped_until > now).then_some(e.skipped_until),
            }).unwrap_or_default();
            (p.name.clone(), snap)
        }).collect()
    }

    fn is_skipped(&self, name: &str) -> bool {
        let Some(mut e) = self.health.get_mut(name) else { return false };
        if e.skipped_until == 0 { return false; }
        if now_ms() < e.skipped_until { return true; }
        e.skipped_until = 0;
        e.consecutive_failures = self.config.provider_max_failures.saturating_sub(1);
        false
    }

    fn record_health(&self, name: &str, ok: bool, count: usize, junk: usize, latency_ms: u64, err: Option<String>) {
        let mut e = self.health.entry(name.to_string()).or_default();
        let failed = if !ok { e.error += 1; e.last_error = err; true }
            else if count > 0 { e.ok += 1; false }
            else if junk > 0 { e.junk += 1; true }
            else { e.empty += 1; false };
        if failed {
            e.consecutive_failures += 1;
            if self.config.provider_max_failures > 0 && e.consecutive_failures >= self.config.provider_max_failures {
                e.skipped_until = now_ms() + (self.config.provider_cooldown_secs as i64) * 1000;
            }
        } else {
            e.consecutive_failures = 0;
        }
        e.latency_total_ms += latency_ms;
        e.latency_count += 1;
    }

    pub async fn search(&self, media_type: &str, id: &str, away: bool) -> SearchResult {
        let cache_key = format!("{media_type}:{id}:{}", if away { "away" } else { "lan" });
        let now = now_ms();
        if let Some((payload, true)) = self.db.get_search_cache(&cache_key, now) {
            if let Ok(res) = serde_json::from_str(&payload) { return res; }
        }
        if let Some(tx) = self.inflight.get(&cache_key) {
            let mut rx = tx.subscribe();
            drop(tx);
            if let Ok(res) = rx.recv().await { return res; }
        }
        let (tx, _) = broadcast::channel(1);
        self.inflight.insert(cache_key.clone(), tx.clone());
        let _guard = InflightGuard { map: self.inflight.clone(), key: cache_key.clone() };

        let res = self.execute_search(media_type, id, away).await;
        let is_recent = self.cinemeta.episode_released_ms(media_type, id).await.is_some_and(|r| now - r < 14 * 86_400_000);
        let ttl = if res.all.is_empty() { 180 }
            else if is_recent { self.config.policy.search_ttl_recent_secs }
            else { self.config.policy.search_ttl_catalog_secs };
        if let Ok(s) = serde_json::to_string(&res) {
            self.db.put_search_cache(&cache_key, &s, now_ms(), (ttl as i64) * 1000);
        }
        let _ = tx.send(res.clone());
        res
    }

    async fn execute_search(&self, media_type: &str, id: &str, away: bool) -> SearchResult {
        let eligible: Vec<ProviderConfig> = self.config.providers.iter().filter(|p| {
            p.types.as_ref().is_none_or(|ts| ts.iter().any(|t| t == media_type))
                && p.id_prefixes.as_ref().is_none_or(|ps| ps.iter().any(|pre| id.starts_with(pre)))
        }).cloned().collect();
        let active: Vec<ProviderConfig> = eligible.iter().filter(|p| !self.is_skipped(&p.name)).cloned().collect();
        let queried = if active.is_empty() { eligible } else { active };

        let handles: Vec<_> = queried.into_iter().map(|prov| {
            let (http, timeout, mt, mid) = (self.http.clone(), self.config.provider_timeout_ms, media_type.to_string(), id.to_string());
            tokio::spawn(async move { query_provider(&http, &prov, &mt, &mid, timeout).await })
        }).collect();

        let knaben_fut = self.config.knaben_enabled.then(|| {
            let (http, cm, ep, lim, to) = (self.http.clone(), self.cinemeta.clone(), self.config.knaben_url.clone(), self.config.knaben_max, self.config.provider_timeout_ms);
            let (mt, mid) = (media_type.to_string(), id.to_string());
            tokio::spawn(async move { query_knaben(&http, &cm, &ep, &mt, &mid, lim, to).await })
        });

        let (mut all_torrents, mut all_direct, mut ok_providers) = (Vec::new(), Vec::new(), Vec::new());
        for h in handles {
            if let Ok(r) = h.await {
                let count = r.torrents.len() + r.direct.len();
                self.record_health(&r.name, r.ok, count, r.junk, r.latency_ms, r.error.clone());
                if r.ok && count > 0 { ok_providers.push(r.name); }
                all_torrents.extend(r.torrents);
                all_direct.extend(r.direct);
            }
        }
        if let Some(kh) = knaben_fut {
            if let Ok(hits) = kh.await {
                if !hits.is_empty() {
                    ok_providers.push("Knaben".into());
                    all_torrents.extend(hits);
                }
            }
        }
        let opts = RankOptions {
            min_seeders: 0, max_size_bytes: u64::MAX,
            prefer_playable: self.config.prefer_playable,
            prefer_small: away || self.config.prefer_small,
            well_seeded: self.config.well_seeded,
            max_resolution: away.then_some(self.config.away_max_resolution),
        };
        let mut seen = HashSet::new();
        let all = rank_candidates(all_torrents, &opts).into_iter()
            .filter(|c| seen.insert((c.info_hash.clone(), c.file_index)))
            .collect();
        SearchResult { all, direct: all_direct, providers: ok_providers }
    }
}

struct ProviderOutcome {
    name: String, ok: bool, torrents: Vec<Candidate>, direct: Vec<DirectStream>,
    junk: usize, latency_ms: u64, error: Option<String>,
}

impl ProviderOutcome {
    fn err(name: &str, started: Instant, msg: impl Into<String>) -> Self {
        Self { name: name.into(), ok: false, torrents: vec![], direct: vec![], junk: 0, latency_ms: started.elapsed().as_millis() as u64, error: Some(msg.into()) }
    }
}

#[derive(Deserialize)]
struct StreamResponse { streams: Vec<RawStream> }

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawStream {
    title: Option<String>,
    description: Option<String>,
    name: Option<String>,
    info_hash: Option<String>,
    file_idx: Option<i64>,
    seeders: Option<u64>,
    url: Option<String>,
    behavior_hints: Option<RawHints>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawHints {
    filename: Option<String>,
    proxy_headers: Option<RawProxyHeaders>,
}

#[derive(Deserialize)]
struct RawProxyHeaders {
    #[serde(default)]
    request: HashMap<String, String>,
}

fn build_provider_url(template: &str, media_type: &str, id: &str) -> String {
    let enc = |s: &str| url::form_urlencoded::byte_serialize(s.as_bytes()).collect::<String>();
    let (et, ei) = (enc(media_type), enc(id));
    match template.find("/manifest.json") {
        Some(pos) => format!("{}/stream/{et}/{ei}.json", &template[..pos]),
        None => template.replace("{type}", &et).replace("{id}", &ei),
    }
}

async fn query_provider(http: &reqwest::Client, prov: &ProviderConfig, media_type: &str, id: &str, default_timeout_ms: u64) -> ProviderOutcome {
    let started = Instant::now();
    let budget = Duration::from_millis(prov.timeout_ms.unwrap_or(default_timeout_ms));
    let mut req = http.get(build_provider_url(&prov.url, media_type, id)).timeout(budget);
    for (k, v) in &prov.headers { req = req.header(k, v); }

    let res = match req.send().await {
        Ok(r) if r.status().is_success() => r,
        Ok(r) => return ProviderOutcome::err(&prov.name, started, format!("HTTP {}", r.status().as_u16())),
        Err(e) => return ProviderOutcome::err(&prov.name, started, if e.is_timeout() { format!("timed out after {}ms", budget.as_millis()) } else { "request failed".into() }),
    };
    let Ok(body) = res.json::<StreamResponse>().await else {
        return ProviderOutcome::err(&prov.name, started, "invalid stream response");
    };

    let (mut torrents, mut direct, mut junk) = (Vec::new(), Vec::new(), 0usize);
    for s in body.streams {
        let title = s.title.filter(|t| !t.is_empty()).or(s.description).unwrap_or_default();
        if let Some(ih) = s.info_hash {
            let file_index = s.file_idx.unwrap_or(0);
            if !HASH_RE.is_match(&ih) || file_index < 0 { continue; }
            let filename = s.behavior_hints.and_then(|h| h.filename).filter(|f| !f.is_empty()).unwrap_or_else(|| {
                let lines: Vec<&str> = title.lines().map(str::trim).filter(|l| !l.is_empty()).collect();
                lines.iter().find(|l| VIDEO_FILE_RE.is_match(l)).or(lines.first()).copied().unwrap_or("").to_string()
            });
            let seeders = SEEDER_EMOJI_RE.captures(&title).or_else(|| SEEDER_LABEL_RE.captures(&title))
                .and_then(|c| c[1].replace(',', "").parse().ok())
                .or_else(|| s.seeders.map(|n| n as u32))
                .unwrap_or(if prov.allow_unknown_seeders { 5 } else { 0 });
            let source = SOURCE_RE.captures(&title).map(|c| c[1].trim().to_string());
            let resolution = resolution_of(&filename).or_else(|| resolution_of(&title));
            torrents.push(Candidate {
                provider: prov.name.clone(), info_hash: ih.to_ascii_lowercase(), file_index: file_index as i32,
                filename, size_bytes: parse_size(&title), title, seeders, source, resolution, required_audio: None,
            });
        } else if let Some(u) = s.url {
            let name = s.name.unwrap_or_else(|| prov.name.clone());
            if NOTICE_RE.is_match(&format!("{name}\n{title}")) { junk += 1; continue; }
            if u.starts_with("http://") || u.starts_with("https://") {
                let headers = s.behavior_hints.and_then(|h| h.proxy_headers).map(|p| p.request).unwrap_or_default();
                direct.push(DirectStream { provider: prov.name.clone(), name, title, url: u, headers });
            }
        } else {
            junk += 1;
        }
    }
    ProviderOutcome { name: prov.name.clone(), ok: true, torrents, direct, junk, latency_ms: started.elapsed().as_millis() as u64, error: None }
}

#[derive(Deserialize)]
struct KnabenResp { #[serde(default)] hits: Vec<KnabenHit> }

#[derive(Deserialize)]
struct KnabenHit {
    #[serde(default)] category: String,
    #[serde(default)] hash: String,
    #[serde(default)] title: String,
    bytes: Option<u64>,
    size: Option<String>,
    #[serde(default)] seeders: u32,
    tracker: Option<String>,
}

async fn query_knaben(
    http: &reqwest::Client, cinemeta: &CinemetaClient, endpoint: &str,
    media_type: &str, id: &str, limit: usize, timeout_ms: u64,
) -> Vec<Candidate> {
    let parsed = parse_series_id(id);
    let imdb = parsed.as_ref().map(|p| p.imdb_id.as_str()).unwrap_or_else(|| id.split(':').next().unwrap_or(id));
    let Some(meta) = cinemeta.get_meta(media_type, imdb).await else { return vec![] };
    let Some(name) = meta.name.as_deref() else { return vec![] };
    let mut required = words_clean(name);
    let query = if let Some(p) = &parsed {
        let ep = format!("s{:02}e{:02}", p.season, p.episode);
        required.push(ep.clone());
        format!("{name} {}", ep.to_uppercase())
    } else {
        let yr = meta.year.as_ref().and_then(|y| y.as_str().map(str::to_string).or_else(|| y.as_i64().map(|n| n.to_string()))).unwrap_or_default();
        if yr.is_empty() { name.into() } else { format!("{name} {yr}") }
    };
    let body = serde_json::json!({
        "query": query, "search_type": "100%", "search_field": "title",
        "order_by": "seeders", "order_direction": "desc", "from": 0, "size": limit,
        "hide_unsafe": true, "hide_xxx": true
    });
    let Ok(resp) = http.post(endpoint).timeout(Duration::from_millis(timeout_ms)).json(&body).send().await else { return vec![] };
    if !resp.status().is_success() { return vec![]; }
    let Ok(data) = resp.json::<KnabenResp>().await else { return vec![] };

    data.hits.into_iter().filter_map(|h| {
        let cat = h.category.to_ascii_lowercase();
        if (!cat.starts_with("movies") && !cat.starts_with("tv")) || !HASH_RE.is_match(&h.hash) || !knaben_matches(&h.title, &required) {
            return None;
        }
        let size = h.bytes.or_else(|| h.size.as_deref().and_then(parse_size));
        let title = format!("{}\n👤 {} 💾 {} ⚙️ {}", h.title, h.seeders, size.map(format_bytes_short).unwrap_or_else(|| "?".into()), h.tracker.as_deref().unwrap_or("Knaben"));
        Some(Candidate {
            provider: "Knaben".into(), info_hash: h.hash.to_ascii_lowercase(), file_index: 0,
            resolution: resolution_of(&h.title), filename: h.title, title, seeders: h.seeders,
            size_bytes: size, source: h.tracker, required_audio: None,
        })
    }).collect()
}

fn knaben_matches(title: &str, required: &[String]) -> bool {
    if required.is_empty() { return true; }
    let all = words_clean(title);
    if let Some(m) = required.iter().find(|w| w.len() == 6 && w.starts_with('s') && &w[3..4] == "e") {
        let Some(idx) = all.iter().position(|w| w == m) else { return false };
        let name: Vec<&String> = required.iter().filter(|w| *w != m).collect();
        let prefix = &all[..idx];
        return name.iter().all(|w| prefix.contains(w)) && prefix.len() <= name.len() + usize::from(name.len() == 1);
    }
    let set: HashSet<&String> = all.iter().collect();
    required.iter().all(|w| set.contains(w))
}

fn format_bytes_short(b: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
    let (mut v, mut i) = (b as f64, 0);
    while v >= 1024.0 && i + 1 < UNITS.len() { v /= 1024.0; i += 1; }
    if i == 0 { format!("{b} B") } else { format!("{v:.1} {}", UNITS[i]) }
}
