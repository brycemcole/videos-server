use crate::cinemeta::{parse_series_id, CinemetaClient, InflightGuard};
use crate::config::{Config, Policy, ProviderConfig};
use crate::db::{now_ms, Db};
use dashmap::DashMap;
use once_cell::sync::Lazy;
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast;

const USER_AGENT: &str =
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125 Safari/537.36";

static SEEDER_EMOJI_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"👤\s*([\d,]+)").unwrap());
static SEEDER_LABEL_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"(?i)seeders?[:\s]+([\d,]+)").unwrap());
static SOURCE_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"⚙️\s*(.+)").unwrap());
static SIZE_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"(?i)(\d+(?:\.\d+)?)\s*(tb|gb|mb|kb|gib|mib|kib)\b").unwrap());
static RES_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"(?i)(^|[^0-9a-z])(2160p|4k|uhd|1080[pi]|720p|576p|480p|360p|240p)([^0-9a-z]|$)").unwrap());
static VIDEO_FILE_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"(?i)\.(mkv|mp4|m4v|avi|mov|webm|ts)$").unwrap());
static PLAYABLE_EXT_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"(?i)\.(mp4|m4v|mov)$").unwrap());
static APPLE_FRIENDLY_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"(?i)\.(mp4|m4v)$").unwrap());
static HARD_VIDEO_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"(?i)hi10p|(?:x264|h264|avc).*10[- ]?bit|10[- ]?bit.*(?:x264|h264|avc)|(?:^|[^a-z0-9])(?:av1|vp9|xvid|divx)(?:[^a-z0-9]|$)").unwrap());
static HARD_AUDIO_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"(?i)(dts|truehd)").unwrap());
static DOLBY_SURROUND_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"(?i)(?:^|[^a-z0-9])(?:ddp?|dd\+|e-?ac-?3|ac-?3)[ ._+-]*(?:[57][ ._]1|atmos)|(?:^|[^a-z0-9])atmos(?:[^a-z0-9]|$)").unwrap());
static SURROUND_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"(?i)(?:^|[^0-9]|aac|ddp|dd)[57]\.1(?:[^0-9]|$)|(?:^|[^a-z0-9])[68]ch(?:[^a-z0-9]|$)").unwrap());
static MEGAPACK_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"(?i)seasons?\s*1\s*(to|-)\s*\d+|S0*1\s*-\s*S?\d+|complete series|megapack").unwrap());
static NOTICE_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"(?i)configure|install|expired|invalid (api )?key|error").unwrap());
static HASH_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"^[a-fA-F0-9]{40}$").unwrap());
static BAD_RELEASE_RE: Lazy<Regex> = Lazy::new(|| {
    Regex::new(r"(?i)(?:^|[^a-z0-9])(?:(?:ai[ ._-]*)?up[ ._-]?scal(?:e|ed|ing)|ai[ ._-]*(?:enhanced|remaster(?:ed)?)|hc[ ._-]*(?:hdrip|webrip|web-?dl)|hardsubs?|hardsubbed|korsub|h?-?sbs|half[ ._-]?sbs)(?:[^a-z0-9]|$)").unwrap()
});
static LOW_QUALITY_RE: Lazy<Regex> = Lazy::new(|| {
    Regex::new(r"(?i)(?:^|[^a-z0-9])(?:cam|camrip|hdcam|hd-?ts|telesync|telecine|hdtc|scr|screener|dvdscr)(?:[^a-z0-9]|$)").unwrap()
});
static FOREIGN_ONLY_RE: Lazy<Regex> = Lazy::new(|| {
    Regex::new(r"(?i)(?:^|[^a-z0-9])(?:vostfr|vff|vfq|vf2|truefrench|french|latino|castellano|italian|german|deutsch|russian|rus|sezon|serija|lostfilm|novafilm|rutracker|studioband|anilibria|anidub|mvo|dvo|avo|hindi|dublado|legendado|subtitulado|polish|turkish|xvid|divx)(?:[^a-z0-9]|$)").unwrap()
});
static SUB_STRIP_RE: Lazy<Regex> = Lazy::new(|| {
    Regex::new(r"(?i)(?:eng(?:lish)?|multi(?:ple)?|e)[ ._-]*(?:soft[ ._-]*)?sub(?:title|bed)?s?").unwrap()
});
static ENG_AUDIO_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"(?i)(?:^|[^a-z])eng(?:lish)?(?:[^a-z]|$)").unwrap());
static DUAL_AUDIO_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"(?i)(?:^|[^a-z])dual(?:[ ._-]*audio)?(?:[^a-z]|$)").unwrap());
static DUB_AUDIO_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"(?i)(?:^|[^a-z])(?:eng(?:lish)?[ ._-]*)?dub(?:bed)?(?:[^a-z]|$)").unwrap());
static MULTI_EXPLICIT_AUDIO_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"(?i)(?:^|[^a-z])multi[ ._-]*audio(?:[^a-z]|$)").unwrap());
static FOREIGN_TAG_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"(?i)\b(?:vf|vf2|ger|deu|ita|fra|fre|rus|spa|esp|por|hin|kor|chi|kaz)\b").unwrap());
static JPN_ONLY_RE: Lazy<Regex> = Lazy::new(|| {
    Regex::new(r"(?i)(?:^|[^a-z0-9])(?:jpn|jap|japanese|subsplease|erai-raws|horriblesubs|vostfr|deadfish|minimtbb|mtbb|sofcj-raws)(?:[^a-z0-9]|$)").unwrap()
});
static EPISODE_MARK_RE: Lazy<Regex> = Lazy::new(|| {
    Regex::new(r"(?i)(?:^|[ ._-])(?:s\d{1,2}[ ._-]*e\d{1,3}|\d{1,2}x\d{1,3}|season[ ._-]*\d+|-[ ._]+\d{2,4})").unwrap()
});
static BRACKET_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"\[[^\]]*\]|\([^)]*\)|\{[^}]*\}").unwrap());

const ENG_FLAGS: &[&str] = &["🇬🇧", "🇺🇸"];
const NON_ENG_NON_JP_FLAGS: &[&str] = &[
    "🇩🇪", "🇷🇺", "🇫🇷", "🇮🇹", "🇪🇸", "🇲🇽", "🇧🇷", "🇵🇹", "🇵🇱", "🇮🇳",
    "🇰🇷", "🇨🇳", "🇹🇷", "🇺🇦", "🇸🇦", "🇹🇭", "🇻🇳", "🇮🇩", "🇨🇿", "🇭🇺",
    "🇳🇱", "🇸🇪", "🇳🇴", "🇩🇰", "🇫🇮", "🇬🇷", "🇮🇱", "🇷🇴",
];
const JP_FLAG: &str = "🇯🇵";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AudioHint {
    English,
    EnglishMultiForeign,
    Unknown,
    NonEnglish,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Candidate {
    pub provider: String,
    #[serde(rename = "infoHash")]
    pub info_hash: String,
    #[serde(rename = "fileIndex")]
    pub file_index: i32,
    pub filename: String,
    pub title: String,
    pub seeders: u32,
    #[serde(rename = "sizeBytes")]
    pub size_bytes: Option<u64>,
    pub source: Option<String>,
    pub resolution: Option<u32>,
    #[serde(default, rename = "requiredAudio")]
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
pub struct ProviderHealthSnap {
    pub ok: u64,
    pub empty: u64,
    pub junk: u64,
    pub error: u64,
    #[serde(rename = "consecutiveFailures")]
    pub consecutive_failures: u32,
    #[serde(rename = "lastError")]
    pub last_error: Option<String>,
    #[serde(rename = "avgLatencyMs")]
    pub avg_latency_ms: Option<u64>,
    pub skipped: bool,
    #[serde(rename = "skippedUntil")]
    pub skipped_until: Option<i64>,
}

#[derive(Debug, Clone, Default)]
struct HealthEntry {
    ok: u64,
    empty: u64,
    junk: u64,
    error: u64,
    consecutive_failures: u32,
    last_error: Option<String>,
    latency_total_ms: u64,
    latency_count: u64,
    skipped_until: i64,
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
    let mult: f64 = match caps[2].to_lowercase().as_str() {
        "tb" => 1e12,
        "gb" | "gib" => 1e9,
        "mb" | "mib" => 1e6,
        "kb" | "kib" => 1e3,
        _ => 1.0,
    };
    Some((n * mult) as u64)
}

pub fn resolution_of(text: &str) -> Option<u32> {
    let caps = RES_RE.captures(text)?;
    let tok = caps[2].to_lowercase();
    if tok == "2160p" || tok == "4k" || tok == "uhd" {
        return Some(2160);
    }
    tok.trim_end_matches(|c: char| !c.is_ascii_digit()).parse().ok()
}

pub fn tier_of(res: Option<u32>) -> u8 {
    match res {
        Some(1080) | Some(720) => 1,
        Some(r) if r >= 2160 => 3,
        _ => 2,
    }
}

pub fn playability(c: &Candidate) -> u8 {
    let text = format!("{} {}", c.filename, c.title);
    let name = if !c.filename.is_empty() { &c.filename } else { &c.title };
    if name.to_lowercase().ends_with(".avi") || HARD_VIDEO_RE.is_match(&text) {
        return 2;
    }
    if !PLAYABLE_EXT_RE.is_match(name) {
        return 1;
    }
    if HARD_AUDIO_RE.is_match(&text) {
        return 1;
    }
    0
}

/// Lower is better: Dolby surround is passed through untouched, other surround is re-encoded to AAC 5.1.
pub fn audio_quality(c: &Candidate) -> u8 {
    let text = format!("{} {}", c.filename, c.title);
    if HARD_AUDIO_RE.is_match(&text) {
        2
    } else if DOLBY_SURROUND_RE.is_match(&text) {
        0
    } else if SURROUND_RE.is_match(&text) {
        1
    } else {
        2
    }
}

fn pack_cost(c: &Candidate) -> u8 {
    let text = format!("{} {}", c.title, c.filename);
    if c.file_index >= 40 || MEGAPACK_RE.is_match(&text) {
        2
    } else if c.file_index >= 10 {
        1
    } else {
        0
    }
}

pub fn bad_release(c: &Candidate) -> bool {
    let first_line = c.title.lines().next().unwrap_or("");
    let text = format!("{} {}", c.filename, first_line);
    BAD_RELEASE_RE.is_match(&text)
}

fn has_cyrillic(text: &str) -> bool {
    text.chars().any(|ch| ('\u{0400}'..='\u{04FF}').contains(&ch))
}

fn contains_any(text: &str, needles: &[&str]) -> bool {
    needles.iter().any(|n| text.contains(n))
}

/// Strips subtitle emoji sections (`💬 ...`) and text subtitle tags (`Eng-Subs`, `Multi-Sub`, etc.)
/// so subtitle languages are never mistaken for audio languages.
fn strip_subtitle_segments(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for line in text.lines() {
        for part in line.split('|') {
            if part.contains("💬") {
                continue;
            }
            out.push_str(part);
            out.push(' ');
        }
    }
    SUB_STRIP_RE.replace_all(&out, " ").into_owned()
}

/// Classifies a candidate's audio tracks from structured provider tags (`🎙️`, `🔊`, `🌐`)
/// and release naming conventions.
pub fn audio_hint(c: &Candidate) -> AudioHint {
    let full = format!("{} {}", c.filename, c.title);
    let non_sub = strip_subtitle_segments(&full);
    let has_foreign_text = FOREIGN_ONLY_RE.is_match(&non_sub)
        || FOREIGN_TAG_RE.is_match(&non_sub)
        || has_cyrillic(&c.filename)
        || has_cyrillic(c.title.lines().next().unwrap_or(""));

    // 1. Structured audio track lines from StremThru Torz (`🎙️ ...`) and TorrentClaw (`🔊 ...`).
    for line in c.title.lines() {
        for part in line.split('|') {
            let audio_seg = if let Some(idx) = part.find("🎙️") {
                &part[idx..]
            } else if let Some(idx) = part.find("🔊") {
                &part[idx..]
            } else {
                continue;
            };
            let audio_seg = audio_seg.split("💬").next().unwrap_or(audio_seg);
            let has_en = contains_any(audio_seg, ENG_FLAGS);
            let has_other_foreign = contains_any(audio_seg, NON_ENG_NON_JP_FLAGS);
            let has_jp = audio_seg.contains(JP_FLAG);
            if has_en {
                return if has_other_foreign && !has_jp {
                    AudioHint::EnglishMultiForeign
                } else {
                    AudioHint::English
                };
            }
            if has_jp || has_other_foreign {
                return AudioHint::NonEnglish;
            }
        }
    }

    // 2. Combined language flag section (`🌐 🇬🇧 🇯🇵`) used by StremThru Torz when audio+lang are merged.
    for line in c.title.lines() {
        for part in line.split('|') {
            if let Some(idx) = part.find("🌐") {
                let seg = &part[idx..];
                let seg = seg.split("💬").next().unwrap_or(seg);
                let has_en = contains_any(seg, ENG_FLAGS);
                let has_other_foreign = contains_any(seg, NON_ENG_NON_JP_FLAGS);
                let has_jp = seg.contains(JP_FLAG);
                if has_en {
                    return if has_other_foreign && !has_jp {
                        AudioHint::EnglishMultiForeign
                    } else {
                        AudioHint::English
                    };
                }
                if has_jp || has_other_foreign {
                    return AudioHint::NonEnglish;
                }
            }
        }
    }

    let has_foreign_flag = contains_any(&non_sub, NON_ENG_NON_JP_FLAGS);
    let has_foreign = has_foreign_text || has_foreign_flag;
    let has_en_flag = contains_any(&non_sub, ENG_FLAGS);

    // 3. Explicit English text or flag (with subtitles stripped).
    if ENG_AUDIO_RE.is_match(&non_sub) || has_en_flag {
        return if has_foreign {
            AudioHint::EnglishMultiForeign
        } else {
            AudioHint::English
        };
    }

    // 4. Explicit non-Japanese foreign release without English (e.g. VFF/MULTi French, GERMAN.Dubbed, Rutracker, MVO).
    if has_foreign {
        return AudioHint::NonEnglish;
    }

    // 5. Dual-audio / Dub / Multi-Audio without foreign-only markers.
    if DUAL_AUDIO_RE.is_match(&non_sub)
        || DUB_AUDIO_RE.is_match(&non_sub)
        || MULTI_EXPLICIT_AUDIO_RE.is_match(&non_sub)
    {
        return AudioHint::English;
    }

    // 6. Explicit Japanese-only marker (sub groups, JPN/JAP tags, 🇯🇵 without English).
    if JPN_ONLY_RE.is_match(&non_sub) || non_sub.contains(JP_FLAG) {
        return AudioHint::NonEnglish;
    }

    AudioHint::Unknown
}

pub fn has_audio_hint(candidate: &Candidate, language: &str) -> bool {
    let tags: &[&str] = match language {
        "en" => return english_audio(candidate),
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
    let text = strip_subtitle_segments(&format!("{} {}", candidate.filename, candidate.title)).to_lowercase();
    tags.iter().any(|tag| {
        if tag.starts_with(|ch: char| ch.is_alphabetic()) {
            text.split(|ch: char| !ch.is_alphanumeric()).any(|word| word == *tag)
        } else {
            text.contains(tag)
        }
    }) || (language == "ja" && has_japanese_signal(candidate))
}

pub fn has_japanese_signal(c: &Candidate) -> bool {
    let non_sub = strip_subtitle_segments(&format!("{} {}", c.filename, c.title));
    non_sub.contains(JP_FLAG) || JPN_ONLY_RE.is_match(&non_sub) || DUAL_AUDIO_RE.is_match(&non_sub)
}

pub fn undesirable(c: &Candidate) -> bool {
    let first_line = c.title.lines().next().unwrap_or("");
    let text = format!("{} {}", c.filename, first_line);
    if LOW_QUALITY_RE.is_match(&text) {
        return true;
    }
    let non_sub = strip_subtitle_segments(&format!("{} {}", c.filename, c.title));
    let non_jp_foreign = FOREIGN_ONLY_RE.is_match(&non_sub)
        || FOREIGN_TAG_RE.is_match(&non_sub)
        || contains_any(&non_sub, NON_ENG_NON_JP_FLAGS)
        || has_cyrillic(&c.filename)
        || has_cyrillic(first_line);
    non_jp_foreign && !english_audio(c)
}

pub fn english_audio(c: &Candidate) -> bool {
    matches!(
        audio_hint(c),
        AudioHint::English | AudioHint::EnglishMultiForeign
    )
}

pub fn japanese_only(c: &Candidate) -> bool {
    audio_hint(c) == AudioHint::NonEnglish
}

fn words_clean(text: &str) -> Vec<String> {
    static STOP: Lazy<HashSet<&'static str>> =
        Lazy::new(|| ["the", "a", "an", "and", "of", "to", "in", "for", "part"].into_iter().collect());
    text.to_lowercase()
        .split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|w| !w.is_empty() && !STOP.contains(*w))
        .map(str::to_string)
        .collect()
}

pub fn wrong_show(show_name: &str, filename: &str) -> bool {
    static NOISE: Lazy<HashSet<&'static str>> = Lazy::new(|| {
        [
            "us", "uk", "au", "nz", "ca", "tv", "show", "series", "season", "seasons", "complete",
            "collection", "batch", "remastered", "remaster", "extended", "uncut", "final", "dub",
            "dubbed", "dual", "audio", "multi", "english", "eng", "hd", "sd", "uhd", "bluray",
            "bdrip", "brrip", "webrip", "web", "dl", "hdtv", "dvdrip", "dvd", "x264", "x265",
            "hevc", "h264", "h265", "10bit", "aac", "repack", "proper", "anime",
        ]
        .into_iter()
        .collect()
    });
    let cleaned = BRACKET_RE.replace_all(filename, " ");
    let Some(m) = EPISODE_MARK_RE.find(&cleaned) else {
        return false;
    };
    let want = words_clean(show_name);
    let got = words_clean(&cleaned[..m.start()]);
    if want.is_empty() || got.len() <= want.len() {
        return false;
    }
    if !want.iter().zip(got.iter()).all(|(a, b)| a == b) {
        return false;
    }
    got[want.len()..].iter().any(|w| {
        !NOISE.contains(w.as_str())
            && !w.chars().all(|c| c.is_ascii_digit())
            && !w.ends_with('p')
    })
}

pub fn rank_candidates(mut items: Vec<Candidate>, opts: &RankOptions) -> Vec<Candidate> {
    let preference = |c: &Candidate| {
        (
            c.seeders < opts.min_seeders,
            c.size_bytes.is_some_and(|size| size > opts.max_size_bytes),
            opts.max_resolution.zip(c.resolution).is_some_and(|(max, height)| height > max),
        )
    };

    if opts.prefer_small {
        let top = items.iter().map(|c| c.seeders).max().unwrap_or(0);
        let floor = 1.max(opts.well_seeded.min(top.div_ceil(2)));
        items.sort_by(|a, b| {
            let sa = if a.seeders >= floor { 0 } else { 1 };
            let sb = if b.seeders >= floor { 0 } else { 1 };
            preference(a).cmp(&preference(b))
                .then_with(|| sa.cmp(&sb))
                .then_with(|| pack_cost(a).cmp(&pack_cost(b)))
                .then_with(|| {
                    if opts.prefer_playable {
                        playability(a).cmp(&playability(b))
                    } else {
                        std::cmp::Ordering::Equal
                    }
                })
                .then_with(|| {
                    a.size_bytes
                        .unwrap_or(u64::MAX)
                        .cmp(&b.size_bytes.unwrap_or(u64::MAX))
                })
                .then_with(|| b.seeders.cmp(&a.seeders))
        });
    } else {
        items.sort_by(|a, b| {
            preference(a).cmp(&preference(b))
                .then_with(|| tier_of(a.resolution).cmp(&tier_of(b.resolution)))
                .then_with(|| {
                    if opts.prefer_playable {
                        playability(a).cmp(&playability(b))
                    } else {
                        std::cmp::Ordering::Equal
                    }
                })
                .then_with(|| pack_cost(a).cmp(&pack_cost(b)))
                .then_with(|| b.seeders.cmp(&a.seeders))
                .then_with(|| {
                    let aa = if APPLE_FRIENDLY_RE.is_match(&a.filename) { 0 } else { 1 };
                    let ab = if APPLE_FRIENDLY_RE.is_match(&b.filename) { 0 } else { 1 };
                    aa.cmp(&ab)
                })
                .then_with(|| {
                    a.size_bytes
                        .unwrap_or(u64::MAX)
                        .cmp(&b.size_bytes.unwrap_or(u64::MAX))
                })
        });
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
    if candidates.is_empty() {
        return candidates;
    }
    let show = id.split(':').next().unwrap_or(id);
    candidates.retain(|c| !bad_release(c));
    if let Some(re) = policy.avoid_releases.get(show) {
        candidates.retain(|c| !re.is_match(&format!("{} {}", c.filename, c.title)));
    }
    if policy.required_audio.get(show).map(|s| s.as_str()) == Some("en") {
        for c in &mut candidates {
            c.required_audio = Some("en".to_string());
        }
    }
    if media_type == "series" && !candidates.is_empty() {
        if let Some(meta) = cinemeta.get_meta("series", show).await {
            if let Some(name) = meta.name.as_deref() {
                let right: Vec<Candidate> = candidates
                    .iter()
                    .filter(|c| !wrong_show(name, &c.filename))
                    .cloned()
                    .collect();
                if !right.is_empty() {
                    candidates = right;
                }
            }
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
        let http = reqwest::Client::builder()
            .user_agent(USER_AGENT)
            .pool_max_idle_per_host(8)
            .build()
            .expect("reqwest client");
        Self {
            config,
            db,
            cinemeta,
            http,
            health: Arc::new(DashMap::new()),
            inflight: Arc::new(DashMap::new()),
        }
    }

    pub fn health_snapshot(&self) -> HashMap<String, ProviderHealthSnap> {
        let now = now_ms();
        let mut out = HashMap::new();
        for p in &self.config.providers {
            let snap = self
                .health
                .get(&p.name)
                .map(|e| ProviderHealthSnap {
                    ok: e.ok,
                    empty: e.empty,
                    junk: e.junk,
                    error: e.error,
                    consecutive_failures: e.consecutive_failures,
                    last_error: e.last_error.clone(),
                    avg_latency_ms: if e.latency_count > 0 {
                        Some(e.latency_total_ms / e.latency_count)
                    } else {
                        None
                    },
                    skipped: e.skipped_until > now,
                    skipped_until: if e.skipped_until > now {
                        Some(e.skipped_until)
                    } else {
                        None
                    },
                })
                .unwrap_or_default();
            out.insert(p.name.clone(), snap);
        }
        out
    }

    fn is_skipped(&self, name: &str) -> bool {
        let now = now_ms();
        if let Some(mut e) = self.health.get_mut(name) {
            if e.skipped_until == 0 {
                return false;
            }
            if now < e.skipped_until {
                return true;
            }
            e.skipped_until = 0;
            e.consecutive_failures = self.config.provider_max_failures.saturating_sub(1);
        }
        false
    }

    fn record_health(&self, name: &str, ok: bool, count: usize, junk: usize, latency_ms: u64, err: Option<String>) {
        let mut e = self.health.entry(name.to_string()).or_default();
        let failed = if !ok {
            e.error += 1;
            e.last_error = err;
            true
        } else if count > 0 {
            e.ok += 1;
            false
        } else if junk > 0 {
            e.junk += 1;
            true
        } else {
            e.empty += 1;
            false
        };
        if failed {
            e.consecutive_failures += 1;
            if self.config.provider_max_failures > 0
                && e.consecutive_failures >= self.config.provider_max_failures
            {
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

        if let Some((payload, fresh)) = self.db.get_search_cache(&cache_key, now) {
            if fresh {
                if let Ok(res) = serde_json::from_str::<SearchResult>(&payload) {
                    return res;
                }
            }
        }

        if let Some(tx) = self.inflight.get(&cache_key) {
            let mut rx = tx.subscribe();
            drop(tx);
            if let Ok(res) = rx.recv().await {
                return res;
            }
        }
        let (tx, _) = broadcast::channel(1);
        self.inflight.insert(cache_key.clone(), tx.clone());
        let guard = InflightGuard { map: self.inflight.clone(), key: cache_key.clone() };

        let res = self.execute_search(media_type, id, away).await;

        let is_recent = self
            .cinemeta
            .episode_released_ms(media_type, id)
            .await
            .map(|rel| now - rel < 14 * 86_400 * 1000)
            .unwrap_or(false);
        let ttl_secs = if res.all.is_empty() {
            180
        } else if is_recent {
            self.config.policy.search_ttl_recent_secs
        } else {
            self.config.policy.search_ttl_catalog_secs
        };
        if let Ok(s) = serde_json::to_string(&res) {
            self.db
                .put_search_cache(&cache_key, &s, now_ms(), (ttl_secs as i64) * 1000);
        }

        drop(guard);
        let _ = tx.send(res.clone());
        res
    }

    async fn execute_search(&self, media_type: &str, id: &str, away: bool) -> SearchResult {
        let eligible: Vec<ProviderConfig> = self
            .config
            .providers
            .iter()
            .filter(|p| {
                if let Some(types) = &p.types {
                    if !types.iter().any(|t| t == media_type) {
                        return false;
                    }
                }
                if let Some(prefixes) = &p.id_prefixes {
                    if !prefixes.iter().any(|pre| id.starts_with(pre)) {
                        return false;
                    }
                }
                true
            })
            .cloned()
            .collect();

        let active: Vec<ProviderConfig> = eligible
            .iter()
            .filter(|p| !self.is_skipped(&p.name))
            .cloned()
            .collect();
        let queried = if active.is_empty() { eligible } else { active };

        let mut handles = Vec::new();
        for prov in queried {
            let http = self.http.clone();
            let default_timeout = self.config.provider_timeout_ms;
            let mtype = media_type.to_string();
            let mid = id.to_string();
            handles.push(tokio::spawn(async move {
                query_provider(&http, &prov, &mtype, &mid, default_timeout).await
            }));
        }

        let knaben_fut = if self.config.knaben_enabled {
            let http = self.http.clone();
            let cinemeta = self.cinemeta.clone();
            let endpoint = self.config.knaben_url.clone();
            let limit = self.config.knaben_max;
            let timeout_ms = self.config.provider_timeout_ms;
            let mtype = media_type.to_string();
            let mid = id.to_string();
            Some(tokio::spawn(async move {
                query_knaben(&http, &cinemeta, &endpoint, &mtype, &mid, limit, timeout_ms).await
            }))
        } else {
            None
        };

        let mut all_torrents = Vec::new();
        let mut all_direct = Vec::new();
        let mut ok_providers = Vec::new();

        for h in handles {
            if let Ok(r) = h.await {
                let count = r.torrents.len() + r.direct.len();
                self.record_health(&r.name, r.ok, count, r.junk, r.latency_ms, r.error.clone());
                if r.ok && count > 0 {
                    ok_providers.push(r.name);
                }
                all_torrents.extend(r.torrents);
                all_direct.extend(r.direct);
            }
        }
        if let Some(kh) = knaben_fut {
            if let Ok(knaben_hits) = kh.await {
                if !knaben_hits.is_empty() {
                    ok_providers.push("Knaben".into());
                    all_torrents.extend(knaben_hits);
                }
            }
        }

        let opts = RankOptions {
            min_seeders: 0,
            max_size_bytes: u64::MAX,
            prefer_playable: self.config.prefer_playable,
            prefer_small: if away { true } else { self.config.prefer_small },
            well_seeded: self.config.well_seeded,
            max_resolution: if away {
                Some(self.config.away_max_resolution)
            } else {
                None
            },
        };

        let ranked = rank_candidates(all_torrents, &opts);
        let mut seen = HashSet::new();
        let deduped: Vec<Candidate> = ranked
            .into_iter()
            .filter(|c| seen.insert((c.info_hash.clone(), c.file_index)))
            .collect();

        SearchResult {
            all: deduped,
            direct: all_direct,
            providers: ok_providers,
        }
    }
}

struct ProviderOutcome {
    name: String,
    ok: bool,
    torrents: Vec<Candidate>,
    direct: Vec<DirectStream>,
    junk: usize,
    latency_ms: u64,
    error: Option<String>,
}

fn build_provider_url(template: &str, media_type: &str, id: &str) -> String {
    let enc_type: String = url::form_urlencoded::byte_serialize(media_type.as_bytes()).collect();
    let enc_id: String = url::form_urlencoded::byte_serialize(id.as_bytes()).collect();
    if let Some(pos) = template.find("/manifest.json") {
        return format!("{}/stream/{}/{}.json", &template[..pos], enc_type, enc_id);
    }
    template
        .replace("{type}", &enc_type)
        .replace("{id}", &enc_id)
}

async fn query_provider(
    http: &reqwest::Client,
    prov: &ProviderConfig,
    media_type: &str,
    id: &str,
    default_timeout_ms: u64,
) -> ProviderOutcome {
    let started = std::time::Instant::now();
    let url = build_provider_url(&prov.url, media_type, id);
    let budget = Duration::from_millis(prov.timeout_ms.unwrap_or(default_timeout_ms));

    let mut req = http.get(&url).timeout(budget);
    for (k, v) in &prov.headers {
        req = req.header(k, v);
    }

    let res = match req.send().await {
        Ok(r) => r,
        Err(e) => {
            return ProviderOutcome {
                name: prov.name.clone(),
                ok: false,
                torrents: vec![],
                direct: vec![],
                junk: 0,
                latency_ms: started.elapsed().as_millis() as u64,
                error: Some(if e.is_timeout() {
                    format!("timed out after {}ms", budget.as_millis())
                } else {
                    "request failed".to_string()
                }),
            };
        }
    };

    if !res.status().is_success() {
        return ProviderOutcome {
            name: prov.name.clone(),
            ok: false,
            torrents: vec![],
            direct: vec![],
            junk: 0,
            latency_ms: started.elapsed().as_millis() as u64,
            error: Some(format!("HTTP {}", res.status().as_u16())),
        };
    }

    let body: serde_json::Value = match res.json().await {
        Ok(v) => v,
        Err(_) => {
            return ProviderOutcome {
                name: prov.name.clone(),
                ok: false,
                torrents: vec![],
                direct: vec![],
                junk: 0,
                latency_ms: started.elapsed().as_millis() as u64,
                error: Some("invalid JSON response".to_string()),
            };
        }
    };

    let Some(streams) = body.get("streams").and_then(|s| s.as_array()) else {
        return ProviderOutcome {
            name: prov.name.clone(),
            ok: false,
            torrents: vec![],
            direct: vec![],
            junk: 0,
            latency_ms: started.elapsed().as_millis() as u64,
            error: Some("invalid stream response".to_string()),
        };
    };

    let mut torrents = Vec::new();
    let mut direct = Vec::new();
    let mut junk = 0usize;

    for s in streams {
        let Some(obj) = s.as_object() else { continue };
        let title = obj
            .get("title")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .or_else(|| obj.get("description").and_then(|v| v.as_str()))
            .unwrap_or("");
        let hints = obj.get("behaviorHints").and_then(|v| v.as_object());
        if let Some(ih) = obj.get("infoHash").and_then(|v| v.as_str()) {
            if !HASH_RE.is_match(ih) {
                continue;
            }
            let file_index = obj
                .get("fileIdx")
                .and_then(|v| v.as_i64())
                .unwrap_or(0);
            if file_index < 0 {
                continue;
            }
            let filename = hints
                .and_then(|h| h.get("filename"))
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .unwrap_or_else(|| {
                    let lines: Vec<&str> = title.lines().map(str::trim).filter(|l| !l.is_empty()).collect();
                    lines
                        .iter()
                        .find(|l| VIDEO_FILE_RE.is_match(l))
                        .or_else(|| lines.first())
                        .copied()
                        .unwrap_or("")
                        .to_string()
                });
            let seeders = SEEDER_EMOJI_RE
                .captures(title)
                .or_else(|| SEEDER_LABEL_RE.captures(title))
                .and_then(|c| c[1].replace(',', "").parse::<u32>().ok())
                .or_else(|| obj.get("seeders").and_then(|v| v.as_u64()).map(|n| n as u32))
                .unwrap_or(if prov.allow_unknown_seeders { 5 } else { 0 });
            let source = SOURCE_RE.captures(title).map(|c| c[1].trim().to_string());
            let resolution = resolution_of(&filename).or_else(|| resolution_of(title));
            torrents.push(Candidate {
                provider: prov.name.clone(),
                info_hash: ih.to_lowercase(),
                file_index: file_index as i32,
                filename,
                title: title.to_string(),
                seeders,
                size_bytes: parse_size(title),
                source,
                resolution,
                required_audio: None,
            });
        } else if let Some(u) = obj.get("url").and_then(|v| v.as_str()) {
            let name = obj
                .get("name")
                .and_then(|v| v.as_str())
                .unwrap_or(&prov.name);
            if NOTICE_RE.is_match(&format!("{name}\n{title}")) {
                junk += 1;
                continue;
            }
            if u.starts_with("http://") || u.starts_with("https://") {
                let headers = hints
                    .and_then(|h| h.get("proxyHeaders"))
                    .and_then(|ph| ph.get("request"))
                    .and_then(|r| r.as_object())
                    .map(|m| {
                        m.iter()
                            .filter_map(|(k, v)| v.as_str().map(|vs| (k.clone(), vs.to_string())))
                            .collect()
                    })
                    .unwrap_or_default();
                direct.push(DirectStream {
                    provider: prov.name.clone(),
                    name: name.to_string(),
                    title: title.to_string(),
                    url: u.to_string(),
                    headers,
                });
            }
        } else {
            junk += 1;
        }
    }

    ProviderOutcome {
        name: prov.name.clone(),
        ok: true,
        torrents,
        direct,
        junk,
        latency_ms: started.elapsed().as_millis() as u64,
        error: None,
    }
}

async fn query_knaben(
    http: &reqwest::Client,
    cinemeta: &CinemetaClient,
    endpoint: &str,
    media_type: &str,
    id: &str,
    limit: usize,
    timeout_ms: u64,
) -> Vec<Candidate> {
    let parsed = parse_series_id(id);
    let imdb = parsed
        .as_ref()
        .map(|p| p.imdb_id.as_str())
        .unwrap_or_else(|| id.split(':').next().unwrap_or(id));
    let Some(meta) = cinemeta.get_meta(media_type, imdb).await else {
        return vec![];
    };
    let Some(name) = meta.name.as_deref() else {
        return vec![];
    };
    let mut required = words_clean(name);
    let query = if let Some(p) = &parsed {
        let ep = format!("s{:02}e{:02}", p.season, p.episode);
        required.push(ep.clone());
        format!("{name} {}", ep.to_uppercase())
    } else {
        let yr = meta
            .year
            .as_ref()
            .and_then(|y| y.as_str().map(str::to_string).or_else(|| y.as_i64().map(|n| n.to_string())))
            .unwrap_or_default();
        if yr.is_empty() { name.to_string() } else { format!("{name} {yr}") }
    };

    let body = serde_json::json!({
        "query": query,
        "search_type": "100%",
        "search_field": "title",
        "order_by": "seeders",
        "order_direction": "desc",
        "from": 0,
        "size": limit,
        "hide_unsafe": true,
        "hide_xxx": true
    });
    let Ok(resp) = http
        .post(endpoint)
        .timeout(Duration::from_millis(timeout_ms))
        .json(&body)
        .send()
        .await
    else {
        return vec![];
    };
    if !resp.status().is_success() {
        return vec![];
    }
    let Ok(val) = resp.json::<serde_json::Value>().await else {
        return vec![];
    };
    let Some(hits) = val.get("hits").and_then(|h| h.as_array()) else {
        return vec![];
    };

    let mut out = Vec::new();
    for h in hits {
        let cat = h.get("category").and_then(|v| v.as_str()).unwrap_or("");
        let cat_low = cat.to_lowercase();
        if !cat_low.starts_with("movies") && !cat_low.starts_with("tv") {
            continue;
        }
        let hash = h.get("hash").and_then(|v| v.as_str()).unwrap_or("");
        if !HASH_RE.is_match(hash) {
            continue;
        }
        let title = h.get("title").and_then(|v| v.as_str()).unwrap_or("");
        if !knaben_matches(title, &required) {
            continue;
        }
        let size = h
            .get("bytes")
            .and_then(|v| v.as_u64())
            .or_else(|| h.get("size").and_then(|v| v.as_str()).and_then(parse_size));
        let seeders = h.get("seeders").and_then(|v| v.as_u64()).unwrap_or(0) as u32;
        let tracker = h.get("tracker").and_then(|v| v.as_str()).map(str::to_string);
        out.push(Candidate {
            provider: "Knaben".into(),
            info_hash: hash.to_lowercase(),
            file_index: 0,
            filename: title.to_string(),
            title: format!(
                "{title}\n👤 {seeders} 💾 {} ⚙️ {}",
                size.map(format_bytes_short).unwrap_or_else(|| "?".into()),
                tracker.as_deref().unwrap_or("Knaben")
            ),
            seeders,
            size_bytes: size,
            source: tracker,
            resolution: resolution_of(title),
            required_audio: None,
        });
    }
    out
}

fn knaben_matches(title: &str, required: &[String]) -> bool {
    if required.is_empty() {
        return true;
    }
    let all = words_clean(title);
    let marker = required.iter().find(|w| w.len() == 6 && w.starts_with('s') && &w[3..4] == "e");
    if let Some(m) = marker {
        let Some(idx) = all.iter().position(|w| w == m) else {
            return false;
        };
        let name: Vec<&String> = required.iter().filter(|w| *w != m).collect();
        let prefix = &all[..idx];
        return name.iter().all(|w| prefix.contains(w))
            && prefix.len() <= name.len() + if name.len() == 1 { 1 } else { 0 };
    }
    let set: HashSet<&String> = all.iter().collect();
    required.iter().all(|w| set.contains(w))
}

pub fn format_bytes_short(b: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
    let mut v = b as f64;
    let mut i = 0;
    while v >= 1024.0 && i + 1 < UNITS.len() {
        v /= 1024.0;
        i += 1;
    }
    if i == 0 {
        format!("{} B", b)
    } else {
        format!("{:.1} {}", v, UNITS[i])
    }
}
