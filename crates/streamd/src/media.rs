use crate::config::{Config, Policy};
use anyhow::{anyhow, Result};
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use sha1::{Digest, Sha1};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::process::Command;
use tokio::sync::Semaphore;
use tracing::{info, warn};

use crate::torrent_client::TorrentClient;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

const TEXT_SUBTITLES: &[&str] = &["mov_text", "subrip", "srt", "webvtt", "ass", "ssa"];

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AudioTrack {
    pub index: usize,
    pub codec_name: String,
    pub profile: Option<String>,
    pub channels: i32,
    pub sample_rate: i32,
    pub language: Option<String>,
    pub title: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubtitleTrack {
    pub stream_sub_index: usize,
    pub codec_name: String,
    pub language: Option<String>,
    pub title: Option<String>,
    pub default: bool,
    pub forced: bool,
    pub hearing_impaired: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MediaProbe {
    pub duration_secs: f64,
    pub video_codec: String,
    pub video_pix_fmt: String,
    #[serde(default)]
    pub video_width: i32,
    #[serde(default)]
    pub video_height: i32,
    #[serde(default)]
    pub is_hdr: bool,
    pub audio_tracks: Vec<AudioTrack>,
    pub subtitle_tracks: Vec<SubtitleTrack>,
}

impl MediaProbe {
    pub fn progressive_vod_eligible(&self) -> bool {
        self.duration_secs.is_finite()
            && self.duration_secs >= 10.0
            && !self.is_hdr
            && self.video_width <= 1920
            && self.video_height <= 1200
    }

    pub fn video_copy_compatible(&self) -> bool {
        let v = self.video_codec.as_str();
        if v == "hevc" {
            return true;
        }
        if v == "h264" {
            return !self.video_pix_fmt.contains("10");
        }
        false
    }

    pub fn has_language(&self, lang: &str) -> bool {
        let want = lang.to_lowercase();
        self.audio_tracks.iter().any(|t| {
            audio_track_language(t)
                .map(|tag| tag == want)
                .unwrap_or(false)
        })
    }

    /// True when every audio track has an explicit language tag and none of them match `lang`
    /// (e.g. `[jpn]` or `[rus, jpn]`). Returns false if any track is untagged (`und`/None).
    pub fn only_other_languages(&self, lang: &str) -> bool {
        if self.audio_tracks.is_empty() {
            return false;
        }
        let want = lang.to_lowercase();
        let mut saw_other = false;
        for t in &self.audio_tracks {
            match audio_track_language(t) {
                Some(tag) if tag == want => return false,
                Some(_) => saw_other = true,
                None => return false,
            }
        }
        saw_other
    }
}

pub fn audio_track_language(track: &AudioTrack) -> Option<&'static str> {
    if let Some(tag) = track.language.as_deref().and_then(language_tag) {
        return Some(tag);
    }
    let title = track.title.as_deref()?.to_lowercase();
    if title.contains("english")
        || title
            .split(|c: char| !c.is_ascii_alphanumeric())
            .any(|w| w == "eng")
    {
        return Some("en");
    }
    if title.contains("japanese")
        || title
            .split(|c: char| !c.is_ascii_alphanumeric())
            .any(|w| w == "jpn" || w == "jap")
    {
        return Some("ja");
    }
    if title.contains("russian")
        || title
            .split(|c: char| !c.is_ascii_alphanumeric())
            .any(|w| w == "rus")
    {
        return Some("ru");
    }
    if title.contains("german") || title.contains("deutsch") {
        return Some("de");
    }
    if title.contains("french") || title.contains("français") {
        return Some("fr");
    }
    if title.contains("spanish") || title.contains("español") || title.contains("latino") {
        return Some("es");
    }
    if title.contains("italian") || title.contains("italiano") {
        return Some("it");
    }
    None
}

pub fn language_tag(code: &str) -> Option<&'static str> {
    match code.to_lowercase().as_str() {
        "" | "und" => None,
        "jpn" | "ja" => Some("ja"),
        "eng" | "en" => Some("en"),
        "spa" | "es" => Some("es"),
        "fre" | "fra" | "fr" => Some("fr"),
        "ger" | "deu" | "de" => Some("de"),
        "ita" | "it" => Some("it"),
        "por" | "pt" => Some("pt"),
        "chi" | "zho" | "zh" => Some("zh"),
        "kor" | "ko" => Some("ko"),
        "rus" | "ru" => Some("ru"),
        "ara" | "ar" => Some("ar"),
        "hin" | "hi" => Some("hi"),
        "dut" | "nld" | "nl" => Some("nl"),
        "pol" | "pl" => Some("pl"),
        "tur" | "tr" => Some("tr"),
        "swe" | "sv" => Some("sv"),
        _ => None,
    }
}

fn language_name(tag: Option<&str>) -> Option<&'static str> {
    match tag? {
        "ja" => Some("Japanese"),
        "en" => Some("English"),
        "es" => Some("Spanish"),
        "fr" => Some("French"),
        "de" => Some("German"),
        "it" => Some("Italian"),
        "pt" => Some("Portuguese"),
        "zh" => Some("Chinese"),
        "ko" => Some("Korean"),
        "ru" => Some("Russian"),
        "ar" => Some("Arabic"),
        "hi" => Some("Hindi"),
        "nl" => Some("Dutch"),
        "pl" => Some("Polish"),
        "tr" => Some("Turkish"),
        "sv" => Some("Swedish"),
        _ => None,
    }
}

/// `dolby` is false for the segment muxer, which cannot write headers for AC-3 / E-AC-3.
fn hls_audio_copy(track: &AudioTrack, tv_always_hls: bool, dolby: bool) -> bool {
    let codec_ok = match track.codec_name.as_str() {
        "aac" => track.profile.as_deref() == Some("LC"),
        "ac3" | "eac3" => dolby,
        _ => false,
    };
    codec_ok && (!tv_always_hls || track.sample_rate == 48000)
}

fn hls_audio_args(track: &AudioTrack, tv_always_hls: bool, dolby: bool) -> Vec<String> {
    if hls_audio_copy(track, tv_always_hls, dolby) {
        return vec!["-c:a".into(), "copy".into()];
    }
    let surround = track.channels > 2;
    let mut args: Vec<String> = ["-c:a", "aac", "-aac_coder:a", "fast", "-profile:a", "aac_low", "-ar:a", "48000", "-b:a"]
        .map(String::from)
        .to_vec();
    if surround {
        // The plain 5.1 layout keeps ffmpeg from writing a custom channel map that Apple decoders reject.
        args.extend(["384k", "-filter:a", "aformat=channel_layouts=5.1"].map(String::from));
    } else {
        args.extend(["192k", "-ac:a", "2"].map(String::from));
    }
    args
}

fn hls_audio_channels(track: &AudioTrack, tv_always_hls: bool, dolby: bool) -> i32 {
    if hls_audio_copy(track, tv_always_hls, dolby) {
        track.channels
    } else if track.channels > 2 {
        6
    } else {
        2
    }
}

/// Single ffprobe invocation extracting format duration + all video/audio/subtitle streams.
pub async fn probe_file(path: &Path) -> Result<MediaProbe> {
    probe_input(&path.to_string_lossy(), false).await
}

pub async fn probe_input(input: &str, quick: bool) -> Result<MediaProbe> {
    let mut cmd = Command::new("/usr/bin/ffprobe");
    cmd.args(["-v", "error"]);
    if quick {
        cmd.args(["-probesize", "2000000", "-analyzeduration", "2000000"]);
    }
    cmd.args([
        "-show_entries",
        "format=duration:stream=index,codec_type,codec_name,profile,pix_fmt,width,height,color_transfer,channels,sample_rate:stream_tags=language,title:stream_disposition=default,forced,hearing_impaired",
        "-of",
        "json",
        input,
    ]);
    let output = tokio::time::timeout(
        Duration::from_secs(30),
        cmd
            .stdin(Stdio::null())
            .kill_on_drop(true)
            .output(),
    )
    .await
    .map_err(|_| anyhow!("ffprobe timed out"))??;

    if !output.status.success() {
        return Err(anyhow!(
            "ffprobe failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }

    let val: serde_json::Value = serde_json::from_slice(&output.stdout)?;
    let duration_secs = val
        .get("format")
        .and_then(|f| f.get("duration"))
        .and_then(|d| d.as_str())
        .and_then(|s| s.parse::<f64>().ok())
        .unwrap_or(0.0);

    let mut video_codec = String::new();
    let mut video_pix_fmt = String::new();
    let mut video_width = 0i32;
    let mut video_height = 0i32;
    let mut is_hdr = false;
    let mut audio_tracks = Vec::new();
    let mut subtitle_tracks = Vec::new();
    let mut audio_ordinal = 0usize;
    let mut sub_ordinal = 0usize;

    if let Some(streams) = val.get("streams").and_then(|s| s.as_array()) {
        for st in streams {
            let ctype = st.get("codec_type").and_then(|x| x.as_str()).unwrap_or("");
            let cname = st
                .get("codec_name")
                .and_then(|x| x.as_str())
                .unwrap_or("")
                .to_lowercase();
            let tags: HashMap<String, String> = st
                .get("tags")
                .and_then(|t| t.as_object())
                .map(|m| {
                    m.iter()
                        .filter_map(|(k, v)| v.as_str().map(|vs| (k.to_lowercase(), vs.to_string())))
                        .collect()
                })
                .unwrap_or_default();
            let disp = st.get("disposition").and_then(|d| d.as_object());
            let flag = |name: &str| {
                disp.and_then(|m| m.get(name))
                    .and_then(|v| v.as_i64())
                    .unwrap_or(0)
                    != 0
            };

            match ctype {
                "video" if video_codec.is_empty() => {
                    video_codec = cname;
                    video_pix_fmt = st
                        .get("pix_fmt")
                        .and_then(|x| x.as_str())
                        .unwrap_or("")
                        .to_string();
                    video_width = st.get("width").and_then(|x| x.as_i64()).unwrap_or(0) as i32;
                    video_height = st.get("height").and_then(|x| x.as_i64()).unwrap_or(0) as i32;
                    let transfer = st
                        .get("color_transfer")
                        .and_then(|x| x.as_str())
                        .unwrap_or("")
                        .to_lowercase();
                    is_hdr = matches!(transfer.as_str(), "smpte2084" | "arib-std-b67");
                }
                "audio" => {
                    audio_tracks.push(AudioTrack {
                        index: audio_ordinal,
                        codec_name: cname,
                        profile: st.get("profile").and_then(|x| x.as_str()).map(str::to_string),
                        channels: st.get("channels").and_then(|x| x.as_i64()).unwrap_or(2) as i32,
                        sample_rate: st
                            .get("sample_rate")
                            .and_then(|x| x.as_str())
                            .and_then(|s| s.parse().ok())
                            .unwrap_or(48000),
                        language: tags.get("language").cloned(),
                        title: tags.get("title").cloned(),
                    });
                    audio_ordinal += 1;
                }
                "subtitle" => {
                    if TEXT_SUBTITLES.contains(&cname.as_str()) {
                        subtitle_tracks.push(SubtitleTrack {
                            stream_sub_index: sub_ordinal,
                            codec_name: cname,
                            language: tags.get("language").cloned(),
                            title: tags.get("title").cloned(),
                            default: flag("default"),
                            forced: flag("forced"),
                            hearing_impaired: flag("hearing_impaired"),
                        });
                    }
                    sub_ordinal += 1;
                }
                _ => {}
            }
        }
    }

    if video_codec.is_empty() {
        return Err(anyhow!("no readable video stream"));
    }

    subtitle_tracks.sort_by(|a, b| {
        b.default
            .cmp(&a.default)
            .then_with(|| a.stream_sub_index.cmp(&b.stream_sub_index))
    });

    Ok(MediaProbe {
        duration_secs,
        video_codec,
        video_pix_fmt,
        video_width,
        video_height,
        is_hdr,
        audio_tracks,
        subtitle_tracks,
    })
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VodSessionMeta {
    pub id: String,
    #[serde(rename = "infoHash")]
    pub info_hash: String,
    #[serde(rename = "fileIndex")]
    pub file_index: i32,
    #[serde(rename = "startedAt")]
    pub started_at: i64,
    pub renditions: Option<Vec<String>>,
    #[serde(rename = "audioDefault")]
    pub audio_default: Option<String>,
    #[serde(rename = "tvVideoCompatible", default = "default_true")]
    pub tv_video_compatible: bool,
    #[serde(default)]
    pub duration_secs: f64,
    #[serde(default, rename = "episodeTitleVerified")]
    pub episode_title_verified: bool,
    pub v: u32,
}

fn default_true() -> bool {
    true
}

const PROGRESSIVE_SEG_SECS: f64 = 4.0;

#[derive(Debug)]
pub enum SegmentWait {
    Ready(PathBuf),
    Timeout,
    Missing,
    Failed,
}

#[derive(Debug, Clone)]
pub struct LiveSession {
    pub id: String,
    pub dir: PathBuf,
    pub info_hash: String,
    pub file_index: i32,
    pub renditions: Option<Vec<String>>,
    pub progressive_vod: bool,
    pub vod_playlist: Option<String>,
    pub complete: Arc<AtomicBool>,
    pub failed: Arc<AtomicBool>,
    pub exited: Arc<AtomicBool>,
    pub last_access: Arc<std::sync::Mutex<Instant>>,
    pub cancel: tokio::sync::watch::Sender<bool>,
}

impl LiveSession {
    pub fn touch(&self) {
        if let Ok(mut g) = self.last_access.lock() {
            *g = Instant::now();
        }
    }

    pub fn idle_secs(&self) -> u64 {
        self.last_access
            .lock()
            .map(|g| g.elapsed().as_secs())
            .unwrap_or(0)
    }

    pub fn playlist_path(&self) -> PathBuf {
        if self.renditions.is_some() {
            self.dir.join("v").join("index.m3u8")
        } else {
            self.dir.join("index.m3u8")
        }
    }

    fn csv_path(&self, rendition: Option<&str>) -> PathBuf {
        match rendition {
            Some(r) => self.dir.join(r).join("segs.csv"),
            None => self.dir.join("segs.csv"),
        }
    }

    pub fn is_ready(&self) -> bool {
        if self.failed.load(AtomicOrdering::Relaxed) {
            return false;
        }
        if self.progressive_vod {
            let v_csv = self.csv_path(if self.renditions.is_some() { Some("v") } else { None });
            let v_count = count_csv_segments(&v_csv);
            let v_ok = v_count >= 2 || (self.complete.load(AtomicOrdering::Relaxed) && v_count > 0);
            if !v_ok {
                return false;
            }
            if let Some(rends) = &self.renditions {
                for r in rends.iter().filter(|r| r.starts_with('a')) {
                    if count_csv_segments(&self.csv_path(Some(r))) == 0 {
                        return false;
                    }
                }
            }
            return true;
        }
        let v_path = self.playlist_path();
        let v_count = count_segments(&v_path);
        let long_opening = v_count == 1
            && !self.exited.load(AtomicOrdering::Relaxed)
            && parse_playlist_duration(&v_path) >= 8.0;
        let v_ok = v_count >= 2 || long_opening || (self.complete.load(AtomicOrdering::Relaxed) && v_count > 0);
        if !v_ok {
            return false;
        }
        if let Some(rends) = &self.renditions {
            for r in rends.iter().filter(|r| r.starts_with('a')) {
                let a_path = self.dir.join(r).join("index.m3u8");
                if count_segments(&a_path) == 0 {
                    return false;
                }
            }
        }
        true
    }

    pub fn render_playlist(&self, rel: &str) -> Option<String> {
        self.touch();
        if self.renditions.is_some() && rel == "index.m3u8" {
            return std::fs::read_to_string(self.dir.join("index.m3u8")).ok();
        }
        if self.progressive_vod {
            let valid = match &self.renditions {
                Some(rends) => {
                    rel == "v/index.m3u8"
                        || rends.iter().any(|r| rel == format!("{r}/index.m3u8"))
                }
                None => rel == "index.m3u8",
            };
            return if valid { self.vod_playlist.clone() } else { None };
        }
        let full = self.dir.join(rel);
        if !full.starts_with(&self.dir) {
            return None;
        }
        let mut text = std::fs::read_to_string(&full).ok()?;
        let complete = self.complete.load(AtomicOrdering::Relaxed);
        if !complete {
            text = text.replace("#EXT-X-ENDLIST\n", "").replace("#EXT-X-ENDLIST", "");
        }
        if !text.contains("#EXT-X-START") {
            text = text.replacen(
                "#EXTM3U\n",
                "#EXTM3U\n#EXT-X-START:TIME-OFFSET=0,PRECISE=YES\n",
                1,
            );
        }
        if complete && !text.contains("#EXT-X-ENDLIST") {
            if !text.ends_with('\n') {
                text.push('\n');
            }
            text.push_str("#EXT-X-ENDLIST\n");
        }
        Some(text)
    }

    fn segment_ready_path(&self, rel: &str) -> Option<PathBuf> {
        let full = self.dir.join(rel);
        if !full.starts_with(&self.dir) {
            return None;
        }
        let fname = full.file_name()?.to_str()?;
        let csv = full.parent()?.join("segs.csv");
        if self.complete.load(AtomicOrdering::Relaxed) {
            return full.is_file().then_some(full);
        }
        if fname == "init.mp4" {
            return (count_csv_segments(&csv) >= 1 && full.is_file()).then_some(full);
        }
        if fname.starts_with("seg") && fname.ends_with(".m4s") {
            return (csv_contains_segment(&csv, fname) && full.is_file()).then_some(full);
        }
        full.is_file().then_some(full)
    }

    pub async fn wait_for_segment(&self, rel: &str, timeout: Duration) -> SegmentWait {
        self.touch();
        let deadline = tokio::time::Instant::now() + timeout;
        let mut last_touch = Instant::now();
        loop {
            if let Some(path) = self.segment_ready_path(rel) {
                self.touch();
                return SegmentWait::Ready(path);
            }
            if self.failed.load(AtomicOrdering::Relaxed) {
                return SegmentWait::Failed;
            }
            if self.exited.load(AtomicOrdering::Relaxed) {
                return match self.segment_ready_path(rel) {
                    Some(path) => SegmentWait::Ready(path),
                    None => SegmentWait::Missing,
                };
            }
            if tokio::time::Instant::now() >= deadline {
                return SegmentWait::Timeout;
            }
            if last_touch.elapsed() >= Duration::from_secs(2) {
                self.touch();
                last_touch = Instant::now();
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

fn count_segments(path: &Path) -> usize {
    std::fs::read_to_string(path)
        .map(|s| s.lines().filter(|l| l.starts_with("#EXTINF:")).count())
        .unwrap_or(0)
}

fn count_csv_segments(path: &Path) -> usize {
    std::fs::read_to_string(path)
        .map(|s| s.lines().filter(|l| !l.trim().is_empty()).count())
        .unwrap_or(0)
}

fn csv_contains_segment(path: &Path, filename: &str) -> bool {
    let prefix = format!("{filename},");
    std::fs::read_to_string(path)
        .map(|s| s.lines().any(|l| l.starts_with(&prefix)))
        .unwrap_or(false)
}

fn build_progressive_vod_plan(duration_secs: f64) -> (Vec<f64>, Vec<f64>) {
    let mut cuts = Vec::new();
    let mut durs = Vec::new();
    let mut t = PROGRESSIVE_SEG_SECS;
    while t + 3.5 < duration_secs {
        cuts.push(t);
        durs.push(PROGRESSIVE_SEG_SECS);
        t += PROGRESSIVE_SEG_SECS;
    }
    let prev = cuts.last().copied().unwrap_or(0.0);
    durs.push((duration_secs - prev).max(1.0));
    (cuts, durs)
}

fn build_progressive_vod_playlist(durs: &[f64]) -> String {
    let max_dur = durs.iter().copied().fold(PROGRESSIVE_SEG_SECS, f64::max);
    let target = (max_dur.ceil() as u64).max(12);
    let mut out = format!(
        "#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-TARGETDURATION:{target}\n#EXT-X-MEDIA-SEQUENCE:0\n#EXT-X-PLAYLIST-TYPE:VOD\n#EXT-X-INDEPENDENT-SEGMENTS\n#EXT-X-START:TIME-OFFSET=0,PRECISE=YES\n#EXT-X-MAP:URI=\"init.mp4\"\n"
    );
    for (i, d) in durs.iter().enumerate() {
        out.push_str(&format!("#EXTINF:{d:.6},\nseg{i:05}.m4s\n"));
    }
    out.push_str("#EXT-X-ENDLIST\n");
    out
}

#[derive(Debug, Clone)]
pub struct VodPackage {
    pub id: String,
    pub dir: PathBuf,
    pub info_hash: String,
    pub file_index: i32,
    pub complete: bool,
    pub failed: bool,
    pub error: Option<String>,
    pub renditions: Option<Vec<String>>,
    pub last_access: Instant,
    pub duration_secs: f64,
    pub episode_title_verified: bool,
}

pub fn vod_hash_dir(vod_root: &Path, record_id: &str) -> PathBuf {
    let mut hasher = Sha1::new();
    hasher.update(record_id.as_bytes());
    let digest = hex::encode(hasher.finalize());
    vod_root.join(&digest[..16])
}

#[derive(Clone)]
pub struct MediaPackager {
    config: Arc<Config>,
    vod_root: PathBuf,
    live_root: PathBuf,
    live_overflow_root: PathBuf,
    vod_sem: Arc<Semaphore>,
    pub vod_sessions: Arc<DashMap<String, VodPackage>>,
    pub live_sessions: Arc<DashMap<String, LiveSession>>,
}

impl MediaPackager {
    pub fn new(config: Arc<Config>) -> Self {
        let vod_root = config.cache_dir.join("vod");
        let live_root = config.live_dir.clone();
        let live_overflow_root = config.cache_dir.join("live-overflow");
        let _ = std::fs::create_dir_all(&vod_root);
        let _ = std::fs::remove_dir_all(&live_root);
        let _ = std::fs::create_dir_all(&live_root);
        let _ = std::fs::remove_dir_all(&live_overflow_root);
        let _ = std::fs::create_dir_all(&live_overflow_root);

        let mgr = Self {
            vod_sem: Arc::new(Semaphore::new(config.policy.vod_parallel.max(1))),
            config,
            vod_root,
            live_root,
            live_overflow_root,
            vod_sessions: Arc::new(DashMap::new()),
            live_sessions: Arc::new(DashMap::new()),
        };
        mgr.restore_existing_vod(&mgr.vod_root, true);
        mgr.restore_fallback_vod();
        mgr
    }

    pub fn restore_fallback_vod(&self) {
        if let Some(dir) = &self.config.fallback_cache_dir {
            self.restore_existing_vod(&dir.join("vod"), false);
        }
    }

    /// `prune` removes unusable packages; the fallback drive is never cleaned up this way.
    fn restore_existing_vod(&self, root: &Path, prune: bool) {
        let discard = |dir: &Path| {
            if prune {
                let _ = std::fs::remove_dir_all(dir);
            }
        };
        let Ok(entries) = std::fs::read_dir(root) else {
            return;
        };
        let mut restored = 0usize;
        for entry in entries.flatten() {
            let dir = entry.path();
            if !dir.is_dir() {
                continue;
            }
            let meta_path = dir.join("session.json");
            let Ok(text) = std::fs::read_to_string(&meta_path) else {
                discard(&dir);
                continue;
            };
            let Ok(meta) = serde_json::from_str::<VodSessionMeta>(&text) else {
                discard(&dir);
                continue;
            };
            if meta.v != 3 || meta.id.is_empty() {
                discard(&dir);
                continue;
            }
            if self.vod_sessions.get(&meta.id).is_some_and(|s| s.dir.is_dir()) {
                continue;
            }
            let playlist = if meta.renditions.is_some() {
                dir.join("v").join("index.m3u8")
            } else {
                dir.join("index.m3u8")
            };
            let ok = std::fs::read_to_string(&playlist)
                .map(|s| s.contains("#EXT-X-ENDLIST"))
                .unwrap_or(false);
            if !ok {
                discard(&dir);
                continue;
            }
            let dur = if meta.duration_secs > 0.0 {
                meta.duration_secs
            } else {
                parse_playlist_duration(&playlist)
            };
            self.vod_sessions.insert(
                meta.id.clone(),
                VodPackage {
                    id: meta.id,
                    dir,
                    info_hash: meta.info_hash,
                    file_index: meta.file_index,
                    complete: true,
                    failed: false,
                    error: None,
                    renditions: meta.renditions,
                    last_access: Instant::now(),
                    duration_secs: dur,
                    episode_title_verified: meta.episode_title_verified,
                },
            );
            restored += 1;
        }
        if restored > 0 {
            info!("restored {restored} existing VOD HLS package(s)");
        }
    }

    pub fn is_vod_ready(&self, id: &str, info_hash: &str, file_index: i32) -> bool {
        self.vod_sessions
            .get(id)
            .map(|s| {
                s.complete
                    && !s.failed
                    && s.info_hash == info_hash
                    && s.file_index == file_index
                    && s.dir.is_dir()
            })
            .unwrap_or(false)
    }

    pub fn vod_dir(&self, id: &str) -> Option<PathBuf> {
        self.vod_sessions.get(id).map(|s| s.dir.clone())
    }

    pub fn is_vod_building(&self, id: &str) -> bool {
        self.vod_sessions
            .get(id)
            .map(|s| !s.complete && !s.failed)
            .unwrap_or(false)
    }

    pub fn vod_file(&self, id: &str, rel: &str) -> Option<PathBuf> {
        let mut entry = self.vod_sessions.get_mut(id)?;
        entry.last_access = Instant::now();
        if !entry.complete {
            return None;
        }
        let full = entry.dir.join(rel);
        if full.starts_with(&entry.dir) && full.is_file() {
            Some(full)
        } else {
            None
        }
    }

    pub fn drop_vod(&self, id: &str) {
        if let Some((_, pkg)) = self.vod_sessions.remove(id) {
            if pkg.dir.starts_with(&self.vod_root) {
                let _ = std::fs::remove_dir_all(&pkg.dir);
            }
        }
    }

    pub fn is_live_ready(&self, id: &str, info_hash: &str, file_index: i32) -> bool {
        self.live_sessions
            .get(id)
            .map(|s| {
                s.info_hash == info_hash
                    && s.file_index == file_index
                    && s.is_ready()
            })
            .unwrap_or(false)
    }

    pub fn live_file(&self, id: &str, rel: &str) -> Option<PathBuf> {
        let s = self.live_sessions.get(id)?;
        s.touch();
        let full = s.dir.join(rel);
        if full.starts_with(&s.dir) && full.is_file() {
            Some(full)
        } else {
            None
        }
    }

    pub fn drop_live(&self, id: &str) {
        if let Some((_, s)) = self.live_sessions.remove(id) {
            let _ = s.cancel.send(true);
            let _ = std::fs::remove_dir_all(&s.dir);
        }
    }

    pub fn sweep_live(&self) {
        let stale: Vec<String> = self
            .live_sessions
            .iter()
            .filter(|e| e.idle_secs() > 900 || (e.failed.load(AtomicOrdering::Relaxed) && e.idle_secs() > 60))
            .map(|e| e.key().clone())
            .collect();
        for id in stale {
            self.drop_live(&id);
        }
    }

    /// Starts progressive live CMAF fMP4 HLS packaging in tmpfs while the torrent is still downloading.
    #[allow(clippy::too_many_arguments)]
    pub fn ensure_live(
        &self,
        record_id: &str,
        imdb_id: &str,
        info_hash: &str,
        file_index: i32,
        source_path: &Path,
        file_offset: i64,
        total_bytes: i64,
        torrent: TorrentClient,
    ) {
        if let Some(existing) = self.live_sessions.get(record_id) {
            if existing.info_hash == info_hash
                && existing.file_index == file_index
                && !existing.failed.load(AtomicOrdering::Relaxed)
            {
                existing.touch();
                return;
            }
        }
        self.drop_live(record_id);

        let dir = vod_hash_dir(&self.live_root, record_id);
        let _ = std::fs::remove_dir_all(&dir);
        if std::fs::create_dir_all(&dir).is_err() {
            return;
        }

        let (cancel_tx, mut cancel_rx) = tokio::sync::watch::channel(false);
        let complete = Arc::new(AtomicBool::new(false));
        let failed = Arc::new(AtomicBool::new(false));
        let exited = Arc::new(AtomicBool::new(false));
        let last_access = Arc::new(std::sync::Mutex::new(Instant::now()));

        let session = LiveSession {
            id: record_id.to_string(),
            dir: dir.clone(),
            info_hash: info_hash.to_string(),
            file_index,
            renditions: None,
            progressive_vod: false,
            vod_playlist: None,
            complete: complete.clone(),
            failed: failed.clone(),
            exited: exited.clone(),
            last_access,
            cancel: cancel_tx,
        };
        self.live_sessions.insert(record_id.to_string(), session);

        let mgr = self.clone();
        let rid = record_id.to_string();
        let imdb = imdb_id.to_string();
        let hash = info_hash.to_string();
        let src = source_path.to_path_buf();

        tokio::spawn(async move {
            let ext = src
                .extension()
                .and_then(|e| e.to_str())
                .map(|s| s.to_lowercase())
                .unwrap_or_default();
            let seekable = matches!(ext.as_str(), "mp4" | "m4v" | "mov");
            let internal_url = format!(
                "http://127.0.0.1:{}/internal-source/{}",
                mgr.config.port,
                crate::http_api::b64_url(&rid)
            );
            let probe_target = if seekable {
                internal_url.clone()
            } else {
                src.to_string_lossy().into_owned()
            };

            let probe = match probe_input(&probe_target, true).await {
                Ok(p) => p,
                Err(e) => {
                    warn!("live HLS probe failed for {rid}: {e}");
                    failed.store(true, AtomicOrdering::Relaxed);
                    exited.store(true, AtomicOrdering::Relaxed);
                    return;
                }
            };

            if *cancel_rx.borrow() {
                return;
            }

            let mut dir = dir;
            let use_overflow = probe.duration_secs > 2700.0;
            if use_overflow {
                let overflow = vod_hash_dir(&mgr.live_overflow_root, &rid);
                let _ = std::fs::remove_dir_all(&overflow);
                if std::fs::create_dir_all(&overflow).is_ok() {
                    let _ = std::fs::remove_dir_all(&dir);
                    dir = overflow;
                }
            }

            let multi_audio = probe.audio_tracks.len() > 1;
            let renditions: Option<Vec<String>> = if multi_audio {
                Some((0..probe.audio_tracks.len()).map(|i| format!("a{i}")).collect())
            } else {
                None
            };
            // Always use honest EVENT HLS with atomic temp_file writes and video stream copy
            // whenever Apple-compatible. Synthetic VOD playlists with forced CPU libx264
            // transcoding caused 404s (-1100/-12938), 503 hangs (-1008/-16849), decode errors
            // (-11801/-12862), and resume seek timeouts on unbuffered timestamps.
            let progressive_vod = false;
            let (cut_times_csv, vod_playlist, seg_count): (Option<String>, Option<String>, usize) =
                (None, None, 0);

            if let Some(mut entry) = mgr.live_sessions.get_mut(&rid) {
                entry.dir = dir.clone();
                entry.renditions = renditions.clone();
                entry.progressive_vod = progressive_vod;
                entry.vod_playlist = vod_playlist;
            }

            let video_args: Vec<String> = if probe.video_copy_compatible() {
                let mut v = vec!["-c:v".into(), "copy".into()];
                if probe.video_codec == "hevc" {
                    v.extend(["-tag:v".into(), "hvc1".into()]);
                }
                v
            } else {
                let mut v = vec![
                    "-c:v".into(),
                    "libx264".into(),
                    "-preset".into(),
                    "veryfast".into(),
                    "-crf".into(),
                    "23".into(),
                    "-pix_fmt".into(),
                    "yuv420p".into(),
                ];
                if (probe.video_width > 0 && probe.video_width % 2 != 0)
                    || (probe.video_height > 0 && probe.video_height % 2 != 0)
                {
                    v.extend(["-vf".into(), "scale=trunc(iw/2)*2:trunc(ih/2)*2".into()]);
                }
                v
            };

            let audio_args = |track: &AudioTrack| hls_audio_args(track, mgr.config.policy.tv_always_hls, !progressive_vod);

            let mux_args = |out_dir: &Path| -> Vec<String> {
                if let Some(csv) = &cut_times_csv {
                    vec![
                        "-f".into(),
                        "segment".into(),
                        "-segment_format".into(),
                        "mp4".into(),
                        "-segment_format_options".into(),
                        "movflags=+frag_keyframe+empty_moov+default_base_moof+dash".into(),
                        "-individual_header_trailer".into(),
                        "0".into(),
                        "-segment_header_filename".into(),
                        out_dir.join("init.mp4").to_string_lossy().into_owned(),
                        "-segment_times".into(),
                        csv.clone(),
                        "-segment_time_delta".into(),
                        "0.05".into(),
                        "-segment_list".into(),
                        out_dir.join("segs.csv").to_string_lossy().into_owned(),
                        "-segment_list_type".into(),
                        "csv".into(),
                        out_dir.join("seg%05d.m4s").to_string_lossy().into_owned(),
                    ]
                } else {
                    vec![
                        "-f".into(),
                        "hls".into(),
                        "-hls_time".into(),
                        "4".into(),
                        "-hls_list_size".into(),
                        "0".into(),
                        "-hls_playlist_type".into(),
                        "event".into(),
                        "-hls_segment_type".into(),
                        "fmp4".into(),
                        "-hls_fmp4_init_filename".into(),
                        "init.mp4".into(),
                        "-hls_flags".into(),
                        "independent_segments+temp_file".into(),
                        "-hls_segment_filename".into(),
                        out_dir.join("seg%05d.m4s").to_string_lossy().into_owned(),
                        out_dir.join("index.m3u8").to_string_lossy().into_owned(),
                    ]
                }
            };

            let mut args: Vec<String> = vec![
                "-v".into(),
                "error".into(),
                "-nostdin".into(),
                "-y".into(),
                "-probesize".into(),
                "2000000".into(),
                "-analyzeduration".into(),
                "2000000".into(),
                "-i".into(),
                if seekable { internal_url } else { "pipe:0".into() },
            ];

            if let Some(rends) = &renditions {
                let _ = std::fs::create_dir_all(dir.join("v"));
                for r in rends {
                    let _ = std::fs::create_dir_all(dir.join(r));
                }
                args.extend([
                    "-map".into(),
                    "0:v:0".into(),
                    "-an".into(),
                    "-sn".into(),
                    "-dn".into(),
                    "-map_chapters".into(),
                    "-1".into(),
                ]);
                args.extend(video_args);
                args.extend(mux_args(&dir.join("v")));

                for (i, t) in probe.audio_tracks.iter().enumerate() {
                    args.extend([
                        "-map".into(),
                        format!("0:a:{i}"),
                        "-vn".into(),
                        "-sn".into(),
                        "-dn".into(),
                        "-map_chapters".into(),
                        "-1".into(),
                    ]);
                    args.extend(audio_args(t));
                    args.extend(mux_args(&dir.join(format!("a{i}"))));
                }
                let master = build_live_master_playlist(
                    &probe.audio_tracks,
                    mgr.config.policy.required_audio.get(&imdb).map(|s| s.as_str()),
                    mgr.config.policy.tv_always_hls,
                    !progressive_vod,
                );
                let _ = std::fs::write(dir.join("index.m3u8"), master);
            } else {
                args.extend([
                    "-map".into(),
                    "0:v:0".into(),
                    "-map".into(),
                    "0:a:0?".into(),
                    "-sn".into(),
                    "-dn".into(),
                    "-map_chapters".into(),
                    "-1".into(),
                ]);
                args.extend(video_args);
                if let Some(t0) = probe.audio_tracks.first() {
                    args.extend(audio_args(t0));
                }
                args.extend(mux_args(&dir));
            }

            if progressive_vod {
                info!(
                    "progressive VOD HLS starting in {} for {rid} ({:.0}s, {} segs, {} audio, {})",
                    if use_overflow { "disk" } else { "tmpfs" },
                    probe.duration_secs,
                    seg_count,
                    probe.audio_tracks.len(),
                    if seekable { "http-range" } else { "pipe" }
                );
            } else {
                info!(
                    "live HLS starting in {} for {rid} ({}, {} audio, {})",
                    if use_overflow { "disk" } else { "tmpfs" },
                    if probe.video_copy_compatible() { "copy" } else { "x264" },
                    probe.audio_tracks.len(),
                    if seekable { "http-range" } else { "pipe" }
                );
            }

            let mut child = match Command::new("ffmpeg")
                .args(&args)
                .stdin(if seekable { Stdio::null() } else { Stdio::piped() })
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .kill_on_drop(true)
                .spawn()
            {
                Ok(c) => c,
                Err(e) => {
                    warn!("live HLS spawn failed for {rid}: {e}");
                    failed.store(true, AtomicOrdering::Relaxed);
                    exited.store(true, AtomicOrdering::Relaxed);
                    return;
                }
            };

            // Drain stderr continuously so a verbose ffmpeg run can never fill the 64 KB pipe buffer and deadlock.
            let stderr_task = child.stderr.take().map(|stderr| {
                tokio::spawn(async move {
                    use tokio::io::{AsyncBufReadExt, BufReader};
                    let mut lines = BufReader::new(stderr).lines();
                    let mut tail = std::collections::VecDeque::with_capacity(8);
                    while let Ok(Some(line)) = lines.next_line().await {
                        if tail.len() >= 8 {
                            tail.pop_front();
                        }
                        tail.push_back(line);
                    }
                    tail.into_iter().collect::<Vec<_>>().join(" | ")
                })
            });

            let feed_ok = Arc::new(AtomicBool::new(true));
            let feeder = if !seekable {
                let stdin = child.stdin.take();
                let feed_ok_c = feed_ok.clone();
                let mut cancel_feed = cancel_rx.clone();
                let t_client = torrent.clone();
                let h_clone = hash.clone();
                let s_clone = src.clone();
                Some(tokio::spawn(async move {
                    let Some(mut stdin) = stdin else { return };
                    let mut file = match tokio::fs::File::open(&s_clone).await {
                        Ok(f) => f,
                        Err(_) => {
                            feed_ok_c.store(false, AtomicOrdering::Relaxed);
                            return;
                        }
                    };
                    let mut buf = vec![0u8; 256 * 1024];
                    let mut offset: i64 = 0;
                    let mut prioritized_at: i64 = -10_000_000;
                    while offset < total_bytes && !*cancel_feed.borrow() {
                        if offset - prioritized_at >= 4 * 1024 * 1024 {
                            let _ = t_client
                                .set_window(&h_clone, file_index, offset, 32 * 1024 * 1024)
                                .await;
                            prioritized_at = offset;
                        }
                        let avail = wait_for_byte_range(
                            &t_client,
                            &h_clone,
                            file_index,
                            file_offset,
                            total_bytes,
                            offset,
                            offset,
                            Duration::from_secs(180),
                            &mut cancel_feed,
                        )
                        .await;
                        if avail < offset {
                            feed_ok_c.store(false, AtomicOrdering::Relaxed);
                            return;
                        }
                        let want = (buf.len() as i64)
                            .min(total_bytes - offset)
                            .min(avail - offset + 1) as usize;
                        if file.seek(std::io::SeekFrom::Start(offset as u64)).await.is_err() {
                            feed_ok_c.store(false, AtomicOrdering::Relaxed);
                            return;
                        }
                        let n = match file.read(&mut buf[..want]).await {
                            Ok(0) | Err(_) => {
                                feed_ok_c.store(false, AtomicOrdering::Relaxed);
                                return;
                            }
                            Ok(n) => n,
                        };
                        if stdin.write_all(&buf[..n]).await.is_err() {
                            return;
                        }
                        offset += n as i64;
                    }
                    let _ = stdin.shutdown().await;
                }))
            } else {
                None
            };

            let status = tokio::select! {
                res = child.wait() => res.ok(),
                _ = cancel_rx.changed() => {
                    let _ = child.kill().await;
                    None
                }
            };
            if let Some(f) = feeder {
                f.abort();
            }
            let stderr_tail = match stderr_task {
                Some(task) => tokio::time::timeout(Duration::from_secs(2), task)
                    .await
                    .ok()
                    .and_then(|r| r.ok())
                    .unwrap_or_default(),
                None => String::new(),
            };

            let ok = status.map(|s| s.success()).unwrap_or(false) && feed_ok.load(AtomicOrdering::Relaxed);
            complete.store(ok, AtomicOrdering::Relaxed);
            if !ok {
                failed.store(true, AtomicOrdering::Relaxed);
                if !*cancel_rx.borrow() {
                    warn!(
                        "live HLS {rid} stopped (status={:?}, feed_ok={}, stderr={})",
                        status.and_then(|s| s.code()),
                        feed_ok.load(AtomicOrdering::Relaxed),
                        stderr_tail
                    );
                }
            } else {
                info!("live HLS {rid} finished cleanly");
            }
            exited.store(true, AtomicOrdering::Relaxed);
        });
    }

    pub fn live_root(&self) -> &Path {
        &self.live_root
    }

    /// Single-pass direct source -> CMAF fMP4 HLS packager (no redundant intermediate remux MP4!).
    #[allow(clippy::too_many_arguments)]
    pub async fn ensure_vod(
        &self,
        record_id: &str,
        imdb_id: &str,
        info_hash: &str,
        file_index: i32,
        source_path: &Path,
        urgent: bool,
        episode_title_verified: bool,
    ) -> Result<MediaProbe> {
        if let Some(existing) = self.vod_sessions.get(record_id) {
            if existing.info_hash == info_hash
                && existing.file_index == file_index
                && !existing.failed
            {
                if existing.complete {
                    return probe_file(source_path).await;
                }
                // Already building in another task
                return Err(anyhow!("packaging already in progress"));
            }
        }

        let dir = vod_hash_dir(&self.vod_root, record_id);
        self.vod_sessions.insert(
            record_id.to_string(),
            VodPackage {
                id: record_id.to_string(),
                dir: dir.clone(),
                info_hash: info_hash.to_string(),
                file_index,
                complete: false,
                failed: false,
                error: None,
                renditions: None,
                last_access: Instant::now(),
                duration_secs: 0.0,
                episode_title_verified,
            },
        );

        let _permit = self
            .vod_sem
            .acquire()
            .await
            .map_err(|_| anyhow!("packager semaphore closed"))?;

        let result = self
            .build_vod_inner(
                record_id,
                imdb_id,
                info_hash,
                file_index,
                source_path,
                &dir,
                urgent,
                episode_title_verified,
            )
            .await;

        match result {
            Ok((probe, renditions, dur)) => {
                self.vod_sessions.insert(
                    record_id.to_string(),
                    VodPackage {
                        id: record_id.to_string(),
                        dir,
                        info_hash: info_hash.to_string(),
                        file_index,
                        complete: true,
                        failed: false,
                        error: None,
                        renditions,
                        last_access: Instant::now(),
                        duration_secs: dur,
                        episode_title_verified,
                    },
                );
                Ok(probe)
            }
            Err(e) => {
                warn!("VOD HLS packaging failed for {record_id}: {e}");
                let _ = std::fs::remove_dir_all(&dir);
                if let Some(mut s) = self.vod_sessions.get_mut(record_id) {
                    s.failed = true;
                    s.error = Some(e.to_string());
                }
                Err(e)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn build_vod_inner(
        &self,
        record_id: &str,
        imdb_id: &str,
        info_hash: &str,
        file_index: i32,
        source_path: &Path,
        dir: &Path,
        urgent: bool,
        episode_title_verified: bool,
    ) -> Result<(MediaProbe, Option<Vec<String>>, f64)> {
        let started = Instant::now();
        let probe = probe_file(source_path).await?;

        let _ = std::fs::remove_dir_all(dir);
        std::fs::create_dir_all(dir)?;

        let multi = probe.audio_tracks.len() > 1 || !probe.subtitle_tracks.is_empty();
        let renditions: Option<Vec<String>> = if multi {
            let mut list = Vec::new();
            for i in 0..probe.audio_tracks.len() {
                list.push(format!("a{i}"));
            }
            for i in 0..probe.subtitle_tracks.len() {
                list.push(format!("s{i}"));
            }
            Some(list)
        } else {
            None
        };

        let video_args: Vec<String> = if probe.video_copy_compatible() {
            let mut v = vec!["-c:v".into(), "copy".into()];
            if probe.video_codec == "hevc" {
                v.extend(["-tag:v".into(), "hvc1".into()]);
            }
            v
        } else {
            let mut v = vec![
                "-c:v".into(),
                "libx264".into(),
                "-preset".into(),
                "veryfast".into(),
                "-crf".into(),
                "23".into(),
                "-pix_fmt".into(),
                "yuv420p".into(),
            ];
            if (probe.video_width > 0 && probe.video_width % 2 != 0)
                || (probe.video_height > 0 && probe.video_height % 2 != 0)
            {
                v.extend(["-vf".into(), "scale=trunc(iw/2)*2:trunc(ih/2)*2".into()]);
            }
            v
        };

        let audio_args = |track: &AudioTrack| hls_audio_args(track, self.config.policy.tv_always_hls, true);

        let hls_args = |out_dir: &Path| -> Vec<String> {
            vec![
                "-f".into(),
                "hls".into(),
                "-hls_time".into(),
                "6".into(),
                "-hls_list_size".into(),
                "0".into(),
                "-hls_playlist_type".into(),
                "vod".into(),
                "-hls_segment_type".into(),
                "fmp4".into(),
                "-hls_fmp4_init_filename".into(),
                "init.mp4".into(),
                "-hls_flags".into(),
                "independent_segments+temp_file".into(),
                "-hls_segment_filename".into(),
                out_dir.join("seg%05d.m4s").to_string_lossy().into_owned(),
                out_dir.join("index.m3u8").to_string_lossy().into_owned(),
            ]
        };

        let mut args: Vec<String> = vec![
            "-v".into(),
            "error".into(),
            "-nostdin".into(),
            "-y".into(),
            "-i".into(),
            source_path.to_string_lossy().into_owned(),
        ];

        if let Some(rends) = &renditions {
            std::fs::create_dir_all(dir.join("v"))?;
            for r in rends {
                std::fs::create_dir_all(dir.join(r))?;
            }
            args.extend([
                "-map".into(),
                "0:v:0".into(),
                "-an".into(),
                "-sn".into(),
                "-dn".into(),
                "-map_chapters".into(),
                "-1".into(),
            ]);
            args.extend(video_args.clone());
            args.extend(hls_args(&dir.join("v")));

            for (i, track) in probe.audio_tracks.iter().enumerate() {
                args.extend([
                    "-map".into(),
                    format!("0:a:{i}"),
                    "-vn".into(),
                    "-sn".into(),
                    "-dn".into(),
                    "-map_chapters".into(),
                    "-1".into(),
                ]);
                args.extend(audio_args(track));
                args.extend(hls_args(&dir.join(format!("a{i}"))));
            }
            for (i, sub) in probe.subtitle_tracks.iter().enumerate() {
                args.extend([
                    "-map".into(),
                    format!("0:s:{}", sub.stream_sub_index),
                    "-c:s".into(),
                    "webvtt".into(),
                    dir.join(format!("s{i}"))
                        .join("full.vtt")
                        .to_string_lossy()
                        .into_owned(),
                ]);
            }
        } else {
            args.extend([
                "-map".into(),
                "0:v:0".into(),
                "-map".into(),
                "0:a:0?".into(),
                "-sn".into(),
                "-dn".into(),
                "-map_chapters".into(),
                "-1".into(),
            ]);
            args.extend(video_args);
            if let Some(t0) = probe.audio_tracks.first() {
                args.extend(audio_args(t0));
            }
            args.extend(hls_args(dir));
        }

        let mut cmd = if urgent {
            let mut c = Command::new("ffmpeg");
            c.args(&args);
            c
        } else {
            let mut c = Command::new("nice");
            c.args(["-n", "12", "ffmpeg"]).args(&args);
            c
        };
        let out = tokio::time::timeout(
            Duration::from_secs(600),
            cmd.stdin(Stdio::null())
                .stdout(Stdio::null())
                .kill_on_drop(true)
                .output(),
        )
        .await
        .map_err(|_| anyhow!("ffmpeg VOD packaging timed out"))??;

        if !out.status.success() {
            let err = String::from_utf8_lossy(&out.stderr);
            let tail = err.lines().last().unwrap_or("ffmpeg error");
            return Err(anyhow!("HLS packaging failed: {tail}"));
        }

        let v_playlist = if renditions.is_some() {
            dir.join("v").join("index.m3u8")
        } else {
            dir.join("index.m3u8")
        };
        let v_text = std::fs::read_to_string(&v_playlist)?;
        if !v_text.contains("#EXT-X-ENDLIST") || !v_text.contains("#EXTINF:") {
            return Err(anyhow!("incomplete HLS playlist produced"));
        }
        let dur = parse_playlist_duration(&v_playlist);

        if renditions.is_some() {
            write_subtitle_playlists(dir, &probe.subtitle_tracks, dur, imdb_id, &self.config.policy)?;
            let master = build_master_playlist(
                dir,
                &probe.audio_tracks,
                &probe.subtitle_tracks,
                dur,
                self.config.policy.required_audio.get(imdb_id).map(|s| s.as_str()),
                self.config.policy.tv_always_hls,
            );
            std::fs::write(dir.join("index.m3u8"), master)?;
        }

        let meta = VodSessionMeta {
            id: record_id.to_string(),
            info_hash: info_hash.to_string(),
            file_index,
            started_at: crate::db::now_ms(),
            renditions: renditions.clone(),
            audio_default: self.config.policy.required_audio.get(imdb_id).cloned(),
            tv_video_compatible: true,
            duration_secs: dur,
            episode_title_verified,
            v: 3,
        };
        let tmp_meta = dir.join("session.json.tmp");
        std::fs::write(&tmp_meta, serde_json::to_string(&meta)?)?;
        std::fs::rename(&tmp_meta, dir.join("session.json"))?;

        info!(
            "VOD HLS ready for {record_id} ({}, {} audio, {} subs) in {:.1}s",
            if probe.video_copy_compatible() { "copy" } else { "x264" },
            probe.audio_tracks.len(),
            probe.subtitle_tracks.len(),
            started.elapsed().as_secs_f64()
        );
        Ok((probe, renditions, dur))
    }
}

pub async fn wait_for_byte_range(
    torrent: &TorrentClient,
    info_hash: &str,
    file_index: i32,
    file_offset: i64,
    file_len: i64,
    start: i64,
    need_end: i64,
    max_wait: Duration,
    cancel: &mut tokio::sync::watch::Receiver<bool>,
) -> i64 {
    let end = torrent.available_end(info_hash, file_offset, file_len, start);
    if end >= need_end {
        return end;
    }
    let _ = torrent
        .set_window(info_hash, file_index, start, 32 * 1024 * 1024)
        .await;
    let deadline = tokio::time::Instant::now() + max_wait;
    let mut watcher = torrent.piece_watcher(info_hash);
    loop {
        let cur = torrent.available_end(info_hash, file_offset, file_len, start);
        if cur >= need_end {
            return cur;
        }
        let now = tokio::time::Instant::now();
        if now >= deadline || *cancel.borrow() {
            return -1;
        }
        let rem = (deadline - now).min(Duration::from_millis(500));
        if let Some(rx) = watcher.as_mut() {
            tokio::select! {
                _ = rx.changed() => {}
                _ = cancel.changed() => return -1,
                _ = tokio::time::sleep(rem) => {
                    let _ = torrent.get_status(info_hash, true).await;
                }
            }
        } else {
            tokio::select! {
                _ = cancel.changed() => return -1,
                _ = tokio::time::sleep(rem) => {
                    let _ = torrent.get_status(info_hash, true).await;
                    watcher = torrent.piece_watcher(info_hash);
                }
            }
        }
    }
}

fn build_live_master_playlist(
    audio: &[AudioTrack],
    required_audio: Option<&str>,
    tv_always_hls: bool,
    dolby: bool,
) -> String {
    let tags: Vec<Option<&str>> = audio.iter().map(audio_track_language).collect();
    let want = required_audio.unwrap_or("en");
    let default_idx = tags.iter().position(|t| *t == Some(want)).unwrap_or(0);

    let mut lines = vec![
        "#EXTM3U".to_string(),
        "#EXT-X-VERSION:7".to_string(),
        "#EXT-X-INDEPENDENT-SEGMENTS".to_string(),
        "#EXT-X-START:TIME-OFFSET=0,PRECISE=YES".to_string(),
    ];
    for (i, t) in audio.iter().enumerate() {
        let tag = tags[i];
        let base = language_name(tag)
            .map(str::to_string)
            .or_else(|| t.title.clone())
            .unwrap_or_else(|| format!("Audio {}", i + 1));
        let name = base.replace('"', "'");
        let lang_attr = tag.map(|l| format!(",LANGUAGE=\"{l}\"")).unwrap_or_default();
        let def = if i == default_idx { "YES" } else { "NO" };
        let channels = hls_audio_channels(t, tv_always_hls, dolby);
        lines.push(format!(
            "#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"aud\",NAME=\"{name}\"{lang_attr},DEFAULT={def},AUTOSELECT=YES,CHANNELS=\"{channels}\",URI=\"a{i}/index.m3u8\""
        ));
    }
    lines.push("#EXT-X-STREAM-INF:BANDWIDTH=8000000,AUDIO=\"aud\"".to_string());
    lines.push("v/index.m3u8".to_string());
    lines.push(String::new());
    lines.join("\n")
}

fn parse_playlist_duration(path: &Path) -> f64 {
    let Ok(text) = std::fs::read_to_string(path) else {
        return 1.0;
    };
    let sum: f64 = text
        .lines()
        .filter_map(|l| l.strip_prefix("#EXTINF:"))
        .filter_map(|rest| rest.trim_end_matches(',').parse::<f64>().ok())
        .sum();
    if sum > 0.0 { sum } else { 1.0 }
}

fn dir_size_bytes(dir: &Path) -> u64 {
    std::fs::read_dir(dir)
        .ok()
        .map(|it| {
            it.flatten()
                .filter_map(|e| e.metadata().ok())
                .map(|m| m.len())
                .sum()
        })
        .unwrap_or(0)
}

fn write_subtitle_playlists(
    root: &Path,
    subs: &[SubtitleTrack],
    duration: f64,
    imdb_id: &str,
    policy: &Policy,
) -> Result<()> {
    for (i, track) in subs.iter().enumerate() {
        let sdir = root.join(format!("s{i}"));
        let vtt_path = sdir.join("full.vtt");
        let mut vtt = std::fs::read_to_string(&vtt_path).unwrap_or_default();
        let tag = track.language.as_deref().and_then(language_tag);

        for rule in &policy.subtitle_rules {
            if rule.show_id == imdb_id && tag == Some(rule.lang.as_str()) {
                vtt = rule.regex.replace_all(&vtt, rule.replace.as_str()).into_owned();
            }
        }
        if !vtt.contains("X-TIMESTAMP-MAP") {
            if let Some(pos) = vtt.find('\n') {
                vtt = format!(
                    "WEBVTT\nX-TIMESTAMP-MAP=MPEGTS:0,LOCAL:00:00:00.000\n{}",
                    &vtt[pos + 1..]
                );
            }
        }
        std::fs::write(&vtt_path, vtt)?;

        let m3u8 = format!(
            "#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-TARGETDURATION:{}\n#EXT-X-MEDIA-SEQUENCE:0\n#EXT-X-PLAYLIST-TYPE:VOD\n#EXTINF:{:.3},\nfull.vtt\n#EXT-X-ENDLIST\n",
            duration.ceil() as u64,
            duration
        );
        std::fs::write(sdir.join("index.m3u8"), m3u8)?;
    }
    Ok(())
}

fn build_master_playlist(
    root: &Path,
    audio: &[AudioTrack],
    subs: &[SubtitleTrack],
    duration: f64,
    required_audio: Option<&str>,
    tv_always_hls: bool,
) -> String {
    let bytes = dir_size_bytes(&root.join("v")) + dir_size_bytes(&root.join("a0"));
    let bandwidth = ((8.0 * bytes as f64 / duration.max(1.0)) * 1.2).ceil().max(1.0) as u64;

    let tags: Vec<Option<&str>> = audio.iter().map(audio_track_language).collect();
    let want = required_audio.unwrap_or("en");
    let default_idx = tags.iter().position(|t| *t == Some(want)).unwrap_or(0);

    let mut lines = vec![
        "#EXTM3U".to_string(),
        "#EXT-X-VERSION:7".to_string(),
        "#EXT-X-INDEPENDENT-SEGMENTS".to_string(),
    ];

    for (i, t) in audio.iter().enumerate() {
        let tag = tags[i];
        let base = language_name(tag)
            .map(str::to_string)
            .or_else(|| t.title.clone())
            .unwrap_or_else(|| format!("Audio {}", i + 1));
        let name = base.replace('"', "'");
        let lang_attr = tag.map(|l| format!(",LANGUAGE=\"{l}\"")).unwrap_or_default();
        let def = if i == default_idx { "YES" } else { "NO" };
        let channels = hls_audio_channels(t, tv_always_hls, true);
        lines.push(format!(
            "#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"aud\",NAME=\"{name}\"{lang_attr},DEFAULT={def},AUTOSELECT=YES,CHANNELS=\"{channels}\",URI=\"a{i}/index.m3u8\""
        ));
    }

    for (i, s) in subs.iter().enumerate() {
        let tag = s.language.as_deref().and_then(language_tag);
        let base = language_name(tag)
            .map(str::to_string)
            .or_else(|| s.title.clone())
            .unwrap_or_else(|| format!("Subtitles {}", i + 1));
        let name = if let Some(title) = &s.title {
            if title.to_lowercase() != base.to_lowercase() && subs.len() > 1 {
                format!("{base} ({title})")
            } else {
                base
            }
        } else {
            base
        }
        .replace('"', "'");
        let lang_attr = tag.map(|l| format!(",LANGUAGE=\"{l}\"")).unwrap_or_default();
        let is_cc = s.hearing_impaired
            || s.title
                .as_deref()
                .map(|t| {
                    let low = t.to_lowercase();
                    low.contains("cc") || low.contains("sdh")
                })
                .unwrap_or(false);
        let chars = if is_cc {
            ",CHARACTERISTICS=\"public.accessibility.transcribes-spoken-dialog,public.accessibility.describes-music-and-sound\""
        } else {
            ""
        };
        lines.push(format!(
            "#EXT-X-MEDIA:TYPE=SUBTITLES,GROUP-ID=\"subs\",NAME=\"{name}\"{lang_attr},DEFAULT=NO,AUTOSELECT=YES,FORCED=NO{chars},URI=\"s{i}/index.m3u8\""
        ));
    }

    let sub_ref = if !subs.is_empty() {
        ",SUBTITLES=\"subs\""
    } else {
        ""
    };
    lines.push(format!(
        "#EXT-X-STREAM-INF:BANDWIDTH={bandwidth},AUDIO=\"aud\"{sub_ref}"
    ));
    lines.push("v/index.m3u8".to_string());
    lines.push(String::new());
    lines.join("\n")
}
