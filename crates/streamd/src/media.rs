use crate::cache_audit;
use crate::config::{Config, Policy};
use crate::torrent_client::TorrentClient;
use anyhow::{anyhow, Result};
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use sha1::{Digest, Sha1};
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncSeekExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::{watch, Semaphore};
use tracing::{info, warn};

const TEXT_SUBTITLES: &[&str] = &["mov_text", "subrip", "srt", "webvtt", "ass", "ssa"];

const LANGS: &[(&str, &str, &[&str], &[&str])] = &[
    ("en", "English", &["eng", "en"], &["english"]),
    ("ja", "Japanese", &["jpn", "ja", "jap"], &["japanese"]),
    ("es", "Spanish", &["spa", "es"], &["spanish", "español", "latino"]),
    ("fr", "French", &["fre", "fra", "fr"], &["french", "français"]),
    ("de", "German", &["ger", "deu", "de"], &["german", "deutsch"]),
    ("it", "Italian", &["ita", "it"], &["italian", "italiano"]),
    ("pt", "Portuguese", &["por", "pt"], &[]),
    ("zh", "Chinese", &["chi", "zho", "zh"], &[]),
    ("ko", "Korean", &["kor", "ko"], &[]),
    ("ru", "Russian", &["rus", "ru"], &["russian"]),
    ("ar", "Arabic", &["ara", "ar"], &[]),
    ("hi", "Hindi", &["hin", "hi"], &[]),
    ("nl", "Dutch", &["dut", "nld", "nl"], &[]),
    ("pl", "Polish", &["pol", "pl"], &[]),
    ("tr", "Turkish", &["tur", "tr"], &[]),
    ("sv", "Swedish", &["swe", "sv"], &[]),
];

#[derive(Debug, Clone)]
pub struct AudioTrack {
    pub codec_name: String,
    pub profile: Option<String>,
    pub channels: i32,
    pub sample_rate: i32,
    pub language: Option<String>,
    pub title: Option<String>,
}

#[derive(Debug, Clone)]
pub struct SubtitleTrack {
    pub stream_sub_index: usize,
    pub language: Option<String>,
    pub title: Option<String>,
    pub default: bool,
    pub hearing_impaired: bool,
}

#[derive(Debug, Clone)]
pub struct MediaProbe {
    pub duration_secs: f64,
    pub video_codec: String,
    pub video_pix_fmt: String,
    pub video_width: i32,
    pub video_height: i32,
    pub audio_tracks: Vec<AudioTrack>,
    pub subtitle_tracks: Vec<SubtitleTrack>,
}

impl MediaProbe {
    pub fn video_copy_compatible(&self) -> bool {
        self.video_codec == "hevc" || (self.video_codec == "h264" && !self.video_pix_fmt.contains("10"))
    }
}

pub fn language_tag(code: &str) -> Option<&'static str> {
    let low = code.to_ascii_lowercase();
    LANGS.iter().find(|(_, _, codes, _)| codes.contains(&low.as_str())).map(|(tag, ..)| *tag)
}

fn language_name(tag: Option<&str>) -> Option<&'static str> {
    let t = tag?;
    LANGS.iter().find(|(code, ..)| *code == t).map(|(_, name, ..)| *name)
}

pub fn audio_track_language(track: &AudioTrack) -> Option<&'static str> {
    if let Some(tag) = track.language.as_deref().and_then(language_tag) { return Some(tag); }
    let title = track.title.as_deref()?.to_lowercase();
    for &(tag, _, codes, words) in LANGS {
        if words.iter().any(|w| title.contains(w))
            || (!words.is_empty() && title.split(|c: char| !c.is_ascii_alphanumeric()).any(|w| w.len() == 3 && codes.contains(&w)))
        {
            return Some(tag);
        }
    }
    None
}

fn hls_audio_copy(track: &AudioTrack, tv_always_hls: bool) -> bool {
    let ok = match track.codec_name.as_str() {
        "aac" => track.profile.as_deref() == Some("LC"),
        "ac3" | "eac3" => true,
        _ => false,
    };
    ok && (!tv_always_hls || track.sample_rate == 48000)
}

fn hls_audio_args(track: &AudioTrack, tv_always_hls: bool) -> Vec<String> {
    if hls_audio_copy(track, tv_always_hls) { return vec!["-c:a".into(), "copy".into()]; }
    let mut args: Vec<String> = ["-c:a", "aac", "-aac_coder:a", "fast", "-profile:a", "aac_low", "-ar:a", "48000", "-b:a"]
        .map(String::from).to_vec();
    if track.channels > 2 {
        args.extend(["384k", "-filter:a", "aformat=channel_layouts=5.1"].map(String::from));
    } else {
        args.extend(["192k", "-ac:a", "2"].map(String::from));
    }
    args
}

fn hls_audio_channels(track: &AudioTrack, tv_always_hls: bool) -> i32 {
    if hls_audio_copy(track, tv_always_hls) { track.channels } else if track.channels > 2 { 6 } else { 2 }
}

fn hls_video_args(probe: &MediaProbe, seg_secs: &str) -> Vec<String> {
    if probe.video_copy_compatible() {
        let mut v = vec!["-c:v".into(), "copy".into()];
        if probe.video_codec == "hevc" { v.extend(["-tag:v".into(), "hvc1".into()]); }
        return v;
    }
    let mut v: Vec<String> = ["-c:v", "libx264", "-preset", "veryfast", "-crf", "23", "-pix_fmt", "yuv420p"].map(String::from).to_vec();
    // Force a keyframe on every segment boundary so segments match hls_time and stay aligned across renditions.
    v.extend(["-force_key_frames".into(), format!("expr:gte(t,n_forced*{seg_secs})"), "-sc_threshold".into(), "0".into()]);
    if (probe.video_width > 0 && probe.video_width % 2 != 0) || (probe.video_height > 0 && probe.video_height % 2 != 0) {
        v.extend(["-vf".into(), "scale=trunc(iw/2)*2:trunc(ih/2)*2".into()]);
    }
    v
}

/// Output frame size as it will appear in the stream; only known when the probe reported one.
fn hls_output_resolution(probe: &MediaProbe) -> Option<(i32, i32)> {
    let (w, h) = (probe.video_width, probe.video_height);
    if w <= 0 || h <= 0 { return None; }
    if probe.video_copy_compatible() { Some((w, h)) } else { Some((w - w % 2, h - h % 2)) }
}

fn hls_mux_args(out_dir: &Path, seg_secs: &str, playlist_type: &str) -> Vec<String> {
    vec![
        "-f".into(), "hls".into(), "-hls_time".into(), seg_secs.into(), "-hls_list_size".into(), "0".into(),
        "-hls_playlist_type".into(), playlist_type.into(), "-hls_segment_type".into(), "fmp4".into(),
        "-hls_fmp4_init_filename".into(), "init.mp4".into(), "-hls_flags".into(), "independent_segments+temp_file".into(),
        "-hls_segment_filename".into(), out_dir.join("seg%05d.m4s").to_string_lossy().into_owned(),
        out_dir.join("index.m3u8").to_string_lossy().into_owned(),
    ]
}

fn append_hls_outputs(
    args: &mut Vec<String>, probe: &MediaProbe, dir: &Path, renditions: Option<&[String]>,
    include_subs: bool, seg_secs: &str, playlist_type: &str, tv_always_hls: bool,
) -> Result<()> {
    let v_args = hls_video_args(probe, seg_secs);
    if let Some(rends) = renditions {
        std::fs::create_dir_all(dir.join("v"))?;
        for r in rends { std::fs::create_dir_all(dir.join(r))?; }
        args.extend(["-map", "0:v:0", "-an", "-sn", "-dn", "-map_chapters", "-1"].map(String::from));
        args.extend(v_args);
        args.extend(hls_mux_args(&dir.join("v"), seg_secs, playlist_type));
        for (i, t) in probe.audio_tracks.iter().enumerate() {
            args.extend(["-map", &format!("0:a:{i}"), "-vn", "-sn", "-dn", "-map_chapters", "-1"].map(String::from));
            args.extend(hls_audio_args(t, tv_always_hls));
            args.extend(hls_mux_args(&dir.join(format!("a{i}")), seg_secs, playlist_type));
        }
        if include_subs {
            for (i, s) in probe.subtitle_tracks.iter().enumerate() {
                args.extend([
                    "-map".into(), format!("0:s:{}", s.stream_sub_index), "-c:s".into(), "webvtt".into(),
                    dir.join(format!("s{i}/full.vtt")).to_string_lossy().into_owned(),
                ]);
            }
        }
    } else {
        args.extend(["-map", "0:v:0", "-map", "0:a:0?", "-sn", "-dn", "-map_chapters", "-1"].map(String::from));
        args.extend(v_args);
        if let Some(t0) = probe.audio_tracks.first() { args.extend(hls_audio_args(t0, tv_always_hls)); }
        args.extend(hls_mux_args(dir, seg_secs, playlist_type));
    }
    Ok(())
}

#[derive(Deserialize)]
struct FfprobeOut { #[serde(default)] format: FfprobeFormat, #[serde(default)] streams: Vec<FfprobeStream> }
#[derive(Default, Deserialize)]
struct FfprobeFormat { duration: Option<String> }
#[derive(Deserialize)]
struct FfprobeStream {
    #[serde(default)] codec_type: String, #[serde(default)] codec_name: String,
    profile: Option<String>, #[serde(default)] pix_fmt: String,
    #[serde(default)] width: i32, #[serde(default)] height: i32,
    channels: Option<i32>, sample_rate: Option<String>,
    #[serde(default)] tags: HashMap<String, String>,
    #[serde(default)] disposition: HashMap<String, i64>,
}

pub async fn probe_input(input: &str, quick: bool) -> Result<MediaProbe> {
    let mut cmd = Command::new(std::env::var_os("FFPROBE_BIN").unwrap_or_else(|| "/usr/bin/ffprobe".into()));
    cmd.args(["-v", "error"]);
    if quick { cmd.args(["-probesize", "2000000", "-analyzeduration", "2000000"]); }
    cmd.args([
        "-show_entries",
        "format=duration:stream=index,codec_type,codec_name,profile,pix_fmt,width,height,channels,sample_rate:stream_tags=language,title:stream_disposition=default,hearing_impaired",
        "-of", "json", input,
    ]);
    let output = tokio::time::timeout(Duration::from_secs(30), cmd.stdin(Stdio::null()).kill_on_drop(true).output())
        .await.map_err(|_| anyhow!("ffprobe timed out"))??;
    if !output.status.success() { return Err(anyhow!("ffprobe failed: {}", String::from_utf8_lossy(&output.stderr).trim())); }
    let parsed: FfprobeOut = serde_json::from_slice(&output.stdout)?;
    let duration_secs = parsed.format.duration.as_deref().and_then(|s| s.parse().ok()).unwrap_or(0.0);

    let (mut video_codec, mut video_pix_fmt, mut video_width, mut video_height) = (String::new(), String::new(), 0, 0);
    let (mut audio_tracks, mut subtitle_tracks, mut sub_ord) = (Vec::new(), Vec::new(), 0usize);
    for st in parsed.streams {
        let cname = st.codec_name.to_ascii_lowercase();
        let tag = |k: &str| st.tags.iter().find(|(tk, _)| tk.eq_ignore_ascii_case(k)).map(|(_, v)| v.clone());
        let flag = |k: &str| st.disposition.get(k).copied().unwrap_or(0) != 0;
        match st.codec_type.as_str() {
            "video" if video_codec.is_empty() => {
                (video_codec, video_pix_fmt, video_width, video_height) = (cname, st.pix_fmt, st.width, st.height);
            }
            "audio" => audio_tracks.push(AudioTrack {
                codec_name: cname, profile: st.profile, channels: st.channels.unwrap_or(2),
                sample_rate: st.sample_rate.as_deref().and_then(|s| s.parse().ok()).unwrap_or(48000),
                language: tag("language"), title: tag("title"),
            }),
            "subtitle" => {
                if TEXT_SUBTITLES.contains(&cname.as_str()) {
                    subtitle_tracks.push(SubtitleTrack {
                        stream_sub_index: sub_ord, language: tag("language"), title: tag("title"),
                        default: flag("default"), hearing_impaired: flag("hearing_impaired"),
                    });
                }
                sub_ord += 1;
            }
            _ => {}
        }
    }
    if video_codec.is_empty() { return Err(anyhow!("no readable video stream")); }
    subtitle_tracks.sort_by(|a, b| b.default.cmp(&a.default).then_with(|| a.stream_sub_index.cmp(&b.stream_sub_index)));
    Ok(MediaProbe { duration_secs, video_codec, video_pix_fmt, video_width, video_height, audio_tracks, subtitle_tracks })
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VodSessionMeta {
    pub id: String,
    pub info_hash: String,
    pub file_index: i32,
    pub started_at: i64,
    pub renditions: Option<Vec<String>>,
    pub audio_default: Option<String>,
    #[serde(default = "default_true")] pub tv_video_compatible: bool,
    #[serde(default, rename = "duration_secs")] pub duration_secs: f64,
    #[serde(default)] pub episode_title_verified: bool,
    pub v: u32,
}
fn default_true() -> bool { true }

#[derive(Debug, Clone)]
pub struct LiveSession {
    pub dir: PathBuf,
    pub info_hash: String,
    pub file_index: i32,
    pub renditions: Option<Vec<String>>,
    pub complete: Arc<AtomicBool>,
    pub failed: Arc<AtomicBool>,
    pub exited: Arc<AtomicBool>,
    pub last_access: Arc<std::sync::Mutex<Instant>>,
    pub cancel: watch::Sender<bool>,
}

impl LiveSession {
    pub fn touch(&self) { if let Ok(mut g) = self.last_access.lock() { *g = Instant::now(); } }
    pub fn idle_secs(&self) -> u64 { self.last_access.lock().map_or(0, |g| g.elapsed().as_secs()) }

    pub fn is_ready(&self) -> bool {
        if self.failed.load(AtomicOrdering::Relaxed) { return false; }
        let v_path = self.dir.join(if self.renditions.is_some() { "v/index.m3u8" } else { "index.m3u8" });
        let n = count_segments(&v_path);
        let long_open = n == 1 && !self.exited.load(AtomicOrdering::Relaxed) && parse_playlist_duration(&v_path) >= 8.0;
        let v_ok = n >= 2 || long_open || (self.complete.load(AtomicOrdering::Relaxed) && n > 0);
        v_ok && self.renditions.as_deref().unwrap_or(&[]).iter().filter(|r| r.starts_with('a'))
            .all(|r| count_segments(&self.dir.join(r).join("index.m3u8")) > 0)
    }

    pub fn render_playlist(&self, rel: &str) -> Option<String> {
        self.touch();
        if self.renditions.is_some() && rel == "index.m3u8" { return std::fs::read_to_string(self.dir.join("index.m3u8")).ok(); }
        let full = self.dir.join(rel);
        if !full.starts_with(&self.dir) { return None; }
        let mut text = std::fs::read_to_string(&full).ok()?;
        let complete = self.complete.load(AtomicOrdering::Relaxed);
        if !complete { text = text.replace("#EXT-X-ENDLIST\n", "").replace("#EXT-X-ENDLIST", ""); }
        if !text.contains("#EXT-X-START") { text = text.replacen("#EXTM3U\n", "#EXTM3U\n#EXT-X-START:TIME-OFFSET=0,PRECISE=YES\n", 1); }
        if complete && !text.contains("#EXT-X-ENDLIST") {
            if !text.ends_with('\n') { text.push('\n'); }
            text.push_str("#EXT-X-ENDLIST\n");
        }
        Some(text)
    }
}

fn count_segments(path: &Path) -> usize {
    std::fs::read_to_string(path).map_or(0, |s| s.lines().filter(|l| l.starts_with("#EXTINF:")).count())
}

fn package_size(dir: &Path) -> u64 {
    std::fs::read_dir(dir).into_iter().flatten().flatten().fold(0u64, |total, entry| {
        let size = entry.file_type().ok().map_or(0, |kind| {
            if kind.is_dir() { package_size(&entry.path()) }
            else if kind.is_file() { entry.metadata().map_or(0, |meta| meta.len()) } else { 0 }
        });
        total.saturating_add(size)
    })
}

// Our generated playlists only use relative, local URIs. Keep the referenced
// file set so the HTTP path can distinguish an actual loss from an unknown URL
// without rereading all the playlists on every segment request.
#[derive(Debug)]
pub(crate) struct VodManifest {
    files: HashSet<PathBuf>,
}

impl VodManifest {
    fn load(root: &Path) -> Result<Self> {
        let mut files = HashSet::new();
        let mut playlists = vec![PathBuf::from("index.m3u8")];
        while let Some(playlist) = playlists.pop() {
            if !files.insert(playlist.clone()) { continue; }
            let text = std::fs::read_to_string(root.join(&playlist))?;
            if text.lines().next() != Some("#EXTM3U") { return Err(anyhow!("invalid HLS playlist")); }
            let media = text.lines().any(|line| line.starts_with("#EXTINF:"));
            let master = text.lines().any(|line| line.starts_with("#EXT-X-STREAM-INF:"));
            if !(media ^ master) || (media && !text.lines().any(|line| line.trim() == "#EXT-X-ENDLIST")) {
                return Err(anyhow!("incomplete HLS playlist"));
            }
            let parent = playlist.parent().unwrap_or_else(|| Path::new(""));
            let mut media_segments = 0;
            let mut variants = 0;
            for line in text.lines().map(str::trim).filter(|line| !line.is_empty()) {
                let bare = !line.starts_with('#');
                let uri = if bare { Some(line) } else {
                    line.split_once("URI=\"").and_then(|(_, value)| value.split_once('"').map(|(uri, _)| uri))
                };
                let Some(uri) = uri else { continue };
                let relative = Path::new(uri);
                if uri.is_empty() || uri.contains([':', '?', '#', '%', '\\'])
                    || relative.components().any(|part| !matches!(part, std::path::Component::Normal(_))) {
                    return Err(anyhow!("invalid local HLS reference"));
                }
                let referenced = parent.join(relative);
                if referenced.extension().is_some_and(|extension| extension == "m3u8") {
                    if !master || referenced == playlist || !referenced.starts_with("v") &&
                        !referenced.components().next().is_some_and(|part| {
                            let name = part.as_os_str().to_string_lossy();
                            name.strip_prefix(['a', 's']).is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
                        }) {
                        return Err(anyhow!("unexpected HLS rendition"));
                    }
                    variants += usize::from(bare);
                    playlists.push(referenced);
                } else {
                    if !media { return Err(anyhow!("unexpected media reference in HLS master")); }
                    media_segments += usize::from(bare);
                    files.insert(referenced);
                }
            }
            if (master && variants == 0) || (media && media_segments == 0) {
                return Err(anyhow!("empty HLS playlist"));
            }
        }
        let manifest = Self { files };
        if !manifest.intact(root) { return Err(anyhow!("missing or empty HLS asset")); }
        Ok(manifest)
    }

    fn intact(&self, root: &Path) -> bool {
        self.files.iter().all(|p| intact_media_file(&root.join(p)))
    }
}

pub(crate) fn intact_media_file(path: &Path) -> bool {
    std::fs::metadata(path).is_ok_and(|metadata| metadata.is_file() && metadata.len() > 0)
}

#[derive(Debug)]
pub(crate) struct VodPlaybackBusy;

impl std::fmt::Display for VodPlaybackBusy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("VOD replacement deferred during playback") }
}
impl std::error::Error for VodPlaybackBusy {}

#[derive(Debug, Clone)]
pub struct VodPackage {
    manifest: Option<Arc<VodManifest>>,
    needs_rebuild: bool,
    pub bytes: u64,
    pub id: String,
    pub dir: PathBuf,
    pub info_hash: String,
    pub file_index: i32,
    pub complete: bool,
    pub failed: bool,
    pub episode_title_verified: bool,
    pub cancel: watch::Sender<bool>,
}

pub fn vod_hash_dir(vod_root: &Path, record_id: &str) -> PathBuf {
    vod_root.join(&hex::encode(Sha1::digest(record_id.as_bytes()))[..16])
}

#[derive(Clone)]
pub struct MediaPackager {
    config: Arc<Config>,
    vod_root: PathBuf,
    live_root: PathBuf,
    live_overflow_root: PathBuf,
    vod_sem: Arc<Semaphore>,
    session_gen: Arc<AtomicU64>,
    pub vod_sessions: Arc<DashMap<String, VodPackage>>,
    pub live_sessions: Arc<DashMap<String, LiveSession>>,
}

impl MediaPackager {
    pub fn new(config: Arc<Config>) -> Self {
        let (vod_root, live_root, live_overflow_root) = (config.cache_dir.join("vod"), config.live_dir.clone(), config.cache_dir.join("live-overflow"));
        let _ = std::fs::create_dir_all(&vod_root);
        for d in [&live_root, &live_overflow_root] { let _ = std::fs::remove_dir_all(d); let _ = std::fs::create_dir_all(d); }
        let mgr = Self {
            vod_sem: Arc::new(Semaphore::new(config.policy.vod_parallel.max(1))),
            session_gen: Arc::new(AtomicU64::new(0)),
            config, vod_root, live_root, live_overflow_root,
            vod_sessions: Arc::new(DashMap::new()), live_sessions: Arc::new(DashMap::new()),
        };
        mgr.restore_existing_vod(&mgr.vod_root, true);
        mgr.restore_fallback_vod();
        mgr
    }

    pub fn restore_fallback_vod(&self) {
        if let Some(dir) = &self.config.fallback_cache_dir { self.restore_existing_vod(&dir.join("vod"), false); }
    }

    fn restore_existing_vod(&self, root: &Path, prune: bool) {
        let discard = |d: &Path, key: Option<&str>, reason: &str| { if prune { let _ = cache_audit::remove(&self.config, key, reason, d, true); } };
        let Ok(entries) = std::fs::read_dir(root) else { return };
        let mut restored = 0usize;
        for dir in entries.flatten().map(|e| e.path()).filter(|p| p.is_dir()) {
            let meta = std::fs::read_to_string(dir.join("session.json")).ok().and_then(|t| serde_json::from_str::<VodSessionMeta>(&t).ok());
            let Some(meta) = meta.filter(|m| m.v == 3 && !m.id.is_empty()) else { discard(&dir, None, "missing or invalid VOD metadata at startup"); continue; };
            if self.vod_sessions.get(&meta.id).is_some_and(|s| s.dir.is_dir()) { continue; }
            let Ok(manifest) = VodManifest::load(&dir) else {
                discard(&dir, Some(&meta.id), "missing or incomplete VOD assets at startup");
                continue;
            };
            self.vod_sessions.insert(meta.id.clone(), VodPackage {
                id: meta.id, manifest: Some(Arc::new(manifest)), needs_rebuild: false, bytes: package_size(&dir), dir, info_hash: meta.info_hash, file_index: meta.file_index,
                complete: true, failed: false, episode_title_verified: meta.episode_title_verified,
                cancel: watch::channel(false).0,
            });
            restored += 1;
        }
        if restored > 0 { info!("restored {restored} existing VOD HLS package(s)"); }
    }

    pub fn is_vod_ready(&self, id: &str, info_hash: &str, file_index: i32) -> bool {
        self.vod_sessions.get(id).is_some_and(|s| s.complete && !s.failed && s.info_hash == info_hash && s.file_index == file_index && s.manifest.is_some() && intact_media_file(&s.dir.join("index.m3u8")))
    }
    pub fn local_vod_bytes(&self) -> u64 {
        self.vod_sessions.iter().filter(|p| p.complete && p.dir.starts_with(&self.vod_root))
            .fold(0u64, |total, p| total.saturating_add(p.bytes))
    }
    pub fn vod_dir(&self, id: &str) -> Option<PathBuf> { self.vod_sessions.get(id).map(|s| s.dir.clone()) }
    pub(crate) fn vod_file(&self, id: &str, rel: &str) -> Option<(PathBuf, Arc<VodManifest>)> {
        let e = self.vod_sessions.get(id).filter(|e| e.complete && !e.failed)?;
        let files = e.manifest.as_ref().filter(|m| m.files.contains(Path::new(rel)))?;
        Some((e.dir.join(rel), files.clone()))
    }

    pub(crate) fn invalid_vods(&self) -> Vec<(String, Arc<VodManifest>)> {
        let snapshots: Vec<_> = self.vod_sessions.iter().filter_map(|e| {
            Some((e.id.clone(), e.dir.clone(), e.manifest.as_ref()?.clone()))
        }).collect();
        snapshots.into_iter().filter_map(|(id, dir, manifest)| {
            (!manifest.intact(&dir)).then_some((id, manifest))
        }).collect()
    }

    pub(crate) fn invalidate_vod(&self, id: &str, manifest: &Arc<VodManifest>) -> bool {
        let Some(mut current) = self.vod_sessions.get_mut(id) else { return false };
        if !current.complete || !current.manifest.as_ref().is_some_and(|m| Arc::ptr_eq(m, manifest)) { return false; }
        // Deindex rather than unlink. A request holding a previous file descriptor can finish.
        current.manifest = None;
        current.complete = false;
        current.needs_rebuild = true;
        true
    }

    /// A package still being built is cancelled and its builder removes the directory once ffmpeg has exited.
    pub fn drop_vod(&self, id: &str, reason: &str) {
        if let Some(pkg) = self.vod_sessions.get(id) {
            if cache_audit::record(&self.config, "vod_drop_requested", Some(id), reason, serde_json::json!({"path": pkg.dir})).is_err() { return; }
        }
        if let Some((_, pkg)) = self.vod_sessions.remove(id) {
            let _ = pkg.cancel.send(true);
            if (pkg.complete || pkg.failed || pkg.needs_rebuild) && pkg.dir.starts_with(&self.vod_root) {
                crate::db::blocking(|| { let _ = cache_audit::remove(&self.config, Some(id), reason, &pkg.dir, true); });
            }
        }
    }
    pub fn is_live_ready(&self, id: &str, info_hash: &str, file_index: i32) -> bool {
        self.live_sessions.get(id).is_some_and(|s| s.info_hash == info_hash && s.file_index == file_index && s.is_ready())
    }
    pub fn live_file(&self, id: &str, rel: &str) -> Option<PathBuf> {
        let s = self.live_sessions.get(id)?;
        s.touch();
        let full = s.dir.join(rel);
        (full.starts_with(&s.dir) && full.is_file()).then_some(full)
    }
    pub fn drop_live(&self, id: &str) {
        if let Some((_, s)) = self.live_sessions.remove(id) {
            let _ = s.cancel.send(true);
            // If ffmpeg is still running, its task removes the directory after the process exits.
            if s.exited.load(AtomicOrdering::SeqCst) { crate::db::blocking(|| { let _ = std::fs::remove_dir_all(&s.dir); }); }
        }
    }

    /// Stops every ffmpeg job and waits briefly for them to exit and clean up.
    pub async fn shutdown(&self, grace: Duration) {
        let live: Vec<_> = self.live_sessions.iter().map(|e| (e.key().clone(), e.exited.clone())).collect();
        for (id, _) in &live { self.drop_live(id); }
        for e in self.vod_sessions.iter().filter(|e| !e.complete && !e.failed) { let _ = e.cancel.send(true); }
        let deadline = tokio::time::Instant::now() + grace;
        while tokio::time::Instant::now() < deadline
            && (live.iter().any(|(_, x)| !x.load(AtomicOrdering::SeqCst)) || self.vod_sessions.iter().any(|e| !e.complete && !e.failed))
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    pub fn sweep_live(&self) {
        let stale: Vec<String> = self.live_sessions.iter()
            .filter(|e| e.idle_secs() > 900 || (e.failed.load(AtomicOrdering::Relaxed) && e.idle_secs() > 60))
            .map(|e| e.key().clone()).collect();
        for id in stale { self.drop_live(&id); }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn ensure_live(
        &self, record_id: &str, imdb_id: &str, info_hash: &str, file_index: i32,
        source_path: &Path, file_offset: i64, total_bytes: i64, torrent: TorrentClient,
    ) {
        if let Some(s) = self.live_sessions.get(record_id) {
            if s.info_hash == info_hash && s.file_index == file_index && !s.failed.load(AtomicOrdering::Relaxed) { s.touch(); return; }
        }
        self.drop_live(record_id);
        let gen = self.session_gen.fetch_add(1, AtomicOrdering::Relaxed);
        let unique = |root: &Path| { let d = vod_hash_dir(root, record_id); d.with_file_name(format!("{}-{gen}", d.file_name().and_then(|n| n.to_str()).unwrap_or("live"))) };
        let dir = unique(&self.live_root);
        if std::fs::create_dir_all(&dir).is_err() { return; }

        let (cancel_tx, mut cancel_rx) = watch::channel(false);
        let (complete, failed, exited) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)));
        self.live_sessions.insert(record_id.into(), LiveSession {
            dir: dir.clone(), info_hash: info_hash.into(), file_index, renditions: None,
            complete: complete.clone(), failed: failed.clone(), exited: exited.clone(),
            last_access: Arc::new(std::sync::Mutex::new(Instant::now())), cancel: cancel_tx,
        });

        let overflow_dir = unique(&self.live_overflow_root);
        let (mgr, rid, imdb, hash, src) = (self.clone(), record_id.to_string(), imdb_id.to_string(), info_hash.to_string(), source_path.to_path_buf());
        tokio::spawn(async move {
            let mut cleanup = LiveCleanup { dirs: vec![dir.clone()], exited: exited.clone(), cancel: cancel_rx.clone() };
            let mark_fail = || { failed.store(true, AtomicOrdering::Relaxed); exited.store(true, AtomicOrdering::Relaxed); };
            let seekable = src.extension().and_then(|e| e.to_str()).is_some_and(|e| matches!(e.to_ascii_lowercase().as_str(), "mp4" | "m4v" | "mov"));
            let internal_url = format!("http://127.0.0.1:{}/internal-source/{}", mgr.config.port, crate::http_api::b64_url(&rid));
            let src_str = src.to_string_lossy();
            let probe = match probe_input(if seekable { &internal_url } else { &src_str }, true).await {
                Ok(p) => p,
                Err(e) => { warn!("live HLS probe failed for {rid}: {e}"); mark_fail(); return; }
            };
            if *cancel_rx.borrow() { return; }

            let mut dir = dir;
            let use_overflow = probe.duration_secs > 2700.0;
            if use_overflow {
                if std::fs::create_dir_all(&overflow_dir).is_ok() {
                    cleanup.dirs.push(overflow_dir.clone());
                    let _ = std::fs::remove_dir_all(&dir);
                    dir = overflow_dir;
                }
            }
            let renditions = (probe.audio_tracks.len() > 1).then(|| (0..probe.audio_tracks.len()).map(|i| format!("a{i}")).collect::<Vec<_>>());
            if let Some(mut e) = mgr.live_sessions.get_mut(&rid) { e.dir = dir.clone(); e.renditions = renditions.clone(); }

            let mut args: Vec<String> = ["-v", "error", "-nostdin", "-y", "-probesize", "2000000", "-analyzeduration", "2000000", "-i"].map(String::from).to_vec();
            args.push(if seekable { internal_url } else { "pipe:0".into() });
            if append_hls_outputs(&mut args, &probe, &dir, renditions.as_deref(), false, "4", "event", mgr.config.policy.tv_always_hls).is_err() { mark_fail(); return; }
            if renditions.is_some() {
                let master = build_master_playlist(&probe.audio_tracks, &[], 8_000_000, mgr.config.policy.required_audio.get(&imdb).map(String::as_str), mgr.config.policy.tv_always_hls, true, hls_output_resolution(&probe));
                let _ = std::fs::write(dir.join("index.m3u8"), master);
            }
            info!("live HLS starting in {} for {rid} ({}, {} audio, {})",
                if use_overflow { "disk" } else { "tmpfs" }, if probe.video_copy_compatible() { "copy" } else { "x264" },
                probe.audio_tracks.len(), if seekable { "http-range" } else { "pipe" });

            let mut child = match Command::new("ffmpeg").args(&args)
                .stdin(if seekable { Stdio::null() } else { Stdio::piped() })
                .stdout(Stdio::null()).stderr(Stdio::piped()).kill_on_drop(true).spawn()
            {
                Ok(c) => c,
                Err(e) => { warn!("live HLS spawn failed for {rid}: {e}"); mark_fail(); return; }
            };
            let stderr_task = child.stderr.take().map(|stderr| tokio::spawn(async move {
                let (mut lines, mut tail) = (BufReader::new(stderr).lines(), VecDeque::with_capacity(8));
                while let Ok(Some(line)) = lines.next_line().await { if tail.len() >= 8 { tail.pop_front(); } tail.push_back(line); }
                tail.into_iter().collect::<Vec<_>>().join(" | ")
            }));
            let feed_ok = Arc::new(AtomicBool::new(true));
            let feeder = child.stdin.take().map(|stdin| spawn_pipe_feeder(stdin, src, torrent, hash, file_index, file_offset, total_bytes, feed_ok.clone(), cancel_rx.clone()));
            let status = tokio::select! {
                res = child.wait() => res.ok(),
                _ = cancel_rx.changed() => { let _ = child.kill().await; None }
            };
            if let Some(f) = feeder { f.abort(); }
            let stderr_tail = match stderr_task {
                Some(t) => tokio::time::timeout(Duration::from_secs(2), t).await.ok().and_then(|r| r.ok()).unwrap_or_default(),
                None => String::new(),
            };
            let ok = status.is_some_and(|s| s.success()) && feed_ok.load(AtomicOrdering::Relaxed);
            complete.store(ok, AtomicOrdering::Relaxed);
            if ok { info!("live HLS {rid} finished cleanly"); } else {
                failed.store(true, AtomicOrdering::Relaxed);
                if !*cancel_rx.borrow() { warn!("live HLS {rid} stopped (status={:?}, feed_ok={}, stderr={stderr_tail})", status.and_then(|s| s.code()), feed_ok.load(AtomicOrdering::Relaxed)); }
            }
            exited.store(true, AtomicOrdering::SeqCst);
            drop(cleanup);
        });
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn ensure_vod<G: Send>(
        &self, record_id: &str, imdb_id: &str, info_hash: &str, file_index: i32,
        source_path: &Path, urgent: bool, episode_title_verified: bool, exclusive: impl FnOnce() -> Option<G> + Send,
    ) -> Result<()> {
        if let Some(s) = self.vod_sessions.get(record_id) {
            if s.info_hash == info_hash && s.file_index == file_index && !s.failed && !s.needs_rebuild {
                return if s.complete { Ok(()) } else { Err(anyhow!("packaging already in progress")) };
            }
        }
        let dir = vod_hash_dir(&self.vod_root, record_id);
        let (cancel_tx, mut cancel_rx) = watch::channel(false);
        self.vod_sessions.insert(record_id.into(), VodPackage {
            id: record_id.into(), dir: dir.clone(), info_hash: info_hash.into(), file_index,
            manifest: None, needs_rebuild: false, bytes: 0, complete: false, failed: false, episode_title_verified, cancel: cancel_tx,
        });
        let permit = tokio::select! {
            p = self.vod_sem.acquire() => p.map_err(|_| anyhow!("packager semaphore closed")),
            _ = cancelled(&mut cancel_rx) => Err(anyhow!("packaging cancelled")),
        };
        let owns_output = AtomicBool::new(false);
        let result = match permit {
            Ok(_permit) => self.build_vod_inner(record_id, imdb_id, info_hash, file_index, source_path, &dir, urgent, episode_title_verified, &mut cancel_rx, &owns_output, exclusive).await,
            Err(e) => Err(e),
        };
        match result {
            Ok(manifest) => {
                let bytes = crate::db::blocking(|| package_size(&dir));
                match self.vod_sessions.get_mut(record_id) {
                    Some(mut s) => { s.bytes = bytes; s.manifest = Some(Arc::new(manifest)); s.complete = true; Ok(()) }
                    None => Err(anyhow!("packaging cancelled")),
                }
            },
            Err(e) => {
                let busy = e.is::<VodPlaybackBusy>();
                if !busy { warn!("VOD HLS packaging failed for {record_id}: {e}"); }
                // A failed probe or deferred rebuild has not taken ownership of
                // the canonical output; in particular it may still be leased.
                if owns_output.load(AtomicOrdering::Relaxed) {
                    crate::db::blocking(|| { let _ = cache_audit::remove(&self.config, Some(record_id), "VOD packaging failed", &dir, true); });
                }
                if let Some(mut s) = self.vod_sessions.get_mut(record_id) {
                    s.needs_rebuild = busy;
                    s.failed = !busy;
                }
                Err(e)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn build_vod_inner<G: Send>(
        &self, record_id: &str, imdb_id: &str, info_hash: &str, file_index: i32,
        source_path: &Path, dir: &Path, urgent: bool, episode_title_verified: bool,
        cancel: &mut watch::Receiver<bool>, owns_output: &AtomicBool, exclusive: impl FnOnce() -> Option<G> + Send,
    ) -> Result<VodManifest> {
        let started = Instant::now();
        let source_str = source_path.to_string_lossy().into_owned();
        let probe = tokio::select! {
            p = probe_input(&source_str, false) => p?,
            _ = cancelled(cancel) => return Err(anyhow!("packaging cancelled")),
        };
        crate::db::blocking(|| -> Result<()> {
            let _exclusive = exclusive().ok_or(VodPlaybackBusy)?;
            cache_audit::remove(&self.config, Some(record_id), "rebuilding VOD package", dir, true)?;
            std::fs::create_dir_all(dir)?;
            owns_output.store(true, AtomicOrdering::Relaxed);
            Ok(())
        })?;

        let renditions = (probe.audio_tracks.len() > 1 || !probe.subtitle_tracks.is_empty()).then(|| {
            (0..probe.audio_tracks.len()).map(|i| format!("a{i}")).chain((0..probe.subtitle_tracks.len()).map(|i| format!("s{i}"))).collect::<Vec<_>>()
        });
        let mut args: Vec<String> = ["-v", "error", "-nostdin", "-y", "-i"].map(String::from).to_vec();
        args.push(source_path.to_string_lossy().into_owned());
        crate::db::blocking(|| append_hls_outputs(&mut args, &probe, dir, renditions.as_deref(), true, "6", "vod", self.config.policy.tv_always_hls))?;

        let mut cmd = if urgent { let mut c = Command::new("ffmpeg"); c.args(&args); c }
            else { let mut c = Command::new("nice"); c.args(["-n", "12", "ffmpeg"]).args(&args); c };
        let mut child = cmd.stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::piped()).kill_on_drop(true).spawn()?;
        let stderr_task = child.stderr.take().map(|stderr| tokio::spawn(async move {
            let (mut lines, mut last) = (BufReader::new(stderr).lines(), String::new());
            while let Ok(Some(line)) = lines.next_line().await { if !line.trim().is_empty() { last = line; } }
            last
        }));
        let status = tokio::select! {
            r = tokio::time::timeout(Duration::from_secs(600), child.wait()) => match r {
                Ok(status) => status?,
                Err(_) => { let _ = child.kill().await; return Err(anyhow!("ffmpeg VOD packaging timed out")); }
            },
            _ = cancelled(cancel) => { let _ = child.kill().await; return Err(anyhow!("packaging cancelled")); }
        };
        let last_err = match stderr_task { Some(t) => t.await.unwrap_or_default(), None => String::new() };
        if !status.success() {
            return Err(anyhow!("HLS packaging failed: {}", if last_err.is_empty() { "ffmpeg error" } else { last_err.as_str() }));
        }
        let policy = &self.config.policy;
        let manifest = crate::db::blocking(|| -> Result<VodManifest> {
            let v_playlist = dir.join(if renditions.is_some() { "v/index.m3u8" } else { "index.m3u8" });
            let v_text = std::fs::read_to_string(&v_playlist)?;
            if !v_text.contains("#EXT-X-ENDLIST") || !v_text.contains("#EXTINF:") { return Err(anyhow!("incomplete HLS playlist produced")); }
            let dur = parse_playlist_duration(&v_playlist);
            if renditions.is_some() {
                write_subtitle_playlists(dir, &probe.subtitle_tracks, dur, imdb_id, policy)?;
                let bytes = dir_size_bytes(&dir.join("v")) + dir_size_bytes(&dir.join("a0"));
                let bw = ((8.0 * bytes as f64 / dur.max(1.0)) * 1.2).ceil().max(1.0) as u64;
                let master = build_master_playlist(&probe.audio_tracks, &probe.subtitle_tracks, bw, policy.required_audio.get(imdb_id).map(String::as_str), policy.tv_always_hls, false, hls_output_resolution(&probe));
                std::fs::write(dir.join("index.m3u8"), master)?;
            }
            let manifest = VodManifest::load(dir)?;
            let meta = VodSessionMeta {
                id: record_id.into(), info_hash: info_hash.into(), file_index, started_at: crate::db::now_ms(),
                renditions: renditions.clone(), audio_default: policy.required_audio.get(imdb_id).cloned(),
                tv_video_compatible: true, duration_secs: dur, episode_title_verified, v: 3,
            };
            let tmp = dir.join("session.json.tmp");
            std::fs::write(&tmp, serde_json::to_string(&meta)?)?;
            std::fs::rename(&tmp, dir.join("session.json"))?;
            Ok(manifest)
        })?;
        info!("VOD HLS ready for {record_id} ({}, {} audio, {} subs) in {:.1}s",
            if probe.video_copy_compatible() { "copy" } else { "x264" }, probe.audio_tracks.len(), probe.subtitle_tracks.len(), started.elapsed().as_secs_f64());
        Ok(manifest)
    }
}

/// Resolves once cancellation is requested; stays pending if the sender went away without cancelling.
async fn cancelled(rx: &mut watch::Receiver<bool>) {
    if rx.wait_for(|c| *c).await.is_err() { std::future::pending::<()>().await; }
}

/// Removes a live session's directories after its ffmpeg task ends, but only if the session was cancelled.
struct LiveCleanup { dirs: Vec<PathBuf>, exited: Arc<AtomicBool>, cancel: watch::Receiver<bool> }

impl Drop for LiveCleanup {
    fn drop(&mut self) {
        self.exited.store(true, AtomicOrdering::SeqCst);
        if *self.cancel.borrow() { for d in &self.dirs { let _ = std::fs::remove_dir_all(d); } }
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_pipe_feeder(
    mut stdin: tokio::process::ChildStdin, src: PathBuf, torrent: TorrentClient, hash: String,
    file_index: i32, file_offset: i64, total_bytes: i64, feed_ok: Arc<AtomicBool>,
    mut cancel: tokio::sync::watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let Ok(mut file) = tokio::fs::File::open(&src).await else { feed_ok.store(false, AtomicOrdering::Relaxed); return; };
        let (mut buf, mut offset, mut prio_at) = (vec![0u8; 256 * 1024], 0i64, -10_000_000i64);
        while offset < total_bytes && !*cancel.borrow() {
            if offset - prio_at >= 4 * 1024 * 1024 {
                let _ = torrent.set_window(&hash, file_index, offset, 32 * 1024 * 1024).await;
                prio_at = offset;
            }
            let avail = wait_for_byte_range(&torrent, &hash, file_index, file_offset, total_bytes, offset, Duration::from_secs(180), &mut cancel).await;
            if avail < offset || file.seek(std::io::SeekFrom::Start(offset as u64)).await.is_err() {
                feed_ok.store(false, AtomicOrdering::Relaxed);
                return;
            }
            let want = (buf.len() as i64).min(total_bytes - offset).min(avail - offset + 1) as usize;
            match file.read(&mut buf[..want]).await {
                Ok(n) if n > 0 => { if stdin.write_all(&buf[..n]).await.is_err() { return; } offset += n as i64; }
                _ => { feed_ok.store(false, AtomicOrdering::Relaxed); return; }
            }
        }
        let _ = stdin.shutdown().await;
    })
}

#[allow(clippy::too_many_arguments)]
pub async fn wait_for_byte_range(
    torrent: &TorrentClient, info_hash: &str, file_index: i32, file_offset: i64, file_len: i64,
    offset: i64, max_wait: Duration, cancel: &mut tokio::sync::watch::Receiver<bool>,
) -> i64 {
    let end = torrent.available_end(info_hash, file_offset, file_len, offset);
    if end >= offset { return end; }
    let _ = torrent.set_window(info_hash, file_index, offset, 32 * 1024 * 1024).await;
    let deadline = tokio::time::Instant::now() + max_wait;
    let mut watcher = torrent.piece_watcher(info_hash);
    loop {
        let cur = torrent.available_end(info_hash, file_offset, file_len, offset);
        if cur >= offset { return cur; }
        let now = tokio::time::Instant::now();
        if now >= deadline || *cancel.borrow() { return -1; }
        let rem = (deadline - now).min(Duration::from_millis(500));
        let wait_piece = async {
            if let Some(rx) = watcher.as_mut() { let _ = rx.changed().await; } else { std::future::pending::<()>().await; }
        };
        tokio::select! {
            _ = wait_piece => {}
            _ = cancel.changed() => return -1,
            _ = tokio::time::sleep(rem) => {
                let _ = torrent.get_status(info_hash, true).await;
                if watcher.is_none() { watcher = torrent.piece_watcher(info_hash); }
            }
        }
    }
}

fn parse_playlist_duration(path: &Path) -> f64 {
    let sum: f64 = std::fs::read_to_string(path).unwrap_or_default().lines()
        .filter_map(|l| l.strip_prefix("#EXTINF:")?.trim_end_matches(',').parse::<f64>().ok()).sum();
    if sum > 0.0 { sum } else { 1.0 }
}

fn dir_size_bytes(dir: &Path) -> u64 {
    std::fs::read_dir(dir).ok().map_or(0, |it| it.flatten().filter_map(|e| e.metadata().ok()).map(|m| m.len()).sum())
}

fn write_subtitle_playlists(root: &Path, subs: &[SubtitleTrack], duration: f64, imdb_id: &str, policy: &Policy) -> Result<()> {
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
                vtt = format!("WEBVTT\nX-TIMESTAMP-MAP=MPEGTS:0,LOCAL:00:00:00.000\n{}", &vtt[pos + 1..]);
            }
        }
        std::fs::write(&vtt_path, vtt)?;
        std::fs::write(sdir.join("index.m3u8"), format!(
            "#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-TARGETDURATION:{}\n#EXT-X-MEDIA-SEQUENCE:0\n#EXT-X-PLAYLIST-TYPE:VOD\n#EXTINF:{duration:.3},\nfull.vtt\n#EXT-X-ENDLIST\n",
            duration.ceil() as u64
        ))?;
    }
    Ok(())
}

fn build_master_playlist(
    audio: &[AudioTrack], subs: &[SubtitleTrack], bandwidth: u64,
    required_audio: Option<&str>, tv_always_hls: bool, live_start: bool, resolution: Option<(i32, i32)>,
) -> String {
    let tags: Vec<Option<&str>> = audio.iter().map(audio_track_language).collect();
    let default_idx = tags.iter().position(|t| *t == Some(required_audio.unwrap_or("en"))).unwrap_or(0);
    let mut lines = vec!["#EXTM3U".into(), "#EXT-X-VERSION:7".into(), "#EXT-X-INDEPENDENT-SEGMENTS".into()];
    if live_start { lines.push("#EXT-X-START:TIME-OFFSET=0,PRECISE=YES".into()); }

    for (i, t) in audio.iter().enumerate() {
        let name = language_name(tags[i]).map(str::to_string).or_else(|| t.title.clone()).unwrap_or_else(|| format!("Audio {}", i + 1)).replace('"', "'");
        let lang = tags[i].map(|l| format!(",LANGUAGE=\"{l}\"")).unwrap_or_default();
        let def = if i == default_idx { "YES" } else { "NO" };
        lines.push(format!("#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"aud\",NAME=\"{name}\"{lang},DEFAULT={def},AUTOSELECT=YES,CHANNELS=\"{}\",URI=\"a{i}/index.m3u8\"", hls_audio_channels(t, tv_always_hls)));
    }
    for (i, s) in subs.iter().enumerate() {
        let tag = s.language.as_deref().and_then(language_tag);
        let base = language_name(tag).map(str::to_string).or_else(|| s.title.clone()).unwrap_or_else(|| format!("Subtitles {}", i + 1));
        let name = match &s.title {
            Some(t) if subs.len() > 1 && !t.eq_ignore_ascii_case(&base) => format!("{base} ({t})"),
            _ => base,
        }.replace('"', "'");
        let lang = tag.map(|l| format!(",LANGUAGE=\"{l}\"")).unwrap_or_default();
        let is_cc = s.hearing_impaired || s.title.as_deref().is_some_and(|t| { let l = t.to_ascii_lowercase(); l.contains("cc") || l.contains("sdh") });
        let chars = if is_cc { ",CHARACTERISTICS=\"public.accessibility.transcribes-spoken-dialog,public.accessibility.describes-music-and-sound\"" } else { "" };
        lines.push(format!("#EXT-X-MEDIA:TYPE=SUBTITLES,GROUP-ID=\"subs\",NAME=\"{name}\"{lang},DEFAULT=NO,AUTOSELECT=YES,FORCED=NO{chars},URI=\"s{i}/index.m3u8\""));
    }
    let sub_ref = if subs.is_empty() { "" } else { ",SUBTITLES=\"subs\"" };
    let res = resolution.map(|(w, h)| format!(",RESOLUTION={w}x{h}")).unwrap_or_default();
    lines.push(format!("#EXT-X-STREAM-INF:BANDWIDTH={bandwidth}{res},AUDIO=\"aud\"{sub_ref}"));
    lines.push("v/index.m3u8".into());
    lines.push(String::new());
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn probe(codec: &str, pix: &str, w: i32, h: i32) -> MediaProbe {
        MediaProbe {
            duration_secs: 10.0, video_codec: codec.into(), video_pix_fmt: pix.into(), video_width: w, video_height: h,
            audio_tracks: vec![], subtitle_tracks: vec![],
        }
    }

    #[test]
    fn x264_forces_keyframes_on_segment_boundaries() {
        let args = hls_video_args(&probe("h264", "yuv420p10le", 1920, 1080), "6");
        let i = args.iter().position(|a| a == "-force_key_frames").expect("keyframe flag");
        assert_eq!(args[i + 1], "expr:gte(t,n_forced*6)");
        assert!(args.windows(2).any(|w| w == ["-sc_threshold", "0"]));
        assert!(!hls_video_args(&probe("h264", "yuv420p", 1920, 1080), "6").iter().any(|a| a == "-force_key_frames"));
    }

    #[test]
    fn master_playlist_reports_known_resolution_only() {
        let audio = vec![AudioTrack { codec_name: "aac".into(), profile: Some("LC".into()), channels: 2, sample_rate: 48000, language: Some("eng".into()), title: None }];
        let with = build_master_playlist(&audio, &[], 1_000_000, None, true, false, Some((1280, 720)));
        assert!(with.contains("#EXT-X-STREAM-INF:BANDWIDTH=1000000,RESOLUTION=1280x720,AUDIO=\"aud\""));
        let without = build_master_playlist(&audio, &[], 1_000_000, None, true, false, None);
        assert!(!without.contains("RESOLUTION"));
    }

    #[test]
    fn output_resolution_matches_even_scaled_x264() {
        assert_eq!(hls_output_resolution(&probe("h264", "yuv420p10le", 1281, 721)), Some((1280, 720)));
        assert_eq!(hls_output_resolution(&probe("h264", "yuv420p", 1920, 1080)), Some((1920, 1080)));
        assert_eq!(hls_output_resolution(&probe("h264", "yuv420p", 0, 0)), None);
    }

    #[test]
    fn live_cleanup_removes_dirs_only_when_cancelled() {
        let base = std::env::temp_dir().join(format!("streamd-live-cleanup-{}", std::process::id()));
        let (keep, gone) = (base.join("keep"), base.join("gone"));
        std::fs::create_dir_all(&keep).unwrap();
        std::fs::create_dir_all(&gone).unwrap();
        let exited = Arc::new(AtomicBool::new(false));
        let (tx, rx) = watch::channel(false);
        drop(LiveCleanup { dirs: vec![keep.clone()], exited: exited.clone(), cancel: rx.clone() });
        assert!(keep.is_dir() && exited.load(AtomicOrdering::SeqCst));
        tx.send(true).unwrap();
        drop(LiveCleanup { dirs: vec![gone.clone()], exited, cancel: rx });
        assert!(!gone.exists());
        let _ = std::fs::remove_dir_all(&base);
    }
}
