use regex::Regex;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProviderConfig {
    pub name: String,
    pub url: String,
    #[serde(default)]
    pub headers: HashMap<String, String>,
    #[serde(default)]
    pub types: Option<Vec<String>>,
    #[serde(default, rename = "idPrefixes")]
    pub id_prefixes: Option<Vec<String>>,
    #[serde(default, rename = "timeoutMs")]
    pub timeout_ms: Option<u64>,
    #[serde(default, rename = "allowUnknownSeeders")]
    pub allow_unknown_seeders: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SubtitleRuleToml {
    pub show_id: String,
    pub lang: String,
    pub pattern: String,
    pub replace: String,
}

#[derive(Debug, Clone)]
pub struct CompiledSubtitleRule {
    pub show_id: String,
    pub lang: String,
    pub regex: Regex,
    pub replace: String,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct PolicyToml {
    #[serde(default)]
    audio: AudioPolicyToml,
    #[serde(default)]
    releases: ReleasesPolicyToml,
    #[serde(default)]
    subtitles: SubtitlesPolicyToml,
    #[serde(default)]
    cache: CachePolicyToml,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct AudioPolicyToml {
    #[serde(default)]
    required: HashMap<String, String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct ReleasesPolicyToml {
    #[serde(default)]
    avoid: HashMap<String, String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct SubtitlesPolicyToml {
    #[serde(default)]
    rules: Vec<SubtitleRuleToml>,
}

#[derive(Debug, Clone, Deserialize)]
struct CachePolicyToml {
    #[serde(default = "default_max_gb")]
    max_gb: u64,
    #[serde(default = "default_min_free_gb")]
    min_free_gb: u64,
    #[serde(default = "default_retention_days")]
    retention_days: u64,
    #[serde(default = "default_search_catalog_hours")]
    search_ttl_catalog_hours: u64,
    #[serde(default = "default_search_recent_min")]
    search_ttl_recent_minutes: u64,
    #[serde(default = "default_vod_parallel")]
    vod_parallel: usize,
    #[serde(default = "default_startup_mb")]
    startup_buffer_mb: u64,
    #[serde(default = "default_true")]
    tv_always_hls: bool,
    #[serde(default = "default_true")]
    single_copy: bool,
}

impl Default for CachePolicyToml {
    fn default() -> Self {
        Self {
            max_gb: default_max_gb(),
            min_free_gb: default_min_free_gb(),
            retention_days: default_retention_days(),
            search_ttl_catalog_hours: default_search_catalog_hours(),
            search_ttl_recent_minutes: default_search_recent_min(),
            vod_parallel: default_vod_parallel(),
            startup_buffer_mb: default_startup_mb(),
            tv_always_hls: true,
            single_copy: true,
        }
    }
}

fn default_max_gb() -> u64 { 200 }
fn default_min_free_gb() -> u64 { 50 }
fn default_retention_days() -> u64 { 14 }
fn default_search_catalog_hours() -> u64 { 12 }
fn default_search_recent_min() -> u64 { 30 }
fn default_vod_parallel() -> usize { 2 }
fn default_startup_mb() -> u64 { 8 }
fn default_true() -> bool { true }

#[derive(Debug, Clone)]
pub struct Policy {
    pub required_audio: HashMap<String, String>,
    pub avoid_releases: HashMap<String, Regex>,
    pub subtitle_rules: Vec<CompiledSubtitleRule>,
    pub max_bytes: u64,
    pub min_free_bytes: u64,
    pub retention_secs: u64,
    pub search_ttl_catalog_secs: u64,
    pub search_ttl_recent_secs: u64,
    pub vod_parallel: usize,
    pub startup_buffer_bytes: u64,
    pub tv_always_hls: bool,
    pub single_copy: bool,
}

#[derive(Debug, Clone)]
pub struct Config {
    pub host: String,
    pub port: u16,
    pub public_host: String,
    pub tailnet_port: u16,
    pub tailnet_base: Option<String>,
    pub public_port: u16,
    pub public_bind: String,
    pub public_url: String,
    pub public_token: String,
    pub cache_dir: PathBuf,
    pub fallback_cache_dir: Option<PathBuf>,
    pub release: Option<String>,
    pub routing_file: Option<PathBuf>,
    pub state_dir: PathBuf,
    pub live_dir: PathBuf,
    pub media_dir: PathBuf,
    pub channels_file: PathBuf,
    pub policy_file: PathBuf,
    pub torrentd_sock: PathBuf,
    pub cinemeta_url: String,
    pub knaben_url: String,
    pub knaben_enabled: bool,
    pub knaben_max: usize,
    pub channels_tz: String,
    pub alert_ntfy_url: Option<String>,
    pub incident_webhook_url: Option<String>,
    pub aggregate: String,
    pub prefetch_enabled: bool,
    pub providers: Vec<ProviderConfig>,
    pub provider_timeout_ms: u64,
    pub provider_max_failures: u32,
    pub provider_cooldown_secs: u64,
    pub trackers: Vec<String>,
    pub min_seeders: u32,
    pub max_size_bytes: u64,
    pub prefer_playable: bool,
    pub prefer_small: bool,
    pub well_seeded: u32,
    pub away_max_resolution: u32,
    pub max_concurrent_downloads: usize,
    pub mylist_ahead: usize,
    pub metadata_timeout_secs: u64,
    pub fg_metadata_timeout_secs: u64,
    pub fg_race_candidates: usize,
    pub preparation_timeout_secs: u64,
    pub stream_list_wait_secs: u64,
    pub header_wait_secs: u64,
    pub stream_stall_timeout_secs: u64,
    pub stall_restart_secs: u64,
    pub fallback_max_attempts: usize,
    pub slow_grace_secs: u64,
    pub min_speed_bps: u64,
    pub policy: Policy,
}

fn env_str(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

fn env_u64(key: &str, default: u64) -> u64 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn env_u32(key: &str, default: u32) -> u32 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn default_providers() -> Vec<ProviderConfig> {
    vec![
        ProviderConfig {
            name: "Torrentio".into(),
            url: "https://torrentio.strem.fun/qualityfilter=4k,scr,cam,unknown%7Climit=10/manifest.json".into(),
            headers: HashMap::new(),
            types: Some(vec!["movie".into(), "series".into(), "anime".into()]),
            id_prefixes: Some(vec!["tt".into(), "kitsu".into()]),
            timeout_ms: Some(12000),
            allow_unknown_seeders: false,
        },
        ProviderConfig {
            name: "Comet".into(),
            url: "https://comet.feels.legal/manifest.json".into(),
            headers: HashMap::new(),
            types: Some(vec!["movie".into(), "series".into()]),
            id_prefixes: Some(vec!["tt".into(), "kitsu".into()]),
            timeout_ms: Some(12000),
            allow_unknown_seeders: false,
        },
    ]
}

fn parse_providers() -> Vec<ProviderConfig> {
    let raw = env_str("PROVIDERS", "");
    let trimmed = raw.trim();
    if trimmed.starts_with('[') {
        if let Ok(parsed) = serde_json::from_str::<Vec<ProviderConfig>>(trimmed) {
            if !parsed.is_empty() {
                return parsed;
            }
        }
    }
    default_providers()
}

fn load_policy(path: &Path) -> Policy {
    let parsed: PolicyToml = std::fs::read_to_string(path)
        .ok()
        .and_then(|s| toml::from_str(&s).ok())
        .unwrap_or_default();

    let mut avoid_releases = HashMap::new();
    for (show, pat) in parsed.releases.avoid {
        if let Ok(re) = Regex::new(&pat) {
            avoid_releases.insert(show, re);
        }
    }
    let mut subtitle_rules = Vec::new();
    for rule in parsed.subtitles.rules {
        if let Ok(re) = Regex::new(&rule.pattern) {
            subtitle_rules.push(CompiledSubtitleRule {
                show_id: rule.show_id,
                lang: rule.lang.to_lowercase(),
                regex: re,
                replace: rule.replace,
            });
        }
    }

    let max_gb = env_u64("CACHE_MAX_GB", parsed.cache.max_gb);
    let min_free_gb = env_u64("CACHE_MIN_FREE_GB", parsed.cache.min_free_gb);
    let retention_days = env_u64("CACHE_RETENTION_DAYS", parsed.cache.retention_days);
    let vod_parallel = env_u64("VOD_PARALLEL", parsed.cache.vod_parallel as u64).max(1) as usize;
    let startup_mb = env_u64("STARTUP_BUFFER_MB", parsed.cache.startup_buffer_mb);
    let tv_always_hls = env_str("TV_ALWAYS_HLS", if parsed.cache.tv_always_hls { "1" } else { "0" }) != "0";
    let single_copy = env_str("SINGLE_COPY", if parsed.cache.single_copy { "1" } else { "0" }) != "0";

    Policy {
        required_audio: parsed.audio.required,
        avoid_releases,
        subtitle_rules,
        max_bytes: max_gb * 1_000_000_000,
        min_free_bytes: min_free_gb * 1_000_000_000,
        retention_secs: retention_days * 86_400,
        search_ttl_catalog_secs: parsed.cache.search_ttl_catalog_hours * 3600,
        search_ttl_recent_secs: parsed.cache.search_ttl_recent_minutes * 60,
        vod_parallel,
        startup_buffer_bytes: startup_mb * 1024 * 1024,
        tv_always_hls,
        single_copy,
    }
}

impl Config {
    pub fn load() -> Self {
        let cache_dir = PathBuf::from(env_str("CACHE_DIR", "/home/bryce/stremio-cache"));
        let state_dir = PathBuf::from(env_str("STATE_DIR", "/state"));
        let live_dir = PathBuf::from(env_str("LIVE_DIR", "/tmp/live"));
        let media_dir = PathBuf::from(env_str("MEDIA_DIR", "/home/bryce/media"));
        let policy_file = PathBuf::from(env_str("POLICY_FILE", "/app/config/policy.toml"));
        let channels_file = PathBuf::from(env_str("CHANNELS_FILE", "/app/config/channels.json"));
        let torrentd_sock = PathBuf::from(env_str("TORRENTD_SOCK", "/run/videos/torrentd.sock"));

        let policy = load_policy(&policy_file);
        let trackers = env_str(
            "TRACKERS",
            "udp://tracker.opentrackr.org:1337/announce,udp://open.demonii.com:1337/announce,udp://open.stealth.si:80/announce,udp://tracker.torrent.eu.org:451/announce,udp://exodus.desync.com:6969/announce,udp://tracker.openbittorrent.com:6969/announce",
        )
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();

        let public_url = env_str("PUBLIC_URL", "").trim_end_matches('/').to_string();
        let tailnet_base = {
            let s = env_str("TAILNET_BASE", "").trim_end_matches('/').to_string();
            if s.is_empty() { None } else { Some(s) }
        };
        let alert_ntfy_url = {
            let s = env_str("ALERT_NTFY_URL", "");
            if s.is_empty() { None } else { Some(s) }
        };
        let incident_webhook_url = {
            let s = env_str("INCIDENT_WEBHOOK_URL", "");
            if s.is_empty() { None } else { Some(s) }
        };

        Self {
            host: env_str("HOST", "0.0.0.0"),
            port: env_u64("PORT", 7477) as u16,
            public_host: env_str("PUBLIC_HOST", "192.168.86.38"),
            tailnet_port: env_u64("TAILNET_PORT", 7480) as u16,
            tailnet_base,
            public_port: env_u64("PUBLIC_PORT", 7478) as u16,
            public_bind: env_str("PUBLIC_BIND", "0.0.0.0"),
            public_url,
            public_token: env_str("PUBLIC_TOKEN", ""),
            cache_dir,
            fallback_cache_dir: Some(env_str("FALLBACK_CACHE_DIR", ""))
                .filter(|s| !s.is_empty())
                .map(PathBuf::from),
            release: std::env::var("STREAMD_RELEASE").ok().filter(|release| {
                !release.is_empty() && release.bytes().all(|byte| byte.is_ascii_alphanumeric())
            }),
            routing_file: std::env::var_os("RELEASE_ROUTING_FILE").map(PathBuf::from),
            state_dir,
            live_dir,
            media_dir,
            channels_file,
            policy_file,
            torrentd_sock,
            cinemeta_url: env_str("CINEMETA_URL", "https://v3-cinemeta.strem.io")
                .trim_end_matches('/')
                .to_string(),
            knaben_url: env_str("KNABEN_URL", "https://api.knaben.org/v1"),
            knaben_enabled: env_str("KNABEN", "1") != "0",
            knaben_max: env_u64("KNABEN_MAX", 80) as usize,
            channels_tz: env_str("CHANNELS_TZ", "America/New_York"),
            alert_ntfy_url,
            incident_webhook_url,
            aggregate: env_str("AGGREGATE", "top").to_lowercase(),
            prefetch_enabled: env_str("PREFETCH", "1") != "0",
            providers: parse_providers(),
            provider_timeout_ms: env_u64("PROVIDER_TIMEOUT_MS", 12000),
            provider_max_failures: env_u32("PROVIDER_MAX_FAILURES", 5),
            provider_cooldown_secs: env_u64("PROVIDER_COOLDOWN_MIN", 30) * 60,
            trackers,
            min_seeders: env_u32("MIN_SEEDERS", 5),
            max_size_bytes: env_u64("MAX_SIZE_GB", 6) * 1_000_000_000,
            prefer_playable: env_str("PREFER_PLAYABLE", "1") == "1",
            prefer_small: env_str("PREFER_SMALL", "1") == "1",
            well_seeded: env_u32("WELL_SEEDED", 20),
            away_max_resolution: env_u32("AWAY_MAX_RESOLUTION", 1080),
            max_concurrent_downloads: env_u64("TORRENT_ACTIVE_DOWNLOADS", 3).max(1) as usize,
            mylist_ahead: env_u64("MYLIST_AHEAD", 2) as usize,
            metadata_timeout_secs: env_u64("METADATA_TIMEOUT_S", 35),
            fg_metadata_timeout_secs: env_u64("FG_METADATA_TIMEOUT_S", 15),
            fg_race_candidates: env_u64("RACE_FG_CANDIDATES", 3) as usize,
            preparation_timeout_secs: env_u64("PREPARATION_TIMEOUT_S", 45),
            stream_list_wait_secs: env_u64("STREAM_LIST_WAIT_S", 7),
            header_wait_secs: env_u64("HEADER_WAIT_S", 8),
            stream_stall_timeout_secs: env_u64("STREAM_STALL_TIMEOUT_S", 90),
            stall_restart_secs: env_u64("STALL_RESTART_S", 60),
            fallback_max_attempts: env_u64("FALLBACK_MAX_ATTEMPTS", 6) as usize,
            slow_grace_secs: env_u64("SLOW_GRACE_S", 45),
            min_speed_bps: env_u64("MIN_SPEED_KBPS", 150) * 1000,
            policy,
        }
    }

    pub fn is_current_release(&self) -> bool {
        let (Some(release), Some(file)) = (&self.release, &self.routing_file) else {
            return true;
        };
        std::fs::read(file)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
            .is_some_and(|routes| routes["active"].as_str() == Some(release))
    }

    pub fn lan_base(&self) -> String {
        format!("http://{}:{}", self.public_host, self.port)
    }

    pub fn valid_public_token(&self) -> bool {
        self.public_port > 0
            && !self.public_url.is_empty()
            && self.public_token.len() >= 24
            && self
                .public_token
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    }
}
