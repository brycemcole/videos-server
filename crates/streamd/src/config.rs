use regex::Regex;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderConfig {
    pub name: String,
    pub url: String,
    #[serde(default)]
    pub headers: HashMap<String, String>,
    #[serde(default)]
    pub types: Option<Vec<String>>,
    #[serde(default)]
    pub id_prefixes: Option<Vec<String>>,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    #[serde(default)]
    pub allow_unknown_seeders: bool,
}

#[derive(Debug, Clone, Deserialize)]
struct SubtitleRuleToml {
    show_id: String,
    lang: String,
    pattern: String,
    replace: String,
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
    audio: AudioToml,
    #[serde(default)]
    releases: ReleasesToml,
    #[serde(default)]
    subtitles: SubtitlesToml,
    #[serde(default)]
    cache: CacheToml,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct AudioToml { #[serde(default)] required: HashMap<String, String> }
#[derive(Debug, Clone, Default, Deserialize)]
struct ReleasesToml { #[serde(default)] avoid: HashMap<String, String> }
#[derive(Debug, Clone, Default, Deserialize)]
struct SubtitlesToml { #[serde(default)] rules: Vec<SubtitleRuleToml> }

#[derive(Debug, Clone, Default, Deserialize)]
struct CacheToml {
    max_gb: Option<u64>,
    min_free_gb: Option<u64>,
    retention_days: Option<u64>,
    search_ttl_catalog_hours: Option<u64>,
    search_ttl_recent_minutes: Option<u64>,
    vod_parallel: Option<usize>,
    tv_always_hls: Option<bool>,
    single_copy: Option<bool>,
}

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
    pub channels_file: PathBuf,
    pub torrentd_sock: PathBuf,
    pub cinemeta_url: String,
    pub knaben_url: String,
    pub knaben_enabled: bool,
    pub knaben_max: usize,
    pub channels_tz: String,
    pub alert_ntfy_url: Option<String>,
    pub incident_webhook_url: Option<String>,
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
    pub fallback_max_attempts: usize,
    pub slow_grace_secs: u64,
    pub min_speed_bps: u64,
    pub policy: Policy,
}

fn env_str(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

fn env_opt(key: &str) -> Option<String> {
    std::env::var(key).ok().filter(|s| !s.is_empty())
}

fn env_num<T: std::str::FromStr>(key: &str, default: T) -> T {
    std::env::var(key).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

fn parse_providers() -> Vec<ProviderConfig> {
    let raw = env_str("PROVIDERS", "");
    if let Ok(parsed) = serde_json::from_str::<Vec<ProviderConfig>>(raw.trim()) {
        if !parsed.is_empty() { return parsed; }
    }
    let mk = |name: &str, url: &str, types: &[&str]| ProviderConfig {
        name: name.into(), url: url.into(), headers: HashMap::new(),
        types: Some(types.iter().map(|s| (*s).into()).collect()),
        id_prefixes: Some(vec!["tt".into(), "kitsu".into()]),
        timeout_ms: Some(12000), allow_unknown_seeders: false,
    };
    vec![
        mk("Torrentio", "https://torrentio.strem.fun/qualityfilter=4k,scr,cam,unknown%7Climit=10/manifest.json", &["movie", "series", "anime"]),
        mk("Comet", "https://comet.feels.legal/manifest.json", &["movie", "series"]),
    ]
}

fn load_policy(path: &Path) -> Policy {
    let p: PolicyToml = std::fs::read_to_string(path).ok().and_then(|s| toml::from_str(&s).ok()).unwrap_or_default();
    let avoid_releases = p.releases.avoid.into_iter().filter_map(|(k, pat)| Some((k, Regex::new(&pat).ok()?))).collect();
    let subtitle_rules = p.subtitles.rules.into_iter().filter_map(|r| Some(CompiledSubtitleRule {
        show_id: r.show_id, lang: r.lang.to_lowercase(), regex: Regex::new(&r.pattern).ok()?, replace: r.replace,
    })).collect();
    let c = p.cache;
    let flag = |k: &str, def: bool| env_str(k, if def { "1" } else { "0" }) != "0";
    Policy {
        required_audio: p.audio.required,
        avoid_releases,
        subtitle_rules,
        max_bytes: env_num("CACHE_MAX_GB", c.max_gb.unwrap_or(200)) * 1_000_000_000,
        min_free_bytes: env_num("CACHE_MIN_FREE_GB", c.min_free_gb.unwrap_or(50)) * 1_000_000_000,
        retention_secs: env_num("CACHE_RETENTION_DAYS", c.retention_days.unwrap_or(14)) * 86_400,
        search_ttl_catalog_secs: c.search_ttl_catalog_hours.unwrap_or(12) * 3600,
        search_ttl_recent_secs: c.search_ttl_recent_minutes.unwrap_or(30) * 60,
        vod_parallel: env_num("VOD_PARALLEL", c.vod_parallel.unwrap_or(2)).max(1),
        tv_always_hls: flag("TV_ALWAYS_HLS", c.tv_always_hls.unwrap_or(true)),
        single_copy: flag("SINGLE_COPY", c.single_copy.unwrap_or(false)),
    }
}

impl Config {
    pub fn load() -> Self {
        let policy = load_policy(Path::new(&env_str("POLICY_FILE", "/app/config/policy.toml")));
        let trackers = env_str(
            "TRACKERS",
            "udp://tracker.opentrackr.org:1337/announce,udp://open.demonii.com:1337/announce,udp://open.stealth.si:80/announce,udp://tracker.torrent.eu.org:451/announce,udp://exodus.desync.com:6969/announce,udp://tracker.openbittorrent.com:6969/announce",
        ).split(',').map(str::trim).filter(|s| !s.is_empty()).map(str::to_string).collect();

        Self {
            host: env_str("HOST", "0.0.0.0"),
            port: env_num("PORT", 7477),
            public_host: env_str("PUBLIC_HOST", "192.168.86.38"),
            tailnet_port: env_num("TAILNET_PORT", 7480),
            tailnet_base: env_opt("TAILNET_BASE").map(|s| s.trim_end_matches('/').to_string()),
            public_port: env_num("PUBLIC_PORT", 7478),
            public_bind: env_str("PUBLIC_BIND", "0.0.0.0"),
            public_url: env_str("PUBLIC_URL", "").trim_end_matches('/').to_string(),
            public_token: env_str("PUBLIC_TOKEN", ""),
            cache_dir: env_str("CACHE_DIR", "/home/bryce/stremio-cache").into(),
            fallback_cache_dir: env_opt("FALLBACK_CACHE_DIR").map(PathBuf::from),
            release: env_opt("STREAMD_RELEASE").filter(|r| r.bytes().all(|b| b.is_ascii_alphanumeric())),
            routing_file: std::env::var_os("RELEASE_ROUTING_FILE").map(PathBuf::from),
            state_dir: env_str("STATE_DIR", "/state").into(),
            live_dir: env_str("LIVE_DIR", "/tmp/live").into(),
            channels_file: env_str("CHANNELS_FILE", "/app/config/channels.json").into(),
            torrentd_sock: env_str("TORRENTD_SOCK", "/run/videos/torrentd.sock").into(),
            cinemeta_url: env_str("CINEMETA_URL", "https://v3-cinemeta.strem.io").trim_end_matches('/').to_string(),
            knaben_url: env_str("KNABEN_URL", "https://api.knaben.org/v1"),
            knaben_enabled: env_str("KNABEN", "1") != "0",
            knaben_max: env_num("KNABEN_MAX", 80),
            channels_tz: env_str("CHANNELS_TZ", "America/New_York"),
            alert_ntfy_url: env_opt("ALERT_NTFY_URL"),
            incident_webhook_url: env_opt("INCIDENT_WEBHOOK_URL"),
            prefetch_enabled: env_str("PREFETCH", "1") != "0",
            providers: parse_providers(),
            provider_timeout_ms: env_num("PROVIDER_TIMEOUT_MS", 12000),
            provider_max_failures: env_num("PROVIDER_MAX_FAILURES", 5),
            provider_cooldown_secs: env_num("PROVIDER_COOLDOWN_MIN", 30u64) * 60,
            trackers,
            min_seeders: env_num("MIN_SEEDERS", 5),
            max_size_bytes: env_num("MAX_SIZE_GB", 6u64) * 1_000_000_000,
            prefer_playable: env_str("PREFER_PLAYABLE", "1") == "1",
            prefer_small: env_str("PREFER_SMALL", "1") == "1",
            well_seeded: env_num("WELL_SEEDED", 20),
            away_max_resolution: env_num("AWAY_MAX_RESOLUTION", 1080),
            max_concurrent_downloads: env_num("TORRENT_ACTIVE_DOWNLOADS", 3usize).max(1),
            mylist_ahead: env_num("MYLIST_AHEAD", 2),
            metadata_timeout_secs: env_num("METADATA_TIMEOUT_S", 35),
            fg_metadata_timeout_secs: env_num("FG_METADATA_TIMEOUT_S", 15),
            fg_race_candidates: env_num("RACE_FG_CANDIDATES", 3),
            fallback_max_attempts: env_num("FALLBACK_MAX_ATTEMPTS", 6),
            slow_grace_secs: env_num("SLOW_GRACE_S", 45),
            min_speed_bps: env_num("MIN_SPEED_KBPS", 150u64) * 1000,
            policy,
        }
    }

    pub fn is_current_release(&self) -> bool {
        let (Some(rel), Some(file)) = (&self.release, &self.routing_file) else { return true };
        std::fs::read(file).ok()
            .and_then(|b| serde_json::from_slice::<serde_json::Value>(&b).ok())
            .is_some_and(|r| r["active"].as_str() == Some(rel))
    }

    pub fn lan_base(&self) -> String {
        format!("http://{}:{}", self.public_host, self.port)
    }

    pub fn valid_public_token(&self) -> bool {
        self.public_port > 0
            && !self.public_url.is_empty()
            && self.public_token.len() >= 24
            && self.public_token.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    }
}
