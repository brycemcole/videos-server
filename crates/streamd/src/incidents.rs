use crate::db::{now_ms, Db, IncidentRecord};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tracing::{info, warn};

const DEDUPE_COOLDOWN_MS: i64 = 30 * 60 * 1000;
const MAX_FINGERPRINTS: usize = 2048;
const MAX_DISPATCHES_PER_HOUR: usize = 3;
const LOG_RING_CAP: usize = 120;
const MAX_TEXT: usize = 1000;
const MAX_CLIENT_LOGS: usize = 16 * 1024;

pub fn clean_id(raw: &str, max: usize) -> Option<String> {
    let t = raw.trim();
    (!t.is_empty() && t.len() <= max && t.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.' | ':'))).then(|| t.to_string())
}

pub fn clean_text(raw: &str, max: usize) -> String {
    raw.chars().filter(|c| !c.is_control() || matches!(c, '\n' | '\t')).take(max).collect()
}

pub fn clean_client_logs(raw: Option<&str>) -> Option<String> {
    raw.map(|l| clean_text(l, MAX_CLIENT_LOGS))
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClientIncidentInput {
    pub diagnostic_id: Option<String>,
    pub code: String,
    pub message: Option<String>,
    pub media_type: Option<String>,
    pub media_id: Option<String>,
    pub platform: Option<String>,
    pub device: Option<String>,
    #[serde(default)]
    pub logs: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct IncidentSubmitResult {
    pub id: String,
    pub deduplicated: bool,
    pub dispatched: bool,
}

#[derive(Clone)]
pub struct IncidentManager {
    db: Db,
    webhook_url: Option<String>,
    dispatch_token: Option<String>,
    ntfy_url: Option<String>,
    http: reqwest::Client,
    recent_fingerprints: Arc<Mutex<(HashMap<String, i64>, i64)>>,
    dispatch_times: Arc<Mutex<VecDeque<i64>>>,
    log_ring: Arc<Mutex<VecDeque<String>>>,
}

impl IncidentManager {
    pub fn new(db: Db, webhook_url: Option<String>, ntfy_url: Option<String>) -> Self {
        let http = reqwest::Client::builder().timeout(Duration::from_secs(10)).build().expect("incident http client");
        Self {
            db,
            webhook_url,
            dispatch_token: std::env::var("INCIDENT_DISPATCH_TOKEN").ok().filter(|t| t.len() >= 24),
            ntfy_url,
            http,
            recent_fingerprints: Arc::new(Mutex::new((HashMap::new(), 0))),
            dispatch_times: Arc::new(Mutex::new(VecDeque::new())),
            log_ring: Arc::new(Mutex::new(VecDeque::with_capacity(LOG_RING_CAP))),
        }
    }

    pub fn note(&self, line: impl Into<String>) {
        let entry = format!("[{}] {}", chrono::Utc::now().format("%H:%M:%S"), line.into());
        if let Ok(mut ring) = self.log_ring.lock() {
            if ring.len() >= LOG_RING_CAP { ring.pop_front(); }
            ring.push_back(entry);
        }
    }

    fn recent_logs(&self, max_lines: usize) -> Vec<String> {
        self.log_ring.lock().map(|r| r.iter().skip(r.len().saturating_sub(max_lines)).cloned().collect()).unwrap_or_default()
    }

    #[allow(clippy::too_many_arguments)]
    pub fn report(
        &self,
        source: &str,
        diagnostic_id: Option<String>,
        code: &str,
        message: &str,
        media_type: Option<&str>,
        media_id: Option<&str>,
        platform: Option<&str>,
        extra_context: Value,
    ) -> IncidentSubmitResult {
        let now = now_ms();
        let diag = diagnostic_id.and_then(|s| clean_id(&s, 40)).unwrap_or_else(|| format!("SRV{:05X}", (now as u64) & 0xFFFFF));
        let clean_code: String = clean_id(code, 64).unwrap_or_else(|| "INVALID_CODE".into());
        let message = clean_text(message, MAX_TEXT);
        let message = message.as_str();
        let media_type = media_type.and_then(|v| clean_id(v, 32));
        let media_type = media_type.as_deref();
        let media_id = media_id.and_then(|v| clean_id(v, 120));
        let media_id = media_id.as_deref();
        let platform = platform.map(|v| clean_text(v, 64));
        let platform = platform.as_deref();
        let fingerprint = format!("{clean_code}:{}", media_id.unwrap_or("global"));
        let incident_id = format!("inc-{}-{diag}", now / 1000);

        {
            let mut cache = self.recent_fingerprints.lock().unwrap_or_else(|e| e.into_inner());
            if now.saturating_sub(cache.1) >= 60_000 {
                cache.0.retain(|_, ts| now.saturating_sub(*ts) < DEDUPE_COOLDOWN_MS);
                cache.1 = now;
            }
            if cache.0.get(&fingerprint).is_some_and(|t| now.saturating_sub(*t) < DEDUPE_COOLDOWN_MS) {
                return IncidentSubmitResult { id: incident_id, deduplicated: true, dispatched: false };
            }
            if cache.0.len() < MAX_FINGERPRINTS {
                cache.0.insert(fingerprint.clone(), now);
            }
        }

        let payload = json!({
            "incidentId": incident_id, "fingerprint": fingerprint, "source": source,
            "diagnosticId": diag, "code": clean_code, "message": message,
            "mediaType": media_type, "mediaId": media_id, "platform": platform,
            "serverLogs": self.recent_logs(60), "context": extra_context, "createdAt": now
        });

        let can_dispatch = {
            let mut times = self.dispatch_times.lock().unwrap_or_else(|e| e.into_inner());
            while times.front().is_some_and(|&t| now - t > 3_600_000) { times.pop_front(); }
            if times.len() < MAX_DISPATCHES_PER_HOUR { times.push_back(now); true } else { false }
        };
        let dispatched = can_dispatch && self.webhook_url.is_some() && self.dispatch_token.is_some();

        let record = IncidentRecord {
            id: incident_id.clone(), fingerprint, source: source.into(), diagnostic_id: diag.clone(),
            code: clean_code.clone(), message: message.into(),
            media_type: media_type.map(str::to_string), media_id: media_id.map(str::to_string),
            platform: platform.map(str::to_string), payload_json: payload.to_string(),
            status: if dispatched { "dispatched" } else { "open" }.into(),
            created_at: now, dispatched_at: dispatched.then_some(now), resolved_at: None,
        };
        let _ = self.db.insert_incident(&record);
        info!("incident recorded: {incident_id} code={clean_code} media={} source={source} dispatch={can_dispatch}", media_id.unwrap_or("-"));

        if let Some(url) = self.ntfy_url.clone() {
            let http = self.http.clone();
            let title = format!("[Videos] {clean_code} ({diag})");
            let body = format!(
                "Media: {} {}\nSource: {source} ({})\nCause: {message}\nForwarding to incident recorder: {}",
                media_type.unwrap_or(""), media_id.unwrap_or("n/a"), platform.unwrap_or("server"),
                if dispatched { "yes" } else { "rate-limited/off" }
            );
            tokio::spawn(async move { let _ = http.post(url).header("Title", title).body(body).send().await; });
        }
        if dispatched {
            if let (Some(url), Some(token)) = (self.webhook_url.clone(), self.dispatch_token.clone()) {
                let (http, iid) = (self.http.clone(), incident_id.clone());
                tokio::spawn(async move {
                    match http.post(&url).bearer_auth(token).json(&payload).send().await {
                        Ok(r) if r.status().is_success() => info!("incident {iid} forwarded to incident recorder"),
                        Ok(r) => warn!("incident recorder returned HTTP {} for {iid}", r.status()),
                        Err(e) => warn!("incident recorder failed for {iid}: {e}"),
                    }
                });
            }
        }
        IncidentSubmitResult { id: incident_id, deduplicated: false, dispatched }
    }

    pub fn authorize(&self, bearer: Option<&str>) -> bool {
        use subtle::ConstantTimeEq;
        match (&self.dispatch_token, bearer.and_then(|h| h.strip_prefix("Bearer "))) {
            (Some(t), Some(p)) => t.as_bytes().ct_eq(p.as_bytes()).into(),
            _ => false,
        }
    }

    pub fn resolve(&self, id: &str) -> bool {
        self.db.resolve_incident(id, now_ms())
    }
}
