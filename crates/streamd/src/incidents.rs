use crate::db::{now_ms, Db, IncidentRecord};
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tracing::{info, warn};

const DEDUPE_COOLDOWN_MS: i64 = 30 * 60 * 1000;
const MAX_DISPATCHES_PER_HOUR: usize = 3;
const LOG_RING_CAP: usize = 120;

#[derive(Debug, Clone, Deserialize)]
pub struct ClientIncidentInput {
    #[serde(rename = "diagnosticId")]
    pub diagnostic_id: Option<String>,
    pub code: String,
    pub message: Option<String>,
    #[serde(rename = "mediaType")]
    pub media_type: Option<String>,
    #[serde(rename = "mediaId")]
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
    ntfy_url: Option<String>,
    http: reqwest::Client,
    recent_fingerprints: Arc<DashMap<String, i64>>,
    dispatch_times: Arc<Mutex<VecDeque<i64>>>,
    log_ring: Arc<Mutex<VecDeque<String>>>,
}

impl IncidentManager {
    pub fn new(db: Db, webhook_url: Option<String>, ntfy_url: Option<String>) -> Self {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .expect("incident http client");
        Self {
            db,
            webhook_url,
            ntfy_url,
            http,
            recent_fingerprints: Arc::new(DashMap::new()),
            dispatch_times: Arc::new(Mutex::new(VecDeque::new())),
            log_ring: Arc::new(Mutex::new(VecDeque::with_capacity(LOG_RING_CAP))),
        }
    }

    pub fn note(&self, line: impl Into<String>) {
        let ts = chrono::Utc::now().format("%H:%M:%S");
        let entry = format!("[{ts}] {}", line.into());
        if let Ok(mut ring) = self.log_ring.lock() {
            if ring.len() >= LOG_RING_CAP {
                ring.pop_front();
            }
            ring.push_back(entry);
        }
    }

    pub fn recent_logs(&self, max_lines: usize) -> Vec<String> {
        self.log_ring
            .lock()
            .map(|r| {
                let skip = r.len().saturating_sub(max_lines);
                r.iter().skip(skip).cloned().collect()
            })
            .unwrap_or_default()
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
        let diag = diagnostic_id
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("SRV{:05X}", (now as u64) & 0xFFFFF));
        let clean_code = code.trim().chars().take(64).collect::<String>();
        let fingerprint = format!(
            "{}:{}",
            clean_code,
            media_id.unwrap_or("global")
        );

        let deduplicated = self
            .recent_fingerprints
            .get(&fingerprint)
            .map(|t| now - *t < DEDUPE_COOLDOWN_MS)
            .unwrap_or(false);

        let incident_id = format!("inc-{}-{}", now / 1000, diag);
        let payload = json!({
            "incidentId": incident_id,
            "fingerprint": fingerprint,
            "source": source,
            "diagnosticId": diag,
            "code": clean_code,
            "message": message,
            "mediaType": media_type,
            "mediaId": media_id,
            "platform": platform,
            "serverLogs": self.recent_logs(60),
            "context": extra_context,
            "createdAt": now
        });

        if deduplicated {
            return IncidentSubmitResult {
                id: incident_id,
                deduplicated: true,
                dispatched: false,
            };
        }
        self.recent_fingerprints.insert(fingerprint.clone(), now);

        let can_dispatch = {
            let mut times = self.dispatch_times.lock().unwrap();
            while let Some(&front) = times.front() {
                if now - front > 3_600_000 {
                    times.pop_front();
                } else {
                    break;
                }
            }
            if times.len() < MAX_DISPATCHES_PER_HOUR {
                times.push_back(now);
                true
            } else {
                false
            }
        };

        let record = IncidentRecord {
            id: incident_id.clone(),
            fingerprint,
            source: source.to_string(),
            diagnostic_id: diag.clone(),
            code: clean_code.clone(),
            message: message.to_string(),
            media_type: media_type.map(str::to_string),
            media_id: media_id.map(str::to_string),
            platform: platform.map(str::to_string),
            payload_json: payload.to_string(),
            status: if can_dispatch && self.webhook_url.is_some() {
                "dispatched".into()
            } else {
                "open".into()
            },
            created_at: now,
            dispatched_at: if can_dispatch && self.webhook_url.is_some() {
                Some(now)
            } else {
                None
            },
            resolved_at: None,
        };
        let _ = self.db.insert_incident(&record);
        info!(
            "incident recorded: {} code={} media={} source={} dispatch={}",
            incident_id,
            clean_code,
            media_id.unwrap_or("-"),
            source,
            can_dispatch
        );

        if let Some(ntfy) = &self.ntfy_url {
            let http = self.http.clone();
            let url = ntfy.clone();
            let title = format!("[Videos] {} ({})", clean_code, diag);
            let body = format!(
                "Media: {} {}\nSource: {} ({})\nCause: {}\nDispatching to Codex: {}",
                media_type.unwrap_or(""),
                media_id.unwrap_or("n/a"),
                source,
                platform.unwrap_or("server"),
                message,
                if can_dispatch && self.webhook_url.is_some() { "yes" } else { "rate-limited/off" }
            );
            tokio::spawn(async move {
                let _ = http.post(url).header("Title", title).body(body).send().await;
            });
        }

        let dispatched = can_dispatch && self.webhook_url.is_some();
        if dispatched {
            if let Some(hook) = &self.webhook_url {
                let http = self.http.clone();
                let url = hook.clone();
                let p = payload.clone();
                let iid = incident_id.clone();
                tokio::spawn(async move {
                    match http.post(&url).json(&p).send().await {
                        Ok(r) if r.status().is_success() => {
                            info!("incident {iid} dispatched to Codex webhook");
                        }
                        Ok(r) => {
                            warn!("incident webhook returned HTTP {} for {iid}", r.status());
                        }
                        Err(e) => {
                            warn!("incident webhook failed for {iid}: {e}");
                        }
                    }
                });
            }
        }

        IncidentSubmitResult {
            id: incident_id,
            deduplicated: false,
            dispatched,
        }
    }

    pub fn list(&self, limit: usize) -> Vec<IncidentRecord> {
        self.db.list_incidents(limit)
    }

    pub fn resolve(&self, id: &str) -> bool {
        self.db.resolve_incident(id, now_ms())
    }
}
