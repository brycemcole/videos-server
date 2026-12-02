//! Durable, local-only cache lifecycle events. The state mount survives release retirement.
use crate::config::Config;
use serde_json::{json, Value};
use std::{fs, io::{self, Write}, path::Path};

pub fn record(config: &Config, event: &str, key: Option<&str>, reason: &str, details: Value) -> io::Result<()> {
    let result = (|| {
        let mut line = serde_json::to_vec(&json!({
            "atMs": crate::db::now_ms(), "release": config.release.as_deref().unwrap_or("legacy"),
            "event": event, "mediaId": key, "reason": reason, "details": details
        }))?;
        line.push(b'\n');
        let mut log = fs::OpenOptions::new().create(true).append(true).open(config.state_dir.join("cache-audit.jsonl"))?;
        log.write_all(&line)?;
        log.sync_data()
    })();
    if let Err(e) = &result {
        tracing::error!(event, ?key, reason, error = %e, "could not persist cache audit");
    }
    result
}

pub fn remove(config: &Config, key: Option<&str>, reason: &str, path: &Path, tree: bool) -> io::Result<()> {
    if !path.try_exists()? { return Ok(()); }
    record(config, "remove_path_started", key, reason, json!({"path": path}))?;
    let result = if tree { fs::remove_dir_all(path) } else { fs::remove_file(path) };
    let status = match &result {
        Ok(()) => "removed",
        Err(e) if e.kind() == io::ErrorKind::NotFound => "already_missing",
        Err(_) => "failed"
    };
    let audit = record(config, "remove_path_finished", key, reason, json!({
        "path": path, "status": status, "error": result.as_ref().err().map(ToString::to_string)
    }));
    match result {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => audit
    }
}
