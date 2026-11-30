use crate::coordinator::{Coordinator, SourcePreferences};
use crate::db::{now_ms, MyListItem, ProfileItem};
use crate::deployment::{hold_response, protect_playback, PlaybackGate};
use crate::providers::format_bytes_short;
use crate::relay::{Relay, RelaySource};
use axum::body::Body;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{HeaderMap, Method, StatusCode, Uri};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::Engine as _;
use futures_util::{future::join_all, stream::Stream};
use once_cell::sync::Lazy;
use regex::Regex;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::convert::Infallible;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::time::Duration;
use subtle::ConstantTimeEq;
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio_util::io::ReaderStream;

static ID_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"^[A-Za-z0-9_.:-]{1,120}$").unwrap());
static IMDB_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"^tt\d+$").unwrap());
static IMDB_EP_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"^tt\d+(:\d+:\d+)?$").unwrap());
static PUBLIC_ROUTES_RE: Lazy<Regex> = Lazy::new(|| {
    Regex::new(r"^/(api/(channels|profiles|station/ready|incidents)$|healthz(\?|$)|api/(events|playback/prepare|mylist|mylist/add|mylist/remove|mylist/snapshot|continue|title|progress|watch|warm|watched|station/ready|incidents)(\?|$)|manifest\.json$|stream/|play/|cache/|relay/|catalog/|meta/|subtitles/|live/|vod/)").unwrap()
});

pub fn b64_url(input: &str) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(input.as_bytes())
}

pub fn playback_key(release: Option<&str>, key: &str) -> String {
    match release {
        Some(release) => format!("{release}~{key}"),
        None => key.to_owned(),
    }
}

pub fn playback_path(release: Option<&str>, kind: &str, key: &str, suffix: &str) -> String {
    format!("{kind}/{}{suffix}", playback_key(release, &b64_url(key)))
}

pub fn unb64_url(input: &str) -> Option<String> {
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(input)
        .or_else(|_| base64::engine::general_purpose::URL_SAFE.decode(input))
        .ok()?;
    String::from_utf8(bytes).ok()
}

#[derive(Clone)]
pub struct ListenerContext {
    pub coord: Coordinator,
    pub relay: Relay,
    pub base_url: String,
    pub away: bool,
    pub playback_gate: PlaybackGate,
    pub shutdown: tokio_util::sync::CancellationToken,
}

pub fn build_router(ctx: ListenerContext) -> Router {
    let playback = Router::new()
        .route("/api/playback/prepare", post(post_playback_prepare))
        .route("/vod/{b64}/{*rest}", get(serve_vod).head(serve_vod))
        .route("/live/{b64}/{*rest}", get(serve_live).head(serve_live))
        .route("/play/{b64}", get(play_title).head(play_title))
        .route("/cache/{b64}", get(play_cache).head(play_cache))
        .route("/subtitles/{b64}", get(serve_subtitle).head(serve_subtitle))
        .route("/library/file/{b64}", get(serve_library_file).head(serve_library_file))
        .route("/relay/{token}", get(serve_relay).head(serve_relay))
        .route_layer(axum::middleware::from_fn_with_state(
            ctx.playback_gate.clone(),
            protect_playback,
        ));
    Router::new().merge(playback)
        .route("/", get(index_html))
        .route("/healthz", get(healthz))
        .route("/status.json", get(status_json))
        .route("/metrics", get(prometheus_metrics))
        .route("/playback", get(playback_health))
        .route("/manifest.json", get(manifest_json))
        .route("/api/events", get(sse_events))
        .route("/api/profiles", get(get_profiles).post(post_profiles))
        .route("/api/mylist", get(get_mylist))
        .route("/api/mylist/add", post(post_mylist_add))
        .route("/api/mylist/remove", post(post_mylist_remove))
        .route("/api/mylist/snapshot", post(post_mylist_snapshot))
        .route("/api/channels", get(get_channels))
        .route("/api/continue", get(get_continue))
        .route("/api/title", get(get_title))
        .route("/api/station/ready", get(get_station_ready))
        .route("/api/progress", post(post_progress))
        .route("/api/warm", post(post_warm))
        .route("/api/watched", post(post_watched))
        .route("/api/watch", post(post_watch))
        .route("/api/incidents", get(get_incidents).post(post_incident))
        .route("/api/incidents/{id}/resolve", post(post_resolve_incident))
        .route("/internal-source/{b64}", get(serve_internal_source).head(serve_internal_source))
        .route("/catalog/{mtype}/{*rest}", get(handle_catalog))
        .route("/meta/{mtype}/{*rest}", get(handle_meta))
        .route("/stream/{mtype}/{*rest}", get(handle_stream))
        .with_state(ctx)
}

/// Wraps a router behind constant-time `/<PUBLIC_TOKEN>/...` prefix + strict route allowlist.
pub fn build_public_router(ctx: ListenerContext, token: String) -> Router {
    let inner = build_router(ctx);
    let expected = format!("/{token}");
    Router::new().fallback(move |mut req: axum::extract::Request| {
        let expected = expected.clone();
        let inner = inner.clone();
        async move {
            let pq = req
                .uri()
                .path_and_query()
                .map(|x| x.as_str())
                .unwrap_or("/");
            let prefix_len = expected.len();
            if pq.len() <= prefix_len || pq.as_bytes()[prefix_len] != b'/' {
                return StatusCode::NOT_FOUND.into_response();
            }
            let matches: bool = pq.as_bytes()[..prefix_len]
                .ct_eq(expected.as_bytes())
                .into();
            if !matches {
                return StatusCode::NOT_FOUND.into_response();
            }
            let rest = &pq[prefix_len..];
            if req.method() != Method::OPTIONS && !PUBLIC_ROUTES_RE.is_match(rest) {
                return StatusCode::NOT_FOUND.into_response();
            }
            if let Ok(new_uri) = rest.parse::<Uri>() {
                *req.uri_mut() = new_uri;
            } else {
                return StatusCode::BAD_REQUEST.into_response();
            }
            tower::ServiceExt::oneshot(inner, req)
                .await
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
    })
}

fn json_cors(val: Value, status: StatusCode) -> Response {
    let body = val.to_string();
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .header("access-control-allow-origin", "*")
        .header("content-length", body.len())
        .body(Body::from(body))
        .unwrap()
}

async fn healthz(State(ctx): State<ListenerContext>) -> Response {
    let free = ctx.coord.refresh_free_bytes();
    let ping = ctx.coord.torrent.ping().await.ok();
    let engine_ok = !ctx.coord.config.prefetch_enabled || ping.is_some();
    let status = if engine_ok {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    let body = json!({
        "ok": engine_ok,
        "aria2": engine_ok,
        "engine": "torrentd-cpp",
        "freeBytes": free,
        "storageLow": free < ctx.coord.config.policy.min_free_bytes,
        "torrentd": ping,
        "warming": {
            "queued": ctx.coord.packaging_tasks.len(),
            "running": !ctx.coord.packaging_tasks.is_empty()
        }
    });
    json_cors(body, status)
}

async fn playback_health(State(ctx): State<ListenerContext>) -> Response {
    let now = now_ms();
    let titles: Vec<String> = ctx
        .coord
        .runtime
        .iter()
        .filter(|e| e.active_readers > 0 || e.playback_until_ms > now)
        .map(|e| e.key().clone())
        .collect();
    let playing = !titles.is_empty() || ctx.playback_gate.is_busy();
    json_cors(
        json!({
            "playing": playing,
            "healthy": playing,
            "stalled": false,
            "titles": titles,
            "stalledTitles": [],
            "stallRestartMs": ctx.coord.config.stall_restart_secs * 1000
        }),
        StatusCode::OK,
    )
}

async fn status_json(State(ctx): State<ListenerContext>) -> Response {
    let free = ctx.coord.refresh_free_bytes();
    let used = ctx.coord.used_bytes();
    let ping = ctx.coord.torrent.ping().await.ok();
    let mut items: Vec<Value> = ctx
        .coord
        .items
        .iter()
        .map(|e| {
            let r = e.value();
            let rt = ctx.coord.runtime.get(e.key());
            json!({
                "id": r.id,
                "type": r.media_type,
                "imdbId": r.imdb_id,
                "infoHash": r.info_hash,
                "fileIndex": r.file_index,
                "filename": r.filename,
                "provider": r.provider,
                "seeders": r.seeders,
                "resolution": r.resolution,
                "state": r.state,
                "reason": r.reason,
                "bytes": r.bytes,
                "totalBytes": r.total_bytes,
                "vodReady": r.vod_ready,
                "sourceDropped": r.source_dropped,
                "stagedAt": r.staged_at,
                "readyAt": r.ready_at,
                "watchedAt": r.watched_at,
                "evictAt": r.evict_at,
                "speed": rt.as_ref().map(|x| x.speed_bps).unwrap_or(0),
                "activeReaders": rt.as_ref().map(|x| x.active_readers).unwrap_or(0),
                "playbackUntil": rt.as_ref().map(|x| x.playback_until_ms).unwrap_or(0),
                "error": r.error
            })
        })
        .collect();
    items.sort_by(|a, b| {
        b.get("stagedAt")
            .and_then(|v| v.as_i64())
            .cmp(&a.get("stagedAt").and_then(|v| v.as_i64()))
    });

    let body = json!({
        "enabled": ctx.coord.config.prefetch_enabled,
        "engine": "streamd-rust + torrentd-cpp",
        "cacheDir": ctx.coord.config.cache_dir,
        "usedBytes": used,
        "diskBytes": used,
        "freeBytes": free,
        "maxBytes": ctx.coord.config.policy.max_bytes,
        "torrentd": ping,
        "items": items,
        "providerHealth": ctx.coord.providers.health_snapshot(),
        "history": ctx.coord.db.list_history(20),
        "vodPackages": ctx.coord.media.vod_sessions.len(),
    });
    json_cors(body, StatusCode::OK)
}

async fn prometheus_metrics(State(ctx): State<ListenerContext>) -> impl IntoResponse {
    let free = ctx.coord.free_bytes.load(Ordering::Relaxed);
    let used = ctx.coord.used_bytes();
    let items = ctx.coord.items.len();
    let vod = ctx.coord.media.vod_sessions.len();
    let hits = ctx.coord.metrics_cache_hits.load(Ordering::Relaxed);
    let misses = ctx.coord.metrics_cache_misses.load(Ordering::Relaxed);
    let reqs = ctx.coord.metrics_requests.load(Ordering::Relaxed);
    let connected = if ctx.coord.torrent.is_connected() { 1 } else { 0 };
    let body = format!(
        "# TYPE streamd_torrentd_connected gauge\nstreamd_torrentd_connected {connected}\n\
         # TYPE streamd_cache_used_bytes gauge\nstreamd_cache_used_bytes {used}\n\
         # TYPE streamd_cache_free_bytes gauge\nstreamd_cache_free_bytes {free}\n\
         # TYPE streamd_media_items gauge\nstreamd_media_items {items}\n\
         # TYPE streamd_vod_packages gauge\nstreamd_vod_packages {vod}\n\
         # TYPE streamd_cache_hits_total counter\nstreamd_cache_hits_total {hits}\n\
         # TYPE streamd_cache_misses_total counter\nstreamd_cache_misses_total {misses}\n\
         # TYPE streamd_requests_total counter\nstreamd_requests_total {reqs}\n"
    );
    (
        [(axum::http::header::CONTENT_TYPE, "text/plain; version=0.0.4")],
        body,
    )
}

async fn index_html(State(ctx): State<ListenerContext>) -> Html<String> {
    let used = ctx.coord.used_bytes();
    let max_b = ctx.coord.config.policy.max_bytes;
    let free = ctx.coord.free_bytes.load(Ordering::Relaxed);
    let ping = ctx.coord.torrent.ping().await.ok();
    let vpn_line = match ping {
        Some(p) => format!(
            "{} · port {} · {} active",
            p.version, p.listen_port, p.active
        ),
        None => "torrentd disconnected".to_string(),
    };
    let health = ctx.coord.providers.health_snapshot();
    let mut prov_rows = String::new();
    for p in &ctx.coord.config.providers {
        if let Some(h) = health.get(&p.name) {
            let state = if h.skipped {
                "circuit open (cooling)"
            } else if h.consecutive_failures > 0 {
                "degraded"
            } else {
                "healthy"
            };
            prov_rows.push_str(&format!(
                "<tr><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>",
                esc(&p.name),
                state,
                h.ok,
                h.empty,
                h.error,
                h.avg_latency_ms
                    .map(|ms| format!("{ms} ms"))
                    .unwrap_or_else(|| "-".into()),
                esc(h.last_error.as_deref().unwrap_or(""))
            ));
        }
    }
    let mut item_rows = String::new();
    let mut list: Vec<_> = ctx.coord.items.iter().map(|e| e.value().clone()).collect();
    list.sort_by(|a, b| b.staged_at.cmp(&a.staged_at));
    for r in list.iter().take(40) {
        let pct = if r.state == "complete" {
            100
        } else if r.total_bytes > 0 {
            ((r.bytes.max(0) as f64 / r.total_bytes as f64) * 100.0).min(100.0) as u32
        } else {
            0
        };
        item_rows.push_str(&format!(
            "<li><div class='row'><span>{} {}</span><span>{} / {}</span></div><div class='bar'><i style='width:{}%'></i></div><div class='meta'>{} · {} · VOD: {}</div></li>",
            esc(&r.id),
            r.resolution.map(|x| format!("({x}p)")).unwrap_or_default(),
            format_bytes_short(r.bytes.max(0) as u64),
            format_bytes_short(r.total_bytes.max(0) as u64),
            pct,
            esc(&r.state),
            esc(&r.provider),
            if r.vod_ready { "ready" } else { "pending" }
        ));
    }
    Html(format!(
        "<!doctype html><html><head><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'><title>Videos Stream Engine</title><style>
:root{{color-scheme:dark light}}body{{font:14px/1.5 -apple-system,system-ui,sans-serif;margin:0;padding:28px;background:#0b0b0d;color:#f2f2f7}}
h1{{font-size:20px;margin:0 0 6px}}h2{{font-size:12px;text-transform:uppercase;color:#8e8e93;margin:24px 0 8px}}
.sub{{color:#8e8e93;margin:0 0 12px}}a{{color:#0a84ff}}
table{{width:100%;border-collapse:collapse;font-size:13px}}th,td{{text-align:left;padding:7px 8px;border-bottom:1px solid #26262c}}
ul{{list-style:none;padding:0;display:grid;gap:8px}}li{{background:#16161a;border:1px solid #26262c;border-radius:8px;padding:10px 12px}}
.row{{display:flex;justify-content:space-between;gap:12px}}.bar{{height:4px;background:#2c2c33;border-radius:2px;margin:6px 0;overflow:hidden}}
.bar i{{display:block;height:100%;background:#30d158}}.meta{{font-size:12px;color:#8e8e93}}
</style></head><body>
<h1>Videos Stream Engine (Rust + C++20)</h1>
<p class='sub'>cache {} / {} ({} free) · {} · {} VOD packages · <a href='/status.json'>status.json</a> · <a href='/metrics'>metrics</a></p>
<h2>Providers</h2><table><thead><tr><th>Provider</th><th>State</th><th>OK</th><th>Empty</th><th>Err</th><th>Latency</th><th>Last error</th></tr></thead><tbody>{}</tbody></table>
<h2>Cached & Active ({})</h2><ul>{}</ul>
</body></html>",
        format_bytes_short(used),
        format_bytes_short(max_b),
        format_bytes_short(free),
        esc(&vpn_line),
        ctx.coord.media.vod_sessions.len(),
        prov_rows,
        list.len(),
        item_rows
    ))
}

async fn manifest_json(State(ctx): State<ListenerContext>) -> Response {
    let id = if ctx.away {
        "com.brycecole.maclibrary.away"
    } else {
        "com.brycecole.maclibrary"
    };
    json_cors(
        json!({
            "id": id,
            "version": "1.0.0",
            "name": "Mini Streams",
            "description": "High-performance Rust + C++20 streaming engine running on Mac mini.",
            "resources": ["catalog", "meta", "stream"],
            "types": ["movie", "series"],
            "catalogs": [
                { "type": "movie", "id": "mac-library", "name": "Mac Library" },
                { "type": "series", "id": "up-next", "name": "Up Next (prefetched)" },
                { "type": "series", "id": "pi-channels", "name": "Channels" }
            ]
        }),
        StatusCode::OK,
    )
}

async fn sse_events(
    State(ctx): State<ListenerContext>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let mut rx = ctx.coord.events.subscribe();
    let stream = async_stream::stream! {
        yield Ok(Event::default().retry(Duration::from_secs(3)).event("library").data("{}"));
        loop {
            let message = tokio::select! {
                _ = ctx.shutdown.cancelled() => break,
                message = rx.recv() => message,
            };
            match message {
                Ok(ev) => yield Ok(Event::default().event(ev.event).data(ev.data)),
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                    yield Ok(Event::default().event("library").data("{}"));
                }
                Err(_) => break,
            }
        }
    };
    Sse::new(stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(20)).text("keep-alive"))
}

async fn get_profiles(State(ctx): State<ListenerContext>) -> Response {
    Json(json!({ "profiles": ctx.coord.db.list_profiles() })).into_response()
}

async fn post_profiles(State(ctx): State<ListenerContext>, Json(body): Json<Value>) -> Response {
    let Some(arr) = body.get("profiles").and_then(|v| v.as_array()) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "invalid profiles" }))).into_response();
    };
    let parsed: Vec<ProfileItem> = arr
        .iter()
        .filter_map(|v| serde_json::from_value(v.clone()).ok())
        .collect();
    match ctx.coord.db.merge_profiles(&parsed) {
        Ok(list) => Json(json!({ "profiles": list })).into_response(),
        Err(_) => (StatusCode::BAD_REQUEST, Json(json!({ "error": "invalid profiles" }))).into_response(),
    }
}

async fn get_mylist(State(ctx): State<ListenerContext>) -> Response {
    let raw = ctx.coord.db.list_mylist();
    let mut items = Vec::with_capacity(raw.len());
    for it in raw {
        items.push(
            ctx.coord
                .describe_title(&it.media_type, &it.id, Some(&it.name), it.poster.as_deref())
                .await,
        );
    }
    Json(json!({ "items": items })).into_response()
}

#[derive(serde::Deserialize)]
struct MyListSnapshot {
    revision: i64,
    items: Vec<MyListItem>,
}

async fn post_mylist_snapshot(State(ctx): State<ListenerContext>, Json(snapshot): Json<MyListSnapshot>) -> Response {
    if snapshot.revision < 0 || snapshot.items.iter().any(|item| {
        !IMDB_RE.is_match(&item.id) || !matches!(item.media_type.as_str(), "movie" | "series")
    }) {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "invalid My List snapshot" }))).into_response();
    }
    match ctx.coord.db.replace_app_mylist(snapshot.revision, &snapshot.items) {
        Ok(changed) => {
            if changed {
                ctx.coord.replan.notify_one();
            }
            Json(json!({ "ok": true })).into_response()
        }
        Err(error) => {
            tracing::warn!("could not store My List snapshot: {error}");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

async fn post_mylist_add(State(ctx): State<ListenerContext>, Json(body): Json<Value>) -> Response {
    let mtype = body.get("type").and_then(|v| v.as_str()).unwrap_or("");
    let id = body.get("id").and_then(|v| v.as_str()).unwrap_or("");
    if !matches!(mtype, "movie" | "series") || !id.starts_with("tt") {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "invalid title" }))).into_response();
    }
    let name = body.get("name").and_then(|v| v.as_str()).unwrap_or(id);
    let poster = body.get("poster").and_then(|v| v.as_str());
    ctx.coord.db.add_mylist(mtype, id, name, poster);
    ctx.coord.replan.notify_one();
    ctx.coord.events.publish("library", &json!({}));
    Json(json!({ "ok": true })).into_response()
}

async fn post_mylist_remove(State(ctx): State<ListenerContext>, Json(body): Json<Value>) -> Response {
    let id = body.get("id").and_then(|v| v.as_str()).unwrap_or("");
    let removed = ctx.coord.db.remove_mylist(id);
    ctx.coord.replan.notify_one();
    ctx.coord.events.publish("library", &json!({}));
    Json(json!({ "ok": true, "removed": removed })).into_response()
}

async fn get_channels(State(ctx): State<ListenerContext>) -> Response {
    let lineup = ctx.coord.channels.summary(12).await;
    for ch in &lineup {
        if ch.on_air && ch.slots.len() >= 2 {
            let cur = &ch.slots[0];
            let next = &ch.slots[1];
            ctx.coord.channel_programs.insert(
                format!("{}:{}", cur.media_type, cur.id),
                ((next.media_type.clone(), next.id.clone()), cur.start + cur.minutes * 60_000),
            );
            // Lightweight metadata-only warm for on-air channel current slot (deduped in coordinator)
            ctx.coord.enqueue_warm(&cur.media_type, &cur.id, true);
        }
    }
    Json(json!({ "channels": lineup })).into_response()
}

async fn get_continue(State(ctx): State<ListenerContext>) -> Response {
    let all = ctx.coord.db.all_progress();
    let mut latest_by_show = HashMap::new();
    for p in all {
        if p.reset {
            continue;
        }
        latest_by_show
            .entry(p.show_id.clone())
            .and_modify(|cur: &mut crate::db::ProgressEntry| {
                if p.updated_at > cur.updated_at {
                    *cur = p.clone();
                }
            })
            .or_insert(p);
    }
    let mut recent: Vec<_> = latest_by_show.into_values().collect();
    recent.sort_by(|a, b| b.updated_at.cmp(&a.updated_at));
    recent.truncate(20);
    let mut items = Vec::new();
    for entry in recent {
        let mut row = ctx
            .coord
            .describe_title(&entry.media_type, &entry.show_id, None, None)
            .await;
        if let Some(obj) = row.as_object_mut() {
            if obj.get("next").map(|v| !v.is_null()).unwrap_or(false) {
                obj.insert("updatedAt".into(), json!(entry.updated_at));
                items.push(row);
            }
        }
    }
    Json(json!({ "items": items })).into_response()
}

async fn get_title(
    State(ctx): State<ListenerContext>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let mtype = q.get("type").map(|s| s.as_str()).unwrap_or("");
    let id = q.get("id").map(|s| s.as_str()).unwrap_or("");
    if !matches!(mtype, "movie" | "series") || !IMDB_RE.is_match(id) {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "bad title" }))).into_response();
    }
    let mut desc = ctx.coord.describe_title(mtype, id, None, None).await;
    if let Some(next_id) = desc
        .get("next")
        .and_then(|n| n.get("id"))
        .and_then(|v| v.as_str())
    {
        let next_type = desc
            .get("next")
            .and_then(|n| n.get("type"))
            .and_then(|v| v.as_str())
            .unwrap_or(mtype);
        ctx.coord.enqueue_warm(next_type, next_id, true);
    }
    let mut episodes_map = serde_json::Map::new();
    for p in ctx.coord.db.progress_for_show(id) {
        episodes_map.insert(
            p.id,
            json!({
                "watched": p.watched,
                "position": p.position,
                "duration": p.duration,
                "reset": p.reset,
                "updatedAt": p.updated_at
            }),
        );
    }
    let ready_eps = if mtype == "series" {
        ctx.coord.ready_episodes_for(id)
    } else {
        vec![]
    };
    if let Some(obj) = desc.as_object_mut() {
        obj.insert("episodes".into(), Value::Object(episodes_map));
        obj.insert("readyEpisodes".into(), json!(ready_eps));
    }
    Json(desc).into_response()
}

async fn get_station_ready(
    State(ctx): State<ListenerContext>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let mut ready = serde_json::Map::new();
    let raw = q.get("shows").map(|s| s.as_str()).unwrap_or("");
    let mut seen = std::collections::HashSet::new();
    for show in raw.split(',').map(str::trim).filter(|s| IMDB_RE.is_match(s)).take(12) {
        if !seen.insert(show) {
            continue;
        }
        let eps = ctx.coord.ready_episodes_for(show);
        if !eps.is_empty() {
            ready.insert(show.to_string(), json!(eps));
        }
    }
    Json(json!({ "ready": ready })).into_response()
}

async fn post_progress(State(ctx): State<ListenerContext>, Json(body): Json<Value>) -> Response {
    let Some(saved) = ctx.coord.record_progress_payload(&body) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "invalid progress" }))).into_response();
    };
    Json(json!({ "ok": true, "watched": saved.watched })).into_response()
}

async fn post_playback_prepare(
    State(ctx): State<ListenerContext>,
    Json(body): Json<Value>,
) -> Response {
    ctx.coord.metrics_requests.fetch_add(1, Ordering::Relaxed);
    let mtype = body.get("type").and_then(|v| v.as_str()).unwrap_or("");
    let id = body.get("id").and_then(|v| v.as_str()).unwrap_or("");
    if !matches!(mtype, "movie" | "series") || !ID_RE.is_match(id) {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "invalid title" }))).into_response();
    }
    if let Some(next_val) = body.get("next") {
        let key = format!("{mtype}:{id}");
        let parsed_next = if next_val.is_null() {
            None
        } else if let (Some(nt), Some(nid)) = (
            next_val.get("type").and_then(|v| v.as_str()),
            next_val.get("id").and_then(|v| v.as_str()),
        ) {
            Some((nt.to_string(), nid.to_string()))
        } else {
            None
        };
        ctx.coord
            .playback_next
            .insert(key, (parsed_next, now_ms() + 180_000));
    }
    let retry = body.get("retry").and_then(|v| v.as_bool()).unwrap_or(false);
    let rebuild = body.get("rebuild").and_then(|v| v.as_bool()).unwrap_or(false);
    let format = body.get("format").and_then(|v| v.as_str()).unwrap_or("mp4");
    let quality = body.get("quality").and_then(Value::as_u64).and_then(|n| u32::try_from(n).ok());
    let audio = body.get("audio").and_then(Value::as_str)
        .filter(|lang| lang.len() <= 3 && lang.bytes().all(|ch| ch.is_ascii_lowercase()))
        .map(str::to_owned);
    let resp = ctx
        .coord
        .prepare_status(mtype, id, format, ctx.away, SourcePreferences { quality, audio, retry, rebuild })
        .await;
    let offline = format == "download";
    if resp.phase == "failed" {
        if let Some(path) = compatible_direct(&ctx, mtype, id, offline, quality).await {
            return Json(json!({ "phase": "ready", "percent": 100, "playbackPath": path,
                "downloadKind": if offline { Some("file") } else { None } })).into_response();
        }
    }
    let mut resp = resp;
    if !offline && resp.phase == "ready" && resp.playback_path.is_none() && ctx.coord.config.release.is_some() {
        resp.playback_path = Some(playback_path(
            ctx.coord.config.release.as_deref(), if format == "hls" { "play" } else { "cache" }, &format!("{mtype}:{id}"), "",
        ));
    }
    let mut payload = json!(resp);
    if offline && resp.phase == "ready" {
        payload["downloadKind"] = json!("hls");
    }
    Json(payload).into_response()
}

async fn compatible_direct(ctx: &ListenerContext, mtype: &str, id: &str, offline: bool, quality: Option<u32>) -> Option<String> {
    if crate::coordinator::requires_episode_title(&format!("{mtype}:{id}")) {
        return None;
    }
    let mut direct = ctx.coord.providers.search(mtype, id, ctx.away).await.direct;
    if let Some(target) = quality {
        direct.sort_by_key(|source| match crate::providers::resolution_of(&source.title) {
            Some(height) if height <= target => (0, target - height),
            None => (1, 0),
            Some(height) => (2, height - target),
        });
    }
    let candidates = direct.into_iter().map(|source| RelaySource {
        url: source.url,
        headers: source.headers,
        provider: source.provider,
        media_type: Some(mtype.to_string()),
        media_id: Some(id.to_string()),
    }).collect::<Vec<_>>();
    for batch in candidates.chunks(4) {
        let kinds = join_all(batch.iter().map(|source| ctx.relay.media_kind(source))).await;
        if let Some((source, _)) = batch.iter().zip(kinds).find(|(_, kind)| {
            *kind == Some("file") || (!offline && *kind == Some("hls"))
        }) {
            let path = ctx.relay.register("", source.clone());
            return Some(path.trim_start_matches('/').to_string());
        }
    }
    None
}

async fn post_warm(State(ctx): State<ListenerContext>, Json(body): Json<Value>) -> Response {
    let mtype = body.get("type").and_then(|v| v.as_str()).unwrap_or("");
    let id = body.get("id").and_then(|v| v.as_str()).unwrap_or("");
    if !matches!(mtype, "movie" | "series") || !IMDB_EP_RE.is_match(id) {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "invalid title" }))).into_response();
    }
    let discovery_only = body
        .get("discoveryOnly")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let target_id = if mtype == "series" && !id.contains(':') {
        let desc = ctx.coord.describe_title(mtype, id, None, None).await;
        match desc.get("next").and_then(|n| n.get("id")).and_then(|v| v.as_str()) {
            Some(s) => s.to_string(),
            None => return Json(json!({ "ok": true, "queued": false })).into_response(),
        }
    } else {
        id.to_string()
    };
    ctx.coord.enqueue_warm(mtype, &target_id, discovery_only);
    Json(json!({
        "ok": true,
        "id": target_id,
        "cache": ctx.coord.cache_state_json(mtype, &target_id),
        "queued": true
    }))
    .into_response()
}

async fn post_watched(State(ctx): State<ListenerContext>, Json(body): Json<Value>) -> Response {
    if let (Some(t), Some(id)) = (
        body.get("type").and_then(|v| v.as_str()),
        body.get("id").and_then(|v| v.as_str()),
    ) {
        ctx.coord.mark_watched(t, id);
    }
    Json(json!({ "ok": true })).into_response()
}

async fn post_watch(State(ctx): State<ListenerContext>, Json(body): Json<Value>) -> Response {
    let mtype = body.get("type").and_then(|v| v.as_str()).unwrap_or("");
    let id = body.get("id").and_then(|v| v.as_str()).unwrap_or("");
    if !matches!(mtype, "movie" | "series") || !ID_RE.is_match(id) {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "invalid type or id" }))).into_response();
    }
    let name = body.get("name").and_then(|v| v.as_str());
    let source = body.get("source").and_then(|v| v.as_str());
    let entry = ctx.coord.db.record_history(mtype, id, name, source);
    ctx.coord.predict_next(mtype, id, source);
    let next = if mtype == "series" {
        ctx.coord.cinemeta.next_episode(id).await.map(|n| n.id)
    } else {
        None
    };
    Json(json!({ "ok": true, "opens": entry.opens, "next": next })).into_response()
}

async fn get_incidents(State(ctx): State<ListenerContext>) -> Response {
    Json(json!({ "incidents": ctx.coord.incidents.list(50) })).into_response()
}

async fn post_incident(
    State(ctx): State<ListenerContext>,
    Json(input): Json<ClientIncidentInput>,
) -> Response {
    let media_record = match (input.media_type.as_deref(), input.media_id.as_deref()) {
        (Some(mt), Some(mid)) => ctx.coord.get_record(mt, mid),
        _ => None,
    };
    let context = json!({
        "device": input.device,
        "clientLogs": input.logs,
        "mediaRecord": media_record,
        "providerHealth": ctx.coord.providers.health_snapshot(),
        "torrentdConnected": ctx.coord.torrent.is_connected(),
        "freeBytes": ctx.coord.free_bytes.load(Ordering::Relaxed)
    });
    let res = ctx.coord.incidents.report(
        "client",
        input.diagnostic_id,
        &input.code,
        input.message.as_deref().unwrap_or("Playback failed"),
        input.media_type.as_deref(),
        input.media_id.as_deref(),
        input.platform.as_deref(),
        context,
    );
    Json(res).into_response()
}

async fn post_resolve_incident(
    State(ctx): State<ListenerContext>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    let resolved = ctx.coord.incidents.resolve(&id);
    Json(json!({ "ok": resolved })).into_response()
}

async fn serve_vod(
    State(ctx): State<ListenerContext>,
    method: Method,
    headers: HeaderMap,
    AxumPath((b64, rest)): AxumPath<(String, String)>,
) -> Response {
    let Some(key) = unb64_url(&b64) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if rest.contains("..") {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let owner = ctx.coord.resolve_key(&key).unwrap_or(key);
    if let Some((mt, mid)) = owner.split_once(':') {
        ctx.coord.heartbeat(mt, mid);
    }
    let Some(file) = ctx.coord.media.vod_file(&owner, &rest) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let ct = if rest.ends_with(".m3u8") {
        "application/vnd.apple.mpegurl"
    } else if rest.ends_with(".vtt") {
        "text/vtt; charset=utf-8"
    } else if rest.ends_with("init.mp4") {
        "video/mp4"
    } else {
        "video/iso.segment"
    };
    let reader = ReaderGuard::new(ctx.coord.clone(), owner);
    hold_response(serve_static_range(method, &headers, &file, ct, true).await, reader)
}

async fn serve_live(
    State(ctx): State<ListenerContext>,
    method: Method,
    headers: HeaderMap,
    AxumPath((b64, rest)): AxumPath<(String, String)>,
) -> Response {
    let Some(key) = unb64_url(&b64) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if rest.contains("..") {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let owner = ctx.coord.resolve_key(&key).unwrap_or(key);
    if let Some((mt, mid)) = owner.split_once(':') {
        ctx.coord.heartbeat(mt, mid);
    }

    let Some(session) = ctx.coord.media.live_sessions.get(&owner).map(|s| s.clone()) else {
        // Only fall back to VOD for a fresh master/root playlist load. Never mix incompatible
        // live (4s) and VOD (6s) segment indices or init.mp4 files on an in-flight player.
        if rest == "index.m3u8" {
            return serve_vod(State(ctx), method, headers, AxumPath((b64, rest))).await;
        }
        return StatusCode::GONE.into_response();
    };

    let reader = ReaderGuard::new(ctx.coord.clone(), owner.clone());
    if rest.ends_with(".m3u8") {
        if !session.is_ready() {
            return Response::builder()
                .status(StatusCode::SERVICE_UNAVAILABLE)
                .header("retry-after", "2")
                .body(Body::empty())
                .unwrap();
        }
        let Some(body) = session.render_playlist(&rest) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        let builder = Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "application/vnd.apple.mpegurl")
            .header("cache-control", "no-store")
            .header("access-control-allow-origin", "*")
            .header("content-length", body.len());
        return if method == Method::HEAD {
            builder.body(Body::empty()).unwrap()
        } else {
            builder.body(Body::from(body)).unwrap()
        };
    }

    let file = if session.progressive_vod {
        match session.wait_for_segment(&rest, Duration::from_secs(45)).await {
            crate::media::SegmentWait::Ready(p) => p,
            crate::media::SegmentWait::Timeout => {
                return Response::builder()
                    .status(StatusCode::SERVICE_UNAVAILABLE)
                    .header("retry-after", "2")
                    .header("cache-control", "no-store")
                    .body(Body::empty())
                    .unwrap();
            }
            crate::media::SegmentWait::Failed | crate::media::SegmentWait::Missing => {
                return StatusCode::NOT_FOUND.into_response();
            }
        }
    } else {
        let Some(f) = ctx.coord.media.live_file(&owner, &rest) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        f
    };
    let ct = if rest.ends_with("init.mp4") {
        "video/mp4"
    } else if rest.ends_with(".vtt") {
        "text/vtt; charset=utf-8"
    } else {
        "video/iso.segment"
    };
    hold_response(serve_static_range(method, &headers, &file, ct, true).await, reader)
}

/// Loopback-only growing-file byte-range server used by local ffmpeg for seekable MP4/MOV live HLS.
async fn serve_internal_source(
    State(ctx): State<ListenerContext>,
    method: Method,
    headers: HeaderMap,
    AxumPath(b64): AxumPath<String>,
) -> Response {
    let host = headers
        .get("host")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !host.starts_with("127.0.0.1:") && !host.starts_with("[::1]:") {
        return StatusCode::NOT_FOUND.into_response();
    }
    let Some(key) = unb64_url(&b64) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let owner = ctx.coord.resolve_key(&key).unwrap_or(key);
    let Some(rec) = ctx.coord.items.get(&owner).map(|r| r.clone()) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let Some(src) = rec.source_path.clone() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let total = rec.total_bytes.max(0) as u64;
    if total == 0 {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let Some((start, end, status)) = parse_range(
        headers.get("range").and_then(|v| v.to_str().ok()),
        total,
    ) else {
        return Response::builder()
            .status(StatusCode::RANGE_NOT_SATISFIABLE)
            .header("content-range", format!("bytes */{total}"))
            .body(Body::empty())
            .unwrap();
    };
    let len = end - start + 1;
    let mut builder = Response::builder()
        .status(status)
        .header("content-type", mime_for_path(Path::new(&src)))
        .header("accept-ranges", "bytes")
        .header("content-length", len);
    if status == StatusCode::PARTIAL_CONTENT {
        builder = builder.header("content-range", format!("bytes {start}-{end}/{total}"));
    }
    if method == Method::HEAD {
        return builder.body(Body::empty()).unwrap();
    }

    let torrent = ctx.coord.torrent.clone();
    let info_hash = rec.info_hash.clone();
    let file_index = rec.file_index;
    let file_offset = rec.file_offset;
    let total_i64 = rec.total_bytes;
    let is_complete = rec.state == "complete";

    let stream = async_stream::stream! {
        let mut file = match tokio::fs::File::open(&src).await {
            Ok(f) => f,
            Err(e) => {
                yield Err(e);
                return;
            }
        };
        let (_tx, mut cancel_rx) = tokio::sync::watch::channel(false);
        let mut offset = start as i64;
        let end_i64 = end as i64;
        let mut buf = vec![0u8; 256 * 1024];
        while offset <= end_i64 {
            let avail = if is_complete {
                end_i64
            } else {
                crate::media::wait_for_byte_range(
                    &torrent,
                    &info_hash,
                    file_index,
                    file_offset,
                    total_i64,
                    offset,
                    offset,
                    Duration::from_secs(120),
                    &mut cancel_rx,
                )
                .await
            };
            if avail < offset {
                yield Err(std::io::Error::new(std::io::ErrorKind::TimedOut, "piece wait timeout"));
                return;
            }
            let want = (buf.len() as i64)
                .min(end_i64 - offset + 1)
                .min(avail - offset + 1) as usize;
            if let Err(e) = file.seek(std::io::SeekFrom::Start(offset as u64)).await {
                yield Err(e);
                return;
            }
            match file.read(&mut buf[..want]).await {
                Ok(0) => return,
                Ok(n) => {
                    offset += n as i64;
                    yield Ok(bytes::Bytes::copy_from_slice(&buf[..n]));
                }
                Err(e) => {
                    yield Err(e);
                    return;
                }
            }
        }
    };
    builder.body(Body::from_stream(stream)).unwrap()
}

async fn play_cache(
    State(ctx): State<ListenerContext>,
    method: Method,
    headers: HeaderMap,
    path: AxumPath<String>,
    Query(mut query): Query<HashMap<String, String>>,
) -> Response {
    if ctx.coord.config.release.is_some() {
        query.entry("mode".into()).or_insert_with(|| "vod".into());
    }
    play_title(State(ctx), method, headers, path, Query(query)).await
}

async fn play_title(
    State(ctx): State<ListenerContext>,
    method: Method,
    headers: HeaderMap,
    AxumPath(b64): AxumPath<String>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    ctx.coord.metrics_requests.fetch_add(1, Ordering::Relaxed);
    let Some(key) = unb64_url(&b64) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let Some((mtype, id)) = key.split_once(':') else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    if !matches!(mtype, "movie" | "series") || !ID_RE.is_match(id) {
        return StatusCode::BAD_REQUEST.into_response();
    }

    let mode = q.get("mode").map(|s| s.as_str()).unwrap_or("");
    let hops: u32 = q.get("wait").and_then(|s| s.parse().ok()).unwrap_or(0);

    let mut rec = ctx.coord.get_record(mtype, id);
    if rec.is_none() || rec.as_ref().map(|r| r.state == "error").unwrap_or(false) {
        rec = ctx.coord.ensure(mtype, id, "play", ctx.away, None).await;
    }
    let Some(rec) = rec.filter(|record| record.state != "error") else {
        if let Some(path) = compatible_direct(&ctx, mtype, id, mode == "vod", None).await {
            return Response::builder()
                .status(StatusCode::TEMPORARY_REDIRECT)
                .header("location", format!("{}/{}", ctx.base_url, path))
                .header("cache-control", "no-store")
                .body(Body::empty())
                .unwrap();
        }
        return Response::builder()
            .status(StatusCode::SERVICE_UNAVAILABLE)
            .header("retry-after", "5")
            .body(Body::empty())
            .unwrap();
    };

    ctx.coord.heartbeat(mtype, id);
    ctx.coord.db.record_history(mtype, id, None, Some(&rec.provider));
    ctx.coord.predict_next(mtype, id, Some(&rec.provider));

    // Native / HLS streaming redirect when VOD HLS is ready and caller didn't request progressive mp4
    if mode != "vod" && ctx.coord.media.is_vod_ready(&rec.id, &rec.info_hash, rec.file_index) {
        let loc = format!("{}/{}", ctx.base_url, playback_path(ctx.coord.config.release.as_deref(), "vod", &rec.id, "/index.m3u8"));
        return Response::builder()
            .status(StatusCode::TEMPORARY_REDIRECT)
            .header("location", loc)
            .header("cache-control", "no-store")
            .body(Body::empty())
            .unwrap();
    }
    if mode != "vod" && ctx.coord.media.is_live_ready(&rec.id, &rec.info_hash, rec.file_index) {
        let loc = format!("{}/{}", ctx.base_url, playback_path(ctx.coord.config.release.as_deref(), "live", &rec.id, "/index.m3u8"));
        return Response::builder()
            .status(StatusCode::TEMPORARY_REDIRECT)
            .header("location", loc)
            .header("cache-control", "no-store")
            .body(Body::empty())
            .unwrap();
    }

    // If file is ready on disk (MP4 or complete source), serve with zero-copy byte-range!
    if rec.state == "complete" {
        let audio_pending = rec.verified_audio.is_none()
            && rec.probe_json.is_none()
            && ctx.coord.packaging_tasks.contains_key(&rec.id);
        if !audio_pending {
        if let Some(path_str) = rec.mp4_path.as_deref().or(rec.source_path.as_deref()) {
            let p = PathBuf::from(path_str);
            if p.is_file() {
                let reader = ReaderGuard::new(ctx.coord.clone(), rec.id.clone());
                let ct = mime_for_path(&p);
                return hold_response(serve_static_range(method, &headers, &p, ct, false).await, reader);
            }
        }
        // If raw source was dropped in single-copy mode and VOD is ready, redirect to VOD HLS
        if ctx.coord.media.is_vod_ready(&rec.id, &rec.info_hash, rec.file_index) {
            let loc = format!("{}/{}", ctx.base_url, playback_path(ctx.coord.config.release.as_deref(), "vod", &rec.id, "/index.m3u8"));
            return Response::builder()
                .status(StatusCode::TEMPORARY_REDIRECT)
                .header("location", loc)
                .header("cache-control", "no-store")
                .body(Body::empty())
                .unwrap();
        }
        }
    }

    // Wait briefly (header_wait_secs) for opening bytes or completion using watch channel
    let deadline = tokio::time::Instant::now() + Duration::from_secs(ctx.coord.config.header_wait_secs);
    let _ = ctx
        .coord
        .torrent
        .set_window(&rec.info_hash, rec.file_index, 0, 32 * 1024 * 1024)
        .await;
    while tokio::time::Instant::now() < deadline {
        if let Some(latest) = ctx.coord.get_record(mtype, id) {
            if latest.state == "complete" {
                let audio_pending = latest.verified_audio.is_none()
                    && latest.probe_json.is_none()
                    && ctx.coord.packaging_tasks.contains_key(&latest.id);
                if audio_pending {
                    tokio::time::sleep(Duration::from_millis(150)).await;
                    continue;
                }
                if mode != "vod" && ctx.coord.media.is_vod_ready(&latest.id, &latest.info_hash, latest.file_index) {
                    let loc = format!("{}/{}", ctx.base_url, playback_path(ctx.coord.config.release.as_deref(), "vod", &latest.id, "/index.m3u8"));
                    return Response::builder()
                        .status(StatusCode::TEMPORARY_REDIRECT)
                        .header("location", loc)
                        .header("cache-control", "no-store")
                        .body(Body::empty())
                        .unwrap();
                }
                if let Some(p) = latest.mp4_path.as_deref().or(latest.source_path.as_deref()) {
                    let pb = PathBuf::from(p);
                    if pb.is_file() {
                        let reader = ReaderGuard::new(ctx.coord.clone(), latest.id.clone());
                        let response = serve_static_range(method, &headers, &pb, mime_for_path(&pb), false).await;
                        return hold_response(response, reader);
                    }
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    if method == Method::GET && hops < 8 {
        let mut next_url = format!("{}/play/{}?wait={}", ctx.base_url, playback_key(ctx.coord.config.release.as_deref(), &b64), hops + 1);
        if !mode.is_empty() {
            next_url.push_str(&format!("&mode={mode}"));
        }
        return Response::builder()
            .status(StatusCode::TEMPORARY_REDIRECT)
            .header("location", next_url)
            .header("cache-control", "no-store")
            .body(Body::empty())
            .unwrap();
    }

    Response::builder()
        .status(StatusCode::SERVICE_UNAVAILABLE)
        .header("retry-after", "5")
        .body(Body::empty())
        .unwrap()
}

async fn serve_subtitle(
    State(ctx): State<ListenerContext>,
    method: Method,
    headers: HeaderMap,
    AxumPath(raw): AxumPath<String>,
) -> Response {
    let b64 = raw.strip_suffix(".srt").unwrap_or(&raw);
    let Some(key) = unb64_url(b64) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let Some((mt, id)) = key.split_once(':') else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let Some(rec) = ctx.coord.get_record(mt, id) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let Some(srt) = rec.srt_path else {
        return StatusCode::NOT_FOUND.into_response();
    };
    serve_static_range(method, &headers, Path::new(&srt), "application/x-subrip", false).await
}

async fn serve_library_file(
    State(ctx): State<ListenerContext>,
    method: Method,
    headers: HeaderMap,
    AxumPath(b64): AxumPath<String>,
) -> Response {
    let Some(rel) = unb64_url(&b64) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let full = ctx.coord.config.media_dir.join(rel);
    let Ok(canon) = std::fs::canonicalize(&full) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let Ok(root) = std::fs::canonicalize(&ctx.coord.config.media_dir) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if !canon.starts_with(&root) {
        return StatusCode::NOT_FOUND.into_response();
    }
    serve_static_range(method, &headers, &canon, mime_for_path(&canon), false).await
}

async fn serve_relay(
    State(ctx): State<ListenerContext>,
    method: Method,
    headers: HeaderMap,
    AxumPath(token): AxumPath<String>,
) -> Response {
    ctx.relay.serve(method, &headers, &token, &ctx.base_url).await
}

async fn handle_catalog(
    State(ctx): State<ListenerContext>,
    AxumPath((mtype, rest)): AxumPath<(String, String)>,
) -> Response {
    let id = rest.strip_suffix(".json").unwrap_or(&rest);
    if mtype == "series" && id.starts_with("pi-channels") {
        return json_cors(ctx.coord.channels.catalog().await, StatusCode::OK);
    }
    if mtype == "series" && id.starts_with("up-next") {
        let mut metas = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for entry in ctx.coord.db.list_history(40) {
            if entry.media_type != "series" {
                continue;
            }
            let Some(p) = crate::cinemeta::parse_series_id(&entry.id) else {
                continue;
            };
            if !seen.insert(p.imdb_id.clone()) {
                continue;
            }
            let next = ctx.coord.cinemeta.next_episode(&entry.id).await;
            let Some(meta) = ctx.coord.cinemeta.get_meta("series", &p.imdb_id).await else {
                continue;
            };
            let next_id = next.as_ref().map(|n| n.id.clone()).unwrap_or(entry.id.clone());
            let label = next
                .as_ref()
                .map(|n| format!("S{}E{} · {}", n.season, n.episode, n.name))
                .unwrap_or_else(|| "series complete".into());
            metas.push(json!({
                "id": next_id,
                "type": "series",
                "name": meta.name.unwrap_or(p.imdb_id),
                "poster": meta.poster.or(meta.background),
                "description": label
            }));
        }
        return json_cors(json!({ "metas": metas }), StatusCode::OK);
    }
    json_cors(json!({ "metas": [] }), StatusCode::OK)
}

async fn handle_meta(
    State(ctx): State<ListenerContext>,
    AxumPath((mtype, rest)): AxumPath<(String, String)>,
) -> Response {
    let id = rest.strip_suffix(".json").unwrap_or(&rest);
    if mtype == "series" {
        if let Some(chan) = id.strip_prefix("pichan:") {
            let meta = ctx.coord.channels.meta(chan).await;
            return json_cors(json!({ "meta": meta, "cacheMaxAge": 60 }), StatusCode::OK);
        }
    }
    let meta = ctx.coord.cinemeta.get_meta(&mtype, id).await;
    json_cors(json!({ "meta": meta }), StatusCode::OK)
}

async fn handle_stream(
    State(ctx): State<ListenerContext>,
    AxumPath((mtype, rest)): AxumPath<(String, String)>,
) -> Response {
    let id = rest.strip_suffix(".json").unwrap_or(&rest);
    if mtype == "series" && id.starts_with("pichan:") {
        let Some(tuned) = ctx.coord.channels.resolve(id).await else {
            return json_cors(json!({ "streams": [] }), StatusCode::OK);
        };
        return build_stream_list(&ctx, &tuned.slot.media_type, &tuned.slot.id).await;
    }
    if !matches!(mtype.as_str(), "movie" | "series") || !ID_RE.is_match(id) {
        return json_cors(json!({ "error": "invalid id" }), StatusCode::BAD_REQUEST);
    }
    build_stream_list(&ctx, &mtype, id).await
}

async fn build_stream_list(ctx: &ListenerContext, mtype: &str, id: &str) -> Response {
    let key = format!("{mtype}:{id}");
    let play_url = format!("{}/{}", ctx.base_url, playback_path(ctx.coord.config.release.as_deref(), "play", &key, ""));
    let cached = ctx.coord.get_record(mtype, id);
    let search = if cached.as_ref().map(|r| r.state == "complete").unwrap_or(false) {
        None
    } else {
        Some(ctx.coord.providers.search(mtype, id, ctx.away).await)
    };
    let mut streams = Vec::new();
    if let Some(rec) = &cached {
        streams.push(json!({
            "name": "Mini · Play now",
            "title": format!("{}{}", rec.resolution.map(|r| format!("{r}p · ")).unwrap_or_default(), if rec.state == "complete" { "Cached" } else { "Preparing" }),
            "url": play_url,
            "behaviorHints": { "bingeGroup": "mini-auto", "filename": rec.filename }
        }));
    } else if let Some(s) = &search {
        if let Some(top) = s.all.first() {
            streams.push(json!({
                "name": "Mini · Play now",
                "title": format!("{} · {} seeders", top.filename, top.seeders),
                "url": play_url,
                "behaviorHints": { "bingeGroup": "mini-auto", "filename": top.filename }
            }));
        }
        for d in s.direct.iter().filter(|_| !crate::coordinator::requires_episode_title(&key)).take(3) {
            let relay_url = ctx.relay.register(
                &ctx.base_url,
                RelaySource {
                    url: d.url.clone(),
                    headers: d.headers.clone(),
                    provider: d.provider.clone(),
                    media_type: Some(mtype.to_string()),
                    media_id: Some(id.to_string()),
                },
            );
            streams.push(json!({
                "name": format!("Mini · {}", d.provider),
                "title": d.title,
                "url": relay_url
            }));
        }
    }
    json_cors(
        json!({
            "streams": streams,
            "cacheMaxAge": 0,
            "providers": search.map(|s| s.providers).unwrap_or_default()
        }),
        StatusCode::OK,
    )
}

async fn serve_static_range(
    method: Method,
    req_headers: &HeaderMap,
    path: &Path,
    content_type: &str,
    no_store: bool,
) -> Response {
    let Ok(meta) = tokio::fs::metadata(path).await else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let total = meta.len();
    let range = parse_range(
        req_headers.get("range").and_then(|v| v.to_str().ok()),
        total,
    );
    let Some((start, end, status)) = range else {
        return Response::builder()
            .status(StatusCode::RANGE_NOT_SATISFIABLE)
            .header("content-range", format!("bytes */{total}"))
            .body(Body::empty())
            .unwrap();
    };
    let len = if total == 0 { 0 } else { end - start + 1 };
    let mut builder = Response::builder()
        .status(status)
        .header("content-type", content_type)
        .header("accept-ranges", "bytes")
        .header("access-control-allow-origin", "*")
        .header("content-length", len);
    if no_store {
        builder = builder.header("cache-control", "no-store");
    }
    if status == StatusCode::PARTIAL_CONTENT {
        builder = builder.header("content-range", format!("bytes {start}-{end}/{total}"));
    }
    if method == Method::HEAD || len == 0 {
        return builder.body(Body::empty()).unwrap();
    }
    let Ok(mut file) = tokio::fs::File::open(path).await else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if start > 0 && file.seek(std::io::SeekFrom::Start(start)).await.is_err() {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    let stream = ReaderStream::with_capacity(file.take(len), 256 * 1024);
    builder.body(Body::from_stream(stream)).unwrap()
}

fn parse_range(header: Option<&str>, total: u64) -> Option<(u64, u64, StatusCode)> {
    let Some(h) = header else {
        return Some((0, total.saturating_sub(1), StatusCode::OK));
    };
    if total == 0 {
        return None;
    }
    let spec = h.strip_prefix("bytes=")?;
    let (a, b) = spec.split_once('-')?;
    if a.is_empty() {
        let suffix: u64 = b.parse().ok()?;
        if suffix == 0 {
            return None;
        }
        let start = total.saturating_sub(suffix);
        return Some((start, total - 1, StatusCode::PARTIAL_CONTENT));
    }
    let start: u64 = a.parse().ok()?;
    let end: u64 = if b.is_empty() {
        total - 1
    } else {
        b.parse::<u64>().ok()?.min(total - 1)
    };
    if start >= total || end < start {
        return None;
    }
    Some((start, end, StatusCode::PARTIAL_CONTENT))
}

fn mime_for_path(path: &Path) -> &'static str {
    match path
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_lowercase())
        .as_deref()
    {
        Some("mp4") | Some("m4v") => "video/mp4",
        Some("mov") => "video/quicktime",
        Some("mkv") => "video/x-matroska",
        Some("webm") => "video/webm",
        Some("ts") => "video/mp2t",
        Some("avi") => "video/x-msvideo",
        Some("srt") => "application/x-subrip",
        Some("vtt") => "text/vtt; charset=utf-8",
        _ => "application/octet-stream",
    }
}

fn esc(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

struct ReaderGuard {
    coord: Coordinator,
    key: String,
}

impl ReaderGuard {
    fn new(coord: Coordinator, key: String) -> Self {
        coord.adjust_reader(&key, 1);
        Self { coord, key }
    }
}

impl Drop for ReaderGuard {
    fn drop(&mut self) {
        self.coord.adjust_reader(&self.key, -1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cinemeta::CinemetaMeta;
    use crate::providers::{
        audio_hint, bad_release, english_audio, playability, undesirable, wrong_show, AudioHint,
        Candidate,
    };
    use crate::torrent_client::PieceMap;

    #[test]
    fn range_parsing_edges() {
        assert_eq!(parse_range(None, 1000), Some((0, 999, StatusCode::OK)));
        assert_eq!(parse_range(Some("bytes=0-99"), 1000), Some((0, 99, StatusCode::PARTIAL_CONTENT)));
        assert_eq!(parse_range(Some("bytes=500-"), 1000), Some((500, 999, StatusCode::PARTIAL_CONTENT)));
        assert_eq!(parse_range(Some("bytes=-200"), 1000), Some((800, 999, StatusCode::PARTIAL_CONTENT)));
        assert_eq!(parse_range(Some("bytes=1000-1200"), 1000), None);
        assert_eq!(parse_range(Some("bytes=500-100"), 1000), None);
    }

    #[test]
    fn piece_map_contiguous_span() {
        let mut pm = PieceMap::empty(1024, 8);
        assert_eq!(pm.available_end(0, 8192, 0), -1);
        pm.set_piece(0);
        pm.set_piece(1);
        pm.set_piece(3);
        assert_eq!(pm.available_end(0, 8192, 0), 2047);
        assert_eq!(pm.available_end(0, 8192, 1024), 2047);
        assert_eq!(pm.available_end(0, 8192, 2048), -1);
        assert_eq!(pm.available_end(0, 8192, 3072), 4095);
    }

    #[test]
    fn release_vetting_rules() {
        assert!(wrong_show("The Bear", "The Bear Club S01E01 1080p.mkv"));
        assert!(!wrong_show("The Bear", "The.Bear.S01E01.1080p.WEB-DL.mkv"));
        let c = Candidate {
            provider: "Torrentio".into(),
            info_hash: "a".repeat(40),
            file_index: 0,
            filename: "Show.S01E01.AI.Upscale.4K.mkv".into(),
            title: "Show".into(),
            seeders: 50,
            size_bytes: Some(500_000_000),
            source: None,
            resolution: Some(2160),
            required_audio: None,
        };
        assert!(bad_release(&c));
        let dub = Candidate {
            filename: "Anime.S01E01.Dual.Audio.1080p.mkv".into(),
            ..c
        };
        assert!(english_audio(&dub));
    }

    fn cand(filename: &str, title: &str) -> Candidate {
        Candidate {
            provider: "Test".into(),
            info_hash: "b".repeat(40),
            file_index: 0,
            filename: filename.into(),
            title: title.into(),
            seeders: 50,
            size_bytes: Some(500_000_000),
            source: None,
            resolution: Some(1080),
            required_audio: None,
        }
    }

    #[test]
    fn audio_classification_matches_real_providers() {
        // StremThru Torz Japanese-only audio with English subtitles must be NonEnglish
        let mtbb = cand(
            "[MTBB] Shingeki no Kyojin - 03 (BD 1080p) [67CDBAC6].mkv",
            "💿 BDRip 🎞️ HEVC | 👤 52 | 🎙️ 🇯🇵 | 💬 🇬🇧 | 📄 [MTBB] Shingeki no Kyojin - 03.mkv",
        );
        assert_eq!(audio_hint(&mtbb), AudioHint::NonEnglish);

        // StremThru Torz German+Japanese with English subtitles must be NonEnglish and undesirable
        let german = cand(
            "Attack.on.Titan.2013.S01E03.GERMAN.Dubbed.DL.1080p.BD.Opus.2.0.10bit.AV1-PHTMini.mkv",
            "🎞️ AV1 | 👤 84 | 🎙️ 🇩🇪 🇯🇵 | 💬 🇩🇪 🇬🇧",
        );
        assert_eq!(audio_hint(&german), AudioHint::NonEnglish);
        assert!(undesirable(&german));
        assert_eq!(playability(&german), 2);

        // French VFF MULTi must NOT be treated as English
        let french = cand(
            "Shingeki No Kyojin (L'Attaque des Titans) (2013) S01E03 MULTi VFF 1080p 10bit Bluray EAC3 2.0 x265-ASKO.mkv",
            "📄 Shingeki No Kyojin S01E03 MULTi VFF | 🌎/🇫🇷",
        );
        assert_eq!(audio_hint(&french), AudioHint::NonEnglish);
        assert!(undesirable(&french));

        // Russian MVO must be NonEnglish and undesirable
        let russian = cand(
            "Fullmetal.Alchemist.Brotherhood.2009.E01.MVO.STEPonee.mp4",
            "Fullmetal.Alchemist.Brotherhood.2009.E01.MVO.STEPonee.mp4",
        );
        assert_eq!(audio_hint(&russian), AudioHint::NonEnglish);
        assert!(undesirable(&russian));

        // StremThru Torz Japanese+English dual audio
        let garshasp = cand(
            "Attack on Titan (2013) - S01E03 (1080p BluRay x265 Garshasp).mkv",
            "🎞️ HEVC | 👤 86 | 🎙️ 🇯🇵 🇬🇧 | 💬 🇬🇧",
        );
        assert_eq!(audio_hint(&garshasp), AudioHint::English);
        assert_eq!(playability(&garshasp), 1);

        // StremThru Torz 🌐 🇬🇧 🇯🇵
        let ime = cand(
            "Attack on Titan (2013) - S01E03 (1080p BluRay x265 ImE).mkv",
            "💿 BluRay 🎞️ HEVC | 👤 83 | 🌐 🇬🇧 🇯🇵",
        );
        assert_eq!(audio_hint(&ime), AudioHint::English);

        // TorrentClaw 🔊 dual-audio · 🇺🇸🇯🇵
        let judas = cand(
            "[Judas] Shingeki no Kyojin (Attack on Titan) (Season 1) [BD 1080p][HEVC x265 10bit][Dual-Audio][Eng-Subs]",
            "🔵 64/100 · 👤 97 | 🔊 dual-audio · 2.0 · 🇺🇸🇯🇵 | 💬 🇺🇸",
        );
        assert_eq!(audio_hint(&judas), AudioHint::English);

        // Italian+English Family Guy should be EnglishMultiForeign so clean untagged English beats it
        let ita_fg = cand(
            "I.Griffin.S01E05.Eroe.non.per.caso.WEBMux.1080p.x264.iTA.ENG.AAC.Subs-Maleno85.Sylar.T7ST.mkv",
            "I.Griffin.S01E05.1080p.iTA.ENG.mkv",
        );
        assert_eq!(audio_hint(&ita_fg), AudioHint::EnglishMultiForeign);

        // Untagged Western show and untagged anime torrent are Unknown
        let fg = cand(
            "Family.Guy.S02E06.1080p.DSNP.WEB-DL.AAC2.0.H.264-PHOENiX.mkv",
            "Family.Guy.S02E06.1080p.mkv",
        );
        assert_eq!(audio_hint(&fg), AudioHint::Unknown);

        let rapta = cand(
            "Shingeki no Kyojin - S01E03.mkv",
            "Attack on Titan/Shingeki no Kyojin ALL SEASONS 1080p WEBRip 10bits x265-Rapta | 👤 304 ⚙️ NyaaSi",
        );
        assert_eq!(audio_hint(&rapta), AudioHint::Unknown);
    }

    #[test]
    fn foreign_origin_detection() {
        let aot = CinemetaMeta {
            id: "tt2560140".into(),
            name: Some("Attack on Titan".into()),
            poster: None,
            background: None,
            year: None,
            release_info: None,
            runtime: None,
            country: Some("Japan".into()),
            genres: Some(vec!["Animation".into(), "Action".into()]),
            videos: None,
        };
        assert!(aot.is_foreign_origin());

        let grinch = CinemetaMeta {
            id: "tt0170016".into(),
            name: Some("How the Grinch Stole Christmas".into()),
            country: Some("Germany, United States".into()),
            genres: Some(vec!["Comedy".into(), "Family".into()]),
            ..aot.clone()
        };
        assert!(!grinch.is_foreign_origin());

        let spirited = CinemetaMeta {
            id: "tt0245429".into(),
            name: Some("Spirited Away".into()),
            country: Some("Japan, United States".into()),
            genres: Some(vec!["Animation".into(), "Adventure".into()]),
            ..aot
        };
        assert!(spirited.is_foreign_origin());
    }
}
use crate::incidents::ClientIncidentInput;
