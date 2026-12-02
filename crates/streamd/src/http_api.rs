use crate::coordinator::{Coordinator, SourcePreferences};
use crate::db::{blocking, now_ms, MyListItem};
use crate::deployment::{hold_response, protect_playback, PlaybackGate};
use crate::incidents::ClientIncidentInput;
use crate::relay::{Relay, RelaySource};
use axum::body::Body;
use axum::extract::{ConnectInfo, Path as AxumPath, Query, State};
use axum::http::{HeaderMap, Method, StatusCode, Uri};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::Engine as _;
use futures_util::{future::join_all, stream::Stream, StreamExt};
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
    Regex::new(r"^/(healthz(\?|$)|api/(events|playback/prepare|channels|station/ready|title|warm|watched|mylist|mylist/snapshot|continue|incidents)(\?|$)|play/|relay/|live/|vod/)").unwrap()
});

pub fn b64_url(input: &str) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(input.as_bytes())
}

pub fn playback_key(release: Option<&str>, key: &str) -> String {
    match release { Some(r) => format!("{r}~{key}"), None => key.to_owned() }
}

pub fn playback_path(release: Option<&str>, kind: &str, key: &str, suffix: &str) -> String {
    format!("{kind}/{}{suffix}", playback_key(release, &b64_url(key)))
}

pub fn unb64_url(input: &str) -> Option<String> {
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(input)
        .or_else(|_| base64::engine::general_purpose::URL_SAFE.decode(input)).ok()?;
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
        .route("/relay/{token}", get(serve_relay).head(serve_relay))
        .route_layer(axum::middleware::from_fn_with_state(ctx.playback_gate.clone(), protect_playback));
    Router::new().merge(playback)
        .route("/healthz", get(healthz))
        .route("/status.json", get(status_json))
        .route("/api/events", get(sse_events))
        .route("/api/mylist", get(get_mylist))
        .route("/api/mylist/snapshot", post(post_mylist_snapshot))
        .route("/api/channels", get(get_channels))
        .route("/api/continue", get(get_continue))
        .route("/api/title", get(get_title))
        .route("/api/station/ready", get(get_station_ready))
        .route("/api/warm", post(post_warm))
        .route("/api/watched", post(post_watched))
        .route("/api/incidents", post(post_incident))
        .route("/api/incidents/{id}/resolve", post(post_resolve_incident))
        .route("/internal-source/{b64}", get(serve_internal_source).head(serve_internal_source))
        .with_state(ctx)
}

pub fn build_public_router(ctx: ListenerContext, token: String) -> Router {
    let (inner, expected) = (build_router(ctx), format!("/{token}"));
    Router::new().fallback(move |mut req: axum::extract::Request| {
        let (expected, inner) = (expected.clone(), inner.clone());
        async move {
            let pq = req.uri().path_and_query().map_or("/", |x| x.as_str());
            let n = expected.len();
            if pq.len() <= n || pq.as_bytes()[n] != b'/' || !bool::from(pq.as_bytes()[..n].ct_eq(expected.as_bytes())) {
                return StatusCode::NOT_FOUND.into_response();
            }
            let rest = &pq[n..];
            if req.method() != Method::OPTIONS && !PUBLIC_ROUTES_RE.is_match(rest) {
                return StatusCode::NOT_FOUND.into_response();
            }
            let Ok(new_uri) = rest.parse::<Uri>() else { return StatusCode::BAD_REQUEST.into_response(); };
            *req.uri_mut() = new_uri;
            tower::ServiceExt::oneshot(inner, req).await.unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
    })
}

fn json_status(val: Value, status: StatusCode) -> Response {
    (status, Json(val)).into_response()
}

fn bad_req(msg: &str) -> Response {
    (StatusCode::BAD_REQUEST, Json(json!({ "error": msg }))).into_response()
}

fn redirect_no_store(loc: String) -> Response {
    Response::builder().status(StatusCode::TEMPORARY_REDIRECT)
        .header("location", loc).header("cache-control", "no-store")
        .body(Body::empty()).unwrap()
}

fn retry_503(secs: &str) -> Response {
    Response::builder().status(StatusCode::SERVICE_UNAVAILABLE)
        .header("retry-after", secs).body(Body::empty()).unwrap()
}

async fn healthz(State(ctx): State<ListenerContext>) -> Response {
    let free = ctx.coord.refresh_free_bytes();
    let ping = ctx.coord.torrent.ping().await.ok();
    let engine_ok = !ctx.coord.config.prefetch_enabled || ping.is_some();
    json_status(json!({
        "ok": engine_ok, "aria2": engine_ok, "engine": "torrentd-cpp",
        "freeBytes": free, "storageLow": free < ctx.coord.config.policy.min_free_bytes,
        "torrentd": ping,
        "warming": { "queued": ctx.coord.packaging_tasks.len(), "running": !ctx.coord.packaging_tasks.is_empty() }
    }), if engine_ok { StatusCode::OK } else { StatusCode::SERVICE_UNAVAILABLE })
}

async fn status_json(State(ctx): State<ListenerContext>) -> Response {
    let (free, used, ping) = (ctx.coord.refresh_free_bytes(), ctx.coord.used_bytes(), ctx.coord.torrent.ping().await.ok());
    let mut items: Vec<Value> = ctx.coord.items.iter().map(|e| {
        let (r, rt) = (e.value(), ctx.coord.runtime.get(e.key()));
        json!({
            "id": r.id, "type": r.media_type, "imdbId": r.imdb_id, "infoHash": r.info_hash,
            "fileIndex": r.file_index, "filename": r.filename, "provider": r.provider,
            "seeders": r.seeders, "resolution": r.resolution, "state": r.state, "reason": r.reason,
            "bytes": r.bytes, "totalBytes": r.total_bytes, "vodReady": r.vod_ready, "sourceDropped": r.source_dropped,
            "stagedAt": r.staged_at, "readyAt": r.ready_at, "watchedAt": r.watched_at, "evictAt": r.evict_at,
            "speed": rt.as_ref().map_or(0, |x| x.speed_bps),
            "activeReaders": rt.as_ref().map_or(0, |x| x.active_readers),
            "playbackUntil": rt.as_ref().map_or(0, |x| x.playback_until_ms), "error": r.error
        })
    }).collect();
    items.sort_by(|a, b| b["stagedAt"].as_i64().cmp(&a["stagedAt"].as_i64()));
    json_status(json!({
        "enabled": ctx.coord.config.prefetch_enabled, "engine": "streamd-rust + torrentd-cpp",
        "cacheDir": ctx.coord.config.cache_dir, "usedBytes": used, "diskBytes": used,
        "freeBytes": free, "maxBytes": ctx.coord.config.policy.max_bytes, "torrentd": ping,
        "items": items, "providerHealth": ctx.coord.providers.health_snapshot(),
        "history": ctx.coord.db.list_history(20), "vodPackages": ctx.coord.media.vod_sessions.len(),
    }), StatusCode::OK)
}

async fn sse_events(State(ctx): State<ListenerContext>) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let mut rx = ctx.coord.events.subscribe();
    let stream = async_stream::stream! {
        yield Ok(Event::default().retry(Duration::from_secs(3)).event("library").data("{}"));
        loop {
            let msg = tokio::select! { _ = ctx.shutdown.cancelled() => break, m = rx.recv() => m };
            match msg {
                Ok(ev) => yield Ok(Event::default().event(ev.event).data(ev.data)),
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => yield Ok(Event::default().event("library").data("{}")),
                Err(_) => break,
            }
        }
    };
    Sse::new(stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(20)).text("keep-alive"))
}

async fn get_mylist(State(ctx): State<ListenerContext>) -> Response {
    let coord = &ctx.coord;
    let items: Vec<Value> = futures_util::stream::iter(coord.db.list_mylist())
        .map(|it| async move { coord.describe_title(&it.media_type, &it.id, Some(&it.name), it.poster.as_deref()).await })
        .buffered(4).collect().await;
    Json(json!({ "items": items })).into_response()
}

#[derive(serde::Deserialize)]
struct MyListSnapshot { revision: i64, items: Vec<MyListItem> }

async fn post_mylist_snapshot(State(ctx): State<ListenerContext>, Json(snap): Json<MyListSnapshot>) -> Response {
    if snap.revision < 0 || snap.items.iter().any(|i| !IMDB_RE.is_match(&i.id) || !matches!(i.media_type.as_str(), "movie" | "series")) {
        return bad_req("invalid My List snapshot");
    }
    match ctx.coord.db.replace_app_mylist(snap.revision, &snap.items) {
        Ok(changed) => { if changed { ctx.coord.replan.notify_one(); } Json(json!({ "ok": true })).into_response() }
        Err(e) => { tracing::warn!("could not store My List snapshot: {e}"); StatusCode::INTERNAL_SERVER_ERROR.into_response() }
    }
}

async fn get_channels(State(ctx): State<ListenerContext>) -> Response {
    let lineup = ctx.coord.channels.summary(12).await;
    for ch in lineup.iter().filter(|c| c.on_air && c.slots.len() >= 2) {
        let (cur, next) = (&ch.slots[0], &ch.slots[1]);
        ctx.coord.channel_programs.insert(
            format!("{}:{}", cur.media_type, cur.id),
            ((next.media_type.clone(), next.id.clone()), cur.start + cur.minutes * 60_000),
        );
        ctx.coord.enqueue_warm(&cur.media_type, &cur.id, true);
    }
    Json(json!({ "channels": lineup })).into_response()
}

async fn get_continue(State(ctx): State<ListenerContext>) -> Response {
    let mut latest = HashMap::new();
    for p in ctx.coord.db.all_progress().into_iter().filter(|p| !p.reset) {
        latest.entry(p.show_id.clone())
            .and_modify(|cur: &mut crate::db::ProgressEntry| if p.updated_at > cur.updated_at { *cur = p.clone(); })
            .or_insert(p);
    }
    let mut recent: Vec<_> = latest.into_values().collect();
    recent.sort_by(|a, b| b.updated_at.cmp(&a.updated_at));
    let coord = &ctx.coord;
    let rows: Vec<(Value, i64)> = futures_util::stream::iter(recent.into_iter().take(20))
        .map(|entry| async move { (coord.describe_title(&entry.media_type, &entry.show_id, None, None).await, entry.updated_at) })
        .buffered(4).collect().await;
    let mut items = Vec::new();
    for (mut row, updated_at) in rows {
        if let Some(obj) = row.as_object_mut().filter(|o| o.get("next").is_some_and(|v| !v.is_null())) {
            obj.insert("updatedAt".into(), json!(updated_at));
            items.push(row);
        }
    }
    Json(json!({ "items": items })).into_response()
}

async fn get_title(State(ctx): State<ListenerContext>, Query(q): Query<HashMap<String, String>>) -> Response {
    let (mtype, id) = (q.get("type").map_or("", String::as_str), q.get("id").map_or("", String::as_str));
    if !matches!(mtype, "movie" | "series") || !IMDB_RE.is_match(id) { return bad_req("bad title"); }
    let mut desc = ctx.coord.describe_title(mtype, id, None, None).await;
    if let Some(nid) = desc.get("next").and_then(|n| n.get("id")).and_then(Value::as_str) {
        let nt = desc.get("next").and_then(|n| n.get("type")).and_then(Value::as_str).unwrap_or(mtype);
        ctx.coord.enqueue_warm(nt, nid, true);
    }
    let episodes: serde_json::Map<String, Value> = ctx.coord.db.progress_for_show(id).into_iter().map(|p| {
        (p.id, json!({ "watched": p.watched, "position": p.position, "duration": p.duration, "reset": p.reset, "updatedAt": p.updated_at }))
    }).collect();
    let ready = if mtype == "series" { ctx.coord.ready_episodes_for(id) } else { vec![] };
    if let Some(obj) = desc.as_object_mut() {
        obj.insert("episodes".into(), Value::Object(episodes));
        obj.insert("readyEpisodes".into(), json!(ready));
    }
    Json(desc).into_response()
}

async fn get_station_ready(State(ctx): State<ListenerContext>, Query(q): Query<HashMap<String, String>>) -> Response {
    let (mut ready, mut seen) = (serde_json::Map::new(), std::collections::HashSet::new());
    for show in q.get("shows").map_or("", String::as_str).split(',').map(str::trim).filter(|s| IMDB_RE.is_match(s)).take(12) {
        if seen.insert(show) {
            let eps = ctx.coord.ready_episodes_for(show);
            if !eps.is_empty() { ready.insert(show.into(), json!(eps)); }
        }
    }
    Json(json!({ "ready": ready })).into_response()
}

async fn post_playback_prepare(State(ctx): State<ListenerContext>, Json(body): Json<Value>) -> Response {
    let (mtype, id) = (body["type"].as_str().unwrap_or(""), body["id"].as_str().unwrap_or(""));
    if !matches!(mtype, "movie" | "series") || !ID_RE.is_match(id) { return bad_req("invalid title"); }
    if let Some(nv) = body.get("next") {
        let parsed = (!nv.is_null()).then(|| nv["type"].as_str().zip(nv["id"].as_str()).map(|(t, i)| (t.to_string(), i.to_string()))).flatten();
        ctx.coord.playback_next.insert(format!("{mtype}:{id}"), (parsed, now_ms() + 180_000));
    }
    let prefs = SourcePreferences {
        retry: body["retry"].as_bool().unwrap_or(false),
        rebuild: body["rebuild"].as_bool().unwrap_or(false),
        quality: body["quality"].as_u64().and_then(|n| u32::try_from(n).ok()),
        audio: body["audio"].as_str().filter(|l| l.len() <= 3 && l.bytes().all(|b| b.is_ascii_lowercase())).map(str::to_owned),
    };
    let format = body["format"].as_str().unwrap_or("mp4");
    let offline = format == "download";
    let mut resp = ctx.coord.prepare_status(mtype, id, format, ctx.away, prefs.clone()).await;
    if resp.phase == "failed" {
        if let Some(path) = compatible_direct(&ctx, mtype, id, offline, prefs.quality).await {
            return Json(json!({ "phase": "ready", "percent": 100, "playbackPath": path, "downloadKind": offline.then_some("file") })).into_response();
        }
    }
    if !offline && resp.phase == "ready" && resp.playback_path.is_none() && ctx.coord.config.release.is_some() {
        resp.playback_path = Some(playback_path(ctx.coord.config.release.as_deref(), "play", &format!("{mtype}:{id}"), ""));
    }
    let mut payload = json!(resp);
    if offline && resp.phase == "ready" { payload["downloadKind"] = json!("hls"); }
    Json(payload).into_response()
}

async fn compatible_direct(ctx: &ListenerContext, mtype: &str, id: &str, offline: bool, quality: Option<u32>) -> Option<String> {
    if crate::coordinator::requires_episode_title(&format!("{mtype}:{id}")) { return None; }
    let mut direct = ctx.coord.providers.search(mtype, id, ctx.away).await.direct;
    if let Some(target) = quality {
        direct.sort_by_key(|s| match crate::providers::resolution_of(&s.title) {
            Some(h) if h <= target => (0, target - h),
            None => (1, 0),
            Some(h) => (2, h - target),
        });
    }
    let cands: Vec<_> = direct.into_iter().map(|s| RelaySource { url: s.url, headers: s.headers, provider: s.provider }).collect();
    for batch in cands.chunks(4) {
        let kinds = join_all(batch.iter().map(|s| ctx.relay.media_kind(s))).await;
        if let Some((src, _)) = batch.iter().zip(kinds).find(|(_, k)| *k == Some("file") || (!offline && *k == Some("hls"))) {
            return Some(ctx.relay.register("", src.clone()).trim_start_matches('/').to_string());
        }
    }
    None
}

async fn post_warm(State(ctx): State<ListenerContext>, Json(body): Json<Value>) -> Response {
    let (mtype, id) = (body["type"].as_str().unwrap_or(""), body["id"].as_str().unwrap_or(""));
    if !matches!(mtype, "movie" | "series") || !IMDB_EP_RE.is_match(id) { return bad_req("invalid title"); }
    let discovery_only = body["discoveryOnly"].as_bool().unwrap_or(false);
    let target_id = if mtype == "series" && !id.contains(':') {
        let desc = ctx.coord.describe_title(mtype, id, None, None).await;
        match desc.get("next").and_then(|n| n.get("id")).and_then(Value::as_str) {
            Some(s) => s.to_string(),
            None => return Json(json!({ "ok": true, "queued": false })).into_response(),
        }
    } else {
        id.to_string()
    };
    ctx.coord.enqueue_warm(mtype, &target_id, discovery_only);
    Json(json!({ "ok": true, "id": target_id, "cache": ctx.coord.cache_state_json(mtype, &target_id), "queued": true })).into_response()
}

async fn post_watched(State(ctx): State<ListenerContext>, Json(body): Json<Value>) -> Response {
    if let (Some(t), Some(id)) = (body["type"].as_str(), body["id"].as_str()) { ctx.coord.mark_watched(t, id); }
    Json(json!({ "ok": true })).into_response()
}

async fn post_incident(State(ctx): State<ListenerContext>, Json(input): Json<ClientIncidentInput>) -> Response {
    let (device, logs) = (input.device.as_deref().map(|d| crate::incidents::clean_text(d, 128)), crate::incidents::clean_client_logs(input.logs.as_deref()));
    let input = ClientIncidentInput { device, logs, ..input };
    let rec = input.media_type.as_deref().zip(input.media_id.as_deref())
        .filter(|(mt, mid)| ID_RE.is_match(mt) && ID_RE.is_match(mid)).and_then(|(mt, mid)| ctx.coord.get_record(mt, mid));
    let context = json!({
        "device": input.device, "clientLogs": input.logs, "mediaRecord": rec,
        "providerHealth": ctx.coord.providers.health_snapshot(),
        "torrentdConnected": ctx.coord.torrent.is_connected(),
        "freeBytes": ctx.coord.free_bytes.load(Ordering::Relaxed)
    });
    let res = ctx.coord.incidents.report(
        "client", input.diagnostic_id, &input.code, input.message.as_deref().unwrap_or("Playback failed"),
        input.media_type.as_deref(), input.media_id.as_deref(), input.platform.as_deref(), context,
    );
    Json(res).into_response()
}

async fn post_resolve_incident(State(ctx): State<ListenerContext>, headers: HeaderMap, AxumPath(id): AxumPath<String>) -> Response {
    if !ctx.coord.incidents.authorize(headers.get("authorization").and_then(|v| v.to_str().ok())) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if crate::incidents::clean_id(&id, 80).is_none() { return StatusCode::BAD_REQUEST.into_response(); }
    Json(json!({ "ok": ctx.coord.incidents.resolve(&id) })).into_response()
}

fn hls_mime(rest: &str) -> &'static str {
    if rest.ends_with(".m3u8") { "application/vnd.apple.mpegurl" }
    else if rest.ends_with(".vtt") { "text/vtt; charset=utf-8" }
    else if rest.ends_with("init.mp4") { "video/mp4" }
    else { "video/iso.segment" }
}

async fn serve_vod(
    State(ctx): State<ListenerContext>, method: Method, headers: HeaderMap,
    AxumPath((b64, rest)): AxumPath<(String, String)>,
) -> Response {
    let Some(owner) = unb64_url(&b64) else { return StatusCode::NOT_FOUND.into_response(); };
    if rest.contains("..") { return StatusCode::BAD_REQUEST.into_response(); }
    let Some(reader) = ReaderGuard::acquire(ctx.coord.clone(), owner.clone()) else { return retry_503("1"); };
    if let Some((mt, mid)) = owner.split_once(':') { ctx.coord.heartbeat(mt, mid); }
    let Some((file, manifest)) = ctx.coord.media.vod_file(&owner, &rest) else { return StatusCode::NOT_FOUND.into_response(); };
    let Ok(meta) = tokio::fs::metadata(&file).await else {
        ctx.coord.reconcile_vod_asset(&owner, &manifest);
        return retry_503("2");
    };
    if !meta.is_file() || meta.len() == 0 {
        ctx.coord.reconcile_vod_asset(&owner, &manifest);
        return retry_503("2");
    }
    // Segment names repeat when a package is rebuilt, so they are revalidated (ETag) rather than marked immutable.
    let segment = !(rest.ends_with(".m3u8") || rest.ends_with(".vtt"));
    let etag = segment.then(|| segment_etag(&meta));
    if let Some(etag) = &etag {
        if headers.get("if-none-match").and_then(|v| v.to_str().ok()).is_some_and(|v| v.split(',').any(|t| t.trim() == etag)) {
            return Response::builder().status(StatusCode::NOT_MODIFIED).header("cache-control", "private, no-cache")
                .header("etag", etag).header("access-control-allow-origin", "*").body(Body::empty()).unwrap();
        }
    }
    let mut resp = serve_static_range(method, &headers, &file, hls_mime(&rest), !segment).await;
    if resp.status() == StatusCode::NOT_FOUND {
        ctx.coord.reconcile_vod_asset(&owner, &manifest);
        return retry_503("2");
    }
    if resp.status().is_success() {
        if let Some(etag) = etag {
            resp.headers_mut().insert("cache-control", axum::http::HeaderValue::from_static("private, no-cache"));
            if let Ok(v) = axum::http::HeaderValue::from_str(&etag) { resp.headers_mut().insert("etag", v); }
        }
    }
    hold_response(resp, reader)
}

fn segment_etag(meta: &std::fs::Metadata) -> String {
    let nanos = meta.modified().ok().and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok()).map_or(0, |d| d.as_nanos());
    format!("\"{:x}-{:x}\"", meta.len(), nanos)
}

async fn serve_live(
    State(ctx): State<ListenerContext>, method: Method, headers: HeaderMap,
    AxumPath((b64, rest)): AxumPath<(String, String)>,
) -> Response {
    let Some(owner) = unb64_url(&b64) else { return StatusCode::NOT_FOUND.into_response(); };
    if rest.contains("..") { return StatusCode::BAD_REQUEST.into_response(); }
    let Some(reader) = ReaderGuard::acquire(ctx.coord.clone(), owner.clone()) else { return retry_503("1"); };
    if let Some((mt, mid)) = owner.split_once(':') { ctx.coord.heartbeat(mt, mid); }
    let Some(session) = ctx.coord.media.live_sessions.get(&owner).map(|s| s.clone()) else {
        return if rest == "index.m3u8" { serve_vod(State(ctx), method, headers, AxumPath((b64, rest))).await } else { StatusCode::GONE.into_response() };
    };
    if rest.ends_with(".m3u8") {
        let body = match blocking(|| session.is_ready().then(|| session.render_playlist(&rest))) {
            None => return retry_503("2"),
            Some(None) => return StatusCode::NOT_FOUND.into_response(),
            Some(Some(body)) => body,
        };
        let b = Response::builder().status(StatusCode::OK)
            .header("content-type", "application/vnd.apple.mpegurl").header("cache-control", "no-store")
            .header("access-control-allow-origin", "*").header("content-length", body.len());
        return hold_response(b.body(if method == Method::HEAD { Body::empty() } else { Body::from(body) }).unwrap(), reader);
    }
    let Some(file) = ctx.coord.media.live_file(&owner, &rest) else { return StatusCode::NOT_FOUND.into_response(); };
    hold_response(serve_static_range(method, &headers, &file, hls_mime(&rest), true).await, reader)
}

async fn serve_internal_source(
    State(ctx): State<ListenerContext>, ConnectInfo(peer): ConnectInfo<std::net::SocketAddr>,
    method: Method, headers: HeaderMap, AxumPath(b64): AxumPath<String>,
) -> Response {
    if ctx.away || !peer.ip().is_loopback() { return StatusCode::NOT_FOUND.into_response(); }
    let Some(owner) = unb64_url(&b64) else { return StatusCode::NOT_FOUND.into_response(); };
    let Some(reader) = ReaderGuard::acquire(ctx.coord.clone(), owner.clone()) else { return retry_503("1"); };
    let Some(rec) = ctx.coord.items.get(&owner).map(|r| r.clone()) else { return StatusCode::NOT_FOUND.into_response(); };
    let Some(src) = rec.source_path.clone() else { return StatusCode::NOT_FOUND.into_response(); };
    let total = rec.total_bytes.max(0) as u64;
    if total == 0 { return StatusCode::SERVICE_UNAVAILABLE.into_response(); }
    let Some((start, end, status)) = parse_range(headers.get("range").and_then(|v| v.to_str().ok()), total) else {
        return Response::builder().status(StatusCode::RANGE_NOT_SATISFIABLE)
            .header("content-range", format!("bytes */{total}")).body(Body::empty()).unwrap();
    };
    let mut b = Response::builder().status(status)
        .header("content-type", mime_for_path(Path::new(&src))).header("accept-ranges", "bytes").header("content-length", end - start + 1);
    if status == StatusCode::PARTIAL_CONTENT { b = b.header("content-range", format!("bytes {start}-{end}/{total}")); }
    if method == Method::HEAD { return b.body(Body::empty()).unwrap(); }

    let (torrent, info_hash, file_index, file_offset, total_i64, complete) =
        (ctx.coord.torrent.clone(), rec.info_hash, rec.file_index, rec.file_offset, rec.total_bytes, rec.state == "complete");
    let stream = async_stream::stream! {
        let mut file = match tokio::fs::File::open(&src).await { Ok(f) => f, Err(e) => { yield Err(e); return; } };
        let (_tx, mut cancel_rx) = tokio::sync::watch::channel(false);
        let (mut offset, end_i64, mut buf) = (start as i64, end as i64, vec![0u8; 256 * 1024]);
        while offset <= end_i64 {
            let avail = if complete { end_i64 } else {
                crate::media::wait_for_byte_range(&torrent, &info_hash, file_index, file_offset, total_i64, offset, Duration::from_secs(120), &mut cancel_rx).await
            };
            if avail < offset { yield Err(std::io::Error::new(std::io::ErrorKind::TimedOut, "piece wait timeout")); return; }
            let want = (buf.len() as i64).min(end_i64 - offset + 1).min(avail - offset + 1) as usize;
            if let Err(e) = file.seek(std::io::SeekFrom::Start(offset as u64)).await { yield Err(e); return; }
            match file.read(&mut buf[..want]).await {
                Ok(0) => return,
                Ok(n) => { offset += n as i64; yield Ok(bytes::Bytes::copy_from_slice(&buf[..n])); }
                Err(e) => { yield Err(e); return; }
            }
        }
    };
    hold_response(b.body(Body::from_stream(stream)).unwrap(), reader)
}

/// Compatibility shim for `/play/{b64}`: redirects to ready VOD/live HLS or serves completed file.
async fn play_title(
    State(ctx): State<ListenerContext>, method: Method, headers: HeaderMap, AxumPath(b64): AxumPath<String>,
) -> Response {
    let Some(key) = unb64_url(&b64) else { return StatusCode::BAD_REQUEST.into_response(); };
    let Some((mtype, id)) = key.split_once(':').filter(|(t, i)| matches!(*t, "movie" | "series") && ID_RE.is_match(i)) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    if ctx.coord.get_record(mtype, id).is_none_or(|r| r.state == "error") {
        ctx.coord.ensure(mtype, id, "play", ctx.away, None).await;
    }
    let Some(reader) = ReaderGuard::acquire(ctx.coord.clone(), key.clone()) else { return retry_503("1"); };
    // Re-read after acquiring the lease: eviction may have won before it.
    let Some(rec) = ctx.coord.get_record(mtype, id).filter(|r| r.state != "error") else {
        drop(reader);
        return match compatible_direct(&ctx, mtype, id, false, None).await {
            Some(p) => redirect_no_store(format!("{}/{p}", ctx.base_url)),
            None => retry_503("5"),
        };
    };
    ctx.coord.heartbeat(mtype, id);
    ctx.coord.db.record_history(mtype, id, None, Some(&rec.provider));
    ctx.coord.predict_next(mtype, id);
    let rel = ctx.coord.config.release.as_deref();
    if ctx.coord.media.is_vod_ready(&rec.id, &rec.info_hash, rec.file_index) {
        return redirect_no_store(format!("{}/{}", ctx.base_url, playback_path(rel, "vod", &rec.id, "/index.m3u8")));
    }
    if ctx.coord.media.is_live_ready(&rec.id, &rec.info_hash, rec.file_index) {
        return redirect_no_store(format!("{}/{}", ctx.base_url, playback_path(rel, "live", &rec.id, "/index.m3u8")));
    }
    if rec.state == "complete" {
        if let Some(p) = rec.mp4_path.as_deref().or(rec.source_path.as_deref()).map(PathBuf::from).filter(|p| p.is_file()) {
            return hold_response(serve_static_range(method, &headers, &p, mime_for_path(&p), false).await, reader);
        }
    }
    retry_503("5")
}

async fn serve_relay(State(ctx): State<ListenerContext>, method: Method, headers: HeaderMap, AxumPath(token): AxumPath<String>) -> Response {
    ctx.relay.serve(method, &headers, &token, &ctx.base_url).await
}

async fn serve_static_range(method: Method, req_headers: &HeaderMap, path: &Path, content_type: &str, no_store: bool) -> Response {
    let Ok(meta) = tokio::fs::metadata(path).await else { return StatusCode::NOT_FOUND.into_response(); };
    let total = meta.len();
    let Some((start, end, status)) = parse_range(req_headers.get("range").and_then(|v| v.to_str().ok()), total) else {
        return Response::builder().status(StatusCode::RANGE_NOT_SATISFIABLE)
            .header("content-range", format!("bytes */{total}")).body(Body::empty()).unwrap();
    };
    let len = if total == 0 { 0 } else { end - start + 1 };
    let mut b = Response::builder().status(status)
        .header("content-type", content_type).header("accept-ranges", "bytes")
        .header("access-control-allow-origin", "*").header("content-length", len);
    if no_store { b = b.header("cache-control", "no-store"); }
    if status == StatusCode::PARTIAL_CONTENT { b = b.header("content-range", format!("bytes {start}-{end}/{total}")); }
    if method == Method::HEAD || len == 0 { return b.body(Body::empty()).unwrap(); }
    let Ok(mut file) = tokio::fs::File::open(path).await else { return StatusCode::NOT_FOUND.into_response(); };
    if start > 0 && file.seek(std::io::SeekFrom::Start(start)).await.is_err() { return StatusCode::INTERNAL_SERVER_ERROR.into_response(); }
    b.body(Body::from_stream(ReaderStream::with_capacity(file.take(len), 256 * 1024))).unwrap()
}

fn parse_range(header: Option<&str>, total: u64) -> Option<(u64, u64, StatusCode)> {
    let Some(h) = header else { return Some((0, total.saturating_sub(1), StatusCode::OK)); };
    if total == 0 { return None; }
    let (a, b) = h.strip_prefix("bytes=")?.split_once('-')?;
    if a.is_empty() {
        let suffix: u64 = b.parse().ok().filter(|&n| n > 0)?;
        return Some((total.saturating_sub(suffix), total - 1, StatusCode::PARTIAL_CONTENT));
    }
    let start: u64 = a.parse().ok()?;
    let end: u64 = if b.is_empty() { total - 1 } else { b.parse::<u64>().ok()?.min(total - 1) };
    (start < total && end >= start).then_some((start, end, StatusCode::PARTIAL_CONTENT))
}

fn mime_for_path(path: &Path) -> &'static str {
    match path.extension().and_then(|e| e.to_str()).map(str::to_ascii_lowercase).as_deref() {
        Some("mp4" | "m4v") => "video/mp4",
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

struct ReaderGuard { coord: Coordinator, key: String, _lease: tokio::sync::OwnedRwLockReadGuard<()> }
impl ReaderGuard {
    fn acquire(coord: Coordinator, key: String) -> Option<Self> {
        let lease = coord.try_playback_lease(&key)?;
        coord.adjust_reader(&key, 1);
        Some(Self { coord, key, _lease: lease })
    }
}
impl Drop for ReaderGuard {
    fn drop(&mut self) { self.coord.adjust_reader(&self.key, -1); }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cinemeta::CinemetaMeta;
    use crate::providers::{audio_hint, bad_release, english_audio, playability, undesirable, wrong_show, AudioHint, Candidate};
    use crate::torrent_client::PieceMap;

    fn cand(filename: &str, title: &str) -> Candidate {
        Candidate {
            provider: "Test".into(), info_hash: "b".repeat(40), file_index: 0,
            filename: filename.into(), title: title.into(), seeders: 50,
            size_bytes: Some(500_000_000), source: None, resolution: Some(1080), required_audio: None,
        }
    }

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
        for p in [0, 1, 3] { pm.set_piece(p); }
        assert_eq!(pm.available_end(0, 8192, 0), 2047);
        assert_eq!(pm.available_end(0, 8192, 1024), 2047);
        assert_eq!(pm.available_end(0, 8192, 2048), -1);
        assert_eq!(pm.available_end(0, 8192, 3072), 4095);
    }

    #[test]
    fn release_vetting_rules() {
        assert!(wrong_show("The Bear", "The Bear Club S01E01 1080p.mkv"));
        assert!(!wrong_show("The Bear", "The.Bear.S01E01.1080p.WEB-DL.mkv"));
        let c = cand("Show.S01E01.AI.Upscale.4K.mkv", "Show");
        assert!(bad_release(&c));
        assert!(english_audio(&cand("Anime.S01E01.Dual.Audio.1080p.mkv", "Show")));
    }

    #[test]
    fn audio_classification_matches_real_providers() {
        let mtbb = cand("[MTBB] Shingeki no Kyojin - 03 (BD 1080p) [67CDBAC6].mkv", "💿 BDRip 🎞️ HEVC | 👤 52 | 🎙️ 🇯🇵 | 💬 🇬🇧 | 📄 [MTBB] Shingeki no Kyojin - 03.mkv");
        assert_eq!(audio_hint(&mtbb), AudioHint::NonEnglish);
        let german = cand("Attack.on.Titan.2013.S01E03.GERMAN.Dubbed.DL.1080p.BD.Opus.2.0.10bit.AV1-PHTMini.mkv", "🎞️ AV1 | 👤 84 | 🎙️ 🇩🇪 🇯🇵 | 💬 🇩🇪 🇬🇧");
        assert_eq!(audio_hint(&german), AudioHint::NonEnglish);
        assert!(undesirable(&german));
        assert_eq!(playability(&german), 2);
        let french = cand("Shingeki No Kyojin (L'Attaque des Titans) (2013) S01E03 MULTi VFF 1080p 10bit Bluray EAC3 2.0 x265-ASKO.mkv", "📄 Shingeki No Kyojin S01E03 MULTi VFF | 🌎/🇫🇷");
        assert_eq!(audio_hint(&french), AudioHint::NonEnglish);
        assert!(undesirable(&french));
        let russian = cand("Fullmetal.Alchemist.Brotherhood.2009.E01.MVO.STEPonee.mp4", "Fullmetal.Alchemist.Brotherhood.2009.E01.MVO.STEPonee.mp4");
        assert_eq!(audio_hint(&russian), AudioHint::NonEnglish);
        assert!(undesirable(&russian));
        let garshasp = cand("Attack on Titan (2013) - S01E03 (1080p BluRay x265 Garshasp).mkv", "🎞️ HEVC | 👤 86 | 🎙️ 🇯🇵 🇬🇧 | 💬 🇬🇧");
        assert_eq!(audio_hint(&garshasp), AudioHint::English);
        assert_eq!(playability(&garshasp), 1);
        assert_eq!(audio_hint(&cand("Attack on Titan (2013) - S01E03 (1080p BluRay x265 ImE).mkv", "💿 BluRay 🎞️ HEVC | 👤 83 | 🌐 🇬🇧 🇯🇵")), AudioHint::English);
        assert_eq!(audio_hint(&cand("[Judas] Shingeki no Kyojin (Attack on Titan) (Season 1) [BD 1080p][HEVC x265 10bit][Dual-Audio][Eng-Subs]", "🔵 64/100 · 👤 97 | 🔊 dual-audio · 2.0 · 🇺🇸🇯🇵 | 💬 🇺🇸")), AudioHint::English);
        assert_eq!(audio_hint(&cand("I.Griffin.S01E05.Eroe.non.per.caso.WEBMux.1080p.x264.iTA.ENG.AAC.Subs-Maleno85.Sylar.T7ST.mkv", "I.Griffin.S01E05.1080p.iTA.ENG.mkv")), AudioHint::EnglishMultiForeign);
        assert_eq!(audio_hint(&cand("Family.Guy.S02E06.1080p.DSNP.WEB-DL.AAC2.0.H.264-PHOENiX.mkv", "Family.Guy.S02E06.1080p.mkv")), AudioHint::Unknown);
        assert_eq!(audio_hint(&cand("Shingeki no Kyojin - S01E03.mkv", "Attack on Titan/Shingeki no Kyojin ALL SEASONS 1080p WEBRip 10bits x265-Rapta | 👤 304 ⚙️ NyaaSi")), AudioHint::Unknown);
    }

    #[test]
    fn foreign_origin_detection() {
        let aot = CinemetaMeta {
            id: "tt2560140".into(), name: Some("Attack on Titan".into()), poster: None, background: None,
            year: None, release_info: None, runtime: None, country: Some("Japan".into()),
            genres: Some(vec!["Animation".into(), "Action".into()]), videos: None,
        };
        assert!(aot.is_foreign_origin());
        assert!(!CinemetaMeta { id: "tt0170016".into(), name: Some("Grinch".into()), country: Some("Germany, United States".into()), genres: Some(vec!["Comedy".into()]), ..aot.clone() }.is_foreign_origin());
        assert!(CinemetaMeta { id: "tt0245429".into(), name: Some("Spirited Away".into()), country: Some("Japan, United States".into()), genres: Some(vec!["Animation".into()]), ..aot }.is_foreign_origin());
    }
}
