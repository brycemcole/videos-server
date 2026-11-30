use axum::body::Body;
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use dashmap::DashMap;
use futures_util::TryStreamExt;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use url::Url;

#[derive(Debug, Clone)]
pub struct RelaySource {
    pub url: String,
    pub headers: HashMap<String, String>,
    pub provider: String,
}

#[derive(Clone)]
pub struct Relay {
    http: reqwest::Client,
    release: Option<String>,
    sources: Arc<DashMap<String, RelaySource>>,
}

impl Relay {
    pub fn new(release: Option<String>) -> Self {
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::limited(5))
            .connect_timeout(Duration::from_secs(8))
            .read_timeout(Duration::from_secs(30))
            .build()
            .expect("relay http client");
        Self { http, release, sources: Arc::new(DashMap::new()) }
    }

    pub fn register(&self, base_url: &str, src: RelaySource) -> String {
        let mut h = Sha256::new();
        h.update(src.url.as_bytes());
        h.update([0]);
        h.update(src.provider.as_bytes());
        let mut headers: Vec<_> = src.headers.iter().collect();
        headers.sort_unstable();
        for (k, v) in headers {
            h.update([0]);
            h.update(k.as_bytes());
            h.update([0]);
            h.update(v.as_bytes());
        }
        let token = hex::encode(h.finalize());
        if self.sources.len() > 16384 {
            if let Some(k) = self.sources.iter().next().map(|e| e.key().clone()) {
                self.sources.remove(&k);
            }
        }
        self.sources.insert(token.clone(), src);
        format!("{base_url}/relay/{}", crate::http_api::playback_key(self.release.as_deref(), &token))
    }

    pub async fn media_kind(&self, source: &RelaySource) -> Option<&'static str> {
        let url = Url::parse(&source.url).ok().filter(|u| matches!(u.scheme(), "http" | "https"))?;
        let send = |mut req: reqwest::RequestBuilder| {
            for (k, v) in &source.headers { req = req.header(k, v); }
            req.timeout(Duration::from_secs(2)).send()
        };
        let mut resp = send(self.http.head(url.clone())).await.ok();
        if resp.as_ref().is_none_or(|r| !r.status().is_success()) {
            resp = send(self.http.get(url).header("range", "bytes=0-1023")).await.ok();
        }
        let resp = resp.filter(|r| r.status().is_success())?;
        let mime = resp.headers().get("content-type").and_then(|v| v.to_str().ok())
            .unwrap_or_default().split(';').next().unwrap_or_default().trim().to_ascii_lowercase();
        let path = resp.url().path().to_ascii_lowercase();
        if mime.contains("mpegurl") || path.ends_with(".m3u8") {
            Some("hls")
        } else if matches!(mime.as_str(), "video/mp4" | "video/quicktime" | "video/x-m4v")
            || ((mime.is_empty() || mime == "application/octet-stream") && [".mp4", ".mov", ".m4v"].iter().any(|e| path.ends_with(e)))
        {
            Some("file")
        } else {
            None
        }
    }

    pub async fn serve(&self, method: Method, req_headers: &HeaderMap, token: &str, base_url: &str) -> Response {
        let Some(src) = self.sources.get(token).map(|e| e.clone()) else {
            return StatusCode::GONE.into_response();
        };
        if !Url::parse(&src.url).is_ok_and(|u| matches!(u.scheme(), "http" | "https")) {
            return StatusCode::BAD_GATEWAY.into_response();
        }
        let mut req = if method == Method::HEAD { self.http.head(&src.url) } else { self.http.get(&src.url) };
        for (k, v) in &src.headers { req = req.header(k, v); }
        req = req.header("accept-encoding", "identity");
        if let Some(range) = req_headers.get("range").and_then(|v| v.to_str().ok()) {
            req = req.header("range", range);
        }
        let Ok(upstream) = req.send().await else { return StatusCode::BAD_GATEWAY.into_response(); };
        let status = StatusCode::from_u16(upstream.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
        let final_url = upstream.url().clone();
        let ct = upstream.headers().get("content-type").and_then(|v| v.to_str().ok()).unwrap_or("");
        let is_playlist = ct.to_ascii_lowercase().contains("mpegurl") || final_url.path().ends_with(".m3u8");

        if is_playlist && method != Method::HEAD && status == StatusCode::OK {
            let Ok(text) = upstream.text().await else { return StatusCode::BAD_GATEWAY.into_response(); };
            let rewrite = |uri: &str| -> Option<String> {
                let resolved = final_url.join(uri).ok().filter(|u| matches!(u.scheme(), "http" | "https"))?;
                let mut headers = src.headers.clone();
                if resolved.origin() != final_url.origin() {
                    headers.retain(|k, _| !matches!(k.to_ascii_lowercase().as_str(), "authorization" | "cookie" | "proxy-authorization"));
                }
                Some(self.register(base_url, RelaySource { url: resolved.to_string(), headers, provider: src.provider.clone() }))
            };
            let body = text.lines().map(|line| {
                let t = line.trim();
                if t.starts_with("#EXT-X-") {
                    if let Some((pre, rest)) = line.split_once("URI=\"") {
                        if let Some((uri, suf)) = rest.split_once('"') {
                            if let Some(p) = rewrite(uri) { return format!("{pre}URI=\"{p}\"{suf}"); }
                        }
                    }
                } else if !t.is_empty() && !t.starts_with('#') {
                    if let Some(p) = rewrite(t) { return p; }
                }
                line.to_string()
            }).collect::<Vec<_>>().join("\n");
            return Response::builder()
                .status(StatusCode::OK)
                .header("access-control-allow-origin", "*")
                .header("content-type", "application/vnd.apple.mpegurl")
                .header("cache-control", "no-store")
                .header("content-length", body.len())
                .body(Body::from(body))
                .unwrap();
        }

        let mut builder = Response::builder().status(status).header("access-control-allow-origin", "*");
        for name in ["content-type", "content-length", "content-range", "accept-ranges", "etag", "last-modified"] {
            if let Some(v) = upstream.headers().get(name) {
                if let (Ok(hn), Ok(hv)) = (HeaderName::from_bytes(name.as_bytes()), HeaderValue::from_bytes(v.as_bytes())) {
                    builder = builder.header(hn, hv);
                }
            }
        }
        let stream = upstream.bytes_stream().map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e));
        builder.body(Body::from_stream(stream)).unwrap()
    }
}
