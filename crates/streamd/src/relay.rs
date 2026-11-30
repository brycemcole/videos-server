use axum::body::Body;
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use axum::response::Response;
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
    pub media_type: Option<String>,
    pub media_id: Option<String>,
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
        Self {
            http,
            release,
            sources: Arc::new(DashMap::new()),
        }
    }

    pub fn register(&self, base_url: &str, src: RelaySource) -> String {
        let mut hasher = Sha256::new();
        hasher.update(src.url.as_bytes());
        hasher.update([0]);
        hasher.update(src.provider.as_bytes());
        let mut headers: Vec<_> = src.headers.iter().collect();
        headers.sort_unstable();
        for (key, value) in headers {
            hasher.update([0]);
            hasher.update(key.as_bytes());
            hasher.update([0]);
            hasher.update(value.as_bytes());
        }
        let token = hex::encode(hasher.finalize());
        if self.sources.len() > 16384 {
            let oldest = self.sources.iter().next().map(|e| e.key().clone());
            if let Some(k) = oldest {
                self.sources.remove(&k);
            }
        }
        self.sources.insert(token.clone(), src);
        format!("{base_url}/relay/{}", crate::http_api::playback_key(self.release.as_deref(), &token))
    }

    pub async fn media_kind(&self, source: &RelaySource) -> Option<&'static str> {
        let url = Url::parse(&source.url).ok()?;
        if !matches!(url.scheme(), "http" | "https") {
            return None;
        }
        let check = |mut request: reqwest::RequestBuilder| {
            for (key, value) in &source.headers {
                request = request.header(key, value);
            }
            request.timeout(Duration::from_secs(2)).send()
        };
        let mut response = check(self.http.head(url.clone())).await.ok();
        if response.as_ref().map_or(true, |r| !r.status().is_success()) {
            response = check(self.http.get(url).header("range", "bytes=0-1023")).await.ok();
        }
        let response = response.filter(|r| r.status().is_success())?;
        let mime = response.headers().get("content-type").and_then(|v| v.to_str().ok())
            .unwrap_or_default().split(';').next().unwrap_or_default().trim().to_ascii_lowercase();
        let path = response.url().path().to_ascii_lowercase();
        if mime.contains("mpegurl") || path.ends_with(".m3u8") {
            Some("hls")
        } else if matches!(mime.as_str(), "video/mp4" | "video/quicktime" | "video/x-m4v")
            || ((mime.is_empty() || mime == "application/octet-stream") && [".mp4", ".mov", ".m4v"].iter().any(|ext| path.ends_with(ext)))
        {
            Some("file")
        } else {
            None
        }
    }

    pub fn get(&self, token: &str) -> Option<RelaySource> {
        self.sources.get(token).map(|e| e.clone())
    }

    pub async fn serve(
        &self,
        method: Method,
        req_headers: &HeaderMap,
        token: &str,
        base_url: &str,
    ) -> Response {
        let Some(src) = self.get(token) else {
            return Response::builder()
                .status(StatusCode::GONE)
                .body(Body::empty())
                .unwrap();
        };
        let Ok(parsed_url) = Url::parse(&src.url) else {
            return Response::builder()
                .status(StatusCode::BAD_GATEWAY)
                .body(Body::empty())
                .unwrap();
        };
        if !matches!(parsed_url.scheme(), "http" | "https") {
            return Response::builder()
                .status(StatusCode::BAD_GATEWAY)
                .body(Body::empty())
                .unwrap();
        }

        let mut req = if method == Method::HEAD {
            self.http.head(&src.url)
        } else {
            self.http.get(&src.url)
        };
        for (k, v) in &src.headers {
            req = req.header(k, v);
        }
        req = req.header("accept-encoding", "identity");
        if let Some(range) = req_headers.get("range").and_then(|v| v.to_str().ok()) {
            req = req.header("range", range);
        }

        let Ok(upstream) = req.send().await else {
            return Response::builder()
                .status(StatusCode::BAD_GATEWAY)
                .body(Body::empty())
                .unwrap();
        };
        let status = StatusCode::from_u16(upstream.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
        let final_url = upstream.url().clone();
        let ct = upstream
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        let is_playlist = ct.to_lowercase().contains("mpegurl") || final_url.path().ends_with(".m3u8");

        let mut builder = Response::builder()
            .status(status)
            .header("access-control-allow-origin", "*");
        for name in ["content-type", "content-length", "content-range", "accept-ranges", "etag", "last-modified"] {
            if let Some(v) = upstream.headers().get(name) {
                if let (Ok(hn), Ok(hv)) = (HeaderName::from_bytes(name.as_bytes()), HeaderValue::from_bytes(v.as_bytes())) {
                    builder = builder.header(hn, hv);
                }
            }
        }

        if is_playlist && method != Method::HEAD && status == StatusCode::OK {
            let Ok(text) = upstream.text().await else {
                return Response::builder()
                    .status(StatusCode::BAD_GATEWAY)
                    .body(Body::empty())
                    .unwrap();
            };
            let rewrite_uri = |uri: &str| -> Option<String> {
                let resolved = final_url.join(uri).ok()?;
                if !matches!(resolved.scheme(), "http" | "https") {
                    return None;
                }
                let mut headers = src.headers.clone();
                if resolved.origin() != final_url.origin() {
                    headers.retain(|name, _| !matches!(
                        name.to_ascii_lowercase().as_str(), "authorization" | "cookie" | "proxy-authorization"
                    ));
                }
                Some(self.register(base_url, RelaySource {
                    url: resolved.to_string(),
                    headers,
                    provider: src.provider.clone(),
                    media_type: None,
                    media_id: None,
                }))
            };
            let rewritten: Vec<String> = text.lines().map(|line| {
                let t = line.trim();
                if t.starts_with("#EXT-X-") {
                    if let Some((prefix, rest)) = line.split_once("URI=\"") {
                        if let Some((uri, suffix)) = rest.split_once('"') {
                            if let Some(path) = rewrite_uri(uri) {
                                return format!("{prefix}URI=\"{path}\"{suffix}");
                            }
                        }
                    }
                } else if !t.is_empty() && !t.starts_with('#') {
                    if let Some(path) = rewrite_uri(t) {
                        return path;
                    }
                }
                line.to_string()
            }).collect();
            let body = rewritten.join("\n");
            return Response::builder()
                .status(StatusCode::OK)
                .header("access-control-allow-origin", "*")
                .header("content-type", "application/vnd.apple.mpegurl")
                .header("cache-control", "no-store")
                .header("content-length", body.len())
                .body(Body::from(body))
                .unwrap();
        }

        let stream = upstream
            .bytes_stream()
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e));
        builder.body(Body::from_stream(stream)).unwrap()
    }
}
