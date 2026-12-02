use axum::body::Body;
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use dashmap::DashMap;
use futures_util::TryStreamExt;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use url::{Host, Url};

pub fn is_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => public_v4(v4),
        IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() { return public_v4(v4); }
            let s = v6.segments();
            !(v6.is_unspecified() || v6.is_loopback() || v6.is_multicast()
                || s[0] & 0xfe00 == 0xfc00 // unique local
                || s[0] & 0xffc0 == 0xfe80 // link local
                || s[0] == 0x2001 && s[1] == 0x0db8 // documentation
                || s[0] == 0x0064 && s[1] == 0xff9b // NAT64
                || s[0] == 0x2002 // 6to4
                || (s[0] == 0 && s[1] == 0 && s[2] == 0 && s[3] == 0 && s[4] == 0 && s[5] == 0)) // v4-compatible
        }
    }
}

fn public_v4(ip: Ipv4Addr) -> bool {
    let o = ip.octets();
    !(ip.is_unspecified() || ip.is_loopback() || ip.is_private() || ip.is_link_local() || ip.is_broadcast()
        || ip.is_multicast() || ip.is_documentation()
        || o[0] == 0
        || (o[0] == 100 && (o[1] & 0xc0) == 64) // CGNAT / tailnet
        || (o[0] == 192 && o[1] == 0 && o[2] == 0)
        || (o[0] == 198 && (o[1] & 0xfe) == 18)
        || o[0] >= 240)
}

/// Scheme, userinfo and literal-host policy. Hostnames are checked again at connect time by `PublicResolver`.
pub fn url_allowed(u: &Url) -> bool {
    if !matches!(u.scheme(), "http" | "https") || !u.username().is_empty() || u.password().is_some() { return false; }
    match u.host() {
        Some(Host::Ipv4(ip)) => is_public_ip(IpAddr::V4(ip)),
        Some(Host::Ipv6(ip)) => is_public_ip(IpAddr::V6(ip)),
        Some(Host::Domain(d)) => {
            let d = d.trim_end_matches('.').to_ascii_lowercase();
            !(d.is_empty() || d == "localhost" || d.ends_with(".localhost") || d.ends_with(".local") || d.ends_with(".internal"))
        }
        None => false,
    }
}

struct PublicResolver;

impl reqwest::dns::Resolve for PublicResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = name.as_str().to_string();
        Box::pin(async move {
            let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host.as_str(), 0)).await?
                .filter(|a| is_public_ip(a.ip())).collect();
            if addrs.is_empty() {
                return Err("destination is not public".into());
            }
            Ok(Box::new(addrs.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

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
            .redirect(reqwest::redirect::Policy::custom(|attempt| {
                if attempt.previous().len() >= 5 { attempt.error("too many redirects") }
                else if !url_allowed(attempt.url()) { attempt.stop() }
                else { attempt.follow() }
            }))
            .dns_resolver(Arc::new(PublicResolver))
            .no_proxy()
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
        let url = Url::parse(&source.url).ok().filter(url_allowed)?;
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
        if !Url::parse(&src.url).is_ok_and(|u| url_allowed(&u)) {
            return StatusCode::BAD_GATEWAY.into_response();
        }
        let mut req = if method == Method::HEAD { self.http.head(&src.url) } else { self.http.get(&src.url) };
        for (k, v) in &src.headers { req = req.header(k, v); }
        req = req.header("accept-encoding", "identity");
        if let Some(range) = req_headers.get("range").and_then(|v| v.to_str().ok()) {
            req = req.header("range", range);
        }
        let Ok(upstream) = req.send().await else { return StatusCode::BAD_GATEWAY.into_response(); };
        if upstream.status().is_redirection() { return StatusCode::BAD_GATEWAY.into_response(); }
        let status = StatusCode::from_u16(upstream.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
        let final_url = upstream.url().clone();
        let ct = upstream.headers().get("content-type").and_then(|v| v.to_str().ok()).unwrap_or("");
        let is_playlist = ct.to_ascii_lowercase().contains("mpegurl") || final_url.path().ends_with(".m3u8");

        if is_playlist && method != Method::HEAD && status == StatusCode::OK {
            let Ok(text) = upstream.text().await else { return StatusCode::BAD_GATEWAY.into_response(); };
            let rewrite = |uri: &str| -> Option<String> {
                let resolved = final_url.join(uri).ok().filter(url_allowed)?;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn destination_policy() {
        for ip in ["10.1.2.3", "127.0.0.1", "169.254.1.1", "192.168.1.5", "100.64.0.1", "0.0.0.0", "::1", "fe80::1", "fd00::1", "::ffff:10.0.0.1"] {
            assert!(!is_public_ip(ip.parse().unwrap()), "{ip}");
        }
        for ip in ["93.184.216.34", "2606:4700::1111"] {
            assert!(is_public_ip(ip.parse().unwrap()), "{ip}");
        }
        for u in ["ftp://example.com/x", "http://localhost/x", "http://127.0.0.1/", "http://[::1]/", "http://u:p@example.com/", "http://nas.local/"] {
            assert!(!url_allowed(&Url::parse(u).unwrap()), "{u}");
        }
        assert!(url_allowed(&Url::parse("https://example.com/a.m3u8").unwrap()));
    }
}
