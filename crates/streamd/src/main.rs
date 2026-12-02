mod cache_audit;
mod channels;
mod cinemeta;
mod config;
mod coordinator;
mod db;
mod deployment;
mod events;
mod fallback_library;
mod http_api;
mod incidents;
mod media;
mod prefetch;
mod providers;
mod relay;
mod torrent_client;

use anyhow::Result;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "streamd=info,warn".into()))
        .with_target(false)
        .compact()
        .init();

    let config = Arc::new(config::Config::load());
    std::fs::create_dir_all(&config.cache_dir)?;
    std::fs::create_dir_all(&config.state_dir)?;

    let media_state_dir = std::env::var_os("MEDIA_STATE_DIR").map(std::path::PathBuf::from);
    let db = db::Db::open(&config.state_dir, media_state_dir.as_deref())?;
    let shutdown = CancellationToken::new();
    let torrent = torrent_client::TorrentClient::new(config.torrentd_sock.clone(), shutdown.clone());
    let cinemeta = cinemeta::CinemetaClient::new(config.cinemeta_url.clone(), db.clone());
    let providers = providers::ProviderAggregator::new(config.clone(), db.clone(), cinemeta.clone());
    let channels = channels::Channels::load(&config.channels_file, &config.channels_tz, cinemeta.clone(), db.clone());
    let media = media::MediaPackager::new(config.clone());
    let events = events::EventHub::new();
    let relay = relay::Relay::new(config.release.clone());
    let incidents = incidents::IncidentManager::new(db.clone(), config.incident_webhook_url.clone(), config.alert_ntfy_url.clone());

    let coord = coordinator::Coordinator::new(config.clone(), db, torrent, providers, cinemeta, channels, media, events, incidents);
    coord.spawn_background_tasks(shutdown.clone());
    coord.spawn_prefetch_tasks(shutdown.clone());

    let playback_gate = deployment::PlaybackGate::new();
    let mut handles = Vec::new();

    if std::env::var_os("DEPLOY_PENDING_FILE").is_some() {
        let socket = "/tmp/streamd-deploy.sock";
        if let Err(e) = std::fs::remove_file(socket) {
            if e.kind() != std::io::ErrorKind::NotFound { return Err(e.into()); }
        }
        handles.push(serve(tokio::net::UnixListener::bind(socket)?, playback_gate.control_router(), shutdown.clone()));
    }

    let make_ctx = |base_url: String, away: bool| http_api::ListenerContext {
        coord: coord.clone(), relay: relay.clone(), base_url, away,
        playback_gate: playback_gate.clone(), shutdown: shutdown.clone(),
    };

    let bind_tcp = |label: &str, host: &str, port: u16, base_url: String, token: Option<String>| {
        let log_base = if token.is_some() { config.public_url.clone() } else { base_url.clone() };
        let ctx = make_ctx(base_url, token.is_some());
        let app = match token {
            Some(tok) => http_api::build_public_router(ctx, tok),
            None => http_api::build_router(ctx),
        };
        let addr_str = format!("{host}:{port}");
        let label = label.to_string();
        let shutdown = shutdown.clone();
        async move {
            let addr: SocketAddr = addr_str.parse()?;
            let listener = TcpListener::bind(addr).await?;
            info!("{label} listener ready on http://{addr} (base {log_base})");
            Ok::<_, anyhow::Error>(serve_tcp(listener, app, shutdown))
        }
    };

    handles.push(bind_tcp("LAN", &config.host, config.port, config.lan_base(), None).await?);
    if config.tailnet_port > 0 {
        let base = config.tailnet_base.clone().unwrap_or_else(|| config.lan_base());
        handles.push(bind_tcp("Tailnet", &config.host, config.tailnet_port, base, None).await?);
    }
    if config.valid_public_token() {
        let base = format!("{}/{}", config.public_url, config.public_token);
        handles.push(bind_tcp("Away", &config.public_bind, config.public_port, base, Some(config.public_token.clone())).await?);
    } else if config.public_port > 0 {
        warn!("away listener disabled: PUBLIC_URL or PUBLIC_TOKEN (24+ chars) missing");
    }

    shutdown_signal().await;
    info!("shutdown signal received; draining");
    shutdown.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(8), async {
        for h in handles { let _ = h.await; }
    }).await;
    coord.media.shutdown(Duration::from_secs(3)).await;
    Ok(())
}

fn serve<L: axum::serve::Listener>(listener: L, app: axum::Router, shutdown: CancellationToken) -> tokio::task::JoinHandle<()>
where L::Addr: std::fmt::Debug {
    tokio::spawn(async move {
        if let Err(error) = axum::serve(listener, app).with_graceful_shutdown(shutdown.cancelled_owned()).await {
            warn!(%error, "HTTP listener stopped");
        }
    })
}

fn serve_tcp(listener: TcpListener, app: axum::Router, shutdown: CancellationToken) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let svc = app.into_make_service_with_connect_info::<SocketAddr>();
        if let Err(error) = axum::serve(listener, svc).with_graceful_shutdown(shutdown.cancelled_owned()).await {
            warn!(%error, "HTTP listener stopped");
        }
    })
}

async fn shutdown_signal() {
    let ctrl_c = async { let _ = tokio::signal::ctrl_c().await; };
    #[cfg(unix)]
    let term = async {
        if let Ok(mut s) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            s.recv().await;
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! { _ = ctrl_c => {}, _ = term => {} }
}
