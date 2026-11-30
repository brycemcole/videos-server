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
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "streamd=info,warn".into()),
        )
        .with_target(false)
        .compact()
        .init();

    let config = Arc::new(config::Config::load());
    std::fs::create_dir_all(&config.cache_dir)?;
    std::fs::create_dir_all(&config.state_dir)?;

    let media_state_dir = std::env::var_os("MEDIA_STATE_DIR").map(std::path::PathBuf::from);
    let db = db::Db::open(&config.state_dir, media_state_dir.as_deref())?;
    if media_state_dir.is_none() {
        db.migrate_legacy_if_needed(&config.cache_dir);
    }

    let torrent = torrent_client::TorrentClient::new(config.torrentd_sock.clone());
    let cinemeta = cinemeta::CinemetaClient::new(config.cinemeta_url.clone(), db.clone());
    let providers = providers::ProviderAggregator::new(config.clone(), db.clone(), cinemeta.clone());
    let channels = channels::Channels::load(&config.channels_file, &config.channels_tz, cinemeta.clone(), db.clone());
    let media = media::MediaPackager::new(config.clone());
    let events = events::EventHub::new();
    let relay = relay::Relay::new(config.release.clone());
    let incidents = incidents::IncidentManager::new(
        db.clone(),
        config.incident_webhook_url.clone(),
        config.alert_ntfy_url.clone(),
    );

    let coord = coordinator::Coordinator::new(
        config.clone(),
        db,
        torrent,
        providers,
        cinemeta,
        channels,
        media,
        events,
        incidents,
    );
    coord.spawn_background_tasks();
    coord.spawn_prefetch_tasks();

    let playback_gate = deployment::PlaybackGate::new();
    let shutdown = CancellationToken::new();
    let mut handles = Vec::new();
    if std::env::var_os("DEPLOY_PENDING_FILE").is_some() {
        let socket = "/tmp/streamd-deploy.sock";
        if let Err(error) = std::fs::remove_file(socket) {
            if error.kind() != std::io::ErrorKind::NotFound {
                return Err(error.into());
            }
        }
        let listener = tokio::net::UnixListener::bind(socket)?;
        handles.push(serve(listener, playback_gate.control_router(), shutdown.clone()));
    }

    // 1. Primary LAN listener
    {
        let addr: SocketAddr = format!("{}:{}", config.host, config.port).parse()?;
        let listener = TcpListener::bind(addr).await?;
        let ctx = http_api::ListenerContext {
            coord: coord.clone(),
            relay: relay.clone(),
            base_url: config.lan_base(),
            away: false,
            playback_gate: playback_gate.clone(),
            shutdown: shutdown.clone(),
        };
        info!("LAN listener ready on http://{addr} (base {})", ctx.base_url);
        let app = http_api::build_router(ctx);
        handles.push(serve(listener, app, shutdown.clone()));
    }

    // 2. Tailnet listener (rewrites generated links to Tailscale address)
    if config.tailnet_port > 0 {
        let addr: SocketAddr = format!("{}:{}", config.host, config.tailnet_port).parse()?;
        let listener = TcpListener::bind(addr).await?;
        let base_url = config
            .tailnet_base
            .clone()
            .unwrap_or_else(|| config.lan_base());
        let ctx = http_api::ListenerContext {
            coord: coord.clone(),
            relay: relay.clone(),
            base_url: base_url.clone(),
            away: false,
            playback_gate: playback_gate.clone(),
            shutdown: shutdown.clone(),
        };
        info!("Tailnet listener ready on http://{addr} (base {base_url})");
        let app = http_api::build_router(ctx);
        handles.push(serve(listener, app, shutdown.clone()));
    }

    // 3. Public / Away listener (constant-time token gated)
    if config.valid_public_token() {
        let addr: SocketAddr = format!("{}:{}", config.public_bind, config.public_port).parse()?;
        let listener = TcpListener::bind(addr).await?;
        let base_url = format!("{}/{}", config.public_url, config.public_token);
        let ctx = http_api::ListenerContext {
            coord: coord.clone(),
            relay: relay.clone(),
            base_url,
            away: true,
            playback_gate,
            shutdown: shutdown.clone(),
        };
        info!(
            "Away listener ready on http://{addr} (public {})",
            config.public_url
        );
        let app = http_api::build_public_router(ctx, config.public_token.clone());
        handles.push(serve(listener, app, shutdown.clone()));
    } else if config.public_port > 0 {
        warn!("away listener disabled: PUBLIC_URL or PUBLIC_TOKEN (24+ chars) missing");
    }

    shutdown_signal().await;
    info!("shutdown signal received; draining");
    shutdown.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(8), async {
        for handle in handles {
            let _ = handle.await;
        }
    })
    .await;
    Ok(())
}

fn serve<L: axum::serve::Listener>(
    listener: L,
    app: axum::Router,
    shutdown: CancellationToken,
) -> tokio::task::JoinHandle<()>
where
    L::Addr: std::fmt::Debug,
{
    tokio::spawn(async move {
        if let Err(error) = axum::serve(listener, app)
            .with_graceful_shutdown(shutdown.cancelled_owned())
            .await
        {
            warn!(%error, "HTTP listener stopped");
        }
    })
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}
