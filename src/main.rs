use std::env;
use std::net::SocketAddr;

use anyhow::{Context, Result, bail};
use teldrive_rs::{db, tg, transfer, webdav};
use tokio::net::TcpListener;
use tracing::info;
use tracing_subscriber::EnvFilter;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();

    let env_filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(env_filter)
        .with_target(true)
        .init();

    let command = env::args().nth(1);
    match command.as_deref() {
        Some("login") => {
            let tg_cfg = tg::TgConfig::from_env()?;
            tg::login(&tg_cfg).await
        }
        None | Some("serve") => run_server().await,
        Some(other) => {
            bail!("unknown subcommand '{other}'. Usage: teldrive-rs [login | serve]");
        }
    }
}

async fn run_server() -> Result<()> {
    let database_url =
        env::var("DATABASE_URL").unwrap_or_else(|_| "sqlite://teldrive.db".to_string());
    let webdav_cfg = webdav::WebDavConfig::from_env()?;
    let tg_cfg = tg::TgConfig::from_env()?;

    let pool = db::init_pool(&database_url).await?;
    let tg_client = tg::connect_existing(&tg_cfg).await?;

    db::ensure_user(
        &pool,
        tg_client.user_id,
        tg_client.display_name.as_deref(),
        tg_client.username.as_deref(),
        tg_cfg.premium_account,
    )
    .await?;

    let transfer_engine = transfer::TransferEngine::new(
        tg_client.client.clone(),
        tg_client.session(),
        pool.clone(),
        tg_cfg.channel_id,
        tg_cfg.premium_account,
        tg_cfg.enable_topics,
    );

    let max_part_mib = transfer_engine.max_part_size() / (1024 * 1024);
    let enable_topics = transfer_engine.topics_enabled();
    let dav_state = webdav::WebDavState::new(
        pool.clone(),
        tg_client.user_id,
        webdav_cfg.user,
        webdav_cfg.pass,
        Some(transfer_engine),
    );
    let app = webdav::router(dav_state);

    let bind_addr = SocketAddr::from(([0, 0, 0, 0], webdav_cfg.port));
    let listener = TcpListener::bind(bind_addr)
        .await
        .with_context(|| format!("failed to bind WebDAV server on {bind_addr}"))?;

    info!(
        addr = %bind_addr,
        channel_id = tg_cfg.channel_id,
        max_part_mib,
        enable_topics,
        chunk_kib = transfer::CHUNK_SIZE / 1024,
        max_concurrency = transfer::MAX_CONCURRENT_TRANSFERS,
        "teldrive-rs WebDAV server listening"
    );

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .context("WebDAV HTTP server exited with error")?;

    info!("Graceful shutdown: flushing SQLite WAL and closing Telegram session");
    db::checkpoint_wal(&pool).await;
    tg_client.shutdown().await;
    pool.close().await;
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sigterm) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sigterm.recv().await;
        } else {
            std::future::pending::<()>().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => info!("Received Ctrl+C (SIGINT)"),
        _ = terminate => info!("Received SIGTERM"),
    }
}
