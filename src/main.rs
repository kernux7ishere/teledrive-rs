use std::env;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::Command;

use anyhow::{Context, Result, bail};
use teldrive_rs::{db, tg, transfer, webdav};
use tokio::net::TcpListener;
use tracing::info;
use tracing_subscriber::EnvFilter;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

const DEFAULT_DATABASE_URL: &str = "sqlite:teldrive.db";
const DEFAULT_SESSION_PATH: &str = "teldrive.session";

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();

    let args: Vec<String> = env::args().skip(1).collect();
    let command = args.first().map(String::as_str);

    let is_cli_tool = matches!(command, Some("route") | Some("rclone-config"));
    init_logging(is_cli_tool);

    match command {
        Some("login") => {
            let tg_cfg = tg::TgConfig::from_env()?;
            tg::login(&tg_cfg).await
        }
        None | Some("serve") => run_server().await,
        Some("route") => run_route_cli(&args[1..]).await,
        Some("rclone-config") => run_rclone_config_cli().await,
        Some(other) => {
            bail!(
                "unknown subcommand '{other}'. Usage: teldrive-rs [login | serve | route <add|ls|rm> | rclone-config]"
            );
        }
    }
}

fn init_logging(is_cli_tool: bool) {
    if is_cli_tool {
        tracing_subscriber::fmt()
            .with_env_filter(EnvFilter::new("warn"))
            .with_writer(std::io::stderr)
            .with_target(false)
            .init();
    } else {
        let env_filter =
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
        tracing_subscriber::fmt()
            .with_env_filter(env_filter)
            .with_target(true)
            .init();
    }
}

fn database_url_from_env() -> String {
    env::var("DATABASE_URL")
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| DEFAULT_DATABASE_URL.to_string())
}

async fn run_server() -> Result<()> {
    let database_url = database_url_from_env();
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

    let created_route_folders = db::ensure_route_folders(&pool, tg_client.user_id).await?;
    let active_routes = db::list_channel_routes(&pool).await?.len();
    if created_route_folders > 0 || active_routes > 0 {
        info!(
            active_routes,
            created_route_folders,
            "Synchronized virtual folders for dynamic channel routes"
        );
    }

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

    let bind_addr: SocketAddr = format!("{}:{}", webdav_cfg.host, webdav_cfg.port)
        .parse()
        .with_context(|| {
            format!(
                "invalid WebDAV bind address '{}:{}'",
                webdav_cfg.host, webdav_cfg.port
            )
        })?;
    let listener = TcpListener::bind(bind_addr)
        .await
        .with_context(|| format!("failed to bind WebDAV server on {bind_addr}"))?;

    info!(
        addr = %bind_addr,
        default_channel_id = tg_cfg.channel_id,
        active_routes,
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

async fn run_route_cli(args: &[String]) -> Result<()> {
    let sub = args.first().map(String::as_str);
    let database_url = database_url_from_env();
    let pool = db::init_pool(&database_url).await?;

    let result = match sub {
        Some("add") => route_add(&pool, &args[1..]).await,
        Some("ls") | Some("list") => route_ls(&pool).await,
        Some("rm") | Some("remove") | Some("del") => route_rm(&pool, &args[1..]).await,
        _ => {
            bail!(
                "Usage:\n  teldrive-rs route add <path_prefix> <channel_id> [--no-topics]\n  teldrive-rs route ls\n  teldrive-rs route rm <path_prefix>"
            );
        }
    };

    db::checkpoint_wal(&pool).await;
    pool.close().await;
    result
}

async fn route_add(pool: &sqlx::SqlitePool, args: &[String]) -> Result<()> {
    let mut enable_topics = true;
    let mut positional = Vec::new();

    for arg in args {
        match arg.as_str() {
            "--no-topics" => enable_topics = false,
            "--topics" => enable_topics = true,
            other if other.starts_with('-') && other.parse::<i64>().is_err() => {
                bail!("unknown flag '{other}'. Usage: teldrive-rs route add <path_prefix> <channel_id> [--no-topics]");
            }
            _ => positional.push(arg.as_str()),
        }
    }

    if positional.len() != 2 {
        bail!("Usage: teldrive-rs route add <path_prefix> <channel_id> [--no-topics]");
    }

    let path_prefix = positional[0];
    let channel_id: i64 = positional[1]
        .trim()
        .parse()
        .with_context(|| format!("invalid channel_id '{}': expected integer", positional[1]))?;

    let saved = db::upsert_channel_route(pool, path_prefix, channel_id, enable_topics).await?;

    let user_id = resolve_cli_user_id(pool).await?;
    let folder_note = if let Some(uid) = user_id {
        let created = db::ensure_route_folders(pool, uid).await?;
        format!("virtual folders synced (+{created} created)")
    } else {
        "virtual folders will be created automatically on next `teldrive-rs serve`".to_string()
    };

    println!(
        "Saved route: {} -> channel {} (topics: {}, {})",
        saved.path_prefix,
        saved.channel_id,
        if saved.topics_enabled() { "on" } else { "off" },
        folder_note
    );
    Ok(())
}

async fn route_ls(pool: &sqlx::SqlitePool) -> Result<()> {
    let routes = db::list_channel_routes(pool).await?;
    if routes.is_empty() {
        println!("(no channel routes configured; uploads use default TG_CHANNEL_ID from .env)");
        return Ok(());
    }

    let prefix_width = routes
        .iter()
        .map(|r| r.path_prefix.len())
        .max()
        .unwrap_or(11)
        .max("PATH_PREFIX".len());

    println!(
        "{:<width$}  {:<16}  ENABLE_TOPICS",
        "PATH_PREFIX",
        "CHANNEL_ID",
        width = prefix_width
    );
    println!(
        "{:-<width$}  {:-<16}  -------------",
        "",
        "",
        width = prefix_width
    );
    for route in routes {
        println!(
            "{:<width$}  {:<16}  {}",
            route.path_prefix,
            route.channel_id,
            if route.topics_enabled() { "true" } else { "false" },
            width = prefix_width
        );
    }
    Ok(())
}

async fn route_rm(pool: &sqlx::SqlitePool, args: &[String]) -> Result<()> {
    if args.len() != 1 {
        bail!("Usage: teldrive-rs route rm <path_prefix>");
    }
    let prefix = db::normalize_route_prefix(&args[0])?;
    let removed = db::delete_channel_route(pool, &prefix).await?;
    if removed {
        println!(
            "Removed route: {prefix} (previously uploaded files remain accessible via their recorded channel_id)"
        );
    } else {
        println!("Route '{prefix}' not found.");
    }
    Ok(())
}

async fn resolve_cli_user_id(pool: &sqlx::SqlitePool) -> Result<Option<i64>> {
    if let Some(uid) = db::resolve_primary_user_id(pool).await? {
        return Ok(Some(uid));
    }

    let session_path = env::var("TG_SESSION_PATH")
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| DEFAULT_SESSION_PATH.to_string());
    let path = PathBuf::from(session_path);

    if path.exists()
        && let Ok(session) = tg::FileSession::load_existing(&path)
        && let Some(uid) = session.cached_self_user_id()
    {
        let premium = env::var("PREMIUM_ACCOUNT")
            .ok()
            .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
            .unwrap_or(false);
        db::ensure_user(pool, uid, None, None, premium).await?;
        return Ok(Some(uid));
    }

    Ok(None)
}

async fn run_rclone_config_cli() -> Result<()> {
    let webdav_cfg = webdav::WebDavConfig::from_env()?;
    let database_url = database_url_from_env();
    let pool = db::init_pool(&database_url).await?;
    let routes = db::list_channel_routes(&pool).await?;
    pool.close().await;

    let obscured = obscure_rclone_password(&webdav_cfg.pass);
    let rendered = render_rclone_config(
        &webdav_cfg.host,
        webdav_cfg.port,
        &webdav_cfg.user,
        obscured.as_deref(),
        &routes,
    );
    print!("{rendered}");
    Ok(())
}

fn obscure_rclone_password(plain_pass: &str) -> Option<String> {
    let output = Command::new("rclone")
        .arg("obscure")
        .arg(plain_pass)
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8(output.stdout).ok()?;
    let trimmed = text.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

fn rclone_alias_name(path_prefix: &str) -> String {
    let mut slug = String::new();
    let mut prev_dash = false;
    for ch in path_prefix.chars() {
        if ch.is_ascii_alphanumeric() {
            slug.push(ch.to_ascii_lowercase());
            prev_dash = false;
        } else if !prev_dash && !slug.is_empty() {
            slug.push('-');
            prev_dash = true;
        }
    }
    let trimmed = slug.trim_end_matches('-');
    if trimmed.is_empty() {
        "tg-route".to_string()
    } else {
        format!("tg-{trimmed}")
    }
}

fn render_rclone_config(
    host: &str,
    port: u16,
    user: &str,
    obscured_pass: Option<&str>,
    routes: &[db::ChannelRoute],
) -> String {
    let url_host = if host == "0.0.0.0" || host == "::" {
        "127.0.0.1"
    } else {
        host
    };
    let mut out = String::new();
    out.push_str("# Paste the block below into ~/.config/rclone/rclone.conf\n");
    if obscured_pass.is_none() {
        out.push_str(
            "# NOTE: `rclone` was not found in PATH. Run `rclone obscure \"<WEBDAV_PASS>\"` and replace `pass` below.\n",
        );
    }
    out.push_str("[tgdrive]\n");
    out.push_str("type = webdav\n");
    out.push_str(&format!("url = http://{url_host}:{port}/\n"));
    out.push_str("vendor = other\n");
    out.push_str(&format!("user = {user}\n"));
    match obscured_pass {
        Some(pass) => out.push_str(&format!("pass = {pass}\n")),
        None => out.push_str("pass = <REPLACE_WITH_OUTPUT_OF_rclone_obscure>\n"),
    }

    for route in routes {
        let alias = rclone_alias_name(&route.path_prefix);
        out.push('\n');
        out.push_str(&format!("[{alias}]\n"));
        out.push_str("type = alias\n");
        out.push_str(&format!("remote = tgdrive:{}\n", route.path_prefix));
    }

    out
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rclone_alias_and_config_generation() {
        assert_eq!(rclone_alias_name("Personal"), "tg-personal");
        assert_eq!(rclone_alias_name("Storage/Share"), "tg-storage-share");
        assert_eq!(rclone_alias_name("Movies HD/2026"), "tg-movies-hd-2026");

        let routes = vec![
            db::ChannelRoute {
                id: 1,
                path_prefix: "Personal".to_string(),
                channel_id: 111,
                enable_topics: 1,
                created_at: 0,
            },
            db::ChannelRoute {
                id: 2,
                path_prefix: "Storage/Share".to_string(),
                channel_id: 222,
                enable_topics: 0,
                created_at: 0,
            },
        ];

        let cfg = render_rclone_config("127.0.0.1", 8080, "admin", Some("OBSCURED_PW"), &routes);
        assert!(cfg.contains("[tgdrive]\ntype = webdav\nurl = http://127.0.0.1:8080/\n"));
        assert!(cfg.contains("pass = OBSCURED_PW\n"));
        assert!(cfg.contains("[tg-personal]\ntype = alias\nremote = tgdrive:Personal\n"));
        assert!(cfg.contains("[tg-storage-share]\ntype = alias\nremote = tgdrive:Storage/Share\n"));

        let cfg_no_rclone = render_rclone_config("0.0.0.0", 9090, "u", None, &[]);
        assert!(cfg_no_rclone.contains("url = http://127.0.0.1:9090/\n"));
        assert!(cfg_no_rclone.contains("rclone obscure"));
    }
}
