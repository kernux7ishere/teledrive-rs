use std::path::Path;
use std::str::FromStr;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use grammers_session::types::{PeerId, PeerKind};
use sqlx::{FromRow, SqlitePool};
use sqlx::sqlite::{
    SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous,
};
use tracing::{info, warn};
use uuid::Uuid;

/// Canonical SQLite schema stored in the Elephant layer (`.egm/SCHEMA.sql`).
const SCHEMA_SQL: &str = include_str!("../.egm/SCHEMA.sql");

/// Hard pool ceiling to keep SQLite memory footprint well under the < 50 MB RAM budget.
const MAX_DB_CONNECTIONS: u32 = 5;

/// Initialize the SQLite connection pool with strict low-RAM PRAGMAs (`WAL`, `NORMAL`,
/// `cache_size = -2000` (~2 MiB), `foreign_keys = ON`, `busy_timeout = 5000ms`) and
/// apply `.egm/SCHEMA.sql` idempotently on startup.
pub async fn init_pool(database_url: &str) -> Result<SqlitePool> {
    ensure_parent_dir(database_url)?;

    let options = SqliteConnectOptions::from_str(database_url)
        .with_context(|| format!("invalid DATABASE_URL: {database_url}"))?
        .create_if_missing(true)
        .journal_mode(SqliteJournalMode::Wal)
        .synchronous(SqliteSynchronous::Normal)
        .foreign_keys(true)
        .busy_timeout(Duration::from_millis(5000))
        .pragma("cache_size", "-2000")
        .pragma("temp_store", "MEMORY");

    let pool = SqlitePoolOptions::new()
        .max_connections(MAX_DB_CONNECTIONS)
        .connect_with(options)
        .await
        .with_context(|| format!("failed to open SQLite pool for {database_url}"))?;

    sqlx::raw_sql(SCHEMA_SQL)
        .execute(&pool)
        .await
        .context("failed to apply .egm/SCHEMA.sql")?;

    migrate_existing_schema(&pool).await?;

    let (journal_mode, cache_size): (String, i64) = sqlx::query_as(
        "SELECT (SELECT * FROM pragma_journal_mode), (SELECT * FROM pragma_cache_size)",
    )
    .fetch_one(&pool)
    .await
    .context("failed to verify SQLite PRAGMAs")?;

    info!(
        max_connections = MAX_DB_CONNECTIONS,
        %journal_mode,
        cache_size,
        "SQLite metadata pool initialized"
    );

    Ok(pool)
}

/// Upserts the owning Telegram user row so `files.user_id` foreign keys always succeed.
pub async fn ensure_user(
    pool: &SqlitePool,
    user_id: i64,
    display_name: Option<&str>,
    username: Option<&str>,
    premium: bool,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO users (user_id, display_name, username, premium)
         VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(user_id) DO UPDATE SET
             display_name = excluded.display_name,
             username = excluded.username,
             premium = excluded.premium,
             updated_at = unixepoch()",
    )
    .bind(user_id)
    .bind(display_name)
    .bind(username)
    .bind(i64::from(premium))
    .execute(pool)
    .await
    .with_context(|| format!("failed to upsert users row for user_id={user_id}"))?;
    Ok(())
}

/// Flushes WAL frames back into the main SQLite database file during graceful shutdown.
pub async fn checkpoint_wal(pool: &SqlitePool) {
    if let Err(err) = sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
        .execute(pool)
        .await
    {
        tracing::warn!(%err, "SQLite WAL checkpoint during shutdown failed");
    }
}

/// Applies additive migrations safely on pre-existing databases created by earlier versions.
async fn migrate_existing_schema(pool: &SqlitePool) -> Result<()> {
    let has_topic_id: (i64,) =
        sqlx::query_as("SELECT count(*) FROM pragma_table_info('files') WHERE name = 'topic_id'")
            .fetch_one(pool)
            .await
            .context("failed checking files.topic_id column")?;

    if has_topic_id.0 == 0 {
        sqlx::query("ALTER TABLE files ADD COLUMN topic_id INTEGER")
            .execute(pool)
            .await
            .context("failed adding files.topic_id column during migration")?;
        info!("Migrated existing SQLite files table: added topic_id column");
    }

    Ok(())
}

/// Looks up the cached Telegram Forum Topic ID for a top-level folder name.
pub async fn get_folder_topic(
    pool: &SqlitePool,
    user_id: i64,
    channel_id: i64,
    folder_name: &str,
) -> Result<Option<i32>> {
    let row: Option<(i64,)> = sqlx::query_as(
        "SELECT topic_id FROM folder_topics
         WHERE user_id = ?1 AND channel_id = ?2 AND folder_name = ?3",
    )
    .bind(user_id)
    .bind(channel_id)
    .bind(folder_name)
    .fetch_optional(pool)
    .await
    .with_context(|| format!("failed querying folder_topics for '{folder_name}'"))?;

    Ok(row.and_then(|(id,)| i32::try_from(id).ok()))
}

/// Stores or updates the Telegram Forum Topic ID mapping for a top-level folder name.
pub async fn upsert_folder_topic(
    pool: &SqlitePool,
    user_id: i64,
    channel_id: i64,
    folder_name: &str,
    topic_id: i32,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO folder_topics (user_id, channel_id, folder_name, topic_id)
         VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(user_id, channel_id, folder_name) DO UPDATE SET
             topic_id = excluded.topic_id,
             updated_at = unixepoch()",
    )
    .bind(user_id)
    .bind(channel_id)
    .bind(folder_name)
    .bind(i64::from(topic_id))
    .execute(pool)
    .await
    .with_context(|| format!("failed upserting folder_topics for '{folder_name}'"))?;
    Ok(())
}

/// Dynamic multi-channel routing rule stored in SQLite (`channel_routes`).
#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct ChannelRoute {
    pub id: i64,
    pub path_prefix: String,
    pub channel_id: i64,
    pub enable_topics: i64,
    pub created_at: i64,
}

impl ChannelRoute {
    pub fn topics_enabled(&self) -> bool {
        self.enable_topics != 0
    }
}

/// Normalizes a route `path_prefix`: trims leading/trailing `/` and rejects `.` / `..` / empty paths.
///
/// Examples:
/// - `"/Personal/"` -> `"Personal"`
/// - `"//Storage/Share//"` -> `"Storage/Share"`
pub fn normalize_route_prefix(raw: &str) -> Result<String> {
    let mut segments = Vec::new();
    for part in raw.trim().split('/') {
        if part.is_empty() {
            continue;
        }
        let seg = part.trim();
        if seg.is_empty() || seg == "." || seg == ".." || seg.contains('\0') {
            bail!("invalid segment '{part}' in route path_prefix '{raw}'");
        }
        segments.push(seg);
    }

    if segments.is_empty() {
        bail!("route path_prefix must not be empty or root '/'");
    }

    Ok(segments.join("/"))
}

/// Validates and canonicalizes a Telegram channel/supergroup ID (accepts both Bot API `-100...`
/// and positive bare channel IDs, storing the canonical positive bare channel ID).
pub fn normalize_channel_id(raw_id: i64) -> Result<i64> {
    let peer_id = if raw_id < 0 {
        let peer = PeerId::from_bot_api_dialog_id(raw_id)
            .ok_or_else(|| anyhow!("invalid negative channel_id: {raw_id}"))?;
        if peer.kind() != PeerKind::Channel {
            bail!("channel_id {raw_id} is not a Telegram channel/supergroup ID");
        }
        peer
    } else {
        PeerId::channel(raw_id)
            .ok_or_else(|| anyhow!("invalid positive bare channel_id: {raw_id}"))?
    };

    peer_id
        .bare_id()
        .ok_or_else(|| anyhow!("failed to extract bare channel_id from {raw_id}"))
}

/// Inserts or updates a dynamic multi-channel route in SQLite (`channel_routes`).
pub async fn upsert_channel_route(
    pool: &SqlitePool,
    path_prefix: &str,
    channel_id: i64,
    enable_topics: bool,
) -> Result<ChannelRoute> {
    let norm_prefix = normalize_route_prefix(path_prefix)?;
    let norm_channel = normalize_channel_id(channel_id)?;

    sqlx::query(
        "INSERT INTO channel_routes (path_prefix, channel_id, enable_topics, created_at)
         VALUES (?1, ?2, ?3, unixepoch())
         ON CONFLICT(path_prefix) DO UPDATE SET
             path_prefix = excluded.path_prefix,
             channel_id = excluded.channel_id,
             enable_topics = excluded.enable_topics",
    )
    .bind(&norm_prefix)
    .bind(norm_channel)
    .bind(i64::from(enable_topics))
    .execute(pool)
    .await
    .with_context(|| format!("failed upserting channel_route '{norm_prefix}'"))?;

    sqlx::query_as::<_, ChannelRoute>(
        "SELECT id, path_prefix, channel_id, enable_topics, created_at
         FROM channel_routes
         WHERE path_prefix = ?1",
    )
    .bind(&norm_prefix)
    .fetch_one(pool)
    .await
    .with_context(|| format!("failed reloading channel_route '{norm_prefix}'"))
}

/// Lists all dynamic multi-channel routes ordered by `path_prefix ASC`.
pub async fn list_channel_routes(pool: &SqlitePool) -> Result<Vec<ChannelRoute>> {
    sqlx::query_as::<_, ChannelRoute>(
        "SELECT id, path_prefix, channel_id, enable_topics, created_at
         FROM channel_routes
         ORDER BY path_prefix ASC",
    )
    .fetch_all(pool)
    .await
    .context("failed listing channel_routes")
}

/// Deletes a dynamic multi-channel route by `path_prefix` (case-insensitive).
/// Returns `true` if a route was removed. Existing uploaded files/parts remain intact.
pub async fn delete_channel_route(pool: &SqlitePool, path_prefix: &str) -> Result<bool> {
    let norm_prefix = normalize_route_prefix(path_prefix)?;
    let res = sqlx::query("DELETE FROM channel_routes WHERE path_prefix = ?1")
        .bind(&norm_prefix)
        .execute(pool)
        .await
        .with_context(|| format!("failed deleting channel_route '{norm_prefix}'"))?;
    Ok(res.rows_affected() > 0)
}

/// Returns the first registered Telegram `user_id` in SQLite `users` (if any).
pub async fn resolve_primary_user_id(pool: &SqlitePool) -> Result<Option<i64>> {
    let row: Option<(i64,)> =
        sqlx::query_as("SELECT user_id FROM users ORDER BY created_at ASC LIMIT 1")
            .fetch_optional(pool)
            .await
            .context("failed querying primary user_id from users")?;
    Ok(row.map(|(id,)| id))
}

/// Idempotently creates the virtual folder tree in `files` for every `path_prefix` in
/// `channel_routes` so WebDAV/Rclone clients see all routed folders without manual `mkdir`.
pub async fn ensure_route_folders(pool: &SqlitePool, user_id: i64) -> Result<usize> {
    let routes = list_channel_routes(pool).await?;
    let mut created = 0usize;

    for route in routes {
        let mut parent_id: Option<String> = None;

        for seg in route.path_prefix.split('/').filter(|s| !s.is_empty()) {
            let existing: Option<(String, String)> = match parent_id.as_deref() {
                None => {
                    sqlx::query_as(
                        "SELECT id, kind FROM files
                         WHERE user_id = ?1 AND parent_id IS NULL AND status = 'active'
                           AND lower(name) = lower(?2)
                         LIMIT 1",
                    )
                    .bind(user_id)
                    .bind(seg)
                    .fetch_optional(pool)
                    .await?
                }
                Some(pid) => {
                    sqlx::query_as(
                        "SELECT id, kind FROM files
                         WHERE user_id = ?1 AND parent_id = ?2 AND status = 'active'
                           AND lower(name) = lower(?3)
                         LIMIT 1",
                    )
                    .bind(user_id)
                    .bind(pid)
                    .bind(seg)
                    .fetch_optional(pool)
                    .await?
                }
            };

            match existing {
                Some((id, kind)) if kind == "folder" => {
                    parent_id = Some(id);
                }
                Some((_, kind)) => {
                    warn!(
                        route = %route.path_prefix,
                        segment = seg,
                        kind = %kind,
                        "Cannot auto-create route folder because an active non-folder exists at this path"
                    );
                    break;
                }
                None => {
                    let folder_id = Uuid::new_v4().to_string();
                    sqlx::query(
                        "INSERT INTO files (id, user_id, parent_id, name, kind, mime_type, size, status, mod_time, created_at, updated_at)
                         VALUES (?1, ?2, ?3, ?4, 'folder', 'inode/directory', 0, 'active', unixepoch(), unixepoch(), unixepoch())",
                    )
                    .bind(&folder_id)
                    .bind(user_id)
                    .bind(&parent_id)
                    .bind(seg)
                    .execute(pool)
                    .await
                    .with_context(|| {
                        format!(
                            "failed auto-creating virtual folder '{seg}' for route '{}'",
                            route.path_prefix
                        )
                    })?;
                    parent_id = Some(folder_id);
                    created += 1;
                }
            }
        }
    }

    Ok(created)
}

fn ensure_parent_dir(database_url: &str) -> Result<()> {
    let raw_path = database_url
        .strip_prefix("sqlite://")
        .or_else(|| database_url.strip_prefix("sqlite:"))
        .unwrap_or(database_url);
    let path_without_query = raw_path.split('?').next().unwrap_or(raw_path);

    if path_without_query.is_empty() || path_without_query == ":memory:" {
        return Ok(());
    }

    if let Some(parent) = Path::new(path_without_query).parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent).with_context(|| {
            format!(
                "failed to create parent directory for database: {}",
                parent.display()
            )
        })?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn init_pool_applies_schema_and_pragmas() -> Result<()> {
        let pool = init_pool("sqlite::memory:").await?;

        let cache_size: (i64,) = sqlx::query_as("PRAGMA cache_size")
            .fetch_one(&pool)
            .await?;
        assert_eq!(cache_size.0, -2000);

        let foreign_keys: (i64,) = sqlx::query_as("PRAGMA foreign_keys")
            .fetch_one(&pool)
            .await?;
        assert_eq!(foreign_keys.0, 1);

        let table_count: (i64,) = sqlx::query_as(
            "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name IN ('files', 'file_parts', 'upload_sessions', 'upload_parts', 'folder_topics', 'channel_routes')",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(table_count.0, 6);

        ensure_user(&pool, 1, Some("tester"), Some("tester"), false).await?;
        assert_eq!(get_folder_topic(&pool, 1, -100123, "Backup").await?, None);
        upsert_folder_topic(&pool, 1, -100123, "Backup", 42).await?;
        assert_eq!(
            get_folder_topic(&pool, 1, -100123, "Backup").await?,
            Some(42)
        );

        pool.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn migration_adds_topic_id_to_legacy_files_table() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("teldrive-mig-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir)?;
        let db_path = dir.join("legacy.db");
        let db_url = format!("sqlite://{}", db_path.display());

        // Create a pre-Goldfish-4 `files` table (exact Goldfish 0-3 columns, without `topic_id`).
        let opts = SqliteConnectOptions::from_str(&db_url)?.create_if_missing(true);
        let legacy_pool = SqlitePoolOptions::new().max_connections(1).connect_with(opts).await?;
        sqlx::query(
            "CREATE TABLE users (
                 user_id INTEGER PRIMARY KEY,
                 display_name TEXT,
                 username TEXT,
                 premium INTEGER NOT NULL DEFAULT 0,
                 created_at INTEGER NOT NULL DEFAULT (unixepoch()),
                 updated_at INTEGER NOT NULL DEFAULT (unixepoch())
             )",
        )
        .execute(&legacy_pool)
        .await?;
        sqlx::query(
            "CREATE TABLE files (
                 id TEXT PRIMARY KEY,
                 user_id INTEGER NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
                 parent_id TEXT,
                 name TEXT NOT NULL,
                 kind TEXT NOT NULL,
                 mime_type TEXT,
                 size INTEGER NOT NULL DEFAULT 0,
                 hash_algorithm TEXT,
                 hash_value TEXT,
                 encryption INTEGER NOT NULL DEFAULT 0,
                 encryption_key_version INTEGER,
                 status TEXT NOT NULL DEFAULT 'active',
                 mod_time INTEGER NOT NULL DEFAULT (unixepoch()),
                 generation INTEGER NOT NULL DEFAULT 1,
                 created_at INTEGER NOT NULL DEFAULT (unixepoch()),
                 updated_at INTEGER NOT NULL DEFAULT (unixepoch()),
                 deleted_at INTEGER
             )",
        )
        .execute(&legacy_pool)
        .await?;
        sqlx::query("INSERT INTO users (user_id, display_name) VALUES (1, 'legacy')")
            .execute(&legacy_pool)
            .await?;
        sqlx::query(
            "INSERT INTO files (id, user_id, parent_id, name, kind, size, status)
             VALUES ('legacy-file', 1, NULL, 'old.txt', 'file', 123, 'active')",
        )
        .execute(&legacy_pool)
        .await?;
        legacy_pool.close().await;

        // Re-opening via init_pool must safely add `topic_id`, `folder_topics`, and `channel_routes` without losing data.
        let pool = init_pool(&db_url).await?;
        let has_col: (i64,) = sqlx::query_as(
            "SELECT count(*) FROM pragma_table_info('files') WHERE name = 'topic_id'",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(has_col.0, 1);

        let has_routes: (i64,) = sqlx::query_as(
            "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = 'channel_routes'",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(has_routes.0, 1);

        let existing: (String, Option<i64>) =
            sqlx::query_as("SELECT name, topic_id FROM files WHERE id = 'legacy-file'")
                .fetch_one(&pool)
                .await?;
        assert_eq!(existing, ("old.txt".to_string(), None));

        sqlx::query("UPDATE files SET topic_id = 88 WHERE id = 'legacy-file'")
            .execute(&pool)
            .await?;
        let updated: (Option<i64>,) =
            sqlx::query_as("SELECT topic_id FROM files WHERE id = 'legacy-file'")
                .fetch_one(&pool)
                .await?;
        assert_eq!(updated.0, Some(88));

        pool.close().await;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    #[tokio::test]
    async fn channel_routes_crud_normalization_and_idempotent_folders() -> Result<()> {
        assert_eq!(normalize_route_prefix("/Personal/")?, "Personal");
        assert_eq!(normalize_route_prefix("//Storage/Share///")?, "Storage/Share");
        assert!(normalize_route_prefix("/").is_err());
        assert!(normalize_route_prefix("Storage/../bad").is_err());

        // Both -100... Bot API ID and bare ID normalize to the same bare channel ID
        assert_eq!(normalize_channel_id(-1001234567890)?, 1234567890);
        assert_eq!(normalize_channel_id(1234567890)?, 1234567890);
        assert!(normalize_channel_id(0).is_err());

        let pool = init_pool("sqlite::memory:").await?;
        ensure_user(&pool, 1, Some("tester"), Some("tester"), false).await?;

        let r1 = upsert_channel_route(&pool, "/Personal/", -1001111111111, true).await?;
        assert_eq!(r1.path_prefix, "Personal");
        assert_eq!(r1.channel_id, 1111111111);
        assert!(r1.topics_enabled());

        let r2 = upsert_channel_route(&pool, "/Storage/Share/", 2222222222, false).await?;
        assert_eq!(r2.path_prefix, "Storage/Share");
        assert_eq!(r2.channel_id, 2222222222);
        assert!(!r2.topics_enabled());

        // Case-insensitive upsert updates existing route in place
        let r1_upd = upsert_channel_route(&pool, "personal", 3333333333, true).await?;
        assert_eq!(r1_upd.channel_id, 3333333333);

        let routes = list_channel_routes(&pool).await?;
        assert_eq!(routes.len(), 2);

        // Idempotent folder creation: first call creates `personal`, `Storage`, `Share` (3 folders)
        let created_1 = ensure_route_folders(&pool, 1).await?;
        assert_eq!(created_1, 3);
        let created_2 = ensure_route_folders(&pool, 1).await?;
        assert_eq!(created_2, 0);

        let folder_count: (i64,) = sqlx::query_as(
            "SELECT count(*) FROM files WHERE user_id = 1 AND kind = 'folder' AND status = 'active'",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(folder_count.0, 3);

        // Delete route case-insensitively
        assert!(delete_channel_route(&pool, "PERSONAL").await?);
        assert!(!delete_channel_route(&pool, "nonexistent").await?);
        assert_eq!(list_channel_routes(&pool).await?.len(), 1);

        pool.close().await;
        Ok(())
    }
}
