use std::path::Path;
use std::str::FromStr;
use std::time::Duration;

use anyhow::{Context, Result};
use sqlx::SqlitePool;
use sqlx::sqlite::{
    SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous,
};
use tracing::info;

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
            "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name IN ('files', 'file_parts', 'upload_sessions', 'upload_parts', 'folder_topics')",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(table_count.0, 5);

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

        // Re-opening via init_pool must safely add `topic_id` and `folder_topics` without losing data.
        let pool = init_pool(&db_url).await?;
        let has_col: (i64,) = sqlx::query_as(
            "SELECT count(*) FROM pragma_table_info('files') WHERE name = 'topic_id'",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(has_col.0, 1);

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
}
