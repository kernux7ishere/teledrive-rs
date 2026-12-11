-- ============================================================================
-- teldrive-rs — Canonical SQLite 3 Schema
-- Distilled from divyam234/teldrive (v2) for < 50 MB RAM SQLite deployment
-- ============================================================================
-- Connection PRAGMAs (MUST be executed on every SQLite connection/pool init):
--   PRAGMA journal_mode = WAL;
--   PRAGMA cache_size = -2000;      -- Hard ~2 MiB page cache limit
--   PRAGMA foreign_keys = ON;
--   PRAGMA synchronous = NORMAL;
--   PRAGMA busy_timeout = 5000;
--   PRAGMA temp_store = MEMORY;
-- ============================================================================

PRAGMA journal_mode = WAL;
PRAGMA cache_size = -2000;
PRAGMA foreign_keys = ON;
PRAGMA synchronous = NORMAL;
PRAGMA busy_timeout = 5000;

-- ----------------------------------------------------------------------------
-- 1. Users & Authentication
-- ----------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS users (
    user_id      INTEGER PRIMARY KEY,            -- Telegram numeric user ID
    display_name TEXT,
    username     TEXT,
    premium      INTEGER NOT NULL DEFAULT 0 CHECK (premium IN (0, 1)),
    created_at   INTEGER NOT NULL DEFAULT (unixepoch()),
    updated_at   INTEGER NOT NULL DEFAULT (unixepoch())
);

CREATE TABLE IF NOT EXISTS sessions (
    id                 TEXT PRIMARY KEY,          -- UUID v4/v7
    user_id            INTEGER NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
    telegram_session   BLOB NOT NULL,             -- Serialized MTProto session
    refresh_token_hash BLOB NOT NULL UNIQUE,
    expires_at         INTEGER NOT NULL,
    last_used_at       INTEGER,
    revoked_at         INTEGER,
    created_at         INTEGER NOT NULL DEFAULT (unixepoch())
);

CREATE INDEX IF NOT EXISTS sessions_user_active_idx
    ON sessions (user_id, created_at DESC)
    WHERE revoked_at IS NULL;

CREATE TABLE IF NOT EXISTS api_keys (
    id           TEXT PRIMARY KEY,                -- UUID
    user_id      INTEGER NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
    name         TEXT NOT NULL CHECK (length(trim(name)) > 0),
    key_prefix   TEXT NOT NULL,
    secret_hash  BLOB NOT NULL UNIQUE,
    last_used_at INTEGER,
    expires_at   INTEGER,
    revoked_at   INTEGER,
    created_at   INTEGER NOT NULL DEFAULT (unixepoch())
);

CREATE INDEX IF NOT EXISTS api_keys_user_active_idx
    ON api_keys (user_id, created_at DESC)
    WHERE revoked_at IS NULL;

-- ----------------------------------------------------------------------------
-- 2. Telegram Bots & Storage Channels
-- ----------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS bots (
    user_id              INTEGER NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
    bot_id               INTEGER NOT NULL,
    username             TEXT,
    token_ciphertext     BLOB NOT NULL,
    enabled              INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
    session              BLOB,                    -- Cached MTProto bot session
    consecutive_failures INTEGER NOT NULL DEFAULT 0 CHECK (consecutive_failures >= 0),
    last_error           TEXT,
    last_used_at         INTEGER,
    retry_after          INTEGER,                 -- FloodWait backoff deadline (unixepoch)
    created_at           INTEGER NOT NULL DEFAULT (unixepoch()),
    updated_at           INTEGER NOT NULL DEFAULT (unixepoch()),
    PRIMARY KEY (user_id, bot_id)
);

CREATE INDEX IF NOT EXISTS bots_eligible_idx
    ON bots (user_id, retry_after, bot_id)
    WHERE enabled = 1;

CREATE TABLE IF NOT EXISTS bot_selection_counters (
    user_id    INTEGER NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
    operation  TEXT NOT NULL CHECK (operation IN ('upload', 'download')),
    next_value INTEGER NOT NULL DEFAULT 0 CHECK (next_value >= 0),
    updated_at INTEGER NOT NULL DEFAULT (unixepoch()),
    PRIMARY KEY (user_id, operation)
);

CREATE TABLE IF NOT EXISTS channels (
    user_id         INTEGER NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
    channel_id      INTEGER NOT NULL,             -- Telegram channel ID
    access_hash     INTEGER,                      -- Cached MTProto access_hash
    name            TEXT NOT NULL CHECK (length(trim(name)) > 0),
    selected        INTEGER NOT NULL DEFAULT 0 CHECK (selected IN (0, 1)),
    health          TEXT NOT NULL DEFAULT 'unknown'
                    CHECK (health IN ('unknown', 'healthy', 'degraded', 'unavailable')),
    last_checked_at INTEGER,
    created_at      INTEGER NOT NULL DEFAULT (unixepoch()),
    updated_at      INTEGER NOT NULL DEFAULT (unixepoch()),
    PRIMARY KEY (user_id, channel_id)
);

-- At most one active default upload channel per user
CREATE UNIQUE INDEX IF NOT EXISTS channels_one_selected_per_user_idx
    ON channels (user_id)
    WHERE selected = 1;

-- ----------------------------------------------------------------------------
-- 3. Virtual Filesystem Catalog (Files & Folders)
-- ----------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS files (
    id                     TEXT PRIMARY KEY,      -- UUID
    user_id                INTEGER NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
    parent_id              TEXT,                  -- NULL = root directory
    name                   TEXT NOT NULL CHECK (length(trim(name)) > 0),
    kind                   TEXT NOT NULL CHECK (kind IN ('file', 'folder')),
    mime_type              TEXT,                  -- 'inode/directory' for folders
    size                   INTEGER NOT NULL DEFAULT 0 CHECK (size >= 0),
    hash_algorithm         TEXT,                  -- e.g. 'blake3'
    hash_value             TEXT,                  -- hex digest (used as ETag)
    encryption             INTEGER NOT NULL DEFAULT 0 CHECK (encryption IN (0, 1)),
    encryption_key_version INTEGER,
    status                 TEXT NOT NULL DEFAULT 'active'
                           CHECK (status IN ('active', 'trashed', 'deletion_pending')),
    topic_id               INTEGER CHECK (topic_id IS NULL OR topic_id > 0),
    mod_time               INTEGER NOT NULL DEFAULT (unixepoch()),
    generation             INTEGER NOT NULL DEFAULT 1 CHECK (generation >= 1),
    created_at             INTEGER NOT NULL DEFAULT (unixepoch()),
    updated_at             INTEGER NOT NULL DEFAULT (unixepoch()),
    deleted_at             INTEGER,
    UNIQUE (id, user_id),
    FOREIGN KEY (parent_id, user_id)
        REFERENCES files (id, user_id)
        ON DELETE RESTRICT,
    CHECK (
        (encryption = 0 AND encryption_key_version IS NULL)
        OR (encryption = 1 AND encryption_key_version IS NOT NULL)
    ),
    CHECK (
        (hash_algorithm IS NULL AND hash_value IS NULL)
        OR (hash_algorithm IS NOT NULL AND hash_value IS NOT NULL)
    ),
    CHECK (
        (status = 'active' AND deleted_at IS NULL)
        OR (status <> 'active' AND deleted_at IS NOT NULL)
    )
);

-- Enforce unique active names inside root and non-root folders
CREATE UNIQUE INDEX IF NOT EXISTS files_unique_active_root_name_idx
    ON files (user_id, name)
    WHERE parent_id IS NULL AND status = 'active';

CREATE UNIQUE INDEX IF NOT EXISTS files_unique_active_child_name_idx
    ON files (user_id, parent_id, name)
    WHERE parent_id IS NOT NULL AND status = 'active';

-- Fast directory listing & WebDAV PROPFIND traversal
CREATE INDEX IF NOT EXISTS files_list_idx
    ON files (user_id, parent_id, status, kind, name, id);

-- Fast purge / trash scans
CREATE INDEX IF NOT EXISTS files_status_deleted_idx
    ON files (user_id, status, deleted_at)
    WHERE status <> 'active';

-- ----------------------------------------------------------------------------
-- 4. File Parts (Logical File -> Ordered Telegram Document Messages)
--    Supports files > 2 GB by splitting into sequential parts (part_no 1..N)
-- ----------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS file_parts (
    file_id      TEXT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
    part_no      INTEGER NOT NULL CHECK (part_no > 0),
    channel_id   INTEGER NOT NULL,
    message_id   INTEGER NOT NULL CHECK (message_id > 0),
    plain_size   INTEGER NOT NULL CHECK (plain_size >= 0),  -- Plaintext byte length (for Range mapping)
    stored_size  INTEGER NOT NULL CHECK (stored_size >= 0), -- Actual Telegram document size
    checksum     TEXT,                                      -- Part BLAKE3 hex digest
    salt         TEXT,                                      -- Per-part encryption salt
    block_hashes BLOB,                                      -- Concatenated 32-byte BLAKE3 per 16 MiB block
    created_at   INTEGER NOT NULL DEFAULT (unixepoch()),
    PRIMARY KEY (file_id, part_no),
    UNIQUE (channel_id, message_id)
);

CREATE INDEX IF NOT EXISTS file_parts_channel_msg_idx
    ON file_parts (channel_id, message_id);

-- ----------------------------------------------------------------------------
-- 5. Resumable & Streaming Multipart Uploads
--    expected_size = -1 supports open-ended streaming uploads (e.g. WebDAV PUT)
-- ----------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS upload_sessions (
    id                      TEXT PRIMARY KEY,     -- UUID
    user_id                 INTEGER NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
    parent_id               TEXT,
    name                    TEXT NOT NULL CHECK (length(trim(name)) > 0),
    expected_size           INTEGER NOT NULL CHECK (expected_size >= -1),
    expected_hash_algorithm TEXT,
    expected_hash_value     TEXT,
    mime_type               TEXT,
    mod_time                INTEGER NOT NULL DEFAULT (unixepoch()),
    encryption              INTEGER NOT NULL DEFAULT 0 CHECK (encryption IN (0, 1)),
    encryption_key_version  INTEGER,
    conflict_policy         TEXT NOT NULL DEFAULT 'fail'
                            CHECK (conflict_policy IN ('fail', 'replace', 'rename')),
    -- Default 512 MiB; hard cap <= 2000 MiB (4000 * 512 KB MTProto big-file limit)
    part_size               INTEGER NOT NULL DEFAULT 536870912
                            CHECK (part_size > 0 AND part_size <= 2097152000),
    state                   TEXT NOT NULL DEFAULT 'open'
                            CHECK (state IN ('open', 'completing', 'completed', 'aborted', 'expired')),
    file_id                 TEXT REFERENCES files(id) ON DELETE SET NULL,
    expires_at              INTEGER NOT NULL,
    created_at              INTEGER NOT NULL DEFAULT (unixepoch()),
    updated_at              INTEGER NOT NULL DEFAULT (unixepoch()),
    completed_at            INTEGER,
    FOREIGN KEY (parent_id, user_id)
        REFERENCES files (id, user_id)
        ON DELETE RESTRICT,
    CHECK (
        (expected_hash_algorithm IS NULL AND expected_hash_value IS NULL)
        OR (expected_hash_algorithm IS NOT NULL AND expected_hash_value IS NOT NULL)
    ),
    CHECK (
        (encryption = 0 AND encryption_key_version IS NULL)
        OR (encryption = 1 AND encryption_key_version IS NOT NULL)
    ),
    CHECK (
        (state = 'completed' AND completed_at IS NOT NULL)
        OR (state <> 'completed' AND completed_at IS NULL)
    )
);

CREATE INDEX IF NOT EXISTS upload_sessions_user_state_idx
    ON upload_sessions (user_id, state, created_at DESC, id);

CREATE INDEX IF NOT EXISTS upload_sessions_expiry_idx
    ON upload_sessions (expires_at)
    WHERE state IN ('open', 'completing');

CREATE INDEX IF NOT EXISTS upload_sessions_file_idx
    ON upload_sessions (file_id)
    WHERE file_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS upload_sessions_parent_user_idx
    ON upload_sessions (parent_id, user_id)
    WHERE parent_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS upload_parts (
    upload_id        TEXT NOT NULL REFERENCES upload_sessions(id) ON DELETE CASCADE,
    part_no          INTEGER NOT NULL CHECK (part_no > 0),
    channel_id       INTEGER NOT NULL,
    message_id       INTEGER CHECK (message_id IS NULL OR message_id > 0),
    plain_size       INTEGER NOT NULL CHECK (plain_size >= 0),
    stored_size      INTEGER CHECK (stored_size IS NULL OR stored_size >= 0),
    checksum         TEXT,
    salt             TEXT,
    block_hashes     BLOB,
    state            TEXT NOT NULL DEFAULT 'reserved'
                     CHECK (state IN ('reserved', 'uploading', 'stored', 'failed')),
    lease_token      TEXT,
    lease_expires_at INTEGER,
    last_error_code  TEXT,
    created_at       INTEGER NOT NULL DEFAULT (unixepoch()),
    updated_at       INTEGER NOT NULL DEFAULT (unixepoch()),
    PRIMARY KEY (upload_id, part_no),
    CHECK (
        (state = 'stored' AND message_id IS NOT NULL AND stored_size IS NOT NULL)
        OR (state <> 'stored')
    ),
    CHECK (
        (lease_token IS NULL AND lease_expires_at IS NULL)
        OR (lease_token IS NOT NULL AND lease_expires_at IS NOT NULL)
    )
);

CREATE UNIQUE INDEX IF NOT EXISTS upload_parts_unique_message_idx
    ON upload_parts (channel_id, message_id)
    WHERE message_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS upload_parts_expired_lease_idx
    ON upload_parts (lease_expires_at)
    WHERE state IN ('reserved', 'uploading') AND lease_expires_at IS NOT NULL;

-- Lightweight completion receipts allow pruning upload_sessions/upload_parts
-- immediately on commit while preserving idempotent completion retries.
CREATE TABLE IF NOT EXISTS upload_completion_receipts (
    upload_id  TEXT PRIMARY KEY,
    file_id    TEXT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
    parent_id  TEXT,
    part_size  INTEGER NOT NULL CHECK (part_size > 0),
    expires_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS upload_completion_receipts_file_idx
    ON upload_completion_receipts (file_id);

-- ----------------------------------------------------------------------------
-- 6. Public File Shares (Optional / Lightweight)
-- ----------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS file_shares (
    id             TEXT PRIMARY KEY,
    file_id        TEXT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
    owner_id       INTEGER NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
    token_prefix   TEXT NOT NULL,
    token_hash     BLOB NOT NULL UNIQUE,
    password_hash  TEXT,
    expires_at     INTEGER,
    max_downloads  INTEGER CHECK (max_downloads IS NULL OR max_downloads > 0),
    download_count INTEGER NOT NULL DEFAULT 0 CHECK (download_count >= 0),
    created_at     INTEGER NOT NULL DEFAULT (unixepoch()),
    revoked_at     INTEGER
);

CREATE INDEX IF NOT EXISTS file_shares_owner_active_idx
    ON file_shares (owner_id, file_id, created_at DESC)
    WHERE revoked_at IS NULL;

CREATE INDEX IF NOT EXISTS file_shares_expiry_idx
    ON file_shares (expires_at)
    WHERE revoked_at IS NULL AND expires_at IS NOT NULL;

-- ----------------------------------------------------------------------------
-- 7. Telegram Forum Topics Mapping (Top-Level Folder -> Supergroup Thread ID)
-- ----------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS folder_topics (
    user_id     INTEGER NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
    channel_id  INTEGER NOT NULL,
    folder_name TEXT NOT NULL CHECK (length(trim(folder_name)) > 0),
    topic_id    INTEGER NOT NULL CHECK (topic_id > 0),
    created_at  INTEGER NOT NULL DEFAULT (unixepoch()),
    updated_at  INTEGER NOT NULL DEFAULT (unixepoch()),
    PRIMARY KEY (user_id, channel_id, folder_name)
);

-- ----------------------------------------------------------------------------
-- 8. Dynamic Multi-Channel Routing (Hot-Reloaded via SQLite WAL)
-- ----------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS channel_routes (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    path_prefix   TEXT    NOT NULL UNIQUE COLLATE NOCASE,
    channel_id    INTEGER NOT NULL,
    enable_topics INTEGER NOT NULL DEFAULT 1,
    created_at    INTEGER NOT NULL
);
