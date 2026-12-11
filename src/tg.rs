use std::collections::hash_map::RandomState;
use std::env;
use std::fmt;
use std::fs;
use std::hash::{BuildHasher, Hasher};
use std::io::{self, BufRead, Write};
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, anyhow, bail};
use grammers_client::{Client, SignInError, tl};
use grammers_mtsender::{
    ConnectionParams, InvocationError, RetryContext, RetryPolicy, RpcError, SenderPool,
    SenderPoolHandle,
};
use grammers_session::types::{
    ChannelState, DcOption, PeerId, PeerInfo, PeerRef, UpdateState, UpdatesState,
};
use grammers_session::{BoxFuture, Session, SessionData};
use percent_encoding::percent_decode_str;
use serde::{Deserialize, Serialize};
use sqlx::SqlitePool;
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use crate::db;

static TOPIC_RANDOM_COUNTER: AtomicU64 = AtomicU64::new(1);

const DEFAULT_SESSION_PATH: &str = "teldrive.session";
const MAX_RPC_RETRIES: u32 = 6;
const MAX_INLINE_FLOOD_WAIT_SECS: u64 = 300;

/// Telegram MTProto configuration loaded from environment variables.
#[derive(Debug, Clone)]
pub struct TgConfig {
    pub api_id: i32,
    pub api_hash: String,
    pub channel_id: i64,
    pub premium_account: bool,
    pub enable_topics: bool,
    pub proxy_url: Option<String>,
    pub session_path: PathBuf,
}

impl TgConfig {
    pub fn from_env() -> Result<Self> {
        let api_id: i32 = env::var("TG_API_ID")
            .context("missing required environment variable TG_API_ID")?
            .trim()
            .parse()
            .context("TG_API_ID must be a valid 32-bit integer")?;

        let api_hash = env::var("TG_API_HASH")
            .context("missing required environment variable TG_API_HASH")?
            .trim()
            .to_string();
        if api_hash.is_empty() {
            bail!("TG_API_HASH must not be empty");
        }

        let raw_channel_id: i64 = env::var("TG_CHANNEL_ID")
            .context("missing required environment variable TG_CHANNEL_ID")?
            .trim()
            .parse()
            .context("TG_CHANNEL_ID must be a valid 64-bit integer")?;
        let channel_id = db::normalize_channel_id(raw_channel_id)
            .context("TG_CHANNEL_ID is not a valid Telegram channel/supergroup ID")?;

        let premium_account = env::var("PREMIUM_ACCOUNT")
            .ok()
            .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
            .unwrap_or(false);

        let enable_topics = env::var("ENABLE_TOPICS")
            .ok()
            .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
            .unwrap_or(false);

        let proxy_url = env::var("TG_PROXY_URL")
            .ok()
            .and_then(|v| normalize_proxy_url(&v));

        let session_path = env::var("TG_SESSION_PATH")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| DEFAULT_SESSION_PATH.to_string());

        Ok(Self {
            api_id,
            api_hash,
            channel_id,
            premium_account,
            enable_topics,
            proxy_url,
            session_path: PathBuf::from(session_path),
        })
    }
}

/// Custom MTProto retry policy handling Telegram `FLOOD_WAIT` and transient RPC/IO errors.
struct TeldriveRetryPolicy;

impl TeldriveRetryPolicy {
    fn is_transient_rpc(rpc: &RpcError) -> bool {
        rpc.code == 500
            || rpc.code == 503
            || rpc.is("RPC_CALL_FAIL")
            || rpc.is("RPC_MCGET_FAIL")
            || rpc.is("WORKER_BUSY_TOO_LONG_RETRY")
            || rpc.is("STORAGE_CHOOSE_VOLUME_FAILED")
            || rpc.is("TIMEOUT")
    }

    fn transient_backoff(fail_count: u32) -> Duration {
        let shift = fail_count.saturating_sub(1).min(5);
        let millis = 500u64.saturating_mul(1u64 << shift).min(10_000);
        Duration::from_millis(millis)
    }
}

impl RetryPolicy for TeldriveRetryPolicy {
    fn should_retry(&self, ctx: &RetryContext) -> ControlFlow<(), Duration> {
        let attempt = ctx.fail_count.get();
        if attempt > MAX_RPC_RETRIES {
            return ControlFlow::Break(());
        }

        match &ctx.error {
            InvocationError::Rpc(rpc)
                if rpc.code == 420
                    || rpc.is("FLOOD_WAIT")
                    || rpc.is("FLOOD_PREMIUM_WAIT") =>
            {
                let wait_secs = u64::from(rpc.value.unwrap_or(1));
                if wait_secs <= MAX_INLINE_FLOOD_WAIT_SECS {
                    warn!(
                        attempt,
                        wait_secs,
                        rpc_error = %rpc,
                        "Telegram FloodWait encountered; sleeping before retry"
                    );
                    ControlFlow::Continue(Duration::from_secs(wait_secs))
                } else {
                    ControlFlow::Break(())
                }
            }
            InvocationError::Rpc(rpc) if Self::is_transient_rpc(rpc) => {
                let delay = Self::transient_backoff(attempt);
                warn!(
                    attempt,
                    delay_ms = delay.as_millis() as u64,
                    rpc_error = %rpc,
                    "Transient Telegram RPC error; backing off"
                );
                ControlFlow::Continue(delay)
            }
            InvocationError::Io(io_err) => {
                let delay = Self::transient_backoff(attempt);
                warn!(
                    attempt,
                    delay_ms = delay.as_millis() as u64,
                    error = %io_err,
                    "Transient Telegram I/O error; backing off"
                );
                ControlFlow::Continue(delay)
            }
            _ => ControlFlow::Break(()),
        }
    }
}

/// Persisted on-disk representation of `grammers_session::SessionData`.
///
/// Using a JSON file-backed `Session` avoids enabling `grammers-session`'s default
/// `sqlite-storage` (`libsql-ffi`) feature, which otherwise causes duplicate `sqlite3_*`
/// linker symbols against `sqlx`'s bundled `libsqlite3-sys` and doubles embedded SQLite RAM.
#[derive(Serialize, Deserialize)]
struct PersistedSession {
    home_dc: i32,
    dc_options: Vec<DcOption>,
    peers: Vec<PeerInfo>,
    updates_state: UpdatesState,
}

impl PersistedSession {
    fn from_data(data: &SessionData) -> Self {
        Self {
            home_dc: data.home_dc,
            dc_options: data.dc_options.values().cloned().collect(),
            peers: data.peer_infos.values().cloned().collect(),
            updates_state: data.updates_state.clone(),
        }
    }

    fn into_data(self) -> SessionData {
        let mut data = SessionData {
            home_dc: self.home_dc,
            updates_state: self.updates_state,
            ..Default::default()
        };
        for dc in self.dc_options {
            data.dc_options.insert(dc.id, dc);
        }
        for peer in self.peers {
            data.peer_infos.insert(peer.id(), peer);
        }
        data
    }
}

#[derive(Debug)]
pub enum FileSessionError {
    Poisoned,
    Io(io::Error),
    Serde(serde_json::Error),
}

impl fmt::Display for FileSessionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Poisoned => write!(f, "session mutex poisoned"),
            Self::Io(err) => write!(f, "session file I/O error: {err}"),
            Self::Serde(err) => write!(f, "session serialization error: {err}"),
        }
    }
}

impl std::error::Error for FileSessionError {}

/// Lightweight, atomic file-backed `grammers_session::Session` implementation.
pub struct FileSession {
    path: PathBuf,
    data: Mutex<SessionData>,
}

impl FileSession {
    pub fn load_or_create(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        if path.exists() {
            Self::load_existing(&path)
        } else {
            Ok(Self {
                path,
                data: Mutex::new(SessionData::default()),
            })
        }
    }

    pub fn load_existing(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let bytes = fs::read(&path)
            .with_context(|| format!("failed to read Telegram session file '{}'", path.display()))?;
        let persisted: PersistedSession = serde_json::from_slice(&bytes).with_context(|| {
            format!(
                "failed to parse Telegram session file '{}'",
                path.display()
            )
        })?;
        Ok(Self {
            path,
            data: Mutex::new(persisted.into_data()),
        })
    }

    fn persist_locked(&self, data: &SessionData) -> std::result::Result<(), FileSessionError> {
        if let Some(parent) = self.path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent).map_err(FileSessionError::Io)?;
        }

        let payload =
            serde_json::to_vec(&PersistedSession::from_data(data)).map_err(FileSessionError::Serde)?;
        let tmp_path = self.path.with_extension("session.tmp");

        {
            let mut file = fs::File::create(&tmp_path).map_err(FileSessionError::Io)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = file.set_permissions(fs::Permissions::from_mode(0o600));
            }
            file.write_all(&payload).map_err(FileSessionError::Io)?;
            file.sync_all().map_err(FileSessionError::Io)?;
        }

        fs::rename(&tmp_path, &self.path).map_err(FileSessionError::Io)?;
        Ok(())
    }

    pub fn save(&self) -> Result<()> {
        let guard = self.data.lock().map_err(|_| anyhow::anyhow!("session mutex poisoned"))?;
        self.persist_locked(&guard)
            .with_context(|| format!("failed to save Telegram session to '{}'", self.path.display()))
    }

    /// Returns the cached self Telegram user bare ID from the session peer table, if present.
    pub fn cached_self_user_id(&self) -> Option<i64> {
        let guard = self.data.lock().ok()?;
        guard.peer_infos.values().find_map(|info| match info {
            PeerInfo::User {
                id,
                is_self: Some(true),
                ..
            } if *id > 0 => Some(*id),
            _ => None,
        })
    }
}

impl Session for FileSession {
    type Error = FileSessionError;

    fn home_dc_id(&self) -> std::result::Result<i32, Self::Error> {
        Ok(self.data.lock().map_err(|_| FileSessionError::Poisoned)?.home_dc)
    }

    fn set_home_dc_id(&self, dc_id: i32) -> BoxFuture<'_, std::result::Result<(), Self::Error>> {
        Box::pin(async move {
            let mut data = self.data.lock().map_err(|_| FileSessionError::Poisoned)?;
            data.home_dc = dc_id;
            self.persist_locked(&data)
        })
    }

    fn dc_option(&self, dc_id: i32) -> std::result::Result<Option<DcOption>, Self::Error> {
        Ok(self
            .data
            .lock()
            .map_err(|_| FileSessionError::Poisoned)?
            .dc_options
            .get(&dc_id)
            .cloned())
    }

    fn set_dc_option(
        &self,
        dc_option: &DcOption,
    ) -> BoxFuture<'_, std::result::Result<(), Self::Error>> {
        let dc_option = dc_option.clone();
        Box::pin(async move {
            let mut data = self.data.lock().map_err(|_| FileSessionError::Poisoned)?;
            data.dc_options.insert(dc_option.id, dc_option);
            self.persist_locked(&data)
        })
    }

    fn peer(&self, peer: PeerId) -> BoxFuture<'_, std::result::Result<Option<PeerInfo>, Self::Error>> {
        Box::pin(async move {
            Ok(self
                .data
                .lock()
                .map_err(|_| FileSessionError::Poisoned)?
                .peer_infos
                .get(&peer)
                .cloned())
        })
    }

    fn cache_peer(&self, peer: PeerInfo) -> BoxFuture<'_, std::result::Result<(), Self::Error>> {
        Box::pin(async move {
            let mut data = self.data.lock().map_err(|_| FileSessionError::Poisoned)?;
            data.peer_infos
                .entry(peer.id())
                .or_insert_with(|| peer.clone())
                .extend_info(&peer);
            self.persist_locked(&data)
        })
    }

    fn updates_state(&self) -> BoxFuture<'_, std::result::Result<UpdatesState, Self::Error>> {
        Box::pin(async move {
            Ok(self
                .data
                .lock()
                .map_err(|_| FileSessionError::Poisoned)?
                .updates_state
                .clone())
        })
    }

    fn set_update_state(
        &self,
        update: UpdateState,
    ) -> BoxFuture<'_, std::result::Result<(), Self::Error>> {
        Box::pin(async move {
            let mut data = self.data.lock().map_err(|_| FileSessionError::Poisoned)?;
            match update {
                UpdateState::All(updates_state) => {
                    data.updates_state = updates_state;
                }
                UpdateState::Primary { pts, date, seq } => {
                    data.updates_state.pts = pts;
                    data.updates_state.date = date;
                    data.updates_state.seq = seq;
                }
                UpdateState::Secondary { qts } => {
                    data.updates_state.qts = qts;
                }
                UpdateState::Channel { id, pts } => {
                    data.updates_state.channels.retain(|c| c.id != id);
                    data.updates_state.channels.push(ChannelState { id, pts });
                }
            }
            self.persist_locked(&data)
        })
    }
}

/// Active Telegram MTProto client paired with its background `SenderPoolRunner`.
pub struct TgClient {
    pub client: Client,
    pub user_id: i64,
    pub display_name: Option<String>,
    pub username: Option<String>,
    session: Arc<FileSession>,
    handle: SenderPoolHandle,
    runner_task: Option<JoinHandle<()>>,
}

impl TgClient {
    /// Returns a shared handle to the underlying file-backed Telegram session.
    pub fn session(&self) -> Arc<FileSession> {
        Arc::clone(&self.session)
    }

    /// Persist session state and gracefully stop the MTProto `SenderPoolRunner`.
    pub async fn shutdown(mut self) {
        if let Err(err) = self.session.save() {
            warn!(%err, "Failed to flush Telegram session during shutdown");
        }
        self.handle.quit();
        drop(self.client);
        if let Some(task) = self.runner_task.take() {
            let _ = task.await;
        }
    }
}

/// Normalizes an optional SOCKS5 proxy URL (`socks5h://` -> `socks5://`).
pub fn normalize_proxy_url(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Some(rest) = trimmed.strip_prefix("socks5h://") {
        Some(format!("socks5://{rest}"))
    } else {
        Some(trimmed.to_string())
    }
}

fn default_connection_params(proxy_url: Option<String>) -> ConnectionParams {
    ConnectionParams {
        device_model: "teldrive-rs".to_string(),
        app_version: env!("CARGO_PKG_VERSION").to_string(),
        retry_policy: Box::new(TeldriveRetryPolicy),
        proxy_url,
        ..Default::default()
    }
}

fn spawn_client(api_id: i32, proxy_url: Option<String>, session: Arc<FileSession>) -> TgClient {
    let SenderPool { runner, handle, .. } = SenderPool::with_configuration(
        Arc::clone(&session),
        api_id,
        default_connection_params(proxy_url),
    );
    let thin_handle = handle.thin.clone();
    let client = Client::new(handle);
    let runner_task = tokio::spawn(runner.run());

    TgClient {
        client,
        user_id: 0,
        display_name: None,
        username: None,
        session,
        handle: thin_handle,
        runner_task: Some(runner_task),
    }
}

/// Interactive CLI Userbot login flow (Phone -> OTP -> optional 2FA password).
/// Persists authorization into `cfg.session_path`.
pub async fn login(cfg: &TgConfig) -> Result<()> {
    info!(
        session = %cfg.session_path.display(),
        proxy_enabled = cfg.proxy_url.is_some(),
        "Starting Telegram Userbot login"
    );
    let session = Arc::new(FileSession::load_or_create(&cfg.session_path)?);
    let tg = spawn_client(cfg.api_id, cfg.proxy_url.clone(), session);

    if tg
        .client
        .is_authorized()
        .await
        .context("failed to query Telegram authorization status")?
    {
        let me = tg
            .client
            .get_me()
            .await
            .context("failed to fetch authorized Telegram user")?;
        info!(
            user_id = %me.id(),
            username = me.username().unwrap_or("<none>"),
            session = %cfg.session_path.display(),
            "Session is already authorized"
        );
        tg.shutdown().await;
        return Ok(());
    }

    let phone = prompt_line("Phone number (international format, e.g. +84901234567): ").await?;
    let token = tg
        .client
        .request_login_code(&phone, &cfg.api_hash)
        .await
        .context("failed to request Telegram login code")?;

    let user = 'auth: loop {
        let code = prompt_line("OTP code from Telegram: ").await?;
        match tg.client.sign_in(&token, &code).await {
            Ok(user) => break 'auth user,
            Err(SignInError::InvalidCode) => {
                warn!("Invalid OTP code, please try again");
            }
            Err(SignInError::PasswordRequired(mut password_token)) => loop {
                let prompt = match password_token.hint() {
                    Some(hint) if !hint.is_empty() => format!("2FA password (hint: {hint}): "),
                    _ => "2FA password: ".to_string(),
                };
                let password = prompt_line(&prompt).await?;
                match tg
                    .client
                    .check_password(password_token, password.as_bytes())
                    .await
                {
                    Ok(user) => break 'auth user,
                    Err(SignInError::InvalidPassword(next_token)) => {
                        warn!("Invalid 2FA password, please try again");
                        password_token = next_token;
                    }
                    Err(err) => {
                        tg.shutdown().await;
                        return Err(err).context("Telegram 2FA verification failed");
                    }
                }
            },
            Err(SignInError::SignUpRequired) => {
                tg.shutdown().await;
                bail!(
                    "Telegram account is not registered; sign up via an official Telegram app first"
                );
            }
            Err(err) => {
                tg.shutdown().await;
                return Err(err).context("Telegram sign-in failed");
            }
        }
    };

    tg.session.save()?;
    info!(
        user_id = %user.id(),
        first_name = user.first_name().unwrap_or("<none>"),
        username = user.username().unwrap_or("<none>"),
        session = %cfg.session_path.display(),
        "Telegram Userbot login successful; session saved"
    );

    tg.shutdown().await;
    Ok(())
}

/// Server-mode helper: loads an existing authorized Telegram session without interactive prompts.
pub async fn connect_existing(cfg: &TgConfig) -> Result<TgClient> {
    if !cfg.session_path.exists() {
        bail!(
            "Telegram session file '{}' not found. Run `teldrive-rs login` first.",
            cfg.session_path.display()
        );
    }

    let session = Arc::new(FileSession::load_existing(&cfg.session_path)?);
    let mut tg = spawn_client(cfg.api_id, cfg.proxy_url.clone(), session);
    let authorized = tg
        .client
        .is_authorized()
        .await
        .context("failed to verify Telegram session authorization")?;

    if !authorized {
        tg.shutdown().await;
        bail!(
            "Telegram session '{}' is not authorized. Run `teldrive-rs login` to authenticate.",
            cfg.session_path.display()
        );
    }

    let me = tg
        .client
        .get_me()
        .await
        .context("failed to fetch Telegram account info")?;

    tg.user_id = me.id().bare_id().unwrap_or(1);
    tg.display_name = me.first_name().map(ToOwned::to_owned);
    tg.username = me.username().map(ToOwned::to_owned);

    info!(
        user_id = tg.user_id,
        username = tg.username.as_deref().unwrap_or("<none>"),
        channel_id = cfg.channel_id,
        premium_account = cfg.premium_account,
        enable_topics = cfg.enable_topics,
        session = %cfg.session_path.display(),
        "Loaded authorized Telegram session"
    );

    Ok(tg)
}

/// Target channel and Forum Topic decision resolved for a WebDAV upload path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedUploadTarget {
    pub channel_id: i64,
    pub enable_topics: bool,
    pub topic_name: Option<String>,
    pub matched_route: Option<String>,
}

/// Resolves the target Telegram channel and Forum Topic name for a WebDAV file path
/// using case-insensitive segment-by-segment longest-prefix matching against `routes`.
///
/// - When a route matches (e.g. `Personal -> 111` for `/Personal/Photos/2026/a.jpg`,
///   or `Storage/Share -> 222` for `/Storage/Share/Apps/b.apk`):
///   - Uses that route's `channel_id` and `enable_topics`.
///   - If `enable_topics` is true, picks the folder segment immediately following the matched
///     prefix (`"Photos"`, `"Apps"`). If the file sits directly under the prefix (e.g.
///     `/Personal/note.txt`), `topic_name` is `None` (General thread).
/// - When no route matches: falls back to `default_channel_id` and `default_enable_topics`,
///   preserving the level-1 folder as `topic_name` (or `None` for root-level files).
pub fn resolve_upload_target(
    segments: &[String],
    routes: &[db::ChannelRoute],
    default_channel_id: i64,
    default_enable_topics: bool,
) -> ResolvedUploadTarget {
    let folder_segments: &[String] = if segments.len() >= 2 {
        &segments[..segments.len() - 1]
    } else {
        &[]
    };

    let mut best: Option<(&db::ChannelRoute, usize)> = None;

    for route in routes {
        let prefix_segs: Vec<&str> = route
            .path_prefix
            .split('/')
            .filter(|s| !s.is_empty())
            .collect();
        if prefix_segs.is_empty() || folder_segments.len() < prefix_segs.len() {
            continue;
        }

        let matches = folder_segments
            .iter()
            .zip(prefix_segs.iter())
            .all(|(f, p)| f.to_lowercase() == p.to_lowercase());

        if matches {
            let len = prefix_segs.len();
            if best.is_none_or(|(_, best_len)| len > best_len) {
                best = Some((route, len));
            }
        }
    }

    if let Some((route, prefix_len)) = best {
        let enable_topics = route.topics_enabled();
        let topic_name = if enable_topics && folder_segments.len() > prefix_len {
            Some(folder_segments[prefix_len].clone())
        } else {
            None
        };
        ResolvedUploadTarget {
            channel_id: route.channel_id,
            enable_topics,
            topic_name,
            matched_route: Some(route.path_prefix.clone()),
        }
    } else {
        let topic_name = if default_enable_topics {
            extract_top_level_folder(segments).map(ToOwned::to_owned)
        } else {
            None
        };
        ResolvedUploadTarget {
            channel_id: default_channel_id,
            enable_topics: default_enable_topics,
            topic_name,
            matched_route: None,
        }
    }
}

/// Extracts the level-1 folder name from parsed WebDAV path segments.
///
/// - `["Backup", "2026", "a.zip"]` -> `Some("Backup")`
/// - `["Backup", "a.zip"]` -> `Some("Backup")`
/// - `["root.txt"]` -> `None`
/// - `[]` -> `None`
pub fn extract_top_level_folder(segments: &[String]) -> Option<&str> {
    if segments.len() >= 2 {
        Some(segments[0].as_str())
    } else {
        None
    }
}

/// Extracts the level-1 folder name directly from a raw WebDAV URL path string.
///
/// - `"/Backup/2026/a.zip"` -> `Some("Backup")`
/// - `"/Movies%20HD/demo.mkv"` -> `Some("Movies HD")`
/// - `"/root.txt"` -> `None`
/// - `"/"` -> `None`
pub fn extract_top_level_folder_from_path(raw_path: &str) -> Option<String> {
    let decoded = percent_decode_str(raw_path).decode_utf8().ok()?;
    let mut iter = decoded.split('/').filter(|part| !part.is_empty());
    let first = iter.next()?;
    // Must have at least a second segment (the file or nested subfolder);
    // root-level files like `/root.txt` have no level-1 folder.
    let _second = iter.next()?;
    Some(first.to_string())
}

/// Looks up a Telegram Forum Topic ID for `folder_name` in SQLite (`folder_topics`) or
/// Telegram (`messages.getForumTopics`), creating a new Forum Topic via raw TL
/// (`messages.createForumTopic`) if none exists yet, and persists the mapping in SQLite.
pub async fn get_or_create_forum_topic(
    client: &Client,
    pool: &SqlitePool,
    user_id: i64,
    channel_id: i64,
    peer: PeerRef,
    folder_name: &str,
) -> Result<i32> {
    let title = folder_name.trim();
    if title.is_empty() {
        bail!("forum topic folder_name must not be empty");
    }

    if let Some(cached) = db::get_folder_topic(pool, user_id, channel_id, title).await? {
        debug!(folder = title, topic_id = cached, "Resolved Forum Topic from SQLite cache");
        return Ok(cached);
    }

    let input_peer: tl::enums::InputPeer = peer.into();

    // Check existing Telegram Forum Topics first to avoid creating duplicates after DB resets.
    let lookup_req = tl::functions::messages::GetForumTopics {
        peer: input_peer.clone(),
        q: Some(title.to_string()),
        offset_date: 0,
        offset_id: 0,
        offset_topic: 0,
        limit: 50,
    };

    if let Ok(tl::enums::messages::ForumTopics::Topics(found)) =
        invoke_with_flood_wait(client, "messages.getForumTopics", &lookup_req).await
    {
        for topic in found.topics {
            if let tl::enums::ForumTopic::Topic(t) = topic
                && t.title == title
                && t.id > 0
            {
                db::upsert_folder_topic(pool, user_id, channel_id, title, t.id).await?;
                info!(
                    folder = title,
                    topic_id = t.id,
                    channel_id,
                    "Matched existing Telegram Forum Topic and cached in SQLite"
                );
                return Ok(t.id);
            }
        }
    }

    // Create a brand-new Forum Topic in the supergroup via raw TL call.
    let random_id = generate_topic_random_id();
    let create_req = tl::functions::messages::CreateForumTopic {
        title_missing: false,
        peer: input_peer,
        title: title.to_string(),
        icon_color: None,
        icon_emoji_id: None,
        random_id,
        send_as: None,
    };

    let updates = invoke_with_flood_wait(client, "messages.createForumTopic", &create_req)
        .await
        .with_context(|| {
            format!(
                "failed creating Telegram Forum Topic '{title}' in channel {channel_id} (ensure the target is a Supergroup with Topics enabled)"
            )
        })?;

    let topic_id = extract_created_topic_id(&updates, random_id).ok_or_else(|| {
        anyhow!("Telegram CreateForumTopic for '{title}' returned Updates without a topic message ID")
    })?;

    db::upsert_folder_topic(pool, user_id, channel_id, title, topic_id).await?;
    info!(
        folder = title,
        topic_id,
        channel_id,
        "Created new Telegram Forum Topic and saved to SQLite"
    );

    Ok(topic_id)
}

/// Extracts the newly created Forum Topic root message ID from `CreateForumTopic`'s `Updates`.
pub fn extract_created_topic_id(
    updates: &tl::enums::Updates,
    expected_random_id: i64,
) -> Option<i32> {
    match updates {
        tl::enums::Updates::Updates(u) => extract_topic_id_from_list(&u.updates, expected_random_id),
        tl::enums::Updates::Combined(u) => {
            extract_topic_id_from_list(&u.updates, expected_random_id)
        }
        tl::enums::Updates::UpdateShortSentMessage(m) if m.id > 0 => Some(m.id),
        tl::enums::Updates::UpdateShort(u) => {
            extract_topic_id_from_list(std::slice::from_ref(&u.update), expected_random_id)
        }
        _ => None,
    }
}

fn extract_topic_id_from_list(
    updates: &[tl::enums::Update],
    expected_random_id: i64,
) -> Option<i32> {
    for update in updates {
        if let tl::enums::Update::MessageId(msg_id) = update
            && msg_id.random_id == expected_random_id
            && msg_id.id > 0
        {
            return Some(msg_id.id);
        }
    }

    for update in updates {
        match update {
            tl::enums::Update::NewChannelMessage(m) if m.message.id() > 0 => {
                return Some(m.message.id());
            }
            tl::enums::Update::NewMessage(m) if m.message.id() > 0 => {
                return Some(m.message.id());
            }
            _ => {}
        }
    }

    None
}

async fn invoke_with_flood_wait<R: tl::RemoteCall>(
    client: &Client,
    op_name: &str,
    request: &R,
) -> std::result::Result<R::Return, InvocationError> {
    loop {
        match client.invoke(request).await {
            Ok(resp) => return Ok(resp),
            Err(InvocationError::Rpc(rpc))
                if rpc.code == 420
                    || rpc.is("FLOOD_WAIT")
                    || rpc.is("FLOOD_PREMIUM_WAIT") =>
            {
                let wait_secs = u64::from(rpc.value.unwrap_or(1));
                warn!(
                    op = op_name,
                    wait_secs,
                    rpc_error = %rpc,
                    "FloodWait encountered on Forum Topic RPC; sleeping before retry"
                );
                tokio::time::sleep(Duration::from_secs(wait_secs)).await;
            }
            Err(err) => return Err(err),
        }
    }
}

fn generate_topic_random_id() -> i64 {
    let seq = TOPIC_RANDOM_COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let mut hasher = RandomState::new().build_hasher();
    hasher.write_u64(seq);
    hasher.write_u64(nanos);
    hasher.finish() as i64
}

async fn prompt_line(message: &str) -> Result<String> {
    let prompt_text = message.to_string();
    tokio::task::spawn_blocking(move || -> Result<String> {
        let stdout = io::stdout();
        let mut out = stdout.lock();
        out.write_all(prompt_text.as_bytes())?;
        out.flush()?;

        let stdin = io::stdin();
        let mut line = String::new();
        stdin.lock().read_line(&mut line)?;
        let trimmed = line.trim().to_string();
        if trimmed.is_empty() {
            bail!("empty input received");
        }
        Ok(trimmed)
    })
    .await
    .context("stdin reader task failed")?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn file_session_round_trip() -> Result<()> {
        let dir = env::temp_dir().join(format!("teldrive-rs-test-{}", std::process::id()));
        let path = dir.join("user.session");

        let session = FileSession::load_or_create(&path)?;
        session.set_home_dc_id(5).await?;
        session
            .cache_peer(PeerInfo::User {
                id: 42,
                auth: None,
                bot: Some(false),
                is_self: Some(true),
            })
            .await?;

        let reloaded = FileSession::load_existing(&path)?;
        assert_eq!(reloaded.home_dc_id()?, 5);
        let peer = reloaded.peer(PeerId::user_unchecked(42)).await?;
        assert!(peer.is_some());

        let _ = fs::remove_dir_all(&dir);
        Ok(())
    }

    #[test]
    fn extract_top_level_folder_from_webdav_paths() {
        assert_eq!(
            extract_top_level_folder_from_path("/Backup/2026/a.zip"),
            Some("Backup".to_string())
        );
        assert_eq!(
            extract_top_level_folder_from_path("/Backup/a.zip"),
            Some("Backup".to_string())
        );
        assert_eq!(
            extract_top_level_folder_from_path("/Movies%20HD/2026/demo.mkv"),
            Some("Movies HD".to_string())
        );
        assert_eq!(extract_top_level_folder_from_path("/root.txt"), None);
        assert_eq!(extract_top_level_folder_from_path("/"), None);
        assert_eq!(extract_top_level_folder_from_path(""), None);

        assert_eq!(
            extract_top_level_folder(&["Backup".into(), "2026".into(), "a.zip".into()]),
            Some("Backup")
        );
        assert_eq!(extract_top_level_folder(&["root.txt".into()]), None);
        assert_eq!(extract_top_level_folder(&[]), None);
    }

    #[test]
    fn extract_created_topic_id_parses_updates_variants() {
        let updates = tl::enums::Updates::Updates(tl::types::Updates {
            updates: vec![tl::enums::Update::MessageId(tl::types::UpdateMessageId {
                id: 777,
                random_id: 99_123,
            })],
            users: vec![],
            chats: vec![],
            date: 0,
            seq: 0,
        });
        assert_eq!(extract_created_topic_id(&updates, 99_123), Some(777));

        let short = tl::enums::Updates::UpdateShortSentMessage(tl::types::UpdateShortSentMessage {
            out: true,
            id: 555,
            pts: 1,
            pts_count: 1,
            date: 0,
            media: None,
            entities: None,
            ttl_period: None,
        });
        assert_eq!(extract_created_topic_id(&short, 0), Some(555));
    }

    #[test]
    fn normalize_proxy_url_handles_socks5_and_empty() {
        assert_eq!(normalize_proxy_url(""), None);
        assert_eq!(normalize_proxy_url("   "), None);
        assert_eq!(
            normalize_proxy_url("socks5://127.0.0.1:1080"),
            Some("socks5://127.0.0.1:1080".to_string())
        );
        assert_eq!(
            normalize_proxy_url("  socks5h://127.0.0.1:1080  "),
            Some("socks5://127.0.0.1:1080".to_string())
        );
    }

    #[test]
    fn resolve_upload_target_longest_prefix_topics_and_fallback() {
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
                path_prefix: "Storage".to_string(),
                channel_id: 200,
                enable_topics: 1,
                created_at: 0,
            },
            db::ChannelRoute {
                id: 3,
                path_prefix: "Storage/Share".to_string(),
                channel_id: 222,
                enable_topics: 1,
                created_at: 0,
            },
            db::ChannelRoute {
                id: 4,
                path_prefix: "Archive".to_string(),
                channel_id: 333,
                enable_topics: 0,
                created_at: 0,
            },
        ];

        let segs = |parts: &[&str]| -> Vec<String> { parts.iter().map(|s| (*s).to_string()).collect() };

        // 1. Top-level route with subfolder -> topic is segment immediately after prefix
        let t1 = resolve_upload_target(&segs(&["Personal", "Photos", "2026", "a.jpg"]), &routes, 999, true);
        assert_eq!(t1.channel_id, 111);
        assert!(t1.enable_topics);
        assert_eq!(t1.topic_name.as_deref(), Some("Photos"));
        assert_eq!(t1.matched_route.as_deref(), Some("Personal"));

        // 2. Subfolder route beats shorter parent route (longest-prefix match, case-insensitive)
        let t2 = resolve_upload_target(&segs(&["storage", "SHARE", "Apps", "b.apk"]), &routes, 999, true);
        assert_eq!(t2.channel_id, 222);
        assert!(t2.enable_topics);
        assert_eq!(t2.topic_name.as_deref(), Some("Apps"));
        assert_eq!(t2.matched_route.as_deref(), Some("Storage/Share"));

        // 3. File directly under route prefix -> topic_name = None (General)
        let t3 = resolve_upload_target(&segs(&["Personal", "note.txt"]), &routes, 999, true);
        assert_eq!(t3.channel_id, 111);
        assert!(t3.enable_topics);
        assert_eq!(t3.topic_name, None);

        // 4. Route with --no-topics -> topic_name = None even with nested subfolders
        let t4 = resolve_upload_target(&segs(&["Archive", "2026", "dump.tar"]), &routes, 999, true);
        assert_eq!(t4.channel_id, 333);
        assert!(!t4.enable_topics);
        assert_eq!(t4.topic_name, None);

        // 5. Unmatched path falls back to default TG_CHANNEL_ID & ENABLE_TOPICS (level-1 folder)
        let t5 = resolve_upload_target(&segs(&["Backup", "2026", "db.sql"]), &routes, 999, true);
        assert_eq!(t5.channel_id, 999);
        assert!(t5.enable_topics);
        assert_eq!(t5.topic_name.as_deref(), Some("Backup"));
        assert_eq!(t5.matched_route, None);

        // 6. Unmatched path with default ENABLE_TOPICS=false -> topic_name = None
        let t6 = resolve_upload_target(&segs(&["Backup", "2026", "db.sql"]), &routes, 999, false);
        assert_eq!(t6.channel_id, 999);
        assert!(!t6.enable_topics);
        assert_eq!(t6.topic_name, None);

        // 7. Root-level file -> fallback default channel, topic_name = None
        let t7 = resolve_upload_target(&segs(&["root.txt"]), &routes, 999, true);
        assert_eq!(t7.channel_id, 999);
        assert_eq!(t7.topic_name, None);
    }
}
