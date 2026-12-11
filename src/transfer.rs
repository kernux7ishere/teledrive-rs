use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::io::Cursor;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, anyhow, bail};
use grammers_client::Client;
use grammers_client::media::{Media, Uploaded};
use grammers_client::message::InputMessage;
use grammers_client::tl;
use grammers_mtsender::{InvocationError, RpcError};
use grammers_session::Session;
use grammers_session::types::{PeerId, PeerKind, PeerRef};
use sqlx::{FromRow, SqlitePool};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::sync::{Mutex as AsyncMutex, Semaphore, mpsc};
use tracing::{debug, info, warn};

use crate::db;
use crate::tg::{self, FileSession};

/// Hard streaming I/O buffer size: 512 KiB (matches MTProto max upload/download part size).
pub const CHUNK_SIZE: usize = 512 * 1024;

/// Hard global concurrency ceiling: max 4 simultaneous transfer tasks (`4 * 512 KiB = 2 MiB`).
pub const MAX_CONCURRENT_TRANSFERS: usize = 4;

/// Telegram standard account / bot single-document ceiling (`4000 * 512 KiB = 2000 MiB`).
pub const STANDARD_PART_LIMIT_BYTES: u64 = 2000 * 1024 * 1024;

/// Telegram Premium account single-document ceiling (`8000 * 512 KiB = 4000 MiB`).
pub const PREMIUM_PART_LIMIT_BYTES: u64 = 4000 * 1024 * 1024;

/// Bounded per-stream channel capacity to enforce backpressure (`2 * 512 KiB = 1 MiB` max queued).
const DOWNLOAD_CHANNEL_CAPACITY: usize = 2;

const MAX_TRANSIENT_RETRIES: u32 = 6;
const MAX_FILE_REF_REFRESHES: u32 = 3;

static RANDOM_COUNTER: AtomicU64 = AtomicU64::new(1);

/// Row representation of `file_parts` in SQLite (`.egm/SCHEMA.sql`).
#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct FilePartRecord {
    pub part_no: i32,
    pub channel_id: i64,
    pub message_id: i64,
    pub plain_size: i64,
    pub stored_size: i64,
}

/// Planned upload part when total file size is known in advance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadPartPlan {
    pub part_no: i32,
    pub offset: u64,
    pub size: u64,
    pub telegram_name: String,
}

/// Summary returned after streaming an entire file to Telegram and recording `file_parts`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadOutcome {
    pub total_bytes: u64,
    pub parts: Vec<FilePartRecord>,
}

/// Slice of a single `file_parts` entry required to satisfy an HTTP `Range` request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DownloadSegment {
    pub part: FilePartRecord,
    pub part_offset: u64,
    pub length: u64,
}

/// Aligned `grammers` `DownloadIter` skip/trim parameters for a segment starting at `part_offset`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IterDownloadPlan {
    pub skip_chunks: i32,
    pub leading_trim: usize,
}

/// Bounded streaming receiver yielding contiguous byte chunks (each `<= 512 KiB`).
///
/// Dropping `DownloadStream` cancels the background producer task on the next send and
/// releases both its `Semaphore` permit and chunk buffers immediately.
pub struct DownloadStream {
    rx: mpsc::Receiver<Result<Vec<u8>>>,
    total_len: u64,
}

impl DownloadStream {
    /// Total number of bytes that this stream will yield on success.
    pub fn total_len(&self) -> u64 {
        self.total_len
    }

    /// Fetch the next ordered byte chunk (`<= 512 KiB`). Returns `None` at EOF.
    pub async fn next_chunk(&mut self) -> Option<Result<Vec<u8>>> {
        self.rx.recv().await
    }
}

/// Core Telegram MTProto streaming transfer engine enforcing `< 50 MB` RAM constraints.
#[derive(Clone)]
pub struct TransferEngine {
    client: Client,
    session: Arc<FileSession>,
    pool: SqlitePool,
    semaphore: Arc<Semaphore>,
    topic_lock: Arc<AsyncMutex<()>>,
    channel_id: i64,
    premium_account: bool,
    enable_topics: bool,
}

impl TransferEngine {
    pub fn new(
        client: Client,
        session: Arc<FileSession>,
        pool: SqlitePool,
        channel_id: i64,
        premium_account: bool,
        enable_topics: bool,
    ) -> Self {
        Self {
            client,
            session,
            pool,
            semaphore: Arc::new(Semaphore::new(MAX_CONCURRENT_TRANSFERS)),
            topic_lock: Arc::new(AsyncMutex::new(())),
            channel_id,
            premium_account,
            enable_topics,
        }
    }

    pub fn channel_id(&self) -> i64 {
        self.channel_id
    }

    pub fn topics_enabled(&self) -> bool {
        self.enable_topics
    }

    /// Per-part byte ceiling: `2000 MiB` (standard) or `4000 MiB` (`PREMIUM_ACCOUNT=true`).
    pub fn max_part_size(&self) -> u64 {
        max_part_limit(self.premium_account)
    }

    /// Resolves or creates the Telegram Forum Topic ID for `folder_name` in `target_channel_id`
    /// when `enable_topics` is true. Serialized via `topic_lock` to avoid duplicate topics on races.
    pub async fn resolve_topic_for_folder(
        &self,
        user_id: i64,
        target_channel_id: i64,
        enable_topics: bool,
        folder_name: &str,
    ) -> Result<Option<i32>> {
        if !enable_topics {
            return Ok(None);
        }

        if let Some(cached) =
            db::get_folder_topic(&self.pool, user_id, target_channel_id, folder_name).await?
        {
            return Ok(Some(cached));
        }

        let _guard = self.topic_lock.lock().await;
        if let Some(cached) =
            db::get_folder_topic(&self.pool, user_id, target_channel_id, folder_name).await?
        {
            return Ok(Some(cached));
        }

        let peer = self.resolve_channel_peer(target_channel_id).await?;
        let topic_id = tg::get_or_create_forum_topic(
            &self.client,
            &self.pool,
            user_id,
            target_channel_id,
            peer,
            folder_name,
        )
        .await?;
        Ok(Some(topic_id))
    }

    /// Streams an `AsyncRead` payload into `target_channel_id` on Telegram in strict `512 KiB`
    /// chunks, automatically splitting into sequential Telegram documents whenever size exceeds
    /// `max_part_size()` (`2000 MiB` standard / `4000 MiB` premium), and records every part in
    /// `file_parts`.
    ///
    /// - Pass `expected_size >= 0` when `Content-Length` is known (uses `Client::upload_stream`).
    /// - Pass `expected_size = -1` for open-ended streams such as chunked WebDAV `PUT`.
    pub async fn upload_stream<R>(
        &self,
        file_id: &str,
        file_name: &str,
        expected_size: i64,
        target_channel_id: i64,
        topic_id: Option<i32>,
        mut reader: R,
    ) -> Result<UploadOutcome>
    where
        R: AsyncRead + Unpin + Send,
    {
        if expected_size < -1 {
            bail!("invalid expected_size {expected_size}: must be >= -1");
        }
        if file_name.trim().is_empty() {
            bail!("file_name must not be empty");
        }

        let _permit = self
            .semaphore
            .clone()
            .acquire_owned()
            .await
            .context("transfer semaphore closed")?;

        let peer = self.resolve_channel_peer(target_channel_id).await?;
        let max_part = self.max_part_size();

        let outcome = if expected_size >= 0 {
            self.upload_known_size(
                file_id,
                file_name,
                expected_size as u64,
                max_part,
                target_channel_id,
                peer,
                topic_id,
                &mut reader,
            )
            .await?
        } else {
            self.upload_unknown_size(
                file_id,
                file_name,
                max_part,
                target_channel_id,
                peer,
                topic_id,
                &mut reader,
            )
            .await?
        };

        info!(
            file_id,
            file_name,
            total_bytes = outcome.total_bytes,
            part_count = outcome.parts.len(),
            channel_id = target_channel_id,
            ?topic_id,
            "Completed streaming upload to Telegram"
        );

        Ok(outcome)
    }

    #[allow(clippy::too_many_arguments)]
    async fn upload_known_size<R>(
        &self,
        file_id: &str,
        file_name: &str,
        expected_size: u64,
        max_part_size: u64,
        target_channel_id: i64,
        peer: PeerRef,
        topic_id: Option<i32>,
        reader: &mut R,
    ) -> Result<UploadOutcome>
    where
        R: AsyncRead + Unpin + Send,
    {
        let plans = plan_upload_parts(file_name, expected_size, max_part_size)?;
        let mut stored_parts = Vec::with_capacity(plans.len());

        for plan in plans {
            let mut limited = reader.take(plan.size);
            let part_size_usize = usize::try_from(plan.size)
                .context("part size exceeds platform usize addressable limit")?;

            let uploaded = self
                .client
                .upload_stream(&mut limited, part_size_usize, plan.telegram_name.clone())
                .await
                .with_context(|| {
                    format!(
                        "failed uploading known-size part {} ('{}') via grammers upload_stream",
                        plan.part_no, plan.telegram_name
                    )
                })?;

            if limited.limit() != 0 {
                bail!(
                    "upload stream ended prematurely on part {}: {} bytes unread",
                    plan.part_no,
                    limited.limit()
                );
            }

            let record = self
                .publish_and_record_part(
                    file_id,
                    target_channel_id,
                    peer,
                    topic_id,
                    plan.part_no,
                    plan.size,
                    uploaded,
                )
                .await?;
            stored_parts.push(record);
        }

        Ok(UploadOutcome {
            total_bytes: expected_size,
            parts: stored_parts,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn upload_unknown_size<R>(
        &self,
        file_id: &str,
        file_name: &str,
        max_part_size: u64,
        target_channel_id: i64,
        peer: PeerRef,
        topic_id: Option<i32>,
        reader: &mut R,
    ) -> Result<UploadOutcome>
    where
        R: AsyncRead + Unpin + Send,
    {
        debug_assert!(max_part_size.is_multiple_of(CHUNK_SIZE as u64));

        let mut buf = vec![0u8; CHUNK_SIZE];
        let mut stored_parts = Vec::new();
        let mut total_bytes: u64 = 0;
        let mut part_no: i32 = 1;

        loop {
            let first_len = read_full_or_eof(reader, &mut buf).await?;
            if first_len == 0 {
                break;
            }

            let telegram_name = format_part_name(file_name, part_no, true);

            // Fast path: the entire part fit within one 512 KiB buffer (reached EOF).
            // Use grammers `upload_stream` directly (SaveFilePart + MD5).
            if first_len < CHUNK_SIZE {
                let mut cursor = Cursor::new(&buf[..first_len]);
                let uploaded = self
                    .client
                    .upload_stream(&mut cursor, first_len, telegram_name.clone())
                    .await
                    .with_context(|| {
                        format!(
                            "failed uploading final small part {} ('{}')",
                            part_no, telegram_name
                        )
                    })?;

                let plain_size = first_len as u64;
                let record = self
                    .publish_and_record_part(
                        file_id,
                        target_channel_id,
                        peer,
                        topic_id,
                        part_no,
                        plain_size,
                        uploaded,
                    )
                    .await?;
                total_bytes += plain_size;
                stored_parts.push(record);
                break;
            }

            // Streaming big-part path: stream each 512 KiB chunk immediately via
            // `upload.saveBigFilePart` (file_total_parts = -1) without buffering the part.
            let tg_file_id = generate_random_file_id();
            let mut chunk_index: i32 = 0;
            let mut bytes_in_part: u64 = 0;
            let mut reached_eof = false;

            self.upload_big_chunk(tg_file_id, chunk_index, buf[..first_len].to_vec())
                .await?;
            chunk_index += 1;
            bytes_in_part += first_len as u64;

            while bytes_in_part < max_part_size {
                let remaining = (max_part_size - bytes_in_part) as usize;
                let to_read = remaining.min(CHUNK_SIZE);
                let n = read_full_or_eof(reader, &mut buf[..to_read]).await?;
                if n == 0 {
                    reached_eof = true;
                    break;
                }
                self.upload_big_chunk(tg_file_id, chunk_index, buf[..n].to_vec())
                    .await?;
                chunk_index += 1;
                bytes_in_part += n as u64;
                if n < to_read {
                    reached_eof = true;
                    break;
                }
            }

            let uploaded = Uploaded::from_raw(
                tl::types::InputFileBig {
                    id: tg_file_id,
                    parts: chunk_index,
                    name: telegram_name,
                }
                .into(),
            );

            let record = self
                .publish_and_record_part(
                    file_id,
                    target_channel_id,
                    peer,
                    topic_id,
                    part_no,
                    bytes_in_part,
                    uploaded,
                )
                .await?;
            total_bytes += bytes_in_part;
            stored_parts.push(record);

            if reached_eof {
                break;
            }
            part_no = part_no
                .checked_add(1)
                .context("upload exceeded maximum part_no (i32::MAX)")?;
        }

        Ok(UploadOutcome {
            total_bytes,
            parts: stored_parts,
        })
    }

    async fn upload_big_chunk(&self, tg_file_id: i64, file_part: i32, bytes: Vec<u8>) -> Result<()> {
        let request = tl::functions::upload::SaveBigFilePart {
            file_id: tg_file_id,
            file_part,
            file_total_parts: -1,
            bytes,
        };

        let ok = retry_telegram_rpc("upload.saveBigFilePart", || self.client.invoke(&request))
            .await
            .with_context(|| format!("failed to upload MTProto big file chunk {file_part}"))?;

        if !ok {
            bail!("Telegram rejected upload.saveBigFilePart for chunk {file_part}");
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn publish_and_record_part(
        &self,
        file_id: &str,
        target_channel_id: i64,
        peer: PeerRef,
        topic_id: Option<i32>,
        part_no: i32,
        plain_size: u64,
        uploaded: Uploaded,
    ) -> Result<FilePartRecord> {
        let raw_file = uploaded.raw;
        let msg = retry_telegram_rpc("messages.sendMedia", || {
            let input = InputMessage::new()
                .silent(true)
                .reply_to(topic_id)
                .file(Uploaded::from_raw(raw_file.clone()));
            self.client.send_message(peer, input)
        })
        .await
        .with_context(|| {
            format!("failed to publish part {part_no} to channel {target_channel_id}")
        })?;

        let message_id = i64::from(msg.id());
        let stored_size = msg
            .media()
            .and_then(|media| media.size())
            .map(|sz| sz as u64)
            .unwrap_or(plain_size);

        if stored_size != plain_size {
            warn!(
                file_id,
                part_no,
                message_id,
                plain_size,
                stored_size,
                "Telegram reported document size differs from uploaded plaintext size"
            );
        }

        let record = FilePartRecord {
            part_no,
            channel_id: target_channel_id,
            message_id,
            plain_size: i64::try_from(plain_size).context("plain_size overflow i64")?,
            stored_size: i64::try_from(stored_size).context("stored_size overflow i64")?,
        };

        if let Err(db_err) = insert_file_part(&self.pool, file_id, &record).await {
            // Best-effort cleanup of the orphaned Telegram message to avoid storage leaks.
            let _ = self.client.delete_messages(peer, &[msg.id()]).await;
            return Err(db_err).with_context(|| {
                format!("failed to persist file_parts row for file_id={file_id}, part_no={part_no}")
            });
        }

        debug!(
            file_id,
            part_no,
            channel_id = target_channel_id,
            message_id,
            plain_size,
            stored_size,
            "Recorded uploaded file part"
        );

        Ok(record)
    }

    /// Streams a half-open byte range (`range.start..range.end`) of `file_id` from Telegram.
    ///
    /// Queries `file_parts` in SQLite, skips any part outside the requested byte span, and
    /// streams only the overlapping slices in `<= 512 KiB` chunks via `Client::iter_download`.
    /// Automatically retries on `FloodWait` and refreshes expired `FILE_REFERENCE_EXPIRED`
    /// handles without losing or duplicating bytes.
    pub async fn download_range(
        &self,
        file_id: &str,
        range: Range<u64>,
    ) -> Result<DownloadStream> {
        let parts = load_file_parts(&self.pool, file_id).await?;
        let segments = plan_download_segments(&parts, range.start, range.end)?;
        let total_len = range.end.saturating_sub(range.start);

        let (tx, rx) = mpsc::channel(DOWNLOAD_CHANNEL_CAPACITY);
        if segments.is_empty() {
            return Ok(DownloadStream { rx, total_len: 0 });
        }

        let permit = self
            .semaphore
            .clone()
            .acquire_owned()
            .await
            .context("transfer semaphore closed")?;

        let engine = self.clone();
        let file_id_owned = file_id.to_string();

        tokio::spawn(async move {
            let _permit = permit;
            if let Err(err) = engine.stream_segments(&file_id_owned, segments, &tx).await {
                let _ = tx.send(Err(err)).await;
            }
        });

        Ok(DownloadStream { rx, total_len })
    }

    /// Deletes Telegram messages backing the supplied `file_parts` in batches of 100 per channel.
    pub async fn delete_parts(&self, parts: &[FilePartRecord]) -> Result<()> {
        if parts.is_empty() {
            return Ok(());
        }

        let mut by_channel: std::collections::BTreeMap<i64, Vec<i32>> =
            std::collections::BTreeMap::new();
        for part in parts {
            if let Ok(msg_id) = i32::try_from(part.message_id)
                && msg_id > 0
            {
                by_channel.entry(part.channel_id).or_default().push(msg_id);
            }
        }

        for (channel_id, msg_ids) in by_channel {
            let peer = self.resolve_channel_peer(channel_id).await?;
            for batch in msg_ids.chunks(100) {
                retry_telegram_rpc("channels.deleteMessages", || {
                    self.client.delete_messages(peer, batch)
                })
                .await
                .with_context(|| {
                    format!(
                        "failed to delete {} Telegram messages in channel {channel_id}",
                        batch.len()
                    )
                })?;
            }
        }

        Ok(())
    }

    async fn stream_segments(
        &self,
        file_id: &str,
        segments: Vec<DownloadSegment>,
        tx: &mpsc::Sender<Result<Vec<u8>>>,
    ) -> Result<()> {
        for segment in segments {
            let peer = self.resolve_channel_peer(segment.part.channel_id).await?;
            let message_id = i32::try_from(segment.part.message_id)
                .context("file_parts.message_id out of i32 range")?;

            let mut media = self.fetch_part_media(peer, message_id).await?;
            let mut emitted: u64 = 0;
            let mut ref_refreshes: u32 = 0;
            let mut transient_failures: u32 = 0;

            while emitted < segment.length {
                let current_offset = segment.part_offset + emitted;
                let plan = plan_iter_download(current_offset, CHUNK_SIZE);
                let mut leading_trim = plan.leading_trim;

                let mut iter = self
                    .client
                    .iter_download(&media)
                    .chunk_size(CHUNK_SIZE as i32)
                    .skip_chunks(plan.skip_chunks);

                loop {
                    if emitted >= segment.length {
                        break;
                    }
                    match iter.next().await {
                        Ok(Some(chunk)) => {
                            transient_failures = 0;
                            let remaining = segment.length - emitted;
                            let slice = slice_chunk_for_segment(&chunk, leading_trim, remaining);
                            leading_trim = 0;

                            if !slice.is_empty() {
                                emitted += slice.len() as u64;
                                if tx.send(Ok(slice)).await.is_err() {
                                    // Receiver dropped (client disconnected): stop cleanly.
                                    debug!(
                                        file_id,
                                        part_no = segment.part.part_no,
                                        "Download consumer dropped; aborting stream"
                                    );
                                    return Ok(());
                                }
                            }
                        }
                        Ok(None) => {
                            if emitted < segment.length {
                                bail!(
                                    "unexpected EOF downloading file_id={file_id} part_no={}: emitted {emitted} of {} bytes",
                                    segment.part.part_no,
                                    segment.length
                                );
                            }
                            break;
                        }
                        Err(err) if is_file_reference_expired(&err) => {
                            ref_refreshes += 1;
                            if ref_refreshes > MAX_FILE_REF_REFRESHES {
                                return Err(err).with_context(|| {
                                    format!(
                                        "FILE_REFERENCE_EXPIRED persisted after {MAX_FILE_REF_REFRESHES} refreshes for message {message_id}"
                                    )
                                });
                            }
                            warn!(
                                file_id,
                                part_no = segment.part.part_no,
                                message_id,
                                attempt = ref_refreshes,
                                "FILE_REFERENCE_EXPIRED during download; refreshing message media"
                            );
                            media = self.fetch_part_media(peer, message_id).await?;
                            break; // Re-enter outer `while` to resume from `part_offset + emitted`.
                        }
                        Err(err) if flood_wait_seconds(&err).is_some() => {
                            let wait_secs = flood_wait_seconds(&err).unwrap_or(1);
                            warn!(
                                file_id,
                                part_no = segment.part.part_no,
                                wait_secs,
                                "FloodWait during download; sleeping before resuming chunk"
                            );
                            tokio::time::sleep(Duration::from_secs(wait_secs)).await;
                            break; // Resume from exact byte offset.
                        }
                        Err(err) if is_transient_error(&err) => {
                            transient_failures += 1;
                            if transient_failures > MAX_TRANSIENT_RETRIES {
                                return Err(err).with_context(|| {
                                    format!(
                                        "download failed after {MAX_TRANSIENT_RETRIES} transient retries for message {message_id}"
                                    )
                                });
                            }
                            let delay = transient_backoff(transient_failures);
                            warn!(
                                file_id,
                                part_no = segment.part.part_no,
                                attempt = transient_failures,
                                delay_ms = delay.as_millis() as u64,
                                error = %err,
                                "Transient download error; backing off and resuming"
                            );
                            tokio::time::sleep(delay).await;
                            break;
                        }
                        Err(err) => {
                            return Err(err).with_context(|| {
                                format!(
                                    "Telegram download error for file_id={file_id} part_no={} message_id={message_id}",
                                    segment.part.part_no
                                )
                            });
                        }
                    }
                }
            }
        }

        Ok(())
    }

    async fn fetch_part_media(&self, peer: PeerRef, message_id: i32) -> Result<Media> {
        let ids = [message_id];
        let mut messages = retry_telegram_rpc("channels.getMessages", || {
            self.client.get_messages_by_id(peer, &ids)
        })
        .await
        .with_context(|| format!("failed to fetch Telegram message {message_id}"))?;

        let msg = messages
            .pop()
            .flatten()
            .ok_or_else(|| anyhow!("Telegram message {message_id} not found in storage channel"))?;

        msg.media()
            .ok_or_else(|| anyhow!("Telegram message {message_id} contains no downloadable media"))
    }

    async fn resolve_channel_peer(&self, channel_id: i64) -> Result<PeerRef> {
        let target_peer_id = channel_id_to_peer_id(channel_id)?;

        if let Some(peer_ref) = self
            .session
            .peer_ref(target_peer_id)
            .await
            .context("failed to query Telegram session peer cache")?
        {
            return Ok(peer_ref);
        }

        let mut dialogs = self.client.iter_dialogs();
        let mut transient_attempts: u32 = 0;

        loop {
            match dialogs.next().await {
                Ok(Some(dialog)) => {
                    transient_attempts = 0;
                    let peer = dialog.peer();
                    if peer.id() == target_peer_id
                        && let Some(peer_ref) = peer.to_ref().await.map_err(|err| {
                            anyhow!("failed to extract PeerRef for channel {channel_id}: {err}")
                        })?
                    {
                        return Ok(peer_ref);
                    }
                }
                Ok(None) => break,
                Err(err) if flood_wait_seconds(&err).is_some() => {
                    let wait_secs = flood_wait_seconds(&err).unwrap_or(1);
                    warn!(
                        wait_secs,
                        error = %err,
                        "FloodWait during dialog scan; sleeping before retry"
                    );
                    tokio::time::sleep(Duration::from_secs(wait_secs)).await;
                }
                Err(err) if is_transient_error(&err) => {
                    transient_attempts += 1;
                    if transient_attempts > MAX_TRANSIENT_RETRIES {
                        return Err(err).context("failed scanning dialogs for storage channel");
                    }
                    let delay = transient_backoff(transient_attempts);
                    warn!(
                        attempt = transient_attempts,
                        delay_ms = delay.as_millis() as u64,
                        error = %err,
                        "Transient error during dialog scan; backing off"
                    );
                    tokio::time::sleep(delay).await;
                }
                Err(err) => {
                    return Err(err).context("failed scanning dialogs for storage channel");
                }
            }
        }

        bail!(
            "storage channel {channel_id} ({target_peer_id}) not found in account dialogs; ensure the Userbot has joined the channel"
        )
    }
}

/// Returns the per-part size limit in bytes (`2000 MiB` standard, `4000 MiB` Premium).
pub const fn max_part_limit(premium_account: bool) -> u64 {
    if premium_account {
        PREMIUM_PART_LIMIT_BYTES
    } else {
        STANDARD_PART_LIMIT_BYTES
    }
}

/// Formats the Telegram document filename for a part:
/// single known-size part keeps `base_name`; multi-part or open-ended uploads use `{base_name}.001`.
pub fn format_part_name(base_name: &str, part_no: i32, force_numbered: bool) -> String {
    if !force_numbered && part_no == 1 {
        base_name.to_string()
    } else {
        format!("{base_name}.{part_no:03}")
    }
}

/// Plans sequential upload parts for a known `total_size` and `max_part_size`.
pub fn plan_upload_parts(
    file_name: &str,
    total_size: u64,
    max_part_size: u64,
) -> Result<Vec<UploadPartPlan>> {
    if max_part_size == 0 {
        bail!("max_part_size must be positive");
    }
    if total_size == 0 {
        return Ok(Vec::new());
    }

    let part_count = total_size.div_ceil(max_part_size);
    let part_count_usize =
        usize::try_from(part_count).context("upload requires more parts than usize::MAX")?;
    let multi_part = part_count > 1;
    let mut plans = Vec::with_capacity(part_count_usize);

    let mut offset: u64 = 0;
    for idx in 0..part_count {
        let part_no = i32::try_from(idx + 1).context("part_no overflow i32")?;
        let remaining = total_size - offset;
        let size = remaining.min(max_part_size);
        plans.push(UploadPartPlan {
            part_no,
            offset,
            size,
            telegram_name: format_part_name(file_name, part_no, multi_part),
        });
        offset += size;
    }

    Ok(plans)
}

/// Maps a half-open HTTP `Range` (`range_start..range_end_exclusive`) across ordered `file_parts`.
/// Parts completely outside the range are skipped without touching Telegram.
pub fn plan_download_segments(
    parts: &[FilePartRecord],
    range_start: u64,
    range_end_exclusive: u64,
) -> Result<Vec<DownloadSegment>> {
    if range_start > range_end_exclusive {
        bail!("invalid download range: start ({range_start}) > end ({range_end_exclusive})");
    }

    let mut total_size: u64 = 0;
    for (idx, part) in parts.iter().enumerate() {
        let expected_part_no = i32::try_from(idx + 1).context("part index overflow i32")?;
        if part.part_no != expected_part_no {
            bail!(
                "corrupt file_parts layout: expected part_no {expected_part_no}, found {}",
                part.part_no
            );
        }
        if part.plain_size <= 0 {
            bail!(
                "corrupt file_parts layout: part_no {} has non-positive plain_size {}",
                part.part_no,
                part.plain_size
            );
        }
        total_size = total_size
            .checked_add(part.plain_size as u64)
            .context("total file size overflow u64")?;
    }

    if range_end_exclusive > total_size {
        bail!(
            "download range {range_start}..{range_end_exclusive} exceeds file size {total_size}"
        );
    }

    if range_start == range_end_exclusive {
        return Ok(Vec::new());
    }

    let mut segments = Vec::new();
    let mut part_start: u64 = 0;

    for part in parts {
        let part_len = part.plain_size as u64;
        let part_end = part_start + part_len;

        if range_end_exclusive <= part_start {
            break;
        }
        if range_start < part_end && range_end_exclusive > part_start {
            let seg_start = range_start.max(part_start);
            let seg_end = range_end_exclusive.min(part_end);
            segments.push(DownloadSegment {
                part: part.clone(),
                part_offset: seg_start - part_start,
                length: seg_end - seg_start,
            });
        }

        part_start = part_end;
    }

    Ok(segments)
}

/// Computes `DownloadIter::skip_chunks` and initial leading byte trim for `part_offset`.
pub fn plan_iter_download(part_offset: u64, chunk_size: usize) -> IterDownloadPlan {
    let chunk_u64 = chunk_size as u64;
    IterDownloadPlan {
        skip_chunks: (part_offset / chunk_u64) as i32,
        leading_trim: (part_offset % chunk_u64) as usize,
    }
}

/// Slices a downloaded `512 KiB` chunk according to `leading_trim` and remaining segment bytes.
pub fn slice_chunk_for_segment(chunk: &[u8], leading_trim: usize, remaining: u64) -> Vec<u8> {
    if leading_trim >= chunk.len() || remaining == 0 {
        return Vec::new();
    }
    let available = chunk.len() - leading_trim;
    let take = (available as u64).min(remaining) as usize;
    chunk[leading_trim..leading_trim + take].to_vec()
}

/// Converts either a Bot API dialog channel ID (`-1001234567890`) or a bare channel ID
/// (`1234567890`) into a `grammers_session::types::PeerId`.
pub fn channel_id_to_peer_id(channel_id: i64) -> Result<PeerId> {
    if channel_id < 0 {
        let peer_id = PeerId::from_bot_api_dialog_id(channel_id)
            .ok_or_else(|| anyhow!("invalid negative TG_CHANNEL_ID: {channel_id}"))?;
        if peer_id.kind() != PeerKind::Channel {
            bail!("TG_CHANNEL_ID {channel_id} is not a Telegram channel/supergroup ID");
        }
        Ok(peer_id)
    } else {
        PeerId::channel(channel_id)
            .ok_or_else(|| anyhow!("invalid positive bare TG_CHANNEL_ID: {channel_id}"))
    }
}

/// Inserts a single finalized part row into SQLite `file_parts`.
pub async fn insert_file_part(
    pool: &SqlitePool,
    file_id: &str,
    part: &FilePartRecord,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO file_parts (file_id, part_no, channel_id, message_id, plain_size, stored_size)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
    )
    .bind(file_id)
    .bind(part.part_no)
    .bind(part.channel_id)
    .bind(part.message_id)
    .bind(part.plain_size)
    .bind(part.stored_size)
    .execute(pool)
    .await
    .context("INSERT INTO file_parts failed")?;
    Ok(())
}

/// Loads all ordered parts (`part_no ASC`) for `file_id` from SQLite `file_parts`.
pub async fn load_file_parts(pool: &SqlitePool, file_id: &str) -> Result<Vec<FilePartRecord>> {
    sqlx::query_as::<_, FilePartRecord>(
        "SELECT part_no, channel_id, message_id, plain_size, stored_size
         FROM file_parts
         WHERE file_id = ?1
         ORDER BY part_no ASC",
    )
    .bind(file_id)
    .fetch_all(pool)
    .await
    .with_context(|| format!("failed to load file_parts for file_id={file_id}"))
}

async fn read_full_or_eof<R: AsyncRead + Unpin>(reader: &mut R, buf: &mut [u8]) -> Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        let n = reader
            .read(&mut buf[filled..])
            .await
            .context("failed reading upload stream chunk")?;
        if n == 0 {
            break;
        }
        filled += n;
    }
    Ok(filled)
}

fn generate_random_file_id() -> i64 {
    let seq = RANDOM_COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let mut hasher = RandomState::new().build_hasher();
    hasher.write_u64(seq);
    hasher.write_u64(nanos);
    hasher.finish() as i64
}

fn flood_wait_seconds(err: &InvocationError) -> Option<u64> {
    match err {
        InvocationError::Rpc(rpc)
            if rpc.code == 420 || rpc.is("FLOOD_WAIT") || rpc.is("FLOOD_PREMIUM_WAIT") =>
        {
            Some(u64::from(rpc.value.unwrap_or(1)))
        }
        _ => None,
    }
}

fn is_file_reference_expired(err: &InvocationError) -> bool {
    matches!(
        err,
        InvocationError::Rpc(rpc)
            if rpc.is("FILE_REFERENCE_EXPIRED") || rpc.is("FILE_REFERENCE_*")
    )
}

fn is_transient_rpc(rpc: &RpcError) -> bool {
    rpc.code == 500
        || rpc.code == 503
        || rpc.is("RPC_CALL_FAIL")
        || rpc.is("RPC_MCGET_FAIL")
        || rpc.is("WORKER_BUSY_TOO_LONG_RETRY")
        || rpc.is("STORAGE_CHOOSE_VOLUME_FAILED")
        || rpc.is("TIMEOUT")
}

fn is_transient_error(err: &InvocationError) -> bool {
    match err {
        InvocationError::Rpc(rpc) => is_transient_rpc(rpc),
        InvocationError::Io(_) => true,
        _ => false,
    }
}

fn transient_backoff(attempt: u32) -> Duration {
    let shift = attempt.saturating_sub(1).min(5);
    let millis = 500u64.saturating_mul(1u64 << shift).min(10_000);
    Duration::from_millis(millis)
}

async fn retry_telegram_rpc<F, Fut, T>(op_name: &str, mut f: F) -> std::result::Result<T, InvocationError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = std::result::Result<T, InvocationError>>,
{
    let mut transient_attempts: u32 = 0;

    loop {
        match f().await {
            Ok(val) => return Ok(val),
            Err(err) if flood_wait_seconds(&err).is_some() => {
                let wait_secs = flood_wait_seconds(&err).unwrap_or(1);
                warn!(
                    op = op_name,
                    wait_secs,
                    error = %err,
                    "FloodWait encountered; sleeping exact requested seconds"
                );
                tokio::time::sleep(Duration::from_secs(wait_secs)).await;
            }
            Err(err) if is_transient_error(&err) => {
                transient_attempts += 1;
                if transient_attempts > MAX_TRANSIENT_RETRIES {
                    return Err(err);
                }
                let delay = transient_backoff(transient_attempts);
                warn!(
                    op = op_name,
                    attempt = transient_attempts,
                    delay_ms = delay.as_millis() as u64,
                    error = %err,
                    "Transient Telegram error; retrying with backoff"
                );
                tokio::time::sleep(delay).await;
            }
            Err(err) => return Err(err),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db;

    const MIB: u64 = 1024 * 1024;

    #[test]
    fn part_limit_respects_premium_flag() {
        assert_eq!(max_part_limit(false), 2000 * MIB);
        assert_eq!(max_part_limit(true), 4000 * MIB);
        assert_eq!(CHUNK_SIZE, 512 * 1024);
        assert_eq!(MAX_CONCURRENT_TRANSFERS, 4);
    }

    #[test]
    fn plan_upload_parts_handles_empty_single_and_over_2gb() -> Result<()> {
        // 0-byte empty file -> 0 parts
        assert!(plan_upload_parts("empty.txt", 0, STANDARD_PART_LIMIT_BYTES)?.is_empty());

        // Single part <= 2000 MiB keeps original filename
        let single = plan_upload_parts("movie.mkv", 1500 * MIB, STANDARD_PART_LIMIT_BYTES)?;
        assert_eq!(single.len(), 1);
        assert_eq!(single[0].part_no, 1);
        assert_eq!(single[0].offset, 0);
        assert_eq!(single[0].size, 1500 * MIB);
        assert_eq!(single[0].telegram_name, "movie.mkv");

        // Exact 2000 MiB boundary -> still 1 part
        let exact = plan_upload_parts("exact.bin", 2000 * MIB, STANDARD_PART_LIMIT_BYTES)?;
        assert_eq!(exact.len(), 1);
        assert_eq!(exact[0].size, 2000 * MIB);

        // 2000 MiB + 1 byte -> 2 numbered parts
        let split2 = plan_upload_parts("over2g.iso", 2000 * MIB + 1, STANDARD_PART_LIMIT_BYTES)?;
        assert_eq!(split2.len(), 2);
        assert_eq!(split2[0].part_no, 1);
        assert_eq!(split2[0].offset, 0);
        assert_eq!(split2[0].size, 2000 * MIB);
        assert_eq!(split2[0].telegram_name, "over2g.iso.001");
        assert_eq!(split2[1].part_no, 2);
        assert_eq!(split2[1].offset, 2000 * MIB);
        assert_eq!(split2[1].size, 1);
        assert_eq!(split2[1].telegram_name, "over2g.iso.002");

        // 5000 MiB standard -> 3 parts (2000, 2000, 1000)
        let std_5g = plan_upload_parts("backup.tar", 5000 * MIB, STANDARD_PART_LIMIT_BYTES)?;
        assert_eq!(std_5g.len(), 3);
        assert_eq!(
            std_5g.iter().map(|p| p.size).collect::<Vec<_>>(),
            vec![2000 * MIB, 2000 * MIB, 1000 * MIB]
        );
        assert_eq!(std_5g[2].telegram_name, "backup.tar.003");

        // 5000 MiB premium -> 2 parts (4000, 1000)
        let prem_5g = plan_upload_parts("backup.tar", 5000 * MIB, PREMIUM_PART_LIMIT_BYTES)?;
        assert_eq!(prem_5g.len(), 2);
        assert_eq!(
            prem_5g.iter().map(|p| p.size).collect::<Vec<_>>(),
            vec![4000 * MIB, 1000 * MIB]
        );

        Ok(())
    }

    #[test]
    fn plan_download_segments_skips_irrelevant_parts_and_spans_boundaries() -> Result<()> {
        let parts = vec![
            FilePartRecord {
                part_no: 1,
                channel_id: -1001234567890,
                message_id: 101,
                plain_size: (2000 * MIB) as i64,
                stored_size: (2000 * MIB) as i64,
            },
            FilePartRecord {
                part_no: 2,
                channel_id: -1001234567890,
                message_id: 102,
                plain_size: (2000 * MIB) as i64,
                stored_size: (2000 * MIB) as i64,
            },
            FilePartRecord {
                part_no: 3,
                channel_id: -1001234567890,
                message_id: 103,
                plain_size: (500 * MIB) as i64,
                stored_size: (500 * MIB) as i64,
            },
        ];

        // Range completely inside part 2 -> must skip part 1 and part 3!
        let mid_start = 2000 * MIB + 100;
        let mid_end = 2000 * MIB + 5000;
        let segs_mid = plan_download_segments(&parts, mid_start, mid_end)?;
        assert_eq!(segs_mid.len(), 1);
        assert_eq!(segs_mid[0].part.part_no, 2);
        assert_eq!(segs_mid[0].part_offset, 100);
        assert_eq!(segs_mid[0].length, 4900);

        // Range spanning end of part 1, all of part 2, and start of part 3
        let span_start = 2000 * MIB - 1024;
        let span_end = 4000 * MIB + 2048;
        let segs_span = plan_download_segments(&parts, span_start, span_end)?;
        assert_eq!(segs_span.len(), 3);
        assert_eq!(segs_span[0].part.part_no, 1);
        assert_eq!(segs_span[0].part_offset, 2000 * MIB - 1024);
        assert_eq!(segs_span[0].length, 1024);

        assert_eq!(segs_span[1].part.part_no, 2);
        assert_eq!(segs_span[1].part_offset, 0);
        assert_eq!(segs_span[1].length, 2000 * MIB);

        assert_eq!(segs_span[2].part.part_no, 3);
        assert_eq!(segs_span[2].part_offset, 0);
        assert_eq!(segs_span[2].length, 2048);

        let total_planned: u64 = segs_span.iter().map(|s| s.length).sum();
        assert_eq!(total_planned, span_end - span_start);

        // Empty range is valid and produces 0 segments
        assert!(plan_download_segments(&parts, 123, 123)?.is_empty());

        // Out-of-bounds or inverted range must fail
        assert!(plan_download_segments(&parts, 100, 50).is_err());
        assert!(plan_download_segments(&parts, 0, 4500 * MIB + 1).is_err());

        Ok(())
    }

    #[test]
    fn iter_download_plan_and_chunk_slicing_reconstructs_exact_range() {
        // Simulate a 3-chunk (1.5 MiB) part filled with deterministic byte pattern
        let full_part: Vec<u8> = (0..(CHUNK_SIZE * 3)).map(|i| (i % 251) as u8).collect();
        let req_offset: u64 = CHUNK_SIZE as u64 + 12_345;
        let req_len: u64 = CHUNK_SIZE as u64 + 7_777;

        let plan = plan_iter_download(req_offset, CHUNK_SIZE);
        assert_eq!(plan.skip_chunks, 1);
        assert_eq!(plan.leading_trim, 12_345);

        let mut reconstructed = Vec::new();
        let mut trim = plan.leading_trim;
        let mut remaining = req_len;

        for chunk_idx in (plan.skip_chunks as usize)..3 {
            if remaining == 0 {
                break;
            }
            let chunk = &full_part[chunk_idx * CHUNK_SIZE..(chunk_idx + 1) * CHUNK_SIZE];
            let piece = slice_chunk_for_segment(chunk, trim, remaining);
            trim = 0;
            remaining -= piece.len() as u64;
            reconstructed.extend_from_slice(&piece);
        }

        assert_eq!(remaining, 0);
        let expected = &full_part[req_offset as usize..(req_offset + req_len) as usize];
        assert_eq!(reconstructed.as_slice(), expected);
    }

    #[test]
    fn channel_id_parsing_accepts_bot_api_and_bare_ids() -> Result<()> {
        let from_bot_api = channel_id_to_peer_id(-1001234567890)?;
        let from_bare = channel_id_to_peer_id(1234567890)?;
        assert_eq!(from_bot_api, from_bare);
        assert_eq!(from_bot_api.kind(), PeerKind::Channel);
        assert!(channel_id_to_peer_id(0).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn sqlite_file_parts_round_trip_and_range_mapping() -> Result<()> {
        let pool = db::init_pool("sqlite::memory:").await?;

        sqlx::query("INSERT INTO users (user_id, display_name) VALUES (1, 'tester')")
            .execute(&pool)
            .await?;

        let total_size = (2000 * MIB + 512 * MIB) as i64;
        sqlx::query(
            "INSERT INTO files (id, user_id, parent_id, name, kind, size, status)
             VALUES ('file-over-2gb', 1, NULL, 'archive.bin', 'file', ?1, 'active')",
        )
        .bind(total_size)
        .execute(&pool)
        .await?;

        let p1 = FilePartRecord {
            part_no: 1,
            channel_id: -1001234567890,
            message_id: 5001,
            plain_size: (2000 * MIB) as i64,
            stored_size: (2000 * MIB) as i64,
        };
        let p2 = FilePartRecord {
            part_no: 2,
            channel_id: -1001234567890,
            message_id: 5002,
            plain_size: (512 * MIB) as i64,
            stored_size: (512 * MIB) as i64,
        };

        // Insert out of order to verify `load_file_parts` sorts by `part_no ASC`.
        insert_file_part(&pool, "file-over-2gb", &p2).await?;
        insert_file_part(&pool, "file-over-2gb", &p1).await?;

        let loaded = load_file_parts(&pool, "file-over-2gb").await?;
        assert_eq!(loaded, vec![p1, p2]);

        let segs = plan_download_segments(&loaded, 2000 * MIB - 512, 2000 * MIB + 512)?;
        assert_eq!(segs.len(), 2);
        assert_eq!(segs[0].part.message_id, 5001);
        assert_eq!(segs[0].part_offset, 2000 * MIB - 512);
        assert_eq!(segs[0].length, 512);
        assert_eq!(segs[1].part.message_id, 5002);
        assert_eq!(segs[1].part_offset, 0);
        assert_eq!(segs[1].length, 512);

        pool.close().await;
        Ok(())
    }
}
