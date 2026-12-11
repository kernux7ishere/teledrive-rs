use std::env;
use std::io;
use std::ops::Range;

use anyhow::{Context, Result, bail};
use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::response::{IntoResponse, Response};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use bytes::Bytes;
use chrono::DateTime;
use futures_util::{TryStreamExt, stream};
use http::{HeaderMap, HeaderValue, StatusCode, header};
use percent_encoding::{AsciiSet, CONTROLS, percent_decode_str, utf8_percent_encode};
use sqlx::{FromRow, SqlitePool};
use tokio_util::io::StreamReader;
use tracing::{debug, error, warn};
use uuid::Uuid;

use crate::db;
use crate::tg;
use crate::transfer::{FilePartRecord, TransferEngine};

const ALLOW_METHODS: &str = "OPTIONS, PROPFIND, GET, HEAD, PUT, DELETE, MKCOL, MOVE, COPY";

/// RFC 3986 path-segment percent-encoding set for `<D:href>` entries in WebDAV XML.
const HREF_ENCODE_SET: &AsciiSet = &CONTROLS
    .add(b' ')
    .add(b'"')
    .add(b'#')
    .add(b'%')
    .add(b'<')
    .add(b'>')
    .add(b'?')
    .add(b'`')
    .add(b'{')
    .add(b'}');

/// WebDAV HTTP server configuration loaded from environment variables.
#[derive(Debug, Clone)]
pub struct WebDavConfig {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub pass: String,
}

impl WebDavConfig {
    pub fn from_env() -> Result<Self> {
        let host = env::var("WEBDAV_HOST")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| "127.0.0.1".to_string());

        let port: u16 = env::var("WEBDAV_PORT")
            .unwrap_or_else(|_| "8080".to_string())
            .trim()
            .parse()
            .context("WEBDAV_PORT must be a valid TCP port (0..=65535)")?;

        let user = env::var("WEBDAV_USER")
            .context("missing required environment variable WEBDAV_USER")?;
        if user.is_empty() {
            bail!("WEBDAV_USER must not be empty");
        }

        let pass = env::var("WEBDAV_PASS")
            .context("missing required environment variable WEBDAV_PASS")?;
        if pass.is_empty() {
            bail!("WEBDAV_PASS must not be empty");
        }

        Ok(Self {
            host,
            port,
            user,
            pass,
        })
    }
}

/// Shared Axum state for the WebDAV service.
#[derive(Clone)]
pub struct WebDavState {
    pool: SqlitePool,
    user_id: i64,
    auth_user: String,
    auth_pass: String,
    transfer: Option<TransferEngine>,
}

impl WebDavState {
    pub fn new(
        pool: SqlitePool,
        user_id: i64,
        auth_user: String,
        auth_pass: String,
        transfer: Option<TransferEngine>,
    ) -> Self {
        Self {
            pool,
            user_id,
            auth_user,
            auth_pass,
            transfer,
        }
    }
}

/// Builds the Axum `Router` handling all WebDAV methods on any path (`/` and subpaths).
pub fn router(state: WebDavState) -> Router {
    Router::new().fallback(handle_webdav).with_state(state)
}

#[derive(Debug, Clone, FromRow)]
struct FileNode {
    id: String,
    name: String,
    kind: String,
    mime_type: Option<String>,
    size: i64,
    mod_time: i64,
    created_at: i64,
    generation: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RangeParseResult {
    /// Half-open byte range `start..end` (`start < end <= total_size`).
    Satisfiable(Range<u64>),
    /// Requested byte range cannot be satisfied for `total_size` (`416`).
    Unsatisfiable,
}

/// Parses an HTTP `Range` header (`bytes=start-end`, `bytes=start-`, `bytes=-suffix`)
/// against `total_size` and returns a half-open `start..end` range.
pub fn parse_http_range(header_value: &str, total_size: u64) -> RangeParseResult {
    let trimmed = header_value.trim();
    let Some(spec) = trimmed.strip_prefix("bytes=") else {
        return RangeParseResult::Unsatisfiable;
    };

    // Multi-range requests (`bytes=0-10,20-30`) are not required by Rclone/WebDAV.
    if spec.contains(',') || total_size == 0 {
        return RangeParseResult::Unsatisfiable;
    }

    let Some((start_str, end_str)) = spec.split_once('-') else {
        return RangeParseResult::Unsatisfiable;
    };

    let start_str = start_str.trim();
    let end_str = end_str.trim();

    if start_str.is_empty() {
        // Suffix byte range: `bytes=-N` -> last N bytes
        let Ok(suffix) = end_str.parse::<u64>() else {
            return RangeParseResult::Unsatisfiable;
        };
        if suffix == 0 {
            return RangeParseResult::Unsatisfiable;
        }
        let start = total_size.saturating_sub(suffix);
        return RangeParseResult::Satisfiable(start..total_size);
    }

    let Ok(start) = start_str.parse::<u64>() else {
        return RangeParseResult::Unsatisfiable;
    };
    if start >= total_size {
        return RangeParseResult::Unsatisfiable;
    }

    if end_str.is_empty() {
        // Open-ended range: `bytes=start-`
        return RangeParseResult::Satisfiable(start..total_size);
    }

    let Ok(end_inclusive) = end_str.parse::<u64>() else {
        return RangeParseResult::Unsatisfiable;
    };
    if end_inclusive < start {
        return RangeParseResult::Unsatisfiable;
    }

    let end_exclusive = end_inclusive.saturating_add(1).min(total_size);
    RangeParseResult::Satisfiable(start..end_exclusive)
}

async fn handle_webdav(State(state): State<WebDavState>, req: Request) -> Response {
    if !verify_basic_auth(req.headers(), &state.auth_user, &state.auth_pass) {
        return unauthorized_response();
    }

    let method = req.method().as_str().to_owned();
    let raw_path = req.uri().path().to_owned();
    let segments = match parse_dav_path(&raw_path) {
        Ok(segs) => segs,
        Err(status) => return status.into_response(),
    };

    debug!(method = %method, path = %raw_path, "WebDAV request");

    let result = match method.as_str() {
        "OPTIONS" => Ok(handle_options()),
        "PROPFIND" => handle_propfind(&state, &segments, req.headers()).await,
        "HEAD" => handle_get_or_head(&state, &segments, req.headers(), true).await,
        "GET" => handle_get_or_head(&state, &segments, req.headers(), false).await,
        "PUT" => handle_put(&state, &segments, req).await,
        "MKCOL" => handle_mkcol(&state, &segments).await,
        "DELETE" => handle_delete(&state, &segments).await,
        "MOVE" => handle_move(&state, &segments, req.headers()).await,
        "COPY" => handle_copy(&state, &segments, req.headers()).await,
        _ => Ok(StatusCode::METHOD_NOT_ALLOWED.into_response()),
    };

    match result {
        Ok(resp) => resp,
        Err(err) => {
            error!(method = %method, path = %raw_path, error = %err, "WebDAV handler error");
            (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response()
        }
    }
}

fn handle_options() -> Response {
    let mut resp = StatusCode::OK.into_response();
    let headers = resp.headers_mut();
    headers.insert("DAV", HeaderValue::from_static("1, 2"));
    headers.insert(header::ALLOW, HeaderValue::from_static(ALLOW_METHODS));
    headers.insert("MS-Author-Via", HeaderValue::from_static("DAV"));
    headers.insert(header::CONTENT_LENGTH, HeaderValue::from_static("0"));
    resp
}

async fn handle_propfind(
    state: &WebDavState,
    segments: &[String],
    headers: &HeaderMap,
) -> Result<Response> {
    let depth = headers
        .get("Depth")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .unwrap_or("1");

    let include_children = match depth {
        "0" => false,
        "1" | "infinity" => true,
        _ => return Ok(StatusCode::BAD_REQUEST.into_response()),
    };

    let mut xml = String::from(
        r#"<?xml version="1.0" encoding="utf-8"?><D:multistatus xmlns:D="DAV:">"#,
    );

    if segments.is_empty() {
        let root_ts = now_unix();
        append_collection_propfind_entry(&mut xml, "/", "", root_ts, root_ts, "root-1");
        if include_children {
            let children = list_children(&state.pool, state.user_id, None).await?;
            for child in children {
                let child_href = build_href(&[child.name.as_str()], child.kind == "folder");
                append_node_propfind_entry(&mut xml, &child_href, &child);
            }
        }
    } else {
        let Some(node) = resolve_path(&state.pool, state.user_id, segments).await? else {
            return Ok(StatusCode::NOT_FOUND.into_response());
        };

        let is_folder = node.kind == "folder";
        let seg_refs: Vec<&str> = segments.iter().map(String::as_str).collect();
        let href = build_href(&seg_refs, is_folder);
        append_node_propfind_entry(&mut xml, &href, &node);

        if is_folder && include_children {
            let children = list_children(&state.pool, state.user_id, Some(&node.id)).await?;
            for child in children {
                let mut child_segs = seg_refs.clone();
                child_segs.push(child.name.as_str());
                let child_href = build_href(&child_segs, child.kind == "folder");
                append_node_propfind_entry(&mut xml, &child_href, &child);
            }
        }
    }

    xml.push_str("</D:multistatus>");

    let mut resp = Response::new(Body::from(xml));
    *resp.status_mut() = StatusCode::MULTI_STATUS;
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/xml; charset=utf-8"),
    );
    Ok(resp)
}

async fn handle_get_or_head(
    state: &WebDavState,
    segments: &[String],
    headers: &HeaderMap,
    head_only: bool,
) -> Result<Response> {
    if segments.is_empty() {
        let mut resp = StatusCode::OK.into_response();
        resp.headers_mut()
            .insert(header::CONTENT_LENGTH, HeaderValue::from_static("0"));
        return Ok(resp);
    }

    let Some(node) = resolve_path(&state.pool, state.user_id, segments).await? else {
        return Ok(StatusCode::NOT_FOUND.into_response());
    };

    if node.kind == "folder" {
        let mut resp = StatusCode::OK.into_response();
        resp.headers_mut()
            .insert(header::CONTENT_LENGTH, HeaderValue::from_static("0"));
        return Ok(resp);
    }

    let total_size = u64::try_from(node.size).unwrap_or(0);
    let content_type = node
        .mime_type
        .as_deref()
        .filter(|m| !m.is_empty())
        .unwrap_or("application/octet-stream");
    let etag = format!("\"{}-{}\"", node.id, node.generation);
    let last_modified = format_http_date(node.mod_time);

    let (status, range) = if let Some(raw_range) = headers
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
    {
        match parse_http_range(raw_range, total_size) {
            RangeParseResult::Satisfiable(r) => (StatusCode::PARTIAL_CONTENT, r),
            RangeParseResult::Unsatisfiable => {
                let mut resp = StatusCode::RANGE_NOT_SATISFIABLE.into_response();
                resp.headers_mut().insert(
                    header::CONTENT_RANGE,
                    HeaderValue::from_str(&format!("bytes */{total_size}"))?,
                );
                resp.headers_mut()
                    .insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
                return Ok(resp);
            }
        }
    } else {
        (StatusCode::OK, 0..total_size)
    };

    let response_len = range.end.saturating_sub(range.start);

    let body = if head_only || response_len == 0 {
        Body::empty()
    } else {
        let Some(transfer) = &state.transfer else {
            return Ok((
                StatusCode::SERVICE_UNAVAILABLE,
                "Telegram transfer backend is not attached",
            )
                .into_response());
        };
        let dl_stream = transfer.download_range(&node.id, range.clone()).await?;
        let byte_stream = stream::unfold(dl_stream, |mut s| async move {
            let chunk = s.next_chunk().await?;
            let mapped = chunk
                .map(Bytes::from)
                .map_err(|err| io::Error::other(err.to_string()));
            Some((mapped, s))
        });
        Body::from_stream(byte_stream)
    };

    let mut resp = Response::new(body);
    *resp.status_mut() = status;
    let resp_headers = resp.headers_mut();
    resp_headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    resp_headers.insert(
        header::CONTENT_LENGTH,
        HeaderValue::from_str(&response_len.to_string())?,
    );
    resp_headers.insert(header::CONTENT_TYPE, HeaderValue::from_str(content_type)?);
    resp_headers.insert(header::ETAG, HeaderValue::from_str(&etag)?);
    resp_headers.insert(header::LAST_MODIFIED, HeaderValue::from_str(&last_modified)?);
    if status == StatusCode::PARTIAL_CONTENT {
        let content_range = format!(
            "bytes {}-{}/{}",
            range.start,
            range.end.saturating_sub(1),
            total_size
        );
        resp_headers.insert(
            header::CONTENT_RANGE,
            HeaderValue::from_str(&content_range)?,
        );
    }

    Ok(resp)
}

async fn handle_put(state: &WebDavState, segments: &[String], req: Request) -> Result<Response> {
    let Some((name, parent_segments)) = segments.split_last() else {
        return Ok(StatusCode::METHOD_NOT_ALLOWED.into_response());
    };

    let parent_id = match resolve_parent_folder(&state.pool, state.user_id, parent_segments).await?
    {
        ParentLookup::Found(id) => id,
        ParentLookup::Missing | ParentLookup::NotAFolder => {
            return Ok(StatusCode::CONFLICT.into_response());
        }
    };

    let existing = find_active_child(&state.pool, state.user_id, parent_id.as_deref(), name).await?;
    if let Some(ref node) = existing
        && node.kind == "folder"
    {
        return Ok(StatusCode::METHOD_NOT_ALLOWED.into_response());
    }

    let expected_size: i64 = req
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<u64>().ok())
        .map(|v| i64::try_from(v).unwrap_or(-1))
        .unwrap_or(-1);

    let mime_type = req
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .unwrap_or("application/octet-stream")
        .to_string();

    let new_file_id = Uuid::new_v4().to_string();
    let now = now_unix();

    // Stage the new file row as `deletion_pending` so it does NOT collide with the
    // active unique index while streaming, and so an aborted upload leaves the old file intact.
    sqlx::query(
        "INSERT INTO files (id, user_id, parent_id, name, kind, mime_type, size, status, mod_time, created_at, updated_at, deleted_at)
         VALUES (?1, ?2, ?3, ?4, 'file', ?5, 0, 'deletion_pending', ?6, ?6, ?6, ?6)",
    )
    .bind(&new_file_id)
    .bind(state.user_id)
    .bind(&parent_id)
    .bind(name)
    .bind(&mime_type)
    .bind(now)
    .execute(&state.pool)
    .await
    .context("failed to insert staging file row for WebDAV PUT")?;

    let mut resolved_topic_id: Option<i32> = None;
    let uploaded_total_bytes: i64 = if expected_size == 0 {
        0
    } else {
        let Some(transfer) = &state.transfer else {
            let _ = sqlx::query("DELETE FROM files WHERE id = ?1")
                .bind(&new_file_id)
                .execute(&state.pool)
                .await;
            return Ok((
                StatusCode::SERVICE_UNAVAILABLE,
                "Telegram transfer backend is not attached",
            )
                .into_response());
        };

        // Hot-reload multi-channel routes directly from SQLite WAL on every upload.
        let routes = db::list_channel_routes(&state.pool).await?;
        let target = tg::resolve_upload_target(
            segments,
            &routes,
            transfer.channel_id(),
            transfer.topics_enabled(),
        );

        debug!(
            target_channel_id = target.channel_id,
            enable_topics = target.enable_topics,
            topic_name = target.topic_name.as_deref().unwrap_or("<none>"),
            matched_route = target.matched_route.as_deref().unwrap_or("<default>"),
            "Resolved WebDAV PUT upload route"
        );

        if let Some(ref topic_name) = target.topic_name {
            resolved_topic_id = transfer
                .resolve_topic_for_folder(
                    state.user_id,
                    target.channel_id,
                    target.enable_topics,
                    topic_name,
                )
                .await
                .with_context(|| {
                    format!(
                        "failed resolving Telegram Forum Topic '{topic_name}' in channel {}",
                        target.channel_id
                    )
                })?;
        }

        let data_stream = req
            .into_body()
            .into_data_stream()
            .map_err(io::Error::other);
        let stream_reader = StreamReader::new(data_stream);

        match transfer
            .upload_stream(
                &new_file_id,
                name,
                expected_size,
                target.channel_id,
                resolved_topic_id,
                stream_reader,
            )
            .await
        {
            Ok(outcome) => i64::try_from(outcome.total_bytes).context("uploaded size overflow")?,
            Err(err) => {
                // Clean up any partial parts from Telegram & remove staging DB row.
                if let Ok(partial_parts) =
                    crate::transfer::load_file_parts(&state.pool, &new_file_id).await
                    && !partial_parts.is_empty()
                {
                    let _ = transfer.delete_parts(&partial_parts).await;
                }
                let _ = sqlx::query("DELETE FROM files WHERE id = ?1")
                    .bind(&new_file_id)
                    .execute(&state.pool)
                    .await;
                return Err(err).context("WebDAV PUT streaming upload failed");
            }
        }
    };

    // Atomically swap old file (if overwriting) -> activate new file inside one SQLite transaction.
    let mut tx = state.pool.begin().await?;
    let mut old_parts: Vec<FilePartRecord> = Vec::new();
    let overwritten = existing.is_some();

    if let Some(old_node) = existing {
        old_parts = sqlx::query_as::<_, FilePartRecord>(
            "SELECT part_no, channel_id, message_id, plain_size, stored_size
             FROM file_parts WHERE file_id = ?1 ORDER BY part_no ASC",
        )
        .bind(&old_node.id)
        .fetch_all(&mut *tx)
        .await?;

        sqlx::query("DELETE FROM files WHERE id = ?1 AND user_id = ?2")
            .bind(&old_node.id)
            .bind(state.user_id)
            .execute(&mut *tx)
            .await?;
    }

    let finish_ts = now_unix();
    sqlx::query(
        "UPDATE files
         SET size = ?1, topic_id = ?2, status = 'active', deleted_at = NULL, mod_time = ?3, updated_at = ?3
         WHERE id = ?4 AND user_id = ?5",
    )
    .bind(uploaded_total_bytes)
    .bind(resolved_topic_id.map(i64::from))
    .bind(finish_ts)
    .bind(&new_file_id)
    .bind(state.user_id)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;

    // Best-effort cleanup of replaced Telegram messages after commit.
    if !old_parts.is_empty()
        && let Some(transfer) = &state.transfer
        && let Err(err) = transfer.delete_parts(&old_parts).await
    {
        warn!(%err, "Failed to delete superseded Telegram messages after PUT overwrite");
    }

    let status = if overwritten {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::CREATED
    };
    Ok(status.into_response())
}

async fn handle_mkcol(state: &WebDavState, segments: &[String]) -> Result<Response> {
    let Some((name, parent_segments)) = segments.split_last() else {
        return Ok(StatusCode::METHOD_NOT_ALLOWED.into_response());
    };

    let parent_id = match resolve_parent_folder(&state.pool, state.user_id, parent_segments).await?
    {
        ParentLookup::Found(id) => id,
        ParentLookup::Missing | ParentLookup::NotAFolder => {
            return Ok(StatusCode::CONFLICT.into_response());
        }
    };

    if find_active_child(&state.pool, state.user_id, parent_id.as_deref(), name)
        .await?
        .is_some()
    {
        return Ok(StatusCode::METHOD_NOT_ALLOWED.into_response());
    }

    let folder_id = Uuid::new_v4().to_string();
    let now = now_unix();

    sqlx::query(
        "INSERT INTO files (id, user_id, parent_id, name, kind, mime_type, size, status, mod_time, created_at, updated_at)
         VALUES (?1, ?2, ?3, ?4, 'folder', 'inode/directory', 0, 'active', ?5, ?5, ?5)",
    )
    .bind(&folder_id)
    .bind(state.user_id)
    .bind(&parent_id)
    .bind(name)
    .bind(now)
    .execute(&state.pool)
    .await
    .context("MKCOL failed inserting folder into SQLite")?;

    Ok(StatusCode::CREATED.into_response())
}

async fn handle_delete(state: &WebDavState, segments: &[String]) -> Result<Response> {
    if segments.is_empty() {
        return Ok(StatusCode::FORBIDDEN.into_response());
    }

    let Some(target) = resolve_path(&state.pool, state.user_id, segments).await? else {
        return Ok(StatusCode::NOT_FOUND.into_response());
    };

    let parts = delete_subtree_in_db(&state.pool, state.user_id, &target.id).await?;

    if !parts.is_empty()
        && let Some(transfer) = &state.transfer
        && let Err(err) = transfer.delete_parts(&parts).await
    {
        warn!(%err, file_id = %target.id, "Failed to delete Telegram messages after WebDAV DELETE");
    }

    Ok(StatusCode::NO_CONTENT.into_response())
}

async fn handle_move(
    state: &WebDavState,
    src_segments: &[String],
    headers: &HeaderMap,
) -> Result<Response> {
    if src_segments.is_empty() {
        return Ok(StatusCode::FORBIDDEN.into_response());
    }

    let Some(raw_dest) = headers.get("Destination").and_then(|v| v.to_str().ok()) else {
        return Ok(StatusCode::BAD_REQUEST.into_response());
    };

    let dest_path = extract_destination_path(raw_dest);
    let dest_segments = match parse_dav_path(dest_path) {
        Ok(segs) => segs,
        Err(status) => return Ok(status.into_response()),
    };
    let Some((dest_name, dest_parent_segments)) = dest_segments.split_last() else {
        return Ok(StatusCode::FORBIDDEN.into_response());
    };

    if src_segments == dest_segments.as_slice() {
        return Ok(StatusCode::FORBIDDEN.into_response());
    }

    let overwrite = headers
        .get("Overwrite")
        .and_then(|v| v.to_str().ok())
        .map(|v| !v.trim().eq_ignore_ascii_case("F"))
        .unwrap_or(true);

    let Some(src_node) = resolve_path(&state.pool, state.user_id, src_segments).await? else {
        return Ok(StatusCode::NOT_FOUND.into_response());
    };

    let dest_parent_id =
        match resolve_parent_folder(&state.pool, state.user_id, dest_parent_segments).await? {
            ParentLookup::Found(id) => id,
            ParentLookup::Missing | ParentLookup::NotAFolder => {
                return Ok(StatusCode::CONFLICT.into_response());
            }
        };

    // Guard against moving a folder into itself or into one of its descendants.
    if src_node.kind == "folder"
        && let Some(ref target_parent) = dest_parent_id
        && is_descendant_or_self(&state.pool, state.user_id, &src_node.id, target_parent).await?
    {
        return Ok(StatusCode::CONFLICT.into_response());
    }

    let existing_dest =
        find_active_child(&state.pool, state.user_id, dest_parent_id.as_deref(), dest_name).await?;

    if existing_dest.is_some() && !overwrite {
        return Ok(StatusCode::PRECONDITION_FAILED.into_response());
    }

    let mut replaced_parts = Vec::new();
    let overwritten = existing_dest.is_some();

    let mut tx = state.pool.begin().await?;
    if let Some(old_dest) = existing_dest {
        replaced_parts = delete_subtree_in_tx(&mut tx, state.user_id, &old_dest.id).await?;
    }

    let now = now_unix();
    sqlx::query(
        "UPDATE files
         SET parent_id = ?1, name = ?2, generation = generation + 1, updated_at = ?3
         WHERE id = ?4 AND user_id = ?5 AND status = 'active'",
    )
    .bind(&dest_parent_id)
    .bind(dest_name)
    .bind(now)
    .bind(&src_node.id)
    .bind(state.user_id)
    .execute(&mut *tx)
    .await
    .context("MOVE failed updating files row")?;

    tx.commit().await?;

    if !replaced_parts.is_empty()
        && let Some(transfer) = &state.transfer
        && let Err(err) = transfer.delete_parts(&replaced_parts).await
    {
        warn!(%err, "Failed to delete overwritten Telegram messages after MOVE");
    }

    let status = if overwritten {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::CREATED
    };
    Ok(status.into_response())
}

async fn handle_copy(
    state: &WebDavState,
    src_segments: &[String],
    headers: &HeaderMap,
) -> Result<Response> {
    if src_segments.is_empty() {
        return Ok(StatusCode::FORBIDDEN.into_response());
    }

    let Some(raw_dest) = headers.get("Destination").and_then(|v| v.to_str().ok()) else {
        return Ok(StatusCode::BAD_REQUEST.into_response());
    };
    let dest_path = extract_destination_path(raw_dest);
    let dest_segments = match parse_dav_path(dest_path) {
        Ok(segs) => segs,
        Err(status) => return Ok(status.into_response()),
    };
    let Some((dest_name, dest_parent_segments)) = dest_segments.split_last() else {
        return Ok(StatusCode::FORBIDDEN.into_response());
    };

    let Some(src_node) = resolve_path(&state.pool, state.user_id, src_segments).await? else {
        return Ok(StatusCode::NOT_FOUND.into_response());
    };

    // Non-empty Telegram files cannot share duplicate `(channel_id, message_id)` rows without
    // forwarding the message; returning 501 makes Rclone gracefully fall back to stream copy.
    if src_node.kind == "file" && src_node.size > 0 {
        return Ok(StatusCode::NOT_IMPLEMENTED.into_response());
    }

    let dest_parent_id =
        match resolve_parent_folder(&state.pool, state.user_id, dest_parent_segments).await? {
            ParentLookup::Found(id) => id,
            ParentLookup::Missing | ParentLookup::NotAFolder => {
                return Ok(StatusCode::CONFLICT.into_response());
            }
        };

    if find_active_child(&state.pool, state.user_id, dest_parent_id.as_deref(), dest_name)
        .await?
        .is_some()
    {
        return Ok(StatusCode::PRECONDITION_FAILED.into_response());
    }

    let new_id = Uuid::new_v4().to_string();
    let now = now_unix();
    sqlx::query(
        "INSERT INTO files (id, user_id, parent_id, name, kind, mime_type, size, status, mod_time, created_at, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, 0, 'active', ?7, ?7, ?7)",
    )
    .bind(&new_id)
    .bind(state.user_id)
    .bind(&dest_parent_id)
    .bind(dest_name)
    .bind(&src_node.kind)
    .bind(&src_node.mime_type)
    .bind(now)
    .execute(&state.pool)
    .await?;

    Ok(StatusCode::CREATED.into_response())
}

// ----------------------------------------------------------------------------
// SQLite Virtual Tree Helpers
// ----------------------------------------------------------------------------

enum ParentLookup {
    Found(Option<String>),
    Missing,
    NotAFolder,
}

async fn resolve_parent_folder(
    pool: &SqlitePool,
    user_id: i64,
    parent_segments: &[String],
) -> Result<ParentLookup> {
    if parent_segments.is_empty() {
        return Ok(ParentLookup::Found(None));
    }
    match resolve_path(pool, user_id, parent_segments).await? {
        Some(node) if node.kind == "folder" => Ok(ParentLookup::Found(Some(node.id))),
        Some(_) => Ok(ParentLookup::NotAFolder),
        None => Ok(ParentLookup::Missing),
    }
}

async fn resolve_path(
    pool: &SqlitePool,
    user_id: i64,
    segments: &[String],
) -> Result<Option<FileNode>> {
    let mut current: Option<FileNode> = None;

    for (idx, seg) in segments.iter().enumerate() {
        let parent_id = current.as_ref().map(|n| n.id.as_str());
        let Some(node) = find_active_child(pool, user_id, parent_id, seg).await? else {
            return Ok(None);
        };
        if idx + 1 < segments.len() && node.kind != "folder" {
            return Ok(None);
        }
        current = Some(node);
    }

    Ok(current)
}

async fn find_active_child(
    pool: &SqlitePool,
    user_id: i64,
    parent_id: Option<&str>,
    name: &str,
) -> Result<Option<FileNode>> {
    let row = match parent_id {
        None => {
            sqlx::query_as::<_, FileNode>(
                "SELECT id, name, kind, mime_type, size, mod_time, created_at, generation
                 FROM files
                 WHERE user_id = ?1 AND parent_id IS NULL AND name = ?2 AND status = 'active'",
            )
            .bind(user_id)
            .bind(name)
            .fetch_optional(pool)
            .await?
        }
        Some(pid) => {
            sqlx::query_as::<_, FileNode>(
                "SELECT id, name, kind, mime_type, size, mod_time, created_at, generation
                 FROM files
                 WHERE user_id = ?1 AND parent_id = ?2 AND name = ?3 AND status = 'active'",
            )
            .bind(user_id)
            .bind(pid)
            .bind(name)
            .fetch_optional(pool)
            .await?
        }
    };
    Ok(row)
}

async fn list_children(
    pool: &SqlitePool,
    user_id: i64,
    parent_id: Option<&str>,
) -> Result<Vec<FileNode>> {
    let rows = match parent_id {
        None => {
            sqlx::query_as::<_, FileNode>(
                "SELECT id, name, kind, mime_type, size, mod_time, created_at, generation
                 FROM files
                 WHERE user_id = ?1 AND parent_id IS NULL AND status = 'active'
                 ORDER BY (kind <> 'folder'), name ASC, id ASC",
            )
            .bind(user_id)
            .fetch_all(pool)
            .await?
        }
        Some(pid) => {
            sqlx::query_as::<_, FileNode>(
                "SELECT id, name, kind, mime_type, size, mod_time, created_at, generation
                 FROM files
                 WHERE user_id = ?1 AND parent_id = ?2 AND status = 'active'
                 ORDER BY (kind <> 'folder'), name ASC, id ASC",
            )
            .bind(user_id)
            .bind(pid)
            .fetch_all(pool)
            .await?
        }
    };
    Ok(rows)
}

async fn is_descendant_or_self(
    pool: &SqlitePool,
    user_id: i64,
    ancestor_id: &str,
    candidate_id: &str,
) -> Result<bool> {
    if ancestor_id == candidate_id {
        return Ok(true);
    }

    let found: Option<(i64,)> = sqlx::query_as(
        "WITH RECURSIVE ancestors(id, parent_id) AS (
             SELECT id, parent_id FROM files WHERE id = ?1 AND user_id = ?2
             UNION ALL
             SELECT f.id, f.parent_id FROM files f
             JOIN ancestors a ON f.id = a.parent_id
             WHERE f.user_id = ?2
         )
         SELECT 1 FROM ancestors WHERE id = ?3 LIMIT 1",
    )
    .bind(candidate_id)
    .bind(user_id)
    .bind(ancestor_id)
    .fetch_optional(pool)
    .await?;

    Ok(found.is_some())
}

async fn delete_subtree_in_db(
    pool: &SqlitePool,
    user_id: i64,
    root_id: &str,
) -> Result<Vec<FilePartRecord>> {
    let mut tx = pool.begin().await?;
    let parts = delete_subtree_in_tx(&mut tx, user_id, root_id).await?;
    tx.commit().await?;
    Ok(parts)
}

async fn delete_subtree_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    user_id: i64,
    root_id: &str,
) -> Result<Vec<FilePartRecord>> {
    // Collect all subtree IDs ordered deepest-first so `ON DELETE RESTRICT` is respected.
    let ids_by_depth: Vec<(String,)> = sqlx::query_as(
        "WITH RECURSIVE subtree(id, depth) AS (
             SELECT id, 0 FROM files WHERE id = ?1 AND user_id = ?2
             UNION ALL
             SELECT f.id, s.depth + 1 FROM files f
             JOIN subtree s ON f.parent_id = s.id
             WHERE f.user_id = ?2
         )
         SELECT id FROM subtree ORDER BY depth DESC",
    )
    .bind(root_id)
    .bind(user_id)
    .fetch_all(&mut **tx)
    .await?;

    let parts = sqlx::query_as::<_, FilePartRecord>(
        "WITH RECURSIVE subtree(id) AS (
             SELECT id FROM files WHERE id = ?1 AND user_id = ?2
             UNION ALL
             SELECT f.id FROM files f
             JOIN subtree s ON f.parent_id = s.id
             WHERE f.user_id = ?2
         )
         SELECT p.part_no, p.channel_id, p.message_id, p.plain_size, p.stored_size
         FROM file_parts p
         JOIN subtree s ON p.file_id = s.id
         ORDER BY p.channel_id, p.message_id",
    )
    .bind(root_id)
    .bind(user_id)
    .fetch_all(&mut **tx)
    .await?;

    for (id,) in ids_by_depth {
        sqlx::query("DELETE FROM files WHERE id = ?1 AND user_id = ?2")
            .bind(&id)
            .bind(user_id)
            .execute(&mut **tx)
            .await?;
    }

    Ok(parts)
}

// ----------------------------------------------------------------------------
// Auth, Path, Date & XML Helpers
// ----------------------------------------------------------------------------

fn verify_basic_auth(headers: &HeaderMap, expected_user: &str, expected_pass: &str) -> bool {
    let Some(raw) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    else {
        return false;
    };

    let Some(encoded) = raw
        .strip_prefix("Basic ")
        .or_else(|| raw.strip_prefix("basic "))
    else {
        return false;
    };

    let Ok(decoded) = BASE64_STANDARD.decode(encoded.trim()) else {
        return false;
    };
    let Ok(credentials) = std::str::from_utf8(&decoded) else {
        return false;
    };
    let Some((user, pass)) = credentials.split_once(':') else {
        return false;
    };

    constant_time_eq(user.as_bytes(), expected_user.as_bytes())
        && constant_time_eq(pass.as_bytes(), expected_pass.as_bytes())
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff: u8 = 0;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn unauthorized_response() -> Response {
    let mut resp = StatusCode::UNAUTHORIZED.into_response();
    resp.headers_mut().insert(
        header::WWW_AUTHENTICATE,
        HeaderValue::from_static(r#"Basic realm="teldrive-rs""#),
    );
    resp
}

pub fn parse_dav_path(raw_path: &str) -> std::result::Result<Vec<String>, StatusCode> {
    let decoded = percent_decode_str(raw_path)
        .decode_utf8()
        .map_err(|_| StatusCode::BAD_REQUEST)?;

    let mut segments = Vec::new();
    for part in decoded.split('/') {
        if part.is_empty() {
            continue;
        }
        if part == "." || part == ".." || part.contains('\0') {
            return Err(StatusCode::BAD_REQUEST);
        }
        segments.push(part.to_string());
    }
    Ok(segments)
}

fn extract_destination_path(dest: &str) -> &str {
    let trimmed = dest.trim();
    if let Some(after_scheme) = trimmed
        .strip_prefix("http://")
        .or_else(|| trimmed.strip_prefix("https://"))
    {
        match after_scheme.find('/') {
            Some(idx) => &after_scheme[idx..],
            None => "/",
        }
    } else {
        trimmed
    }
}

fn build_href(segments: &[&str], is_collection: bool) -> String {
    if segments.is_empty() {
        return "/".to_string();
    }
    let mut href = String::new();
    for seg in segments {
        href.push('/');
        href.push_str(&utf8_percent_encode(seg, HREF_ENCODE_SET).to_string());
    }
    if is_collection {
        href.push('/');
    }
    href
}

fn append_node_propfind_entry(xml: &mut String, href: &str, node: &FileNode) {
    let etag = format!("\"{}-{}\"", node.id, node.generation);
    if node.kind == "folder" {
        append_collection_propfind_entry(
            xml,
            href,
            &node.name,
            node.mod_time,
            node.created_at,
            &etag,
        );
    } else {
        let content_type = node
            .mime_type
            .as_deref()
            .filter(|m| !m.is_empty())
            .unwrap_or("application/octet-stream");
        let last_mod = format_http_date(node.mod_time);
        let created = format_iso8601(node.created_at);
        xml.push_str("<D:response><D:href>");
        xml.push_str(&xml_escape(href));
        xml.push_str("</D:href><D:propstat><D:prop><D:displayname>");
        xml.push_str(&xml_escape(&node.name));
        xml.push_str("</D:displayname><D:resourcetype/><D:getcontentlength>");
        xml.push_str(&node.size.to_string());
        xml.push_str("</D:getcontentlength><D:getcontenttype>");
        xml.push_str(&xml_escape(content_type));
        xml.push_str("</D:getcontenttype><D:getlastmodified>");
        xml.push_str(&last_mod);
        xml.push_str("</D:getlastmodified><D:creationdate>");
        xml.push_str(&created);
        xml.push_str("</D:creationdate><D:getetag>");
        xml.push_str(&xml_escape(&etag));
        xml.push_str("</D:getetag></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>");
    }
}

fn append_collection_propfind_entry(
    xml: &mut String,
    href: &str,
    display_name: &str,
    mod_time: i64,
    created_at: i64,
    etag: &str,
) {
    let last_mod = format_http_date(mod_time);
    let created = format_iso8601(created_at);
    xml.push_str("<D:response><D:href>");
    xml.push_str(&xml_escape(href));
    xml.push_str("</D:href><D:propstat><D:prop><D:displayname>");
    xml.push_str(&xml_escape(display_name));
    xml.push_str("</D:displayname><D:resourcetype><D:collection/></D:resourcetype><D:getlastmodified>");
    xml.push_str(&last_mod);
    xml.push_str("</D:getlastmodified><D:creationdate>");
    xml.push_str(&created);
    xml.push_str("</D:creationdate><D:getetag>");
    xml.push_str(&xml_escape(etag));
    xml.push_str("</D:getetag></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>");
}

fn xml_escape(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            _ => out.push(ch),
        }
    }
    out
}

fn format_http_date(unix_secs: i64) -> String {
    let dt = DateTime::from_timestamp(unix_secs, 0).unwrap_or_default();
    dt.format("%a, %d %b %Y %H:%M:%S GMT").to_string()
}

fn format_iso8601(unix_secs: i64) -> String {
    let dt = DateTime::from_timestamp(unix_secs, 0).unwrap_or_default();
    dt.format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

fn now_unix() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;
    use http::Method;
    use tower::ServiceExt;

    use crate::db;
    use crate::transfer::{FilePartRecord, insert_file_part};

    fn auth_header(user: &str, pass: &str) -> String {
        format!("Basic {}", BASE64_STANDARD.encode(format!("{user}:{pass}")))
    }

    async fn test_app() -> Result<(Router, SqlitePool)> {
        let pool = db::init_pool("sqlite::memory:").await?;
        db::ensure_user(&pool, 1, Some("tester"), Some("tester"), false).await?;
        let state = WebDavState::new(
            pool.clone(),
            1,
            "admin".to_string(),
            "secret123".to_string(),
            None,
        );
        Ok((router(state), pool))
    }

    #[test]
    fn parse_http_range_supports_standard_open_and_suffix_forms() {
        assert_eq!(
            parse_http_range("bytes=0-1023", 4096),
            RangeParseResult::Satisfiable(0..1024)
        );
        assert_eq!(
            parse_http_range("bytes=500-", 4096),
            RangeParseResult::Satisfiable(500..4096)
        );
        assert_eq!(
            parse_http_range("bytes=-500", 4096),
            RangeParseResult::Satisfiable(3596..4096)
        );
        assert_eq!(
            parse_http_range("bytes=-9999", 100),
            RangeParseResult::Satisfiable(0..100)
        );
        // End beyond EOF is clamped per RFC 9110
        assert_eq!(
            parse_http_range("bytes=90-500", 100),
            RangeParseResult::Satisfiable(90..100)
        );
        // Unsatisfiable cases
        assert_eq!(
            parse_http_range("bytes=100-200", 100),
            RangeParseResult::Unsatisfiable
        );
        assert_eq!(
            parse_http_range("bytes=50-10", 100),
            RangeParseResult::Unsatisfiable
        );
        assert_eq!(
            parse_http_range("bytes=0-0", 0),
            RangeParseResult::Unsatisfiable
        );
        assert_eq!(
            parse_http_range("items=0-10", 100),
            RangeParseResult::Unsatisfiable
        );
    }

    #[tokio::test]
    async fn webdav_basic_auth_and_options() -> Result<()> {
        let (app, pool) = test_app().await?;

        // Missing auth -> 401
        let resp = app
            .clone()
            .oneshot(Request::builder().method("OPTIONS").uri("/").body(Body::empty())?)
            .await?;
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
        assert!(resp.headers().contains_key(header::WWW_AUTHENTICATE));

        // Wrong password -> 401
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("OPTIONS")
                    .uri("/")
                    .header(header::AUTHORIZATION, auth_header("admin", "wrong"))
                    .body(Body::empty())?,
            )
            .await?;
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

        // Valid auth -> 200 with DAV + Allow headers
        let resp = app
            .oneshot(
                Request::builder()
                    .method("OPTIONS")
                    .uri("/")
                    .header(header::AUTHORIZATION, auth_header("admin", "secret123"))
                    .body(Body::empty())?,
            )
            .await?;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(resp.headers().get("DAV").unwrap(), "1, 2");
        let allow = resp.headers().get(header::ALLOW).unwrap().to_str()?;
        assert!(allow.contains("PROPFIND"));
        assert!(allow.contains("MKCOL"));
        assert!(allow.contains("MOVE"));

        pool.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn webdav_mkcol_propfind_move_delete_and_range_head_flow() -> Result<()> {
        let (app, pool) = test_app().await?;
        let auth = auth_header("admin", "secret123");

        // 1. MKCOL with missing parent -> 409 Conflict
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::from_bytes(b"MKCOL")?)
                    .uri("/missing/child")
                    .header(header::AUTHORIZATION, &auth)
                    .body(Body::empty())?,
            )
            .await?;
        assert_eq!(resp.status(), StatusCode::CONFLICT);

        // 2. MKCOL /movies and /movies/2026 -> 201 Created
        for path in ["/movies", "/movies/2026", "/archive"] {
            let resp = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method(Method::from_bytes(b"MKCOL")?)
                        .uri(path)
                        .header(header::AUTHORIZATION, &auth)
                        .body(Body::empty())?,
                )
                .await?;
            assert_eq!(resp.status(), StatusCode::CREATED);
        }

        // Duplicate MKCOL -> 405 Method Not Allowed
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::from_bytes(b"MKCOL")?)
                    .uri("/movies")
                    .header(header::AUTHORIZATION, &auth)
                    .body(Body::empty())?,
            )
            .await?;
        assert_eq!(resp.status(), StatusCode::METHOD_NOT_ALLOWED);

        // 3. Seed a multi-part > 2 GB file under /movies/2026/demo.mkv directly in SQLite
        let folder = resolve_path(&pool, 1, &["movies".into(), "2026".into()])
            .await?
            .expect("folder must exist");
        let file_size: i64 = 3_000_000_000;
        sqlx::query(
            "INSERT INTO files (id, user_id, parent_id, name, kind, mime_type, size, status)
             VALUES ('demo-file-id', 1, ?1, 'demo.mkv', 'file', 'video/x-matroska', ?2, 'active')",
        )
        .bind(&folder.id)
        .bind(file_size)
        .execute(&pool)
        .await?;
        insert_file_part(
            &pool,
            "demo-file-id",
            &FilePartRecord {
                part_no: 1,
                channel_id: -1001234567890,
                message_id: 901,
                plain_size: 2_000_000_000,
                stored_size: 2_000_000_000,
            },
        )
        .await?;
        insert_file_part(
            &pool,
            "demo-file-id",
            &FilePartRecord {
                part_no: 2,
                channel_id: -1001234567890,
                message_id: 902,
                plain_size: 1_000_000_000,
                stored_size: 1_000_000_000,
            },
        )
        .await?;

        // 4. PROPFIND Depth: 1 on /movies/2026 -> 207 Multi-Status containing demo.mkv & 3 GB size
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::from_bytes(b"PROPFIND")?)
                    .uri("/movies/2026")
                    .header(header::AUTHORIZATION, &auth)
                    .header("Depth", "1")
                    .body(Body::empty())?,
            )
            .await?;
        assert_eq!(resp.status(), StatusCode::MULTI_STATUS);
        let body = to_bytes(resp.into_body(), 1024 * 1024).await?;
        let xml = std::str::from_utf8(&body)?;
        assert!(xml.contains("<D:href>/movies/2026/</D:href>"));
        assert!(xml.contains("<D:href>/movies/2026/demo.mkv</D:href>"));
        assert!(xml.contains("<D:getcontentlength>3000000000</D:getcontentlength>"));
        assert!(xml.contains("<D:collection/>"));

        // 5. HEAD with Range header -> 206 Partial Content with exact Content-Range & Content-Length
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("HEAD")
                    .uri("/movies/2026/demo.mkv")
                    .header(header::AUTHORIZATION, &auth)
                    .header(header::RANGE, "bytes=1999999000-2000000999")
                    .body(Body::empty())?,
            )
            .await?;
        assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            resp.headers().get(header::CONTENT_LENGTH).unwrap(),
            "2000"
        );
        assert_eq!(
            resp.headers().get(header::CONTENT_RANGE).unwrap(),
            "bytes 1999999000-2000000999/3000000000"
        );
        assert_eq!(
            resp.headers().get(header::ACCEPT_RANGES).unwrap(),
            "bytes"
        );

        // 6. PUT 0-byte file -> 201 Created, then overwrite -> 204 No Content
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/archive/empty.txt")
                    .header(header::AUTHORIZATION, &auth)
                    .header(header::CONTENT_LENGTH, "0")
                    .body(Body::empty())?,
            )
            .await?;
        assert_eq!(resp.status(), StatusCode::CREATED);

        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/archive/empty.txt")
                    .header(header::AUTHORIZATION, &auth)
                    .header(header::CONTENT_LENGTH, "0")
                    .body(Body::empty())?,
            )
            .await?;
        assert_eq!(resp.status(), StatusCode::NO_CONTENT);

        // 7. MOVE /movies/2026/demo.mkv -> /archive/renamed.mkv (metadata-only instant move)
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::from_bytes(b"MOVE")?)
                    .uri("/movies/2026/demo.mkv")
                    .header(header::AUTHORIZATION, &auth)
                    .header("Destination", "http://127.0.0.1:8080/archive/renamed.mkv")
                    .body(Body::empty())?,
            )
            .await?;
        assert_eq!(resp.status(), StatusCode::CREATED);

        // Old path returns 404, new path returns 200 on HEAD
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("HEAD")
                    .uri("/movies/2026/demo.mkv")
                    .header(header::AUTHORIZATION, &auth)
                    .body(Body::empty())?,
            )
            .await?;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);

        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("HEAD")
                    .uri("/archive/renamed.mkv")
                    .header(header::AUTHORIZATION, &auth)
                    .body(Body::empty())?,
            )
            .await?;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers().get(header::CONTENT_LENGTH).unwrap(),
            "3000000000"
        );

        // 8. DELETE entire /archive folder -> 204 No Content & cascades file_parts
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri("/archive")
                    .header(header::AUTHORIZATION, &auth)
                    .body(Body::empty())?,
            )
            .await?;
        assert_eq!(resp.status(), StatusCode::NO_CONTENT);

        let remaining_parts: (i64,) = sqlx::query_as("SELECT count(*) FROM file_parts")
            .fetch_one(&pool)
            .await?;
        assert_eq!(remaining_parts.0, 0);

        pool.close().await;
        Ok(())
    }
}
