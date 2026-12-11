# `teldrive-rs` — Verified API Notes (`grammers 0.12.0` & `sqlx 0.9.1`)

Tài liệu đối chiếu chữ ký hàm thực tế từ mã nguồn crate đã tải trong MCP `box`, giúp các phiên Goldfish 2+ dùng chính xác API mà không đoán mò.

---

## 1. Phiên bản Crate đã khóa (`Cargo.toml`)
- `grammers-client = "0.12.0"` (re-export `tl`, `session`, `sender`, `Client`, `SignInError`, `SenderPool`, `InvocationError`)
- `grammers-mtsender = { version = "0.12.0", features = ["proxy"] }` (hỗ trợ `ConnectionParams.proxy_url: Option<String>` cho `socks5://host:port` qua biến `TG_PROXY_URL`)
- `grammers-session = { version = "0.12.0", default-features = false, features = ["serde"] }` (**BẮT BUỘC tắt `default-features` / `sqlite-storage`** vì `libsql-ffi` đụng symbol `sqlite3_*` khi link chung với `sqlx` feature `sqlite`!)
- `sqlx = { version = "0.9.1", features = ["runtime-tokio", "sqlite"] }`
- `mimalloc = "0.1.52"`
- `tokio = { version = "1.54.1", features = ["full"] }`
- `serde = { version = "1.0.230", features = ["derive"] }`, `serde_json = "1.0.157"`
- `edition = "2024"`

---

## 2. Session & Khởi tạo Kết nối (`grammers-session` + `grammers-mtsender`)

> **Cảnh báo Linker cực kỳ quan trọng (`0.12.0` + `sqlx 0.9.1`):**
> - **KHÔNG bật** `grammers-session/sqlite-storage` (`SqliteSession`) vì nó kéo `libsql-ffi` (chứa bản `sqlite3.c` thứ hai) gây lỗi `duplicate symbol: sqlite3_*` khi link với `sqlx/sqlite` (`libsqlite3-sys`), đồng thời lãng phí RAM.
> - Thay vào đó dùng `grammers-session` với `default-features = false, features = ["serde"]` và `FileSession` (trong `src/tg.rs`, implement trait `grammers_session::Session`, ghi atomic JSON mode `0600` ra `TG_SESSION_PATH`).

```rust
use std::sync::Arc;
use grammers_client::Client;
use grammers_mtsender::{ConnectionParams, SenderPool};
use crate::tg::FileSession;

// 1. Nạp hoặc tạo file session (atomic JSON persistence)
let session = Arc::new(FileSession::load_or_create("teldrive.session")?);

// 2. Tạo SenderPool
let SenderPool { runner, handle, .. } =
    SenderPool::with_configuration(Arc::clone(&session), api_id, ConnectionParams::default());

// 3. Spawn background I/O runner (BẮT BUỘC — mọi RPC đi qua runner này)
let runner_handle = handle.thin.clone();
let pool_task = tokio::spawn(runner.run());

// 4. Tạo Client từ fat handle
let client = Client::new(handle);

// 5. Đóng kết nối an toàn khi thoát:
session.save()?;
runner_handle.quit();
drop(client);
let _ = pool_task.await;
```

- Trait `grammers_session::Session` gồm 8 phương thức: `home_dc_id`, `set_home_dc_id`, `dc_option`, `set_dc_option`, `peer`, `cache_peer`, `updates_state`, `set_update_state` (trả `BoxFuture<'_, Result<_, Self::Error>>` cho các hàm async).
- `SenderPool::new<S: Session>(session: Arc<S>, api_id: i32) -> SenderPool`
- `SenderPool::with_configuration<S: Session>(session: Arc<S>, api_id: i32, connection_params: ConnectionParams) -> SenderPool`
- `SenderPoolHandle::quit(&self) -> bool` (dừng `runner.run()` sạch sẽ)
- `SenderPoolHandle::disconnect_from_dc(&self, dc_id: i32) -> bool`

---

## 3. Đăng nhập Userbot (SĐT + OTP + 2FA) (`grammers_client::client::auth`)

```rust
use grammers_client::{Client, SignInError};

// Kiểm tra đã đăng nhập chưa
let authed: bool = client.is_authorized().await?;

// Gửi mã OTP về Telegram/SMS
let token = client.request_login_code(phone, api_hash).await?;
// -> Result<LoginToken, InvocationError>

// Xác thực OTP
match client.sign_in(&token, code).await {
    Ok(user) => { /* user: grammers_client::peer::User */ }
    Err(SignInError::PasswordRequired(password_token)) => {
        let hint: Option<&str> = password_token.hint();
        let user = client.check_password(password_token, password_bytes).await?;
    }
    Err(SignInError::InvalidCode) => { /* OTP sai */ }
    Err(SignInError::InvalidPassword(password_token)) => { /* 2FA sai */ }
    Err(SignInError::SignUpRequired) => { /* Số chưa đăng ký Telegram */ }
    Err(SignInError::Other(err)) => { /* InvocationError */ }
}

// Lấy thông tin tài khoản hiện tại
let me = client.get_me().await?;
// me.id(), me.first_name(), me.username()
```

---

## 4. Upload File & Gửi Message (`grammers_client::client::files`, `messages`)

### 4.1. Upload cấp cao (khi biết trước kích thước `<= 2000 MiB`)
- `Client::upload_stream<S: AsyncRead + Unpin>(&self, stream: &mut S, size: usize, name: String) -> Result<Uploaded, std::io::Error>`
  - Bên trong `grammers 0.12.0` đã dùng hằng số `MAX_CHUNK_SIZE = 512 * 1024`, `BIG_FILE_SIZE = 10 * 1024 * 1024`, `WORKER_COUNT = 4`.
  - **Cảnh báo cho Goldfish 3:** Với WebDAV streaming `PUT` không biết trước `Content-Length` hoặc cần kiểm soát chặt `tokio::sync::Semaphore(4)` toàn cục và tính hash BLAKE3 trực tuyến, dùng trực tiếp raw TL `client.invoke(&tl::functions::upload::SaveBigFilePart { file_id, file_part, file_total_parts, bytes })` (hoặc `SaveFilePart` khi `<= 10 MiB`) rồi bọc thành `Uploaded` / `tl::types::InputFileBig`.

### 4.2. Gửi Document vào Channel
```rust
use grammers_client::message::InputMessage;
use grammers_session::types::PeerRef;

// peer: impl Into<PeerRef> (lấy từ iter_dialogs() hoặc session.peer() / resolve_peer())
let msg = client
    .send_message(
        peer,
        InputMessage::new()
            .silent(true)
            .document(uploaded), // hoặc .file(uploaded), có thể kèm .mime_type(...)
    )
    .await?;
let message_id: i32 = msg.id();
```
- Xóa message dọn rác: `client.delete_messages(peer, &[msg_id]).await?`

### 4.3. Download & HTTP Range Streaming
- Cấp cao: `client.iter_download(&downloadable)` -> `DownloadIter`:
  - `.chunk_size(size: i32)` (`4096..=524288`, chia hết cho `4096`)
  - `.skip_chunks(n: i32)`
  - `.next().await -> Result<Option<Vec<u8>>, InvocationError>`
- Cấp thấp (cho HTTP `Range` căn chỉnh chính xác `4 KB` và giới hạn `<= 512 KB`):
  - `client.invoke_in_dc(dc_id, &tl::functions::upload::GetFile { precise: true, cdn_supported: false, location, offset, limit }).await`
  - Bắt `RpcError { code: 303, value: Some(new_dc), .. }` (`FILE_MIGRATE_*`) -> đổi `dc_id` và gọi lại.
  - Bắt `RpcError { name: "AUTH_KEY_UNREGISTERED", .. }` -> copy auth sang DC đích (hoặc dùng helper nội bộ).
  - Bắt `RpcError { name: "FILE_REFERENCE_EXPIRED", .. }` -> lấy lại message qua `channels.getMessages` để làm mới `file_reference`.

---

## 5. Xử lý `FloodWait` & `RetryPolicy` (`grammers_mtsender`)

- Lỗi RPC được phân tách sẵn thành `grammers_mtsender::RpcError`:
  - `code: i32` (ví dụ `420` cho FloodWait)
  - `name: String` (đã tách số, ví dụ `"FLOOD_WAIT"` từ `"FLOOD_WAIT_31"`)
  - `value: Option<u32>` (số giây chờ, ví dụ `Some(31)`)
  - Helper: `rpc_err.is("FLOOD_WAIT")` hoặc `rpc_err.is("FLOOD_*")`
- `InvocationError`:
  - `InvocationError::Rpc(RpcError)`
  - `InvocationError::Io(std::io::Error)`
  - `InvocationError::Session(...)`
  - `InvocationError::Dropped(&'static str)`
- **Cơ chế Retry tích hợp ở `SenderPool` (`ConnectionParams.retry_policy`):**
  ```rust
  use std::num::NonZeroU32;
  use std::ops::ControlFlow;
  use std::time::Duration;
  use grammers_mtsender::{AutoSleep, ConnectionParams, RetryContext, RetryPolicy};

  // AutoSleep tích hợp sẵn xử lý code == 420 (FLOOD_WAIT) & lỗi I/O:
  let retry = AutoSleep {
      tries: NonZeroU32::new(5).unwrap(),
      threshold: Duration::from_secs(60),
      io_errors_as_flood_of: Some(Duration::from_secs(1)),
  };
  let params = ConnectionParams {
      retry_policy: Box::new(retry),
      ..Default::default()
  };
  ```
  - Ở Goldfish 2 có thể triển khai `impl RetryPolicy` riêng để ghi log `tracing::warn!`, thêm exponential backoff cho `RPC_CALL_FAIL` / `WORKER_BUSY_TOO_LONG_RETRY` / `TIMEOUT`, và ghi `retry_after` khi hỗ trợ bot pool.

---

## 6. `sqlx 0.9.1` SQLite Options

```rust
use std::str::FromStr;
use std::time::Duration;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};

let options = SqliteConnectOptions::from_str(&database_url)?
    .create_if_missing(true)
    .journal_mode(SqliteJournalMode::Wal)
    .synchronous(SqliteSynchronous::Normal)
    .foreign_keys(true)
    .busy_timeout(Duration::from_millis(5000))
    .pragma("cache_size", "-2000")
    .pragma("temp_store", "MEMORY");

let pool = SqlitePoolOptions::new()
    .max_connections(5)
    .connect_with(options)
    .await?;

sqlx::raw_sql(include_str!("../.egm/SCHEMA.sql"))
    .execute(&pool)
    .await?;
```

---

## 7. Telegram Forum Topics / Threads (`grammers-tl-types 0.12.0`)

> **Lưu ý quan trọng về namespace TL trong `grammers 0.12.0`:**
> `CreateForumTopic` và `GetForumTopics` nằm trong **`tl::functions::messages`** (không phải `tl::functions::channels` như ở các bản Telegram Layer cũ hơn).

```rust
use grammers_client::message::InputMessage;
use grammers_client::tl;
use grammers_session::types::PeerRef;

let input_peer: tl::enums::InputPeer = peer.into();

// 1. Tra cứu các Forum Topic hiện có theo tiêu đề
let lookup = tl::functions::messages::GetForumTopics {
    peer: input_peer.clone(),
    q: Some(title.to_string()),
    offset_date: 0,
    offset_id: 0,
    offset_topic: 0,
    limit: 50,
};
// Return: tl::enums::messages::ForumTopics::Topics(tl::types::messages::ForumTopics { topics, .. })

// 2. Tạo Forum Topic mới trong Supergroup đã bật Topics
let create = tl::functions::messages::CreateForumTopic {
    title_missing: false,
    peer: input_peer,
    title: title.to_string(),
    icon_color: None,
    icon_emoji_id: None,
    random_id,
    send_as: None,
};
// Return: tl::enums::Updates (lấy topic_id từ Update::MessageId khớp random_id,
// hoặc fallback sang Update::NewChannelMessage / Update::NewMessage / UpdateShortSentMessage)

// 3. Gửi file vào đúng Thread của Forum Topic
let input = InputMessage::new()
    .silent(true)
    .reply_to(topic_id) // Option<i32> -> InputReplyToMessage { reply_to_msg_id }
    .file(uploaded);
client.send_message(peer, input).await?;
```
