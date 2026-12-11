# `teldrive-rs` — Elephant Progress Tracker

Cập nhật lần cuối: `2026-12-11` — **TRẠNG THÁI DỰ ÁN: `DONE` (Goldfish 0–5)**

## Bảng Trạng thái Milestone

| Phiên | Milestone | Trạng thái | Ghi chú chính |
|---|---|---|---|
| **Goldfish 0** | Thiết lập tầng Elephant + Phân tích TelDrive + Chốt `.egm/SCHEMA.sql` | `DONE` | Kiểm chứng cú pháp `.egm/SCHEMA.sql` trên SQLite 3.46.1 (12 bảng), xóa sạch `_ref_teldrive`. |
| **Goldfish 1** | Khởi tạo dự án Rust (`mimalloc`) + tầng SQLite (`WAL`, `cache_size = -2000`) + `tg.rs` login/session + `.egm/API_NOTES.md` | `DONE` | Toàn bộ thao tác `cargo` qua MCP `box` (`/workspace/teldrive`), xử lý triệt để xung đột `libsql-ffi` vs `libsqlite3-sys` bằng `FileSession`. |
| **Goldfish 2** | Lõi truyền tải streaming `src/transfer.rs` (`512 KB`, `Semaphore(4)`, cắt file > 2 GB / 4 GB, HTTP `Range`, `FloodWait` & `FILE_REFERENCE_EXPIRED`) | `DONE` | `TransferEngine` (`upload_stream` known + unknown `-1`, `download_range` + `delete_parts`), `TeldriveRetryPolicy`, 6 unit test mới (`8 passed`). |
| **Goldfish 3** | WebDAV Server (`src/webdav.rs`) + Tích hợp `src/main.rs` + Integration Tests + `README.md` + Release Build | `DONE` | Đầy đủ Basic Auth + `OPTIONS/PROPFIND/GET/HEAD/PUT/MKCOL/DELETE/MOVE/COPY`, streaming HTTP `Range` (`206`), graceful shutdown (`Ctrl+C`/`SIGTERM` + WAL checkpoint), `clippy -D warnings` sạch, `11/11` test pass, `cargo build --release` thành công (`14 MB`). |
| **Goldfish 4** | Phân loại file theo **Telegram Forum Topics (Threads)** (`ENABLE_TOPICS=true`) + Migration SQLite an toàn | `DONE` | Thêm `files.topic_id` + bảng `folder_topics` + migration an toàn cho DB cũ; tra cứu/tự tạo Forum Topic qua raw TL (`messages.getForumTopics` / `messages.createForumTopic`) và gắn `.reply_to(topic_id)` khi upload; `clippy -D warnings` sạch, `14/14` test pass, release build `14 MB`. |
| **Goldfish 5** | Định tuyến **đa Channel/Supergroup động (SQLite WAL hot-reload)** + Phân tầng Forum Topic + CLI `route` / `rclone-config` + `setup.sh` | `DONE` | Bảng `channel_routes`, Longest-Prefix Match (root & subfolder, không phân biệt hoa thường), phân tầng Topic ngay sau prefix, CLI `route add/ls/rm` & `rclone-config`, `.env.example` 4 nhóm tối giản (`WEBDAV_HOST`), `setup.sh` (`bash -n` OK), `clippy -D warnings` sạch, `18/18` test pass, release build `7.5 MB` đồng bộ ra host. |

---

## Nhật ký Phiên (Session Log)

### Goldfish 0 — Phân tích TelDrive & Thiết lập Tầng Elephant
- Clone tạm `divyam234/teldrive`, đúc kết `.egm/SPEC.md`, `.egm/SCHEMA.sql` (12 bảng SQLite 3), `.egm/PROGRESS.md`, sau đó xóa sạch `_ref_teldrive`.

### Goldfish 1 — Khởi tạo Crate Rust, Tầng SQLite, Telegram Auth & API Notes
- Khởi tạo dự án trong MCP `box` (`/workspace/teldrive`, `rustc 1.100.1`, edition `2024`), cấu hình `mimalloc`, `src/db.rs` (`max_connections = 5`, `WAL`, `NORMAL`, `cache_size = -2000`), `src/tg.rs` (`FileSession`, CLI `login` + `connect_existing`), `.egm/API_NOTES.md`, `.env.example`.

### Goldfish 2 — Lõi Truyền tải Streaming (`src/transfer.rs`)
- Triển khai `TransferEngine`: `CHUNK_SIZE = 512 KiB`, `Semaphore(4)`, cắt file > 2 GB (`2000 MiB` thường / `4000 MiB` Premium), hỗ trợ unknown size (`-1`), `download_range` bỏ qua part ngoài vùng + `iter_download`, tự xử lý `FloodWait` và refresh `FILE_REFERENCE_EXPIRED`.

### Goldfish 3 (Phiên cuối) — WebDAV Server, Tích hợp, Tài liệu & Đóng gói Release
- **Dependencies bổ sung qua MCP `box` (tối giản RAM):** `axum 0.8.9` (`default-features = false`, chỉ bật `http1, tokio`), `http 1.6.0`, `base64`, `bytes`, `futures-util`, `percent-encoding`, `tokio-util (io)`, `chrono` (`default-features = false, features = ["std"]`), `uuid (v4)`, và dev-dep `tower (util)`.
- **Tệp đã tạo & hoàn thiện (đồng bộ giữa `/home/admin/teldrive` và MCP `box` `/workspace/teldrive`):**
  - `src/webdav.rs` — WebDAV server đầy đủ cho Rclone:
    - HTTP Basic Auth (constant-time comparison với `WEBDAV_USER` / `WEBDAV_PASS`).
    - Ánh xạ URL ảo với cây `files` trong SQLite (hỗ trợ cả file 1 part và file đa part > 2 GB).
    - `OPTIONS` (`DAV: 1, 2`, `Allow: OPTIONS, PROPFIND, GET, HEAD, PUT, DELETE, MKCOL, MOVE, COPY`).
    - `PROPFIND` (`Depth: 0` & `Depth: 1`, XML `207 Multi-Status` nhẹ tự dựng không tốn DOM RAM, chuẩn RFC 2822 / ISO 8601).
    - `PUT`: Stream trực tiếp body HTTP qua `StreamReader` vào `TransferEngine::upload_stream` (hỗ trợ cả `Content-Length` và chunked `-1`), dùng staging row `deletion_pending` để ghi đè an toàn (atomic swap trong 1 transaction SQLite + dọn tin nhắn Telegram cũ).
    - `GET` & `HEAD`: Hỗ trợ `Accept-Ranges: bytes`, `Range: bytes=start-end` / `start-` / `-suffix`, trả `206 Partial Content` / `416 Range Not Satisfiable`, stream trực tiếp qua `Body::from_stream`.
    - `MKCOL`, `DELETE` (xóa đệ quy cây thư mục + dọn tin nhắn Telegram qua `TransferEngine::delete_parts`), `MOVE` (đổi tên/di chuyển metadata tức thì trong SQLite, chặn vòng lặp thư mục), `COPY`.
  - `src/db.rs` — Thêm `ensure_user` (đảm bảo khóa ngoại `files.user_id`) và `checkpoint_wal` (`PRAGMA wal_checkpoint(TRUNCATE)` khi tắt).
  - `src/tg.rs` — Lưu `user_id`, `display_name`, `username` vào `TgClient` sau khi kết nối.
  - `src/transfer.rs` — Thêm `TransferEngine::delete_parts` (xóa batch 100 tin nhắn/lần theo từng channel).
  - `src/main.rs` — Khởi chạy `axum::serve` trên `0.0.0.0:${WEBDAV_PORT}` với graceful shutdown (`Ctrl+C` + `SIGTERM`), flush SQLite WAL và đóng Telegram session sạch sẽ.
  - `README.md` — Hướng dẫn lấy `TG_API_ID`/`TG_API_HASH`/`TG_CHANNEL_ID`, chạy `login`, chạy server, đo RAM thực tế (`ps`/`VmRSS`/`VmHWM`) và cấu hình `rclone.conf` mẫu (`--transfers 2 --checkers 4`).
- **Kết quả kiểm chứng cuối cùng trong MCP `box`:**
  - `cargo clippy --all-targets -- -D warnings`: **PASS** (0 lỗi, 0 cảnh báo)
  - `cargo test`: **PASS** (`11 passed; 0 failed`: gồm `db`, `tg`, 6 test `transfer`, và 3 integration/unit test `webdav` cho Basic Auth, `OPTIONS`, `MKCOL`, `PROPFIND`, `HEAD/Range`, `PUT`, `MOVE`, `DELETE`, `parse_http_range`)
  - `cargo build --release`: **PASS** (`/workspace/teldrive/target/release/teldrive-rs`, kích thước `14 MB`)

### Goldfish 4 — Phân loại File theo Telegram Forum Topics (Threads)
- **Cập nhật Schema & Migration an toàn:**
  - `.egm/SCHEMA.sql` — Thêm cột nullable `topic_id INTEGER CHECK (topic_id IS NULL OR topic_id > 0)` vào bảng `files` và tạo bảng mới `folder_topics (user_id, channel_id, folder_name, topic_id, created_at, updated_at)` ánh xạ tên thư mục gốc cấp 1 với `topic_id` trên Telegram.
  - `src/db.rs` — Thêm `migrate_existing_schema` kiểm tra `pragma_table_info('files')` và tự chạy `ALTER TABLE files ADD COLUMN topic_id INTEGER` an toàn trên database hiện có; thêm helper `get_folder_topic` và `upsert_folder_topic`.
- **Tự động tra cứu / tạo Forum Topic trong `src/tg.rs`:**
  - Thêm biến cấu hình `ENABLE_TOPICS` (mặc định `false` để tương thích Channel thường lẫn Supergroup bật Topics) vào `TgConfig` và `.env.example`.
  - Thêm `extract_top_level_folder` / `extract_top_level_folder_from_path` trích xuất thư mục cấp 1 từ đường dẫn WebDAV (`/Backup/2026/a.zip` -> `Some("Backup")`, `/root.txt` -> `None`).
  - Thêm `get_or_create_forum_topic`: kiểm tra cache SQLite `folder_topics` -> tìm topic sẵn có qua `tl::functions::messages::GetForumTopics` -> tạo mới bằng raw TL `tl::functions::messages::CreateForumTopic` (kèm tự xử lý `FloodWait` và trích xuất `topic_id` từ `Updates` qua `extract_created_topic_id`) rồi lưu vào SQLite. *(Lưu ý: trong `grammers-tl-types 0.12.0`, `CreateForumTopic`/`GetForumTopics` thuộc namespace `tl::functions::messages`.)*
- **Gắn Topic khi upload (`src/transfer.rs`, `src/webdav.rs`, `src/main.rs`):**
  - `TransferEngine` nhận thêm `enable_topics`, sử dụng `tokio::sync::Mutex<()>` (`topic_lock`) để chống tạo trùng topic khi nhiều luồng upload đồng thời vào cùng thư mục mới.
  - `TransferEngine::upload_stream` nhận `topic_id: Option<i32>` và truyền `.reply_to(topic_id)` vào `InputMessage` khi gửi từng part (`publish_and_record_part`).
  - `src/webdav.rs` (`handle_put`) tự giải phân giải `topic_id` từ thư mục cấp 1 trước khi upload và lưu `files.topic_id` vào SQLite khi commit.
- **Tài liệu & Kiểm chứng cuối cùng qua MCP `box`:**
  - Cập nhật `.egm/API_NOTES.md`, `.env.example`, `README.md`, `.egm/PROGRESS.md`.
  - `cargo clippy --all-targets -- -D warnings`: **PASS** (0 lỗi, 0 cảnh báo).
  - `cargo test`: **PASS** (`14 passed; 0 failed` — bổ sung 3 test mới: `extract_top_level_folder_from_webdav_paths`, `extract_created_topic_id_parses_updates_variants`, `migration_adds_topic_id_to_legacy_files_table`, cùng kiểm tra `folder_topics` trong `init_pool_applies_schema_and_pragmas`).
  - `cargo build --release`: **PASS** (`/workspace/teldrive/target/release/teldrive-rs`, kích thước `14 MB`).

### Goldfish 5 — Định tuyến Đa Channel Động (SQLite WAL Hot-Reload), CLI & `setup.sh`
- **Chuẩn hóa `.env.example` tối giản (4 nhóm):**
  - Nhóm 1: `TG_API_ID`, `TG_API_HASH`, `TG_SESSION_PATH`, `TG_PROXY_URL`, `PREMIUM_ACCOUNT`.
  - Nhóm 2 (fallback): `TG_CHANNEL_ID`, `ENABLE_TOPICS`.
  - Nhóm 3: `WEBDAV_HOST` (mặc định `127.0.0.1`), `WEBDAV_PORT` (mặc định `8080`), `WEBDAV_USER`, `WEBDAV_PASS`.
  - Nhóm 4: `DATABASE_URL` (mặc định `sqlite:teldrive.db`), `RUST_LOG`.
- **SQLite `channel_routes` & Migration an toàn (`.egm/SCHEMA.sql`, `src/db.rs`):**
  - Thêm bảng `channel_routes (id, path_prefix UNIQUE COLLATE NOCASE, channel_id, enable_topics, created_at)` tương thích ngược với `teldrive.db` hiện có.
  - Bổ sung `normalize_route_prefix`, `normalize_channel_id` (chấp nhận `-100...` lẫn bare ID), `upsert_channel_route`, `list_channel_routes`, `delete_channel_route`, `resolve_primary_user_id`, và `ensure_route_folders` (tạo idempotent cây thư mục ảo trong bảng `files`).
- **Định tuyến đa Channel & phân tầng Forum Topic (`src/tg.rs`, `src/transfer.rs`, `src/webdav.rs`):**
  - `tg::resolve_upload_target`: Longest-Prefix Match theo từng segment không phân biệt hoa thường; lấy segment ngay sau prefix khớp làm `topic_name` (file trực tiếp dưới prefix hoặc route `--no-topics` $\rightarrow$ `None`); fallback về `TG_CHANNEL_ID` + `ENABLE_TOPICS` nếu không khớp route nào.
  - `webdav::handle_put`: đọc trực tiếp `channel_routes` từ SQLite WAL trên mỗi lần `PUT` (hot-reload tức thì không cần restart server).
  - `TransferEngine`: nhận `target_channel_id` rõ ràng cho `resolve_topic_for_folder` (cache `folder_topics` theo `(user_id, channel_id, folder_name)`) và `upload_stream` (ghi đúng `target_channel_id` vào `file_parts`); `download_range` và `delete_parts` luôn phân giải peer theo `part.channel_id` lưu trong `file_parts`.
- **Nhóm lệnh CLI & `setup.sh` (`src/main.rs`, `setup.sh`):**
  - Thêm `teldrive-rs route add <path_prefix> <channel_id> [--no-topics]`, `teldrive-rs route ls`, `teldrive-rs route rm <path_prefix>`, và `teldrive-rs rclone-config` (tự gọi `rclone obscure` nếu có, xuất `[tgdrive]` + các remote `type = alias` dạng `[tg-<slug>]`).
  - `teldrive-rs serve` lắng nghe `WEBDAV_HOST:WEBDAV_PORT` và tự chạy `ensure_route_folders` lúc khởi động.
  - Tạo `/home/admin/teldrive/setup.sh` (`chmod +x`, xác minh sạch bằng `bash -n`) hỗ trợ nhập `.env` (backup `.env.bak`, `chmod 600 .env`), tự kiểm tra/chạy `login`, menu vòng lặp quản lý route gọi thẳng `./teldrive-rs route ls|add|rm`, xuất `rclone-config` và tùy chọn cài `systemd` (`/etc/systemd/system/teldrive.service`, `MemoryMax=120M`, `KillSignal=SIGTERM`).
- **Kiểm chứng cuối cùng qua MCP `box` & đồng bộ host:**
  - `cargo clippy --all-targets -- -D warnings`: **PASS** (`0` lỗi, `0` cảnh báo).
  - `cargo test`: **PASS** (`18 passed; 0 failed` — `17` lib + `1` bin test).
  - `cargo build --release`: **PASS** (`/workspace/teldrive/target/release/teldrive-rs`, `7.5 MB`, đã copy bit-for-bit ra `/home/admin/teldrive/teldrive-rs` khớp SHA-256).
