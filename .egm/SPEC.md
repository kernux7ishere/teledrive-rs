# `teldrive-rs` — Elephant Specification (Long-Term Memory)

> **Mô hình quản lý ngữ cảnh:** Elephant–Goldfish (EGM)
> - **Tầng Elephant (`.egm/`):** Nguồn chân lý duy nhất (Single Source of Truth) về đặc tả kỹ thuật (`SPEC.md`), lược đồ dữ liệu (`SCHEMA.sql`) và tiến độ (`PROGRESS.md`). Mọi phiên Goldfish mới chỉ cần đọc `.egm/` mà không cần giữ lịch sử hội thoại cũ.
> - **Tầng Goldfish:** Mỗi phiên làm việc ngắn, tập trung hoàn thành đúng 1 milestone, cập nhật `.egm/PROGRESS.md`, rồi dừng sạch.

---

## 1. Mục tiêu Dự án

Xây dựng **`teldrive-rs`** — backend lưu trữ kiểu Google Drive / WebDAV dùng **Telegram Channel** làm tầng lưu trữ vật lý (MTProto), viết bằng **Rust**, tối ưu cực đoan cho môi trường tài nguyên thấp:

- **Ngân sách bộ nhớ mục tiêu:** `< 50 MB` RSS RAM (kể cả khi đang upload/download đồng thời các file > 2 GB).
- **Giao thức phục vụ:** WebDAV (tương thích rclone, OS mount, trình quản lý file) và/hoặc HTTP REST + Range Streaming.
- **Tầng metadata:** SQLite nhúng tại chỗ (single-file, zero external DB daemon).

---

## 2. Quy tắc Vận hành Bắt buộc (Hard Rules)

### 2.1. Quy tắc MCP `box` (TUYỆT ĐỐI BẮT BUỘC)
- **Mọi thao tác liên quan tới Rust toolchain** (`cargo init`, `cargo add`, `cargo check`, `cargo clippy`, `cargo test`, `cargo build`, `rustc`) **BẮT BUỘC** phải thực thi thông qua **MCP server `box`**.
- **Tuyệt đối KHÔNG** biên dịch, tải crate hay chạy `cargo` trực tiếp trên máy host.

### 2.2. Kỷ luật Phiên Goldfish
- Trước khi code: đọc `.egm/SPEC.md`, `.egm/SCHEMA.sql`, `.egm/PROGRESS.md`.
- Không thay đổi các ràng buộc cứng ở Mục 3 nếu chưa có xác nhận từ người dùng.
- Kết thúc mỗi milestone: chạy kiểm tra qua MCP `box`, cập nhật `.egm/PROGRESS.md` và dừng báo cáo.

---

## 3. Ràng buộc Kỹ thuật Cứng (Non-Negotiable Constraints)

| Hạng mục | Ràng buộc bắt buộc | Lý do & Ngân sách RAM |
|---|---|---|
| **Global Allocator** | Bắt buộc dùng **`mimalloc`** (`#[global_allocator]`) | Tránh memory fragmentation và giữ RSS ổn định dưới tải async nặng; giải phóng trang nhớ về OS nhanh hơn glibc `malloc`. |
| **Streaming Buffer** | Cứng **`512 KB`** (`524_288` bytes) cho mỗi chunk I/O | **Tuyệt đối không đọc cả file hoặc cả part vào RAM.** Khớp 1:1 với kích thước chunk tối đa của MTProto `upload.saveBigFilePart` (`512 KB`). |
| **Concurrency Limit** | **`tokio::sync::Semaphore`** tối đa **`4`** luồng/chunk song song | Giới hạn bộ nhớ buffer đang bay (in-flight) tối đa ở mức `4 × 512 KB = 2 MB`, đồng thời giảm nguy cơ kích hoạt `FloodWait` từ Telegram. |
| **SQLite Config** | Bắt buộc bật **`PRAGMA journal_mode = WAL;`** và **`PRAGMA cache_size = -2000;`** | `WAL` cho phép đọc/ghi đồng thời không khóa cứng; `cache_size = -2000` giới hạn cứng page cache ở **~2 MB** RAM. Kèm `foreign_keys = ON`, `synchronous = NORMAL`, `busy_timeout = 5000`. |
| **File > 2 GB** | Tự động cắt file thành nhiều **parts** (`file_parts`), mỗi part là 1 Telegram Document riêng biệt | Telegram giới hạn 2 GB/document (tài khoản thường & bot, tối đa `4000 × 512 KB = 2000 MiB`). Mặc định `part_size = 512 MiB` (cấu hình được, tối đa `<= 1900 MiB` hoặc `2000 MiB`). |
| **FloodWait & Retry** | Bắt buộc xử lý **`FLOOD_WAIT_X`** ở tầng MTProto client | Tự động tách số giây chờ, lưu `retry_after` theo account/bot, ngủ có hỗ trợ hủy (`tokio::select!`) hoặc chuyển sang bot khả dụng khác; retry exponential backoff (`500ms -> 10s`) cho lỗi tạm thời (`RPC_CALL_FAIL`, `TIMEOUT`, `WORKER_BUSY_TOO_LONG_RETRY`, reset kết nối). |

---

## 4. Kiến trúc Dữ liệu & Luồng Chunk (Đúc kết từ TelDrive)

Lược đồ SQLite chuẩn nằm tại [SCHEMA.sql](file:///home/admin/teldrive/.egm/SCHEMA.sql).

### 4.1. Tổ chức Bảng Dữ liệu Cốt lõi
1. **`files` (Cây thư mục & file hợp nhất):**
   - Dùng mô hình Adjacency List (`parent_id` trỏ tới `files(id)`, `NULL` là thư mục gốc).
   - `kind`: `'file'` hoặc `'folder'`.
   - `status`: `'active' | 'trashed' | 'deletion_pending'` (xóa 2 pha: đánh dấu `deletion_pending` -> job nền xóa message trên Telegram -> xóa record SQLite).
   - Chống trùng tên trong cùng thư mục bằng 2 **partial unique index** (`parent_id IS NULL` và `parent_id IS NOT NULL` khi `status = 'active'`).
   - Lưu `generation` (optimistic locking & ETag) và `hash_algorithm` / `hash_value` (BLAKE3 tree hash).
2. **`file_parts` (Ánh xạ Logical File -> Telegram Messages):**
   - Mỗi file `size = 0` có `0` part.
   - File `size > 0` được ánh xạ thành các `part_no = 1..N` liên tiếp, mỗi part trỏ tới `(channel_id, message_id)` duy nhất.
   - Lưu cả `plain_size` (kích thước plaintext của part) và `stored_size` (kích thước document thực tế trên Telegram, có thể lớn hơn nếu bật mã hóa) để tính offset byte-range chính xác trong O(N_parts) mà không cần gọi Telegram API.
   - Có thể lưu thêm `salt` (mã hóa từng part) và `block_hashes` (mỗi block 16 MiB = 32-byte BLAKE3).
3. **`upload_sessions` + `upload_parts` + `upload_completion_receipts`:**
   - Hỗ trợ upload từng phần có thể tiếp tục (resumable) và upload không biết trước kích thước từ WebDAV `PUT` (`expected_size = -1`).
   - Mỗi part có cơ chế lease (`lease_token`, `lease_expires_at`) tránh upload trùng lặp khi client retry.
   - Khi hoàn tất (`Complete`): kiểm tra đủ `part_no = 1..N` và tổng `plain_size`, áp dụng `conflict_policy` (`fail | replace | rename`), chèn vào `files` + `file_parts` trong 1 transaction SQLite duy nhất, ghi `upload_completion_receipts` và xóa `upload_sessions` (cascade xóa `upload_parts`) để giữ DB gọn nhẹ.
4. **`users`, `channels`, `bots`, `sessions`, `api_keys`, `file_shares`:**
   - Quản lý tài khoản Telegram, danh sách channel lưu trữ (1 channel `selected = 1` mặc định/user), pool bot upload/download (có `retry_after` & `consecutive_failures` phục vụ né `FloodWait`), và token xác thực WebDAV/API.

### 4.2. Luồng Upload Chunk (Streaming < 50 MB RAM)
1. **Khởi tạo phiên:** Tạo bản ghi `upload_sessions` với `part_size` mặc định `512 MiB` (bắt buộc `part_size <= 2000 MiB`, tức `<= 4000 × 512 KB`).
2. **Cắt luồng thành Parts (> 2 GB):**
   - Đọc luồng HTTP/WebDAV `Body` theo từng khung cố định **`512 KB`**, KHÔNG gom cả part vào RAM.
   - Khi đủ `part_size` (hoặc gặp EOF), chốt `part_no` hiện tại và mở `part_no + 1` với tên document dạng `{name}.{part_no:03}` (nếu đa part hoặc chưa rõ kích thước; 1 part duy nhất giữ nguyên `{name}`).
3. **Đẩy chunk MTProto (`upload.saveBigFilePart` / `upload.saveFilePart`):**
   - Xin permit từ `tokio::sync::Semaphore` (max `4` permits).
   - Với mỗi block `512 KB` đọc từ stream: tính hash BLAKE3 tăng dần (streaming), mã hóa trực tuyến (nếu bật encryption), gửi `upload.saveBigFilePart(file_id, file_part, file_total_parts, bytes)` (hoặc `saveFilePart` nếu part <= 10 MB), sau đó giải phóng buffer ngay.
   - Xong tất cả chunk của part -> gọi `messages.sendMedia` vào `channel_id` -> nhận `message_id` và xác nhận `document.size == stored_size`.
   - Cập nhật `upload_parts` thành `state = 'stored'`. Nếu lỗi giữa chừng sau khi đã gửi message -> gọi `channels.deleteMessages` dọn message mồ côi.
4. **Hoàn tất (Atomic Publish):**
   - Trong 1 transaction SQLite (`BEGIN IMMEDIATE`): xác thực đủ part liên tục `1..N`, xử lý trùng tên (`fail | replace | rename`), ghi `files` + `file_parts`, tạo `upload_completion_receipts`, xóa `upload_sessions`.

### 4.3. Luồng Download Chunk & HTTP Range Streaming
1. **Lập kế hoạch đoạn (Segment Planning):**
   - Từ `Range: bytes=start-end` (hoặc toàn file), đọc danh sách `file_parts` theo `part_no ASC` từ SQLite.
   - Chuẩn hóa `(offset, length)` và ánh xạ sang danh sách `DownloadSegment { part_no, channel_id, message_id, part_offset, length }`.
2. **Căn chỉnh MTProto `upload.getFile` trong khung 512 KB:**
   - Telegram yêu cầu `offset % 4096 == 0`, `limit` là lũy thừa của 2 (`4 KB .. 1 MiB`), và dải đọc không vượt ranh giới `1 MiB`.
   - Để giữ cứng ràng buộc buffer **`512 KB`**, `teldrive-rs` giới hạn `limit <= 512 KB` (`524_288` bytes), căn chỉnh `req_offset = (offset / 4096) * 4096`, tính `skip = offset - req_offset`, và đảm bảo `req_offset % 524_288 + limit <= 524_288` (tự động thỏa luôn ranh giới `1 MiB`).
3. **Stream có thứ tự & Backpressure:**
   - Dùng `tokio::sync::Semaphore` (max `4` permits) kết hợp kênh bounded (sức chứa nhỏ, ví dụ `<= 4` slot) để kéo song song tối đa 4 chunk `512 KB` và phát ra HTTP response đúng thứ tự sequence `emit_seq`.
   - Khi gặp `FILE_REFERENCE_EXPIRED`: làm mới `InputDocumentFileLocation` qua `channels.getMessages` cho `(channel_id, message_id)` rồi thử lại chunk đó (có khóa chống stampede).
   - Khi client ngắt kết nối: drop stream lập tức hủy các task tải chunk đang chạy và trả lại toàn bộ buffer/permit.

### 4.4. Xử lý `FloodWait` & Lỗi Tạm thời
- **Phân loại lỗi MTProto:**
  - `FLOOD_WAIT_<N>` / `FLOOD_PREMIUM_WAIT_<N>`: cập nhật `bots.retry_after = now + N` (nếu đang dùng bot). Nếu `N <= max_inline_wait` (ví dụ 30s) hoặc không còn bot thay thế -> `tokio::time::sleep(N + jitter)`. Nếu có bot khỏe mạnh khác trong pool -> xoay vòng sang bot khác.
  - Lỗi tạm thời (`RPC_CALL_FAIL`, `RPC_MCGET_FAIL`, `WORKER_BUSY_TOO_LONG_RETRY`, `STORAGE_CHOOSE_VOLUME_FAILED`, `TIMEOUT`, broken pipe): exponential backoff `500ms -> 1s -> 2s -> 4s -> 8s -> 10s` (tối đa `max_retries`).
  - Không retry các RPC không idempotent (ví dụ `channels.createChannel`).

---

## 5. Lộ trình Milestone (Các Phiên Goldfish)

- **Goldfish 0 (Nghiên cứu & Thiết lập Elephant):** Clone tham khảo TelDrive, đúc kết `.egm/SPEC.md`, `.egm/SCHEMA.sql`, `.egm/PROGRESS.md`, xóa sạch `_ref_teldrive`.
- **Goldfish 1 (Khung Rust + SQLite Layer qua MCP `box`):** Khởi tạo `Cargo.toml` (cài `mimalloc`, `tokio`, `sqlx`/`rusqlite`), áp dụng PRAGMA `WAL` + `cache_size = -2000`, chạy migration `.egm/SCHEMA.sql` và unit test CRUD `files`/`file_parts`/`upload_sessions`.
- **Goldfish 2 (Tầng Telegram MTProto & FloodWait):** Tích hợp `grammers` (hoặc client MTProto Rust phù hợp), session persistence vào SQLite, `Semaphore(4)`, xử lý `FloodWait` + `FILE_REFERENCE_EXPIRED` + retry middleware.
- **Goldfish 3 (Streaming Engine Upload/Download 512 KB):** Cài đặt bộ cắt file > 2 GB, upload streaming 512 KB chunk, download `Range` segment planner & ordered streaming reader (zero full-file buffering).
- **Goldfish 4 (WebDAV & HTTP Streaming Server):** Dựng `axum` / `dav-server` mapping đường dẫn WebDAV (`PROPFIND`, `GET` + `Range`, `PUT` streaming kể cả unknown size, `MKCOL`, `MOVE`, `DELETE`) trực tiếp xuống tầng catalog & transfer.
- **Goldfish 5 (Tối ưu & Kiểm chuẩn < 50 MB RAM):** Bench upload/download file lớn (> 2 GB), đo RSS thực tế, rà soát `clippy`, dọn orphan messages & trash purge job.
