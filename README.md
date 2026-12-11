# `teldrive-rs`

Backend lưu trữ kiểu **Google Drive / WebDAV** sử dụng **Telegram Channel** làm tầng lưu trữ vật lý (MTProto), viết bằng **Rust** và tối ưu cực đoan cho ngân sách **`< 50 MB` RSS RAM**.

## Kiến trúc & Tối ưu RAM
- **Global Allocator:** `mimalloc` giảm phân mảnh bộ nhớ và trả trang nhớ về OS nhanh chóng.
- **Zero Full-File Buffering:** Mọi luồng upload/download đều truyền theo khung cứng **`512 KiB`** (khớp kích thước part chuẩn của MTProto) với `tokio::sync::Semaphore` giới hạn tối đa **4 luồng** đồng thời (`<= 2 MiB` buffer in-flight).
- **Hỗ trợ file > 2 GB:** Tự động cắt file thành nhiều document tuần tự trong Telegram Channel (`2000 MiB`/part cho tài khoản thường, `4000 MiB`/part khi bật `PREMIUM_ACCOUNT=true`) và hỗ trợ HTTP `Range` (`206 Partial Content`) xuyên nhiều part.
- **Phân loại theo Telegram Forum Topics (tùy chọn):** Khi đặt `ENABLE_TOPICS=true` trên Supergroup đã bật Topics, mỗi thư mục cấp 1 (ví dụ `/Backup/2026/a.zip` $\rightarrow$ topic `Backup`) sẽ tự động được ánh xạ hoặc tạo Thread riêng trên Telegram; file ở thư mục gốc (`/root.txt`) gửi vào General như mặc định.
- **SQLite tối ưu:** `PRAGMA journal_mode = WAL`, `PRAGMA synchronous = NORMAL`, `PRAGMA cache_size = -2000` (~2 MiB page cache), `max_connections = 5`.
- **Chống lỗi Telegram:** Tự động ngủ đúng thời gian yêu cầu khi gặp `FloodWait` và làm mới `FILE_REFERENCE_EXPIRED` giữa chừng không mất byte.

---

## 1. Chuẩn bị thông tin Telegram (`TG_API_ID`, `TG_API_HASH`, `TG_CHANNEL_ID`)

1. Truy cập **[https://my.telegram.org](https://my.telegram.org)** và đăng nhập bằng số điện thoại Telegram của bạn.
2. Vào mục **API development tools**, tạo một ứng dụng mới để lấy **`api_id`** (`TG_API_ID`) và **`api_hash`** (`TG_API_HASH`).
3. Tạo một **Private Telegram Channel** dùng làm kho lưu trữ, sau đó lấy ID của channel (dạng `-100xxxxxxxxxx`, có thể xem nhanh bằng cách chuyển tiếp 1 tin nhắn từ channel sang `@userinfobot` hoặc `@RawDataBot`).

---

## 2. Cấu hình môi trường (`.env`)

Sao chép file mẫu và điền thông tin của bạn:

```bash
cp .env.example .env
```

Các biến quan trọng trong `.env`:

```env
TG_API_ID=12345678
TG_API_HASH=0123456789abcdef0123456789abcdef
TG_CHANNEL_ID=-1001234567890
PREMIUM_ACCOUNT=false
ENABLE_TOPICS=false
TG_SESSION_PATH=teldrive.session
DATABASE_URL=sqlite://teldrive.db
WEBDAV_PORT=8080
WEBDAV_USER=admin
WEBDAV_PASS=change_me_strong_password
RUST_LOG=info,teldrive_rs=debug
```

---

## 3. Đăng nhập Userbot & Khởi chạy Server

### Bước 1: Đăng nhập 1 lần để tạo file session
```bash
./target/release/teldrive-rs login
```
Nhập số điện thoại quốc tế (ví dụ `+84901234567`), mã OTP từ Telegram và mật khẩu 2FA (nếu có). Phiên đăng nhập sẽ được lưu an toàn (quyền `0600`) vào `TG_SESSION_PATH` (`teldrive.session`).

### Bước 2: Chạy WebDAV Server
```bash
./target/release/teldrive-rs
# hoặc:
./target/release/teldrive-rs serve
```
Server sẽ tự khởi tạo bảng dữ liệu SQLite, nạp session đã lưu và lắng nghe trên `0.0.0.0:${WEBDAV_PORT}`. Hỗ trợ dừng an toàn (`Ctrl+C` hoặc `SIGTERM`) để flush SQLite WAL và lưu sạch Telegram session.

---

## 4. Đo RAM thực tế

Khi server đang chạy (kể cả lúc đang tải file > 2 GB), kiểm tra dung lượng RSS thực tế trên Linux:

```bash
# Xem RSS (KB) bằng ps
ps -o pid,rss,vsz,comm -p $(pgrep -f teldrive-rs)

# Hoặc đọc trực tiếp từ /proc (VmRSS & VmHWM đỉnh RAM)
grep -E 'VmRSS|VmHWM' /proc/$(pgrep -f teldrive-rs | head -n1)/status
```

---

## 5. Cấu hình Rclone (`rclone.conf`)

Tạo mật khẩu đã mã hóa cho Rclone:

```bash
rclone obscure "change_me_strong_password"
```

Thêm remote sau vào `~/.config/rclone/rclone.conf`:

```ini
[teldrive]
type = webdav
url = http://127.0.0.1:8080/
vendor = other
user = admin
pass = <chuỗi_từ_rclone_obscure>
```

### Lệnh Rclone khuyến nghị (tối ưu RAM `< 50 MB` & tránh `FloodWait`)

```bash
# Liệt kê thư mục
rclone lsd teldrive:

# Đồng bộ / tải lên (giới hạn luồng để khớp Semaphore(4) và né FloodWait)
rclone copy ./local-folder teldrive:/backups --transfers 2 --checkers 4 --progress

# Mount thành ổ đĩa (xem video/stream HTTP Range trực tiếp)
rclone mount teldrive: /mnt/teldrive \
  --vfs-cache-mode minimal \
  --transfers 2 \
  --checkers 4
```
