# `teldrive-rs`

A lightweight, **low-RAM (`< 50 MB` RSS)** Google Drive / WebDAV storage backend written in **Rust**, powered by **Telegram Channels & Supergroups** over native MTProto.

Designed for tiny VPS instances, Raspberry Pi boards, and home servers that need Rclone-compatible cloud storage without heavy runtime overhead.

---

## Key Features & Architecture

- **Ultra-Low Memory Footprint (`< 50 MB` RSS):**
  - Uses **`mimalloc`** as the global allocator to eliminate heap fragmentation and promptly return unused pages to the OS.
  - **Zero Full-File Buffering:** Every upload and download streams through fixed **`512 KiB`** buffers (matching MTProto's native chunk size) bounded by a global `tokio::sync::Semaphore(4)` (`<= 2 MiB` in-flight). Verified flat RSS (`~53.5 MiB` active, `~46.6 MiB` post-transfer) across live `2 GiB` streaming uploads.
  - **Tuned Embedded SQLite:** Configured with `PRAGMA journal_mode = WAL`, `PRAGMA synchronous = NORMAL`, `PRAGMA cache_size = -2000` (~2 MiB page cache), and `max_connections = 5`.
- **Large File Splitting (`> 2 GB`) & HTTP `Range` Streaming:**
  - Automatically splits files exceeding **`2000 MiB`** (`4000 MiB` when `PREMIUM_ACCOUNT=true`) into ordered Telegram documents recorded in `file_parts`.
  - Full `206 Partial Content` HTTP `Range` support that skips irrelevant parts and streams seamlessly across multi-part boundaries (ideal for direct video playback via `rclone mount`).
- **Dynamic Multi-Channel Routing (Hot-Reload via SQLite WAL):**
  - Map unlimited folder prefixes — both top-level (`/Personal`) and nested subfolders (`/Storage/Share`) — to separate Telegram Channels or Supergroups stored in SQLite (`channel_routes`).
  - Uses case-insensitive **Longest-Prefix Match** reloaded live on every upload: adding or removing routes via CLI takes effect **immediately without restarting the server**.
  - Existing uploaded files always download and delete using the `channel_id` recorded in `file_parts`, even if a route is later removed.
- **Layered Telegram Forum Topics (Threads):**
  - When a matched route has Topics enabled, the **folder segment immediately following the matched prefix** is automatically mapped/created as a Forum Topic on the target Supergroup:
    - Route `Personal` + `/Personal/Photos/2026/a.jpg` $\rightarrow$ Topic **`Photos`**
    - Route `Storage/Share` + `/Storage/Share/Apps/b.apk` $\rightarrow$ Topic **`Apps`**
    - File directly under the prefix (`/Personal/note.txt`) $\rightarrow$ **General** thread
  - Unmatched paths fall back to `TG_CHANNEL_ID` and `ENABLE_TOPICS` from `.env` (using the level-1 folder name as the Topic).
- **Resilient Telegram Handling:**
  - Automatically sleeps for exact `FLOOD_WAIT` durations, backs off on transient RPC/I/O errors, and refreshes expired `FILE_REFERENCE_EXPIRED` tokens mid-stream without losing bytes.
  - Optional SOCKS5 proxy support via `TG_PROXY_URL`.

---

## 1. Quick Interactive Setup (`setup.sh`)

Run the interactive setup script to configure `.env`, log into your Telegram Userbot session, manage unlimited multi-channel routes, generate your `rclone.conf` snippet, and optionally install a `systemd` service:

```bash
./setup.sh
```

---

## 2. Manual Configuration (`.env`)

Copy the template and restrict permissions:

```bash
cp .env.example .env
chmod 600 .env
```

`.env` stays intentionally minimal — storing only secrets and static defaults in 4 groups (dynamic multi-channel routes live in SQLite):

```env
# 1. Telegram Auth & Connection
TG_API_ID=12345678
TG_API_HASH=0123456789abcdef0123456789abcdef
TG_SESSION_PATH=teldrive.session
TG_PROXY_URL=
PREMIUM_ACCOUNT=false

# 2. Default Fallback Channel
TG_CHANNEL_ID=-1001234567890
ENABLE_TOPICS=false

# 3. WebDAV Server
WEBDAV_HOST=127.0.0.1
WEBDAV_PORT=8080
WEBDAV_USER=admin
WEBDAV_PASS=change_me_strong_password

# 4. Database & Runtime
DATABASE_URL=sqlite:teldrive.db
RUST_LOG=info
```

> **Obtaining Telegram credentials:**
> 1. Sign in at [my.telegram.org](https://my.telegram.org) $\rightarrow$ **API development tools** to get `TG_API_ID` and `TG_API_HASH`.
> 2. Create a private Telegram Channel or Supergroup (enable **Topics** if you want per-folder threads). Both Bot API IDs (`-100xxxxxxxxxx`) and bare positive channel IDs are accepted.

---

## 3. CLI Reference

### Login & Server
```bash
# One-time interactive Userbot login (Phone -> OTP -> optional 2FA password)
./teldrive-rs login

# Start the WebDAV server (supports graceful Ctrl+C / SIGTERM WAL checkpoint)
./teldrive-rs serve
```

### Dynamic Multi-Channel Route Management (Hot-Reload)
```bash
# Add or update a route (supports top-level folders and subfolders; Topics enabled by default)
./teldrive-rs route add Personal -1001111111111
./teldrive-rs route add Storage/Share 2222222222
./teldrive-rs route add Archive -1003333333333 --no-topics

# List configured routes
./teldrive-rs route ls

# Remove a route (previously uploaded files remain downloadable/deletable via file_parts)
./teldrive-rs route rm Archive
```

### Generate Rclone Configuration
```bash
./teldrive-rs rclone-config
```
Automatically calls `rclone obscure` (if `rclone` is in `PATH`) and outputs the root `[tgdrive]` WebDAV remote along with `type = alias` remotes for every configured route (e.g. `[tg-personal]`, `[tg-storage-share]`).

---

## 4. Recommended Rclone Usage & Memory Check

Paste the output of `./teldrive-rs rclone-config` into `~/.config/rclone/rclone.conf`, then use conservative concurrency flags aligned with `Semaphore(4)` to keep RAM low and avoid Telegram `FloodWait`:

```bash
# List root or routed alias
rclone lsd tgdrive:
rclone lsd tg-personal:

# Upload / sync files
rclone copy ./Photos tg-personal:Photos --transfers 2 --checkers 4 --progress

# Mount as a local filesystem (supports HTTP Range seeking for media streaming)
rclone mount tgdrive: /mnt/teldrive \
  --vfs-cache-mode minimal \
  --transfers 2 \
  --checkers 4
```

Measure live RSS and peak memory on Linux:

```bash
ps -o pid,rss,vsz,comm -p $(pgrep -f teldrive-rs)
grep -E 'VmRSS|VmHWM' /proc/$(pgrep -f teldrive-rs | head -n1)/status
```

---

## Credits & Inspiration

`teldrive-rs` stands on the shoulders of outstanding open-source projects:

- **[TelDrive](https://github.com/divyam234/teldrive)** by [`divyam234`](https://github.com/divyam234) — Primary architectural inspiration for treating Telegram Channels as a virtual filesystem backed by an ordered multi-part catalog (`files` + `file_parts`) and chunked streaming transfers. `teldrive-rs` re-imagines this concept in Rust for embedded SQLite and `< 50 MB` RAM deployments.
- **[grammers](https://codeberg.org/Lonami/grammers)** by Lonami Exo — Pure-Rust Telegram MTProto client, TL schema generator, and transport layer powering all uploads, downloads, and raw Forum Topic calls.
- **[Rclone](https://rclone.org/)** — The Swiss Army knife of cloud storage whose WebDAV & alias remote ecosystem shapes `teldrive-rs`'s protocol design and CLI generator.
- **[Axum](https://github.com/tokio-rs/axum)** & **[Tokio](https://tokio.rs/)** — Ergonomic, zero-copy async HTTP/WebDAV streaming runtime.
- **[SQLx](https://github.com/launchbadge/sqlx)** — Lightweight async SQLite driver with WAL concurrency.
- **[mimalloc](https://github.com/microsoft/mimalloc)** — Compact, low-fragmentation memory allocator critical to keeping long-running streaming RSS flat under heavy transfer loads.

---

## License

This project is licensed under the **MIT License** — see the [LICENSE](LICENSE) file for details.
