#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

BIN="./teldrive-rs"
ENV_FILE="$SCRIPT_DIR/.env"
ENV_BACKUP="$SCRIPT_DIR/.env.bak"
SERVICE_PATH="/etc/systemd/system/teldrive.service"

if [[ ! -x "$BIN" ]]; then
    echo "Error: executable binary '$SCRIPT_DIR/teldrive-rs' not found." >&2
    echo "Build the release binary and place it at $SCRIPT_DIR/teldrive-rs first." >&2
    exit 1
fi

# Safely read an existing key from .env without executing shell syntax.
read_env_value() {
    local key="$1"
    local fallback="$2"
    if [[ ! -f "$ENV_FILE" ]]; then
        printf '%s' "$fallback"
        return
    fi
    local line=""
    local val=""
    while IFS= read -r line || [[ -n "$line" ]]; do
        line="${line%$'\r'}"
        [[ -z "$line" || "$line" == \#* ]] && continue
        if [[ "$line" == "${key}="* ]]; then
            val="${line#*=}"
            # Strip optional surrounding single or double quotes
            if [[ "$val" == \"*\" && "$val" == *\" ]]; then
                val="${val:1:${#val}-2}"
            elif [[ "$val" == \'*\' && "$val" == *\' ]]; then
                val="${val:1:${#val}-2}"
            fi
        fi
    done < "$ENV_FILE"
    if [[ -n "$val" ]]; then
        printf '%s' "$val"
    else
        printf '%s' "$fallback"
    fi
}

prompt_default() {
    local label="$1"
    local current="$2"
    local input=""
    if [[ -n "$current" ]]; then
        read -r -p "$label [$current]: " input
        printf '%s' "${input:-$current}"
    else
        read -r -p "$label: " input
        printf '%s' "$input"
    fi
}

prompt_secret_default() {
    local label="$1"
    local current="$2"
    local input=""
    if [[ -n "$current" ]]; then
        read -r -s -p "$label [press Enter to keep current]: " input
        echo >&2
        printf '%s' "${input:-$current}"
    else
        read -r -s -p "$label: " input
        echo >&2
        printf '%s' "$input"
    fi
}

prompt_bool_default() {
    local label="$1"
    local current="$2"
    local input=""
    read -r -p "$label (true/false) [$current]: " input
    input="${input:-$current}"
    case "${input,,}" in
        true|1|yes|y) printf 'true' ;;
        *) printf 'false' ;;
    esac
}

echo "============================================================================"
echo " teldrive-rs - Interactive Setup & Multi-Channel Route Configuration"
echo "============================================================================"
echo "Press Enter at any prompt to keep the existing .env value."
echo

# Load current defaults from existing .env
CUR_TG_API_ID="$(read_env_value TG_API_ID "")"
CUR_TG_API_HASH="$(read_env_value TG_API_HASH "")"
CUR_TG_SESSION_PATH="$(read_env_value TG_SESSION_PATH "teldrive.session")"
CUR_TG_PROXY_URL="$(read_env_value TG_PROXY_URL "")"
CUR_PREMIUM_ACCOUNT="$(read_env_value PREMIUM_ACCOUNT "false")"

CUR_TG_CHANNEL_ID="$(read_env_value TG_CHANNEL_ID "")"
CUR_ENABLE_TOPICS="$(read_env_value ENABLE_TOPICS "false")"

CUR_WEBDAV_HOST="$(read_env_value WEBDAV_HOST "127.0.0.1")"
CUR_WEBDAV_PORT="$(read_env_value WEBDAV_PORT "8080")"
CUR_WEBDAV_USER="$(read_env_value WEBDAV_USER "admin")"
CUR_WEBDAV_PASS="$(read_env_value WEBDAV_PASS "")"

CUR_DATABASE_URL="$(read_env_value DATABASE_URL "sqlite:teldrive.db")"
CUR_RUST_LOG="$(read_env_value RUST_LOG "info")"

echo "--- [1/5] Configure .env ---"
echo "[Group 1] Telegram Auth & Connection"
TG_API_ID="$(prompt_default "TG_API_ID" "$CUR_TG_API_ID")"
TG_API_HASH="$(prompt_secret_default "TG_API_HASH" "$CUR_TG_API_HASH")"
TG_SESSION_PATH="$(prompt_default "TG_SESSION_PATH" "$CUR_TG_SESSION_PATH")"
TG_PROXY_URL="$(prompt_default "TG_PROXY_URL (leave blank if no SOCKS5 proxy)" "$CUR_TG_PROXY_URL")"
PREMIUM_ACCOUNT="$(prompt_bool_default "PREMIUM_ACCOUNT (4000 MiB/part)" "$CUR_PREMIUM_ACCOUNT")"

echo
echo "[Group 2] Default Fallback Channel (used when no route matches)"
TG_CHANNEL_ID="$(prompt_default "TG_CHANNEL_ID (-100... or bare channel ID)" "$CUR_TG_CHANNEL_ID")"
ENABLE_TOPICS="$(prompt_bool_default "ENABLE_TOPICS (for default fallback channel)" "$CUR_ENABLE_TOPICS")"

echo
echo "[Group 3] WebDAV Server"
WEBDAV_HOST="$(prompt_default "WEBDAV_HOST" "$CUR_WEBDAV_HOST")"
WEBDAV_PORT="$(prompt_default "WEBDAV_PORT" "$CUR_WEBDAV_PORT")"
WEBDAV_USER="$(prompt_default "WEBDAV_USER" "$CUR_WEBDAV_USER")"
WEBDAV_PASS="$(prompt_secret_default "WEBDAV_PASS" "$CUR_WEBDAV_PASS")"

echo
echo "[Group 4] Database & Runtime"
DATABASE_URL="$(prompt_default "DATABASE_URL" "$CUR_DATABASE_URL")"
RUST_LOG="$(prompt_default "RUST_LOG" "$CUR_RUST_LOG")"

if [[ -f "$ENV_FILE" ]]; then
    cp -f "$ENV_FILE" "$ENV_BACKUP"
    chmod 600 "$ENV_BACKUP"
    echo
    echo "Backed up existing .env to $ENV_BACKUP."
fi

cat > "$ENV_FILE" <<EOF
# ============================================================================
# 1. Telegram Auth & Connection
# ============================================================================
TG_API_ID=${TG_API_ID}
TG_API_HASH=${TG_API_HASH}
TG_SESSION_PATH=${TG_SESSION_PATH}
TG_PROXY_URL=${TG_PROXY_URL}
PREMIUM_ACCOUNT=${PREMIUM_ACCOUNT}

# ============================================================================
# 2. Default Fallback Channel (Multi-channel routes are managed in SQLite via CLI)
# ============================================================================
TG_CHANNEL_ID=${TG_CHANNEL_ID}
ENABLE_TOPICS=${ENABLE_TOPICS}

# ============================================================================
# 3. WebDAV Server
# ============================================================================
WEBDAV_HOST=${WEBDAV_HOST}
WEBDAV_PORT=${WEBDAV_PORT}
WEBDAV_USER=${WEBDAV_USER}
WEBDAV_PASS=${WEBDAV_PASS}

# ============================================================================
# 4. Database & Runtime
# ============================================================================
DATABASE_URL=${DATABASE_URL}
RUST_LOG=${RUST_LOG}
EOF
chmod 600 "$ENV_FILE"
echo "Wrote $ENV_FILE (chmod 600)."

echo
echo "--- [2/5] Verify Telegram Session ($TG_SESSION_PATH) ---"
if [[ ! -f "$TG_SESSION_PATH" ]]; then
    echo "Session file '$TG_SESSION_PATH' not found. Starting interactive Userbot login..."
    "$BIN" login
else
    read -r -p "Session '$TG_SESSION_PATH' already exists. Re-authenticate? (y/N): " relogin
    if [[ "${relogin,,}" == "y" || "${relogin,,}" == "yes" ]]; then
        "$BIN" login
    fi
fi

echo
echo "--- [3/5] Manage Multi-Channel Routes (SQLite WAL hot-reload, no restart required) ---"
while true; do
    echo
    "$BIN" route ls
    echo
    echo "Select an action:"
    echo "  1) Add or update a route (route add)"
    echo "  2) Remove a route (route rm)"
    echo "  3) Refresh route list (route ls)"
    echo "  4) Continue to Rclone configuration"
    read -r -p "Choice [4]: " choice
    choice="${choice:-4}"
    case "$choice" in
        1)
            read -r -p "  Path prefix (e.g. Personal or Storage/Share): " r_prefix
            read -r -p "  Channel/Supergroup ID (-100... or bare ID): " r_cid
            read -r -p "  Enable Forum Topics for this route? (Y/n): " r_topics
            if [[ -z "$r_prefix" || -z "$r_cid" ]]; then
                echo "  Skipped: path_prefix and channel_id cannot be empty."
                continue
            fi
            if [[ "${r_topics,,}" == "n" || "${r_topics,,}" == "no" ]]; then
                "$BIN" route add "$r_prefix" "$r_cid" --no-topics || true
            else
                "$BIN" route add "$r_prefix" "$r_cid" || true
            fi
            ;;
        2)
            read -r -p "  Enter path_prefix to remove: " r_del
            if [[ -n "$r_del" ]]; then
                "$BIN" route rm "$r_del" || true
            fi
            ;;
        3)
            ;;
        4)
            break
            ;;
        *)
            echo "  Invalid choice."
            ;;
    esac
done

echo
echo "--- [4/5] Rclone Configuration (paste into ~/.config/rclone/rclone.conf) ---"
echo
"$BIN" rclone-config
echo

echo "--- [5/5] Optional systemd Service Installation ($SERVICE_PATH) ---"
read -r -p "Create/update and start systemd service 'teldrive.service'? (y/N): " install_svc
if [[ "${install_svc,,}" == "y" || "${install_svc,,}" == "yes" ]]; then
    sudo tee "$SERVICE_PATH" >/dev/null <<EOF
[Unit]
Description=teldrive-rs Low-RAM Telegram WebDAV Server
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=admin
WorkingDirectory=/home/admin/teldrive
ExecStart=/home/admin/teldrive/teldrive-rs serve
Restart=always
RestartSec=3
MemoryMax=120M
KillSignal=SIGTERM
TimeoutStopSec=15

[Install]
WantedBy=multi-user.target
EOF
    sudo systemctl daemon-reload
    sudo systemctl enable --now teldrive.service
    sudo systemctl restart teldrive.service
    sudo systemctl status teldrive.service --no-pager || true
else
    echo "Skipped systemd setup. Run manually with: ./teldrive-rs serve"
fi

echo
echo "teldrive-rs setup complete!"
