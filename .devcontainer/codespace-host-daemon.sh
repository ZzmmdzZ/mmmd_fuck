#!/usr/bin/env bash
set -u

FLAG_FILE="./recordings/.stop_codespace_now"
PID_FILE="/tmp/codespace-host-daemon.pid"
CF_LOG="/tmp/cloudflared.log"
CF_BIN="$HOME/.local/bin/cloudflared"

if [ -f ".env" ]; then
  set -a
  source ".env"
  set +a
fi

if [ -f "$PID_FILE" ]; then
  OLD_PID="$(cat "$PID_FILE" 2>/dev/null || true)"
  if [ -n "$OLD_PID" ] && kill -0 "$OLD_PID" 2>/dev/null; then
    kill "$OLD_PID" 2>/dev/null || true
  fi
fi
echo $$ > "$PID_FILE"

on_term() {
  echo "[host-daemon] SIGTERM received — flushing recordings before exit..."
  curl -fsS -m 120 -X POST http://127.0.0.1:8000/api/flush >/dev/null 2>&1 || true
  pkill -f "cloudflared tunnel" >/dev/null 2>&1 || true
  exit 0
}
trap on_term SIGTERM SIGINT SIGHUP

mkdir -p ./recordings "$HOME/.local/bin"
rm -f "$FLAG_FILE"

ensure_port_public() {
  if [ -n "${CODESPACE_NAME:-}" ] && command -v gh >/dev/null 2>&1; then
    gh codespace ports visibility 8000:public -c "$CODESPACE_NAME" >/dev/null 2>&1 || true
  fi
}

send_tg_link() {
  local url="$1"
  if [ -z "${TELEGRAM_BOT_TOKEN:-}" ] || [ -z "${TELEGRAM_CHAT_ID:-}" ]; then
    return
  fi
  local msg="🌐 لینک مستقیم پنل ضبط (بدون لاگین و بدون هشدار گیت‌هاب):
${url}

⏱ پس از پایان تایمر کلاس یا ارسال /off، ابتدا ویدیو ارسال و سپس سرور خاموش می‌شود."
  local payload
  if [ -n "${TELEGRAM_THREAD_ID:-}" ]; then
    payload=$(python3 -c "import json,sys; print(json.dumps({'chat_id': sys.argv[1], 'message_thread_id': int(sys.argv[2]), 'text': sys.argv[3], 'disable_web_page_preview': True}))" "$TELEGRAM_CHAT_ID" "$TELEGRAM_THREAD_ID" "$msg")
  else
    payload=$(python3 -c "import json,sys; print(json.dumps({'chat_id': sys.argv[1], 'text': sys.argv[2], 'disable_web_page_preview': True}))" "$TELEGRAM_CHAT_ID" "$msg")
  fi
  curl -fsS -m 15 -X POST "https://api.telegram.org/bot${TELEGRAM_BOT_TOKEN}/sendMessage" \
    -H "Content-Type: application/json" \
    -d "$payload" >/dev/null 2>&1 || true
}

start_cloudflare_tunnel() {
  if [ ! -x "$CF_BIN" ]; then
    echo "[host-daemon] Downloading cloudflared..."
    curl -fsSL "https://github.com/cloudflare/cloudflared/releases/latest/download/cloudflared-linux-amd64" -o "$CF_BIN" && chmod +x "$CF_BIN" || return
  fi

  pkill -f "cloudflared tunnel" >/dev/null 2>&1 || true
  rm -f "$CF_LOG"
  nohup "$CF_BIN" tunnel --no-autoupdate --url http://127.0.0.1:8000 >"$CF_LOG" 2>&1 &

  local tunnel_url=""
  for _ in $(seq 1 25); do
    tunnel_url=$(grep -oE 'https://[a-zA-Z0-9-]+\.trycloudflare\.com' "$CF_LOG" 2>/dev/null | head -n 1 || true)
    if [ -n "$tunnel_url" ]; then
      echo "[host-daemon] Direct tunnel ready: $tunnel_url"
      send_tg_link "$tunnel_url"
      return
    fi
    sleep 1
  done
  echo "[host-daemon] Could not extract trycloudflare URL within 25s"
}

echo "[host-daemon] Started for CODESPACE_NAME=${CODESPACE_NAME:-local}"

for _ in $(seq 1 25); do
  if curl -fsS -m 2 http://127.0.0.1:8000/health >/dev/null 2>&1; then
    ensure_port_public
    start_cloudflare_tunnel
    break
  fi
  sleep 2
done

TICK=0
while true; do
  if [ -f "$FLAG_FILE" ]; then
    echo "[host-daemon] Stop flag detected! Stopping Codespace cleanly..."
    rm -f "$FLAG_FILE"
    pkill -f "cloudflared tunnel" >/dev/null 2>&1 || true
    sleep 2
    if [ -n "${CODESPACE_NAME:-}" ] && command -v gh >/dev/null 2>&1; then
      gh codespace stop -c "$CODESPACE_NAME" || true
    fi
    exit 0
  fi

  TICK=$((TICK + 1))
  if [ $((TICK % 10)) -eq 0 ]; then
    ensure_port_public
  fi
  sleep 3
done
