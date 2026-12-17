#!/usr/bin/env bash
set -u

FLAG_FILE="./recordings/.stop_codespace_now"
PID_FILE="/tmp/codespace-host-daemon.pid"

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
  exit 0
}
trap on_term SIGTERM SIGINT SIGHUP

mkdir -p ./recordings
rm -f "$FLAG_FILE"

ensure_port_public() {
  if [ -n "${CODESPACE_NAME:-}" ] && command -v gh >/dev/null 2>&1; then
    gh codespace ports visibility 8000:public -c "$CODESPACE_NAME" >/dev/null 2>&1 || true
  fi
}

echo "[host-daemon] Started for CODESPACE_NAME=${CODESPACE_NAME:-local}"

# صبر تا بالا آمدن پنل روی پورت 8000 و پابلیک کردن فوری آن
for _ in $(seq 1 20); do
  if curl -fsS -m 2 http://127.0.0.1:8000/health >/dev/null 2>&1; then
    ensure_port_public
    break
  fi
  sleep 2
done

TICK=0
while true; do
  if [ -f "$FLAG_FILE" ]; then
    echo "[host-daemon] Stop flag detected! Stopping Codespace cleanly..."
    rm -f "$FLAG_FILE"
    sleep 2
    if [ -n "${CODESPACE_NAME:-}" ] && command -v gh >/dev/null 2>&1; then
      gh codespace stop -c "$CODESPACE_NAME" || true
    fi
    exit 0
  fi

  # هر 30 ثانیه مطمئن شو پورت 8000 همچنان Public است
  TICK=$((TICK + 1))
  if [ $((TICK % 10)) -eq 0 ]; then
    ensure_port_public
  fi
  sleep 3
done
