#!/usr/bin/env bash
set -u

FLAG_FILE="./recordings/.stop_codespace_now"
PID_FILE="/tmp/codespace-host-daemon.pid"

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

run_gh() {
  if [ -n "${GH_PAT:-}" ]; then
    GH_TOKEN="$GH_PAT" gh "$@"
  elif [ -n "${GITHUB_PAT:-}" ]; then
    GH_TOKEN="$GITHUB_PAT" gh "$@"
  else
    gh "$@"
  fi
}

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
    if ! run_gh codespace ports visibility 8000:public -c "$CODESPACE_NAME" 2>&1; then
      echo "[host-daemon] ERROR: could not set port 8000 public"
    fi
  fi
}

echo "[host-daemon] Started for CODESPACE_NAME=${CODESPACE_NAME:-local}"
ensure_port_public

for _ in $(seq 1 25); do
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
      run_gh codespace stop -c "$CODESPACE_NAME" || true
    fi
    exit 0
  fi

  TICK=$((TICK + 1))
  if [ $((TICK % 10)) -eq 0 ]; then
    ensure_port_public
  fi
  sleep 3
done
