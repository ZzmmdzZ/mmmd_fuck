#!/usr/bin/env bash
# اسکریپت میزبان Codespace:
# 1) وقتی کانتینر پس از اتمام کامل آپلودها فایل ./recordings/.stop_codespace_now را بسازد،
#    مستقیماً با `gh codespace stop` ماشین را خاموش می‌کند.
# 2) اگر Codespace به هر دلیلی سیگنال SIGTERM گرفت، قبل از بسته شدن به کانتینر دستور flush می‌دهد
#    تا فایل در حال ضبط ذخیره و ارسال شود.
set -u

FLAG_FILE="./recordings/.stop_codespace_now"
PID_FILE="/tmp/codespace-host-daemon.pid"

# جلوگیری از اجرای همزمان دو نسخه از اسکریپت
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

echo "[host-daemon] Started for CODESPACE_NAME=${CODESPACE_NAME:-local}"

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
  sleep 3
done
