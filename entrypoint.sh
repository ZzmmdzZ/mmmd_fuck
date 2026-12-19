#!/usr/bin/env bash
set -e

export XDG_RUNTIME_DIR=/tmp/runtime-root
mkdir -p "$XDG_RUNTIME_DIR"
chmod 700 "$XDG_RUNTIME_DIR"

pulseaudio --kill >/dev/null 2>&1 || true
rm -rf "$XDG_RUNTIME_DIR/pulse" /root/.config/pulse /tmp/pulse-* 2>/dev/null || true
pulseaudio --start --exit-idle-time=-1 --disallow-exit --log-target=stderr || true

for _ in $(seq 1 10); do
  if pactl info >/dev/null 2>&1; then
    break
  fi
  sleep 0.5
done

exec uvicorn app.main:app --host 0.0.0.0 --port 8000 --timeout-graceful-shutdown 600
