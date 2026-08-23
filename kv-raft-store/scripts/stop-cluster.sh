#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
for f in ./logs/node*.pid; do
  [ -f "$f" ] || continue
  pid="$(cat "$f")"
  if kill "$pid" 2>/dev/null; then
    echo "Stopped $(basename "$f" .pid) (pid $pid)"
  fi
  rm -f "$f"
done
