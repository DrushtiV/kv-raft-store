#!/usr/bin/env bash
# Launches a local 3-node Raft cluster in the background and tails the logs.
# Usage: ./scripts/run-cluster.sh [release]
set -euo pipefail
cd "$(dirname "$0")/.."

MODE="${1:-debug}"
if [ "$MODE" = "release" ]; then
  cargo build --release
  BIN="./target/release/kv-node"
else
  cargo build
  BIN="./target/debug/kv-node"
fi

DATA_DIR="./data"
rm -rf "$DATA_DIR"
mkdir -p "$DATA_DIR/node1" "$DATA_DIR/node2" "$DATA_DIR/node3"
mkdir -p ./logs

echo "Starting node 1 (client 127.0.0.1:6001, http 127.0.0.1:7001)"
"$BIN" --id 1 --addr 127.0.0.1:6001 --http-addr 127.0.0.1:7001 \
  --peers 2=127.0.0.1:6002,3=127.0.0.1:6003 --data-dir "$DATA_DIR/node1" \
  > ./logs/node1.log 2>&1 &
echo $! > ./logs/node1.pid

echo "Starting node 2 (client 127.0.0.1:6002, http 127.0.0.1:7002)"
"$BIN" --id 2 --addr 127.0.0.1:6002 --http-addr 127.0.0.1:7002 \
  --peers 1=127.0.0.1:6001,3=127.0.0.1:6003 --data-dir "$DATA_DIR/node2" \
  > ./logs/node2.log 2>&1 &
echo $! > ./logs/node2.pid

echo "Starting node 3 (client 127.0.0.1:6003, http 127.0.0.1:7003)"
"$BIN" --id 3 --addr 127.0.0.1:6003 --http-addr 127.0.0.1:7003 \
  --peers 1=127.0.0.1:6001,2=127.0.0.1:6002 --data-dir "$DATA_DIR/node3" \
  > ./logs/node3.log 2>&1 &
echo $! > ./logs/node3.pid

sleep 2
echo ""
echo "Cluster is up. Try:"
echo "  curl http://127.0.0.1:7001/status"
echo "  ./target/${MODE}/kv-cli 127.0.0.1:6001 SET hello world"
echo "  ./target/${MODE}/kv-cli 127.0.0.1:6002 GET hello"
echo ""
echo "Open dashboard/index.html in a browser to watch it live."
echo "Stop the cluster with: ./scripts/stop-cluster.sh"
