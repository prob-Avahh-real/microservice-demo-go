#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RUN_DIR="$ROOT/.run"
LOG_DIR="$RUN_DIR/logs"
BIN_DIR="$ROOT/bin"
mkdir -p "$RUN_DIR" "$LOG_DIR" "$BIN_DIR"

export PATH="${PATH}:/usr/local/go/bin"

SERVICES=(config-server discovery-server inventory-service order-service api-gateway)

port_of() {
  case "$1" in
    config-server) echo 8888 ;;
    discovery-server) echo 8761 ;;
    inventory-service) echo 8082 ;;
    order-service) echo 8081 ;;
    api-gateway) echo 8080 ;;
    *) return 1 ;;
  esac
}

is_up() {
  curl -sf -o /dev/null --max-time 2 "http://localhost:$1/healthz"
}

echo "==> building services"
for name in "${SERVICES[@]}"; do
  go build -o "$BIN_DIR/$name" "$ROOT/cmd/$name"
done

for name in "${SERVICES[@]}"; do
  port="$(port_of "$name")"
  if is_up "$port"; then
    echo "  ok $name already running on :$port"
    continue
  fi
  echo "==> starting $name"
  (
    cd "$ROOT"
    CONFIG_DIR="$ROOT/configs" \
    CONFIG_SERVER_URL="http://localhost:8888" \
    DISCOVERY_URL="http://localhost:8761" \
    nohup "$BIN_DIR/$name" >"$LOG_DIR/$name.log" 2>&1 &
    echo $! > "$RUN_DIR/$name.pid"
  )
  for _ in $(seq 1 50); do
    if is_up "$port"; then
      echo "  ok $name ready on :$port"
      break
    fi
    sleep 0.2
  done
  if ! is_up "$port"; then
    echo "  !! $name failed to start"
    tail -n 40 "$LOG_DIR/$name.log" || true
    exit 1
  fi
done

echo
echo "gateway:    http://localhost:8080"
echo "discovery:  http://localhost:8761/v1/services"
echo "config:     http://localhost:8888/order-service/default"
echo "stop:       bash scripts/stop-all.sh"
