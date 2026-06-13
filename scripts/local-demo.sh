#!/usr/bin/env bash
set -euo pipefail

# --- constants ---
CONTAINER_NAME="kseed-local-redpanda"
IMAGE="redpandadata/redpanda:latest"
DEFAULT_TOPIC="orders"
DEFAULT_COUNT="1000"
DEFAULT_PORT="9092"
READY_TIMEOUT=60   # seconds to wait for Redpanda health

# --- state (set later) ---
ASSUME_YES=0
KEEP=0
FORCE_RM=0
SIGNALED=0
TMPDIR_PATH=""
TOPIC=""
COUNT=""
PORT=""

# --- output helpers ---
log() { printf '\033[1;34m▶ %s\033[0m\n' "$*"; }
ok()  { printf '\033[1;32m✓ %s\033[0m\n' "$*"; }
err() { printf '\033[1;31m✗ %s\033[0m\n' "$*" >&2; }

usage() {
  cat <<'EOF'
local-demo.sh — spin up Redpanda in Docker, seed JSON with kseed, read it back.

Usage: scripts/local-demo.sh [options]

Options:
  -y, --yes     No prompts; use defaults; remove the container at the end.
      --keep    Leave the Redpanda container running at the end.
      --rm      Remove the container at the end without asking.
  -h, --help    Show this help and exit.

Requires: docker (running) and go (to build kseed from source).
EOF
}

parse_args() {
  while [ $# -gt 0 ]; do
    case "$1" in
      -y|--yes)  ASSUME_YES=1 ;;
      --keep)    KEEP=1 ;;
      --rm)      FORCE_RM=1 ;;
      -h|--help) usage; exit 0 ;;
      *) err "Unknown option: $1"; usage >&2; exit 2 ;;
    esac
    shift
  done
}

require_docker() {
  command -v docker >/dev/null 2>&1 || { err "docker not found on PATH"; exit 1; }
  docker info >/dev/null 2>&1 || { err "docker daemon is not running"; exit 1; }
}

require_go() {
  command -v go >/dev/null 2>&1 || { err "go not found on PATH (needed to build kseed)"; exit 1; }
}

build_kseed() {
  log "Building kseed from source..."
  go build -o "$TMPDIR_PATH/kseed" ./cmd/kseed
  ok "Built kseed"
}

prompt_inputs() {
  if [ "$ASSUME_YES" -eq 1 ]; then
    TOPIC="$DEFAULT_TOPIC"; COUNT="$DEFAULT_COUNT"; PORT="$DEFAULT_PORT"
    return
  fi
  local ans
  read -r -p "Topic name [$DEFAULT_TOPIC]: " ans
  TOPIC="${ans:-$DEFAULT_TOPIC}"
  read -r -p "Message count [$DEFAULT_COUNT]: " ans
  COUNT="${ans:-$DEFAULT_COUNT}"
  read -r -p "Host Kafka port [$DEFAULT_PORT]: " ans; PORT="${ans:-$DEFAULT_PORT}"
}

ensure_no_conflict() {
  docker ps -a --format '{{.Names}}' | grep -qx "$CONTAINER_NAME" || return 0
  if [ "$ASSUME_YES" -eq 1 ] || [ "$FORCE_RM" -eq 1 ]; then
    docker rm -f "$CONTAINER_NAME" >/dev/null 2>&1
    return 0
  fi
  local ans
  read -r -p "Container '$CONTAINER_NAME' already exists. Remove it? [Y/n]: " ans
  case "${ans:-Y}" in
    [Yy]*) docker rm -f "$CONTAINER_NAME" >/dev/null 2>&1 ;;
    *) err "Aborting; remove or rename the existing container first."; exit 1 ;;
  esac
}

start_redpanda() {
  log "Starting Redpanda ($IMAGE) on localhost:$PORT (image is pulled if missing)..."
  # Advertise localhost:$PORT so the client's follow-up connections (after
  # metadata) hit the mapped host port, not the in-container 9092.
  docker run -d --name "$CONTAINER_NAME" \
    -p "${PORT}:9092" \
    "$IMAGE" \
    redpanda start --mode dev-container --smp 1 \
    --kafka-addr PLAINTEXT://0.0.0.0:9092 \
    --advertise-kafka-addr "PLAINTEXT://localhost:${PORT}" >/dev/null
}

wait_ready() {
  log "Waiting for Redpanda to become healthy (timeout ${READY_TIMEOUT}s)..."
  local waited=0
  until docker exec "$CONTAINER_NAME" rpk cluster health 2>/dev/null | grep -qi 'healthy:.*true'; do
    sleep 2; waited=$((waited + 2))
    if [ "$waited" -ge "$READY_TIMEOUT" ]; then
      err "Redpanda did not become healthy within ${READY_TIMEOUT}s. Recent logs:"
      docker logs --tail 20 "$CONTAINER_NAME" >&2 || true
      exit 1
    fi
  done
  ok "Redpanda is healthy"
}

cleanup() {
  [ -n "$TMPDIR_PATH" ] && rm -rf "$TMPDIR_PATH"
  if [ "$KEEP" -eq 1 ]; then
    log "Leaving container '$CONTAINER_NAME' running. Remove it with: docker rm -f $CONTAINER_NAME"
    return 0
  fi
  docker ps -a --format '{{.Names}}' 2>/dev/null | grep -qx "$CONTAINER_NAME" || return 0
  if [ "$ASSUME_YES" -eq 1 ] || [ "$FORCE_RM" -eq 1 ] || [ "$SIGNALED" -eq 1 ]; then
    docker rm -f "$CONTAINER_NAME" >/dev/null 2>&1 || true
    log "Removed container '$CONTAINER_NAME'"
    return 0
  fi
  local ans
  read -r -p "Stop and remove the Redpanda container? [Y/n]: " ans
  case "${ans:-Y}" in
    [Yy]*) docker rm -f "$CONTAINER_NAME" >/dev/null 2>&1 || true; log "Removed container '$CONTAINER_NAME'" ;;
    *) log "Leaving container '$CONTAINER_NAME' running. Remove it with: docker rm -f $CONTAINER_NAME" ;;
  esac
}

gen_workspace() {
  log "Generating example schema + seed.yaml..."
  cat > "$TMPDIR_PATH/order.json" <<'EOF'
{"id": 1, "customerId": "c-1", "amount": 100.0, "currency": "TRY", "status": "NEW", "createdAt": "2024-01-01T00:00:00Z"}
EOF
  cat > "$TMPDIR_PATH/seed.yaml" <<EOF
broker:
  brokers: ["localhost:${PORT}"]
topics:
  - name: ${TOPIC}
    format: json
    schema: ${TMPDIR_PATH}/order.json
    create: true
    partitions: 1
    count: ${COUNT}
    key: "{{ .customerId }}"
    fields:
      status:   { oneof: ["NEW", "PAID", "SHIPPED"] }
      amount:   { faker: price, min: 10, max: 5000 }
      currency: { const: "TRY" }
EOF
}

run_seed() {
  log "Seeding $COUNT message(s) into topic '$TOPIC'..."
  "$TMPDIR_PATH/kseed" seed "$TMPDIR_PATH/seed.yaml"
}

read_back() {
  log "Reading back up to 5 messages from '$TOPIC'..."
  local out
  out="$(docker exec "$CONTAINER_NAME" rpk topic consume "$TOPIC" --offset start --num 5 2>/dev/null || true)"
  printf '%s\n' "$out"
  [ -n "$out" ]
}

main() {
  parse_args "$@"
  cd "$(dirname "$0")/.."
  require_docker
  require_go
  TMPDIR_PATH="$(mktemp -d)"
  trap 'SIGNALED=1; exit 130' INT TERM
  trap cleanup EXIT
  build_kseed
  prompt_inputs
  ensure_no_conflict
  start_redpanda
  wait_ready
  gen_workspace
  run_seed
  if read_back; then
    ok "Local test passed — produced $COUNT message(s) and read some back from '$TOPIC'"
  else
    err "Local test FAILED — no messages were read back from '$TOPIC'"
    exit 1
  fi
}

main "$@"
