#!/usr/bin/env bash
set -euo pipefail

# --- constants ---
# shellcheck disable=SC2034  # used in later tasks (container lifecycle)
CONTAINER_NAME="kseed-local-redpanda"
# shellcheck disable=SC2034  # used in later tasks (container lifecycle)
IMAGE="redpandadata/redpanda:latest"
DEFAULT_TOPIC="orders"
DEFAULT_COUNT="1000"
DEFAULT_PORT="9092"
# shellcheck disable=SC2034  # used in later tasks (container health check)
READY_TIMEOUT=60   # seconds to wait for Redpanda health

# --- state (set later) ---
ASSUME_YES=0
# shellcheck disable=SC2034  # used in later tasks (container teardown)
KEEP=0
# shellcheck disable=SC2034  # used in later tasks (container teardown)
FORCE_RM=0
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
    # shellcheck disable=SC2034  # KEEP/FORCE_RM used in later tasks (container teardown)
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
  read -r -p "Topic name [$DEFAULT_TOPIC]: " ans;     TOPIC="${ans:-$DEFAULT_TOPIC}"
  read -r -p "Message count [$DEFAULT_COUNT]: " ans;  COUNT="${ans:-$DEFAULT_COUNT}"
  read -r -p "Host Kafka port [$DEFAULT_PORT]: " ans; PORT="${ans:-$DEFAULT_PORT}"
}

main() {
  parse_args "$@"
  cd "$(dirname "$0")/.."
  require_docker
  require_go
  TMPDIR_PATH="$(mktemp -d)"
  trap 'rm -rf "$TMPDIR_PATH"' EXIT
  build_kseed
  prompt_inputs
  log "Inputs: topic=$TOPIC count=$COUNT port=$PORT"
}

main "$@"
