# kseed Local Demo Script Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A single bash script `scripts/local-demo.sh` that spins up Redpanda in Docker, seeds JSON data with a freshly-built `kseed`, reads messages back with `rpk`, and cleans up — proving the project works end-to-end locally.

**Architecture:** One self-contained bash script (`set -euo pipefail`) built from small functions assembled into `main()`. It builds the `kseed` binary from source, runs a single-container Redpanda (`dev-container` mode), generates a temp `seed.yaml` + example JSON schema, runs `kseed seed`, then `docker exec … rpk topic consume` to verify. A `trap`-based cleanup removes the container (per `-y`/`--keep`/`--rm` policy) and temp dir on any exit.

**Tech Stack:** Bash, Docker, Redpanda (`redpandadata/redpanda:latest`) + its built-in `rpk`, Go (to build kseed). Static checks via `shellcheck` + `bash -n`; the real test is an end-to-end run (Docker required).

---

## Verification model (no unit tests)

This is a Docker-dependent shell script; it has no unit tests. Each task is verified by:
1. `bash -n scripts/local-demo.sh` — syntax check (must print nothing, exit 0).
2. `shellcheck scripts/local-demo.sh` — static analysis, must be clean. If shellcheck is not installed: on macOS `brew install shellcheck`; otherwise skip with a note (do NOT suppress findings).
3. Targeted behavior checks that don't need Docker where possible (e.g. `-h`, unknown-flag).
4. Final tasks: a real end-to-end run (Docker required) — the actual proof.

The script must remain runnable/committable after every task (intermediate `main()` versions stop early but exit cleanly).

---

## File Structure

- **Create** `scripts/local-demo.sh` — the entire deliverable; one focused script. Built across Tasks 1–3.
- **Modify** `README.md` — add a short "Local demo (Docker)" section (Task 4).

The script is organized as small single-purpose functions (`usage`, `parse_args`, `require_docker`, `require_go`, `build_kseed`, `prompt_inputs`, `ensure_no_conflict`, `start_redpanda`, `wait_ready`, `gen_workspace`, `run_seed`, `read_back`, `cleanup`) wired together by `main()`. Globals are UPPER_CASE constants/state set before use.

---

## Task 1: Script skeleton — args, helpers, preflight, build, prompts

**Files:**
- Create: `scripts/local-demo.sh`

- [ ] **Step 1: Create the script with the skeleton**

Create `scripts/local-demo.sh` with exactly this content:

```bash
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
```

- [ ] **Step 2: Make it executable**

Run: `chmod +x scripts/local-demo.sh`

- [ ] **Step 3: Syntax check**

Run: `bash -n scripts/local-demo.sh`
Expected: no output, exit 0.

- [ ] **Step 4: Install shellcheck if needed, then lint**

Run: `command -v shellcheck >/dev/null 2>&1 || brew install shellcheck`
Then: `shellcheck scripts/local-demo.sh`
Expected: no findings (clean). Fix any real issues in the script; do not add blanket `# shellcheck disable` to hide them.

- [ ] **Step 5: Behavior checks that don't need Docker**

Run: `./scripts/local-demo.sh -h`
Expected: prints the usage text and exits 0 (note: `parse_args` handles `-h` before any Docker check).

Run: `./scripts/local-demo.sh --bogus; echo "exit=$?"`
Expected: prints "Unknown option: --bogus" + usage to stderr, `exit=2`.

- [ ] **Step 6: Commit**

```bash
git add scripts/local-demo.sh
git commit -m "feat: local-demo script skeleton — args, preflight, build, prompts"
```

---

## Task 2: Container lifecycle — start, wait, conflict guard, cleanup

**Files:**
- Modify: `scripts/local-demo.sh`

- [ ] **Step 1: Add the lifecycle functions**

In `scripts/local-demo.sh`, add these four functions immediately AFTER `prompt_inputs` and BEFORE `main`:

```bash
ensure_no_conflict() {
  docker ps -a --format '{{.Names}}' | grep -qx "$CONTAINER_NAME" || return 0
  if [ "$ASSUME_YES" -eq 1 ] || [ "$FORCE_RM" -eq 1 ]; then
    docker rm -f "$CONTAINER_NAME" >/dev/null
    return 0
  fi
  local ans
  read -r -p "Container '$CONTAINER_NAME' already exists. Remove it? [Y/n]: " ans
  case "${ans:-Y}" in
    [Yy]*) docker rm -f "$CONTAINER_NAME" >/dev/null ;;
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
  if [ "$ASSUME_YES" -eq 1 ] || [ "$FORCE_RM" -eq 1 ]; then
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
```

- [ ] **Step 2: Wire them into `main` and switch the trap to `cleanup`**

Replace the entire `main` function with:

```bash
main() {
  parse_args "$@"
  cd "$(dirname "$0")/.."
  require_docker
  require_go
  TMPDIR_PATH="$(mktemp -d)"
  trap cleanup EXIT INT TERM
  build_kseed
  prompt_inputs
  ensure_no_conflict
  start_redpanda
  wait_ready
  log "Redpanda ready on localhost:$PORT"
}
```

- [ ] **Step 3: Syntax + lint**

Run: `bash -n scripts/local-demo.sh && shellcheck scripts/local-demo.sh`
Expected: no output / no findings. Fix any real shellcheck issues.

- [ ] **Step 4: Commit**

```bash
git add scripts/local-demo.sh
git commit -m "feat: local-demo container lifecycle — start, health-wait, trap cleanup"
```

---

## Task 3: Seed + read-back verification

**Files:**
- Modify: `scripts/local-demo.sh`

- [ ] **Step 1: Add the workspace/seed/read-back functions**

In `scripts/local-demo.sh`, add these three functions immediately AFTER `cleanup` and BEFORE `main`:

```bash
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
```

Note on the seed.yaml heredoc: the terminator `EOF` is unquoted so `${PORT}`, `${TOPIC}`, `${COUNT}`, `${TMPDIR_PATH}` expand, while the key template `{{ .customerId }}` has no `$` and stays literal. The `order.json` heredoc uses quoted `'EOF'` so its content is verbatim.

- [ ] **Step 2: Replace `main` with the final flow**

Replace the entire `main` function with:

```bash
main() {
  parse_args "$@"
  cd "$(dirname "$0")/.."
  require_docker
  require_go
  TMPDIR_PATH="$(mktemp -d)"
  trap cleanup EXIT INT TERM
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
```

- [ ] **Step 3: Syntax + lint**

Run: `bash -n scripts/local-demo.sh && shellcheck scripts/local-demo.sh`
Expected: no output / no findings.

- [ ] **Step 4: End-to-end run (Docker required) — the real test**

Run: `./scripts/local-demo.sh -y`
Expected sequence:
- "Building kseed from source..." → "✓ Built kseed"
- "Starting Redpanda … on localhost:9092 …"
- "Waiting for Redpanda to become healthy …" → "✓ Redpanda is healthy"
- "Seeding 1000 message(s) into topic 'orders'…" → kseed prints `✓ orders: 1000/1000 produced`
- "Reading back up to 5 messages from 'orders'…" → prints up to 5 JSON records
- "✓ Local test passed — produced 1000 message(s) and read some back from 'orders'"
- "▶ Removed container 'kseed-local-redpanda'" (because `-y` removes it)
- Final exit code 0: `echo "exit=$?"` → `exit=0`

If it fails, debug before committing. Confirm no leftover container: `docker ps -a --format '{{.Names}}' | grep kseed-local-redpanda` → no output.

- [ ] **Step 5: Commit**

```bash
git add scripts/local-demo.sh
git commit -m "feat: local-demo seed + rpk read-back verification"
```

---

## Task 4: README section + flag-variant verification

**Files:**
- Modify: `README.md`

- [ ] **Step 1: Add a Local demo section to the README**

In `README.md`, add this section immediately after the "## Quick start" section:

```markdown
## Local demo (Docker)

Try kseed end-to-end on your machine with no real broker. Requires Docker running.
The script builds kseed from source, starts a single-node Redpanda in Docker,
seeds JSON, reads a few messages back, then cleans up.

```bash
./scripts/local-demo.sh         # interactive: asks for topic/count/port (defaults provided)
./scripts/local-demo.sh -y      # no prompts, use defaults, remove the container at the end
./scripts/local-demo.sh --keep  # leave Redpanda running afterwards to poke at with rpk
```

While `--keep` is in effect, inspect the data with:

```bash
docker exec kseed-local-redpanda rpk topic consume orders --offset start --num 5
docker rm -f kseed-local-redpanda   # remove it when done
```
```

- [ ] **Step 2: Verify the README renders and the fenced block is intact**

Run: `sed -n '/## Local demo/,/docker rm -f/p' README.md`
Expected: the whole section prints, including both code fences.

- [ ] **Step 3: Verify the `--keep` flow (Docker required)**

Run: `./scripts/local-demo.sh -y --keep`
Expected: full pass output ending with "Leaving container 'kseed-local-redpanda' running…" and exit 0.
Then confirm it survived and data is there:
```bash
docker exec kseed-local-redpanda rpk topic consume orders --offset start --num 3
```
Expected: prints 3 records.
Then clean up manually: `docker rm -f kseed-local-redpanda`
Expected: prints the container name (removed).

- [ ] **Step 4: Verify interrupt cleanup (Docker required)**

Run `./scripts/local-demo.sh` and during the "Waiting for Redpanda…" phase press Ctrl+C.
Expected: the `trap` fires `cleanup`; with no `--keep`, it asks to remove (answer `y`) or, to test non-interactively, run `./scripts/local-demo.sh -y` and send SIGTERM. Confirm afterwards: `docker ps -a --format '{{.Names}}' | grep kseed-local-redpanda` → no output (container was cleaned up).

- [ ] **Step 5: Commit**

```bash
git add README.md
git commit -m "docs: README local demo (Docker) section"
```

---

## Final verification

- [ ] **Step 1: Static checks clean**

Run: `bash -n scripts/local-demo.sh && shellcheck scripts/local-demo.sh && echo OK`
Expected: `OK` (no findings).

- [ ] **Step 2: One clean end-to-end pass**

Run: `./scripts/local-demo.sh -y && echo "RESULT=$?"`
Expected: ends with "✓ Local test passed …", container removed, `RESULT=0`.

- [ ] **Step 3: No stray containers or temp dirs**

Run: `docker ps -a --format '{{.Names}}' | grep -c kseed-local-redpanda`
Expected: `0`.
