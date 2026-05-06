#!/usr/bin/env bash
# ----------------------------------------------------------------------------
# shadow-sweep.sh — orchestrates the Phase 7 shadow-parity sweep.
#
# Brings up:
#   1. managed-nosql-store (primary) on PRIMARY_PORT (default 8100)
#   2. amazon/dynamodb-local (shadow) on SHADOW_PORT (default 8101) via Docker
#
# Then runs each consumer-workload runner sequentially against both endpoints.
# Shadow runners write JSONL divergence logs and a markdown summary to ./logs/.
#
# ─── Quick usage ────────────────────────────────────────────────────────────
#   # 5-minute recon (default DURATION=300):
#   ./scripts/shadow-sweep.sh
#
#   # 24-hour sweep (one runner at a time, DURATION in seconds):
#   DURATION=86400 ./scripts/shadow-sweep.sh
#
#   # Run only a subset:
#   RUNNERS="websocket-gateway videonowandlater" ./scripts/shadow-sweep.sh
#
#   # Use already-running endpoints (skip docker / server bring-up):
#   SKIP_BRINGUP=1 PRIMARY_ENDPOINT=http://localhost:8100 \
#     SHADOW_ENDPOINT=http://localhost:8101 ./scripts/shadow-sweep.sh
#
# ─── Output ─────────────────────────────────────────────────────────────────
# All artifacts land under ./logs/<sweep-id>/ where <sweep-id> is the timestamp
# of the sweep:
#   logs/<sweep-id>/shadow-<runner>.jsonl          — one divergence per line
#   logs/<sweep-id>/shadow-<runner>-summary.md     — human-readable summary
#   logs/<sweep-id>/primary-server.log             — managed-nosql-store stdout
#   logs/<sweep-id>/shadow-server.log              — dynamodb-local stdout
#   logs/<sweep-id>/sweep.log                      — combined orchestrator log
#
# ─── Expected divergence rate ───────────────────────────────────────────────
# As of 2026-05-06 (recon run, parallel/shadow-recon @ initial commit):
#   * websocket-gateway: ~20.6% (mostly LastEvaluatedKey / ScannedCount /
#     UnprocessedItems metadata mismatches; not data corruption)
#   * vnl-ads:           ~19.8% (same shape, plus occasional GetItem returning
#     {} on shadow when primary has the item — suspected sharedDb timing)
#   * videonowandlater:  blocked — primary throws InternalServerError on
#     `if_not_exists(..) + :inc REMOVE #x` UpdateExpression. Tracked as bug.
#
# For the 24h gate, target divergence rate is < 0.01% per
# test/shadow/README.md. Today's recon is two orders of magnitude over that
# bar, so the 24h sweep should not be invoked until the metadata-parity bugs
# are resolved (LastEvaluatedKey emission, ScannedCount accounting,
# UnprocessedItems empty-map response, and the UpdateExpression crash).
#
# ─── Extending duration ─────────────────────────────────────────────────────
# DURATION is per-runner, in seconds. For a true 24h sweep you have two
# options:
#   (a) Sequential (this script today): set DURATION=86400 and budget 3 days
#       (24h × 3 runners) — easiest to reason about, clean isolation.
#   (b) Parallel: launch each runner with `&` and `wait`. You'll need three
#       distinct PRIMARY tables (already true — runners use different table
#       names) and enough headroom on the primary process.
#
# To resume after crash: re-run with the same SWEEP_ID env var; logs append.
# ----------------------------------------------------------------------------

set -euo pipefail

# ── config ─────────────────────────────────────────────────────────────────
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
cd "$ROOT"

PRIMARY_PORT="${PRIMARY_PORT:-8100}"
SHADOW_PORT="${SHADOW_PORT:-8101}"
PRIMARY_HOST="${PRIMARY_HOST:-127.0.0.1}"
DURATION="${DURATION:-300}"               # seconds per runner (5 min default)
RUNNERS="${RUNNERS:-websocket-gateway videonowandlater vnl-ads}"
SKIP_BRINGUP="${SKIP_BRINGUP:-0}"
SWEEP_ID="${SWEEP_ID:-$(date +%Y%m%d-%H%M%S)}"
LOG_DIR="${LOG_DIR:-$ROOT/logs/$SWEEP_ID}"
SHADOW_CONTAINER="${SHADOW_CONTAINER:-shadow-ddblocal-$SWEEP_ID}"

mkdir -p "$LOG_DIR"
SWEEP_LOG="$LOG_DIR/sweep.log"

log() {
  printf '[%s] %s\n' "$(date -u +%H:%M:%S)" "$*" | tee -a "$SWEEP_LOG"
}

PRIMARY_ENDPOINT="${PRIMARY_ENDPOINT:-http://${PRIMARY_HOST}:${PRIMARY_PORT}}"
SHADOW_ENDPOINT="${SHADOW_ENDPOINT:-http://localhost:${SHADOW_PORT}}"

PRIMARY_PID=""

cleanup() {
  log "tearing down..."
  if [[ -n "$PRIMARY_PID" ]] && kill -0 "$PRIMARY_PID" 2>/dev/null; then
    kill "$PRIMARY_PID" 2>/dev/null || true
    wait "$PRIMARY_PID" 2>/dev/null || true
  fi
  if [[ "$SKIP_BRINGUP" != "1" ]]; then
    docker stop "$SHADOW_CONTAINER" >/dev/null 2>&1 || true
    docker rm   "$SHADOW_CONTAINER" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT INT TERM

log "sweep id: $SWEEP_ID"
log "log dir:  $LOG_DIR"
log "duration: ${DURATION}s per runner"
log "runners:  $RUNNERS"

# ── bring up endpoints ─────────────────────────────────────────────────────
if [[ "$SKIP_BRINGUP" == "1" ]]; then
  log "SKIP_BRINGUP=1 — using PRIMARY_ENDPOINT=$PRIMARY_ENDPOINT, SHADOW_ENDPOINT=$SHADOW_ENDPOINT"
else
  log "starting managed-nosql-store on $PRIMARY_HOST:$PRIMARY_PORT..."
  PORT="$PRIMARY_PORT" HOST="$PRIMARY_HOST" \
    npx tsx src/main.ts \
    > "$LOG_DIR/primary-server.log" 2>&1 &
  PRIMARY_PID=$!
  log "  primary pid: $PRIMARY_PID"

  log "starting amazon/dynamodb-local on :$SHADOW_PORT (container: $SHADOW_CONTAINER)..."
  docker run -d --rm \
    --name "$SHADOW_CONTAINER" \
    -p "$SHADOW_PORT:8000" \
    amazon/dynamodb-local:latest \
    -jar DynamoDBLocal.jar -inMemory -sharedDb \
    > "$LOG_DIR/shadow-server.log" 2>&1

  # wait for both to accept requests
  log "waiting for endpoints to become ready..."
  for endpoint in "$PRIMARY_ENDPOINT" "$SHADOW_ENDPOINT"; do
    for attempt in $(seq 1 30); do
      if curl -fsS -o /dev/null -m 2 \
           -X POST "$endpoint/" \
           -H 'X-Amz-Target: DynamoDB_20120810.ListTables' \
           -H 'Content-Type: application/x-amz-json-1.0' \
           -d '{}' 2>/dev/null \
         || curl -sS -o /dev/null -m 2 \
              -X POST "$endpoint/" \
              -H 'X-Amz-Target: DynamoDB_20120810.ListTables' \
              -H 'Content-Type: application/x-amz-json-1.0' \
              -d '{}' 2>/dev/null; then
        # accept any response (including auth errors from dynamodb-local)
        log "  $endpoint ready"
        break
      fi
      sleep 1
      if [[ "$attempt" == "30" ]]; then
        log "ERROR: $endpoint never came up (30s)"
        exit 1
      fi
    done
  done
fi

# ── run shadow workloads ───────────────────────────────────────────────────
overall_status=0

for runner in $RUNNERS; do
  case "$runner" in
    websocket-gateway) script="test/shadow/run-websocket-gateway.ts"; tag="wsg" ;;
    videonowandlater)  script="test/shadow/run-videonowandlater.ts";  tag="vnl" ;;
    vnl-ads)           script="test/shadow/run-vnl-ads.ts";            tag="vnl-ads" ;;
    *) log "unknown runner: $runner"; continue ;;
  esac

  jsonl="$LOG_DIR/shadow-${tag}.jsonl"
  log "▶ running $runner (DURATION=${DURATION}s) -> $jsonl"

  set +e
  PRIMARY_ENDPOINT="$PRIMARY_ENDPOINT" \
  SHADOW_ENDPOINT="$SHADOW_ENDPOINT" \
  DURATION="$DURATION" \
  REPORT_PATH="$jsonl" \
    npx tsx "$script" 2>&1 | tee -a "$LOG_DIR/${tag}-runner.log"
  status=${PIPESTATUS[0]}
  set -e

  log "◀ $runner exited status=$status"
  [[ "$status" != "0" ]] && overall_status=1
done

log "sweep complete. logs at $LOG_DIR"
log "summary files:"
for f in "$LOG_DIR"/shadow-*-summary.md; do
  [[ -e "$f" ]] && log "  $f"
done

exit "$overall_status"
