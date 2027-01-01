#!/usr/bin/env bash
set -euo pipefail

MODE="${BILI_NODE_MODE:-daemon}"
ACCOUNTS="${BILI_ACCOUNTS:-auto}"
ACCOUNTS_ROOT="${BILI_ACCOUNTS_ROOT:-/etc/opl/accounts}"
STATE_DIR="${BILI_OPS_STATE_DIR:-/var/lib/bilibili-steward}"
STAGE_DIR="${BILI_OPS_STAGE_DIR:-/tmp/bili-stage}"
BILIUP_BIN="${BILI_OPS_BILIUP_BIN:-/usr/local/bin/biliup}"
WORKER_NODE="${BILI_WORKER_NODE:-pub-bili-docker}"
ALLOWED_HOURS="${BILI_ALLOWED_HOURS_CST:-9-22}"
MIN_INTERVAL="${BILI_MIN_INTERVAL_MIN:-25}"
POLL_INTERVAL="${BILI_POLL_INTERVAL_SEC:-60}"

export LANG="${LANG:-C.UTF-8}"
export LC_ALL="${LC_ALL:-C.UTF-8}"
export BILI_OPS_STAGE_DIR="${STAGE_DIR}"

mkdir -p "${STATE_DIR}" "${BILI_OPS_COOKIES_DIR:-${STATE_DIR}/cookies}" "${STAGE_DIR}"

COMMON_ARGS=(
  --provider matrix-http
  --accounts "${ACCOUNTS}"
  --accounts-root "${ACCOUNTS_ROOT}"
  --state-dir "${STATE_DIR}"
  --biliup-bin "${BILIUP_BIN}"
  --worker-node "${WORKER_NODE}"
  --allowed-hours-cst "${ALLOWED_HOURS}"
  --min-interval-min "${MIN_INTERVAL}"
)

case "${MODE}" in
  daemon)
    echo "[bili-node] starting bili-ops daemon (accounts=${ACCOUNTS}, worker=${WORKER_NODE}, stage=${STAGE_DIR})" >&2
    exec bili-ops daemon "${COMMON_ARGS[@]}" --poll-interval-sec "${POLL_INTERVAL}" "$@"
    ;;
  dry-run)
    echo "[bili-node] running bili-ops publish-once --dry-run (accounts=${ACCOUNTS})" >&2
    exec bili-ops publish-once "${COMMON_ARGS[@]}" --dry-run "$@"
    ;;
  status)
    exec bili-ops status "${COMMON_ARGS[@]}" "$@"
    ;;
  plan)
    exec bili-ops plan "${COMMON_ARGS[@]}" "$@"
    ;;
  idle)
    echo "[bili-node] ready in idle mode (state=${STATE_DIR})" >&2
    while true; do
      sleep 3600 &
      wait $! || break
    done
    ;;
  *)
    echo "[bili-node] unsupported BILI_NODE_MODE=${MODE}" >&2
    exit 2
    ;;
esac
