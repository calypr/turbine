#!/usr/bin/env bash
# =============================================================================
# local-test.sh
#
# End-to-end smoke test for the Turbine echo runner image.
#
# Unlike the Nextflow runner test, the echo runner does NOT talk to a TES/Funnel
# backend. It is a single, dependency-free task, so this test runs the image
# DIRECTLY with `docker run` and asserts that:
#   * the runner exits 0,
#   * the echoed-inputs JSON lands in the output dir, and
#   * the echoed inputs round-trip the values we sent in.
#
# This exercises exactly the plumbing a real client/API test wants: submit a
# run, get a run id, read back outputs -- minus a real workflow engine.
#
# Env overrides (all optional):
#   RUNNER_IMAGE     (default quay.io/calypr/turbine-echo:local)
#   TEST_WORKSPACE   (default ${TMPDIR:-/tmp}/turbine-echo-test)
#   WORKFLOW_PARAMS  (default a small JSON object)
#   ECHO_EXIT        (default 0; override to test the failure path)
# =============================================================================
set -euo pipefail

RUNNER_IMAGE="${RUNNER_IMAGE:-quay.io/calypr/turbine-echo:local}"
TEST_WORKSPACE="${TEST_WORKSPACE:-${TMPDIR:-/tmp}/turbine-echo-test}"

log() { printf '\033[1;34m[local-test]\033[0m %s\n' "$*"; }
die() { printf '\033[1;31m[local-test] ERROR:\033[0m %s\n' "$*" >&2; exit 1; }

command -v docker >/dev/null 2>&1 || die "docker is not installed or not in PATH"
docker info >/dev/null 2>&1 || die "the docker daemon is not reachable; is it running?"
docker image inspect "$RUNNER_IMAGE" >/dev/null 2>&1 \
   || die "runner image ${RUNNER_IMAGE} not found (run 'make runner-echo' first)"

# Each run uses an isolated output dir so the assertion never sees a stale file.
OUT_HOST="${TEST_WORKSPACE}/out-$$"
mkdir -p "$OUT_HOST"

cleanup() {
  local rc=$?
  rm -rf "$OUT_HOST" 2>/dev/null || true
  exit "$rc"
}
trap cleanup EXIT

WF_PARAMS="${WORKFLOW_PARAMS:-{\"greeting\": \"hello\", \"n\": 3}}"
ECHO_EXIT="${ECHO_EXIT:-0}"

log "running echo runner (${RUNNER_IMAGE})"
log "  output dir: ${OUT_HOST}"
log "  params    : ${WF_PARAMS}"
RC=0
docker run --rm \
   -v "${OUT_HOST}:/echo-out" \
   -e WORKFLOW_TYPE="WDL" \
   -e WORKFLOW_TYPE_VERSION="1.1" \
   -e WORKFLOW_URL="https://example.test/echo.wdl" \
   -e WORKFLOW_ENGINE="echo" \
   -e WORKFLOW_PARAMS="$WF_PARAMS" \
   -e WORKFLOW_ENGINE_PARAMETERS='{"retries": "1"}' \
   -e TAGS='{"team": "qa"}' \
   -e ECHO_FILE="echo-input.json" \
   -e ECHO_EXIT="$ECHO_EXIT" \
   "$RUNNER_IMAGE" || RC=$?

ECHO_FILE="${OUT_HOST}/echo-input.json"

# --- assert results ---------------------------------------------------------
if [[ "$ECHO_EXIT" != "0" ]]; then
  # Failure-path test: the runner must propagate the configured non-zero code
   # and the echoed file must still be written.
  [[ $RC -eq 0 ]] && die "expected exit ${ECHO_EXIT}, got 0"
  [[ $RC -eq $ECHO_EXIT ]] || die "expected exit ${ECHO_EXIT}, got ${RC}"
  [[ -f "$ECHO_FILE" ]] || die "expected echo-input.json even on failure, but it was not found"
  log "PASS: runner propagated exit ${ECHO_EXIT} and wrote the echoed inputs"
  exit 0
fi

if [[ $RC -ne 0 ]]; then
  echo "--- runner exit code: ${RC} ---"
  exit "$RC"
fi

[[ -f "$ECHO_FILE" ]] || die "expected echo-input.json in output dir, but it was not found"

echo "=== echo-input.json ==="
cat "$ECHO_FILE"
echo

# Assert the inputs round-tripped. Prefer jq; fall back to grep if unavailable.
if command -v jq >/dev/null 2>&1; then
  got_wf_type="$(jq -r '.workflow_type' "$ECHO_FILE")"
  got_wf_url="$(jq -r '.workflow_url' "$ECHO_FILE")"
  got_engine="$(jq -r '.workflow_engine' "$ECHO_FILE")"
  got_param="$(jq -r '.workflow_params.greeting' "$ECHO_FILE")"
  [[ "$got_wf_type" == "WDL" ]]        || die "workflow_type round-trip failed: got '$got_wf_type'"
  [[ "$got_wf_url" == "https://example.test/echo.wdl" ]] || die "workflow_url round-trip failed: got '$got_wf_url'"
  [[ "$got_engine" == "echo" ]]       || die "workflow_engine round-trip failed: got '$got_engine'"
  [[ "$got_param" == "hello" ]]       || die "workflow_params.greeting round-trip failed: got '$got_param'"
else
  grep -q '"workflow_type"[[:space:]]*:[[:space:]]*"WDL"' "$ECHO_FILE" \
     || die "workflow_type not echoed correctly"
  grep -q 'hello' "$ECHO_FILE" || die "workflow_params not echoed correctly"
fi

log "PASS: echo runner round-tripped all inputs and exited 0"
