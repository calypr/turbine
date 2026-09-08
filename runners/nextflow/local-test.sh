#!/usr/bin/env bash
#
# local-test.sh — Nextflow-specific thin wrapper over the shared
# "run a runner against a local Funnel TES server" harness.
#
# It defines the *runner contract* for Nextflow — the env the `nf-ga4gh`
# plugin needs, the workflow mount, and the result assertions — and then
# sources the shared harness (test/runner-test.sh), which launches a local
# Funnel TES server, runs this runner's image against it, and calls the
# contract back. All of the Funnel launching, workspace setup,
# network/bridge wiring, and lifecycle/cleanup live in the shared harness, so
# the next workflow runner only has to define its own contract and source it.
#
# Usage:
#   make runner-nextflow-local
#   # or directly:
#   bash runners/nextflow/local-test.sh
#
# Environment (all optional, sensible defaults):
#   RUNNER_IMAGE     Runner image to test (default quay.io/calypr/turbine-nextflow:local)
#   WORKFLOW_NAME    Value of the `name` pipeline parameter (default Turbine)
#   NF_GA4GH_VERSION Pin the nf-ga4gh plugin version (default: latest)
#   + the shared-harness env (RUNNER_TEST_WORKSPACE, FUNNEL_GET, FUNNEL_VERSION, …),
#     documented in test/runner-test.sh.
#
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TEST_DIR="${SCRIPT_DIR}/test"   # the Nextflow smoke pipeline lives here (test/main.nf)

# --- runner defaults ---------------------------------------------------------
RUNNER_IMAGE="${RUNNER_IMAGE:-quay.io/calypr/turbine-nextflow:local}"
WORKFLOW_URL="${WORKFLOW_URL:-/pipeline/main.nf}"
WORKFLOW_NAME="${WORKFLOW_NAME:-Turbine}"
NF_GA4GH_VERSION="${NF_GA4GH_VERSION:-}"

# --- runner contract for Nextflow -------------------------------------------
# The shared harness (test/runner-test.sh) calls these back, in this order:
#   runner_name → runner_check → runner_env → runner_mounts → runner_assert
# Shared state available here: RUNNER_ENV (assoc array), RUNNER_MOUNT_SPECS
# (array), SHARED_HOST, OUT_HOST, TES_ENDPOINT, RUNNER_OUT_CONTAINER.

runner_name() {
  printf 'nextflow\n'
}

runner_check() {
  if ! docker image inspect "$RUNNER_IMAGE" >/dev/null 2>&1; then
    die "Nextflow runner image not found: ${RUNNER_IMAGE}. Run 'make runner-nextflow-build' first."
  fi
}

# The env the nf-ga4gh plugin needs to find and drive the TES server.
# The harness has already populated RUNNER_ENV[TES_ENDPOINT]; add the rest.
runner_env() {
  RUNNER_ENV[WORKFLOW_URL]="$WORKFLOW_URL"
  RUNNER_ENV[WORKFLOW_NAME]="$WORKFLOW_NAME"
  RUNNER_ENV[WORKFLOW_PARAMS]="{\"name\": \"${WORKFLOW_NAME}\"}"
  # Identity mount: NXF_WORK is the REAL host path so the task workdir string
  # the runner submits via TES is one Funnel's local driver can bind-mount.
  RUNNER_ENV[NXF_WORK]="${SHARED_HOST}/nf"
  RUNNER_ENV[NXF_OUT]="${RUNNER_OUT_CONTAINER}"
  RUNNER_ENV[TES_POLL_INTERVAL]="5s"
  RUNNER_ENV[TES_TIMEOUT]="10"
  if [[ -n "${NF_GA4GH_VERSION}" ]]; then
    RUNNER_ENV[NF_GA4GH_VERSION]="${NF_GA4GH_VERSION}"
  fi
}

# Bind-mount the workflow directory read-only at /pipeline (WORKFLOW_URL).
runner_mounts() {
  RUNNER_MOUNT_SPECS+=("${TEST_DIR}:/pipeline:ro")
}

# The smoke pipeline (test/main.nf) must have produced upper.txt.
# $1 is the host-side output dir (OUT_HOST).
#
# NOTE: with the nf-ga4gh TES executor, emitted files are surfaced in the TES
# task WORK dir (SHARED_HOST), NOT gathered into the Nextflow --outdir — that is
# the GA4GH TES output model (the client reads outputs back from the task, not a
# local outdir dir). So search the work dir first, then the out dir as a
# fallback for runners/executors that do honor --outdir. trace.txt (--with-trace)
# is best-effort: not every executor writes it locally.
runner_assert() {
  local out="$1"
  local upper
  upper="$(find "$SHARED_HOST" "$out" -name 'upper.txt' -print -quit 2>/dev/null || true)"
  [[ -n "$upper" ]] || die "expected upper.txt (in work dir ${SHARED_HOST} or out dir ${out}), but it was not found"
  echo "=== upper.txt (${upper}) ==="
  cat "$upper"
  echo
  local trace
  trace="$(find "$SHARED_HOST" "$out" -name 'trace.txt' -print -quit 2>/dev/null || true)"
  if [[ -n "$trace" ]]; then
    echo "=== trace.txt (first 40 lines) ==="
    head -n 40 "$trace"
  fi
}

# --- hand off to the shared harness -----------------------------------------
# Last line of the wrapper: the harness prepares the workspace, launches
# Funnel, runs $RUNNER_IMAGE against it, and then calls runner_assert.
source "${SCRIPT_DIR}/../../test/runner-test.sh"
