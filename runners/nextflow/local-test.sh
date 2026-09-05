#!/usr/bin/env bash
# =============================================================================
# local-test.sh
#
# End-to-end smoke test for the Turbine Nextflow runner image against a local
# Funnel TES server.
#
# Architecture exercised (per the Turbine design):
#
#   runner container (Nextflow)
#     -- POST /ga4gh/tes/v1/tasks (nf-ga4gh) --> Funnel (TES server)
#                                                     |  local compute backend
#                                                     v
#                                          `docker run quay.io/nextflow/bash`
#                                          (executes each Nextflow process step)
#
# The shared work directory is bind-mounted at the SAME (real host) path in the
# runner and the step containers so that Nextflow can read the outputs Funnel
# produces, as required by the nf-ga4gh docs ("Nextflow still needs to access
# the shared work directory used by your TES endpoint").
#
# Funnel runs in one of two modes (FUNNEL_MODE):
#   native (DEFAULT)  Run the Funnel binary as a HOST process. Avoids
#                     docker-in-docker: there is no Funnel container, so its
#                     local driver uses the host `docker` CLI directly to run
#                     step containers (normal host docker). The binary is
#                     fetched or built by funnel.sh (see `make funnel`).
#   docker (legacy)   Run Funnel as a container with the docker socket mounted.
#                     This is what causes docker-in-docker.
#
# Env overrides (all optional):
#   FUNNEL_MODE         native|docker (default native)
#   FUNNEL_IMAGE        (docker mode; default quay.io/ohsu-comp-bio/funnel:latest)
#   FUNNEL_GET          (native mode) fetch|build (default fetch)
#   RUNNER_IMAGE        (default quay.io/calypr/turbine-nextflow:local)
#   TEST_WORKSPACE      (default ${TMPDIR:-/tmp}/turbine-nf-test)
#   WORKFLOW_NAME       (default Turbine; injected via --params-file)
#   NF_GA4GH_VERSION    pin the nf-ga4gh plugin version (optional)
# =============================================================================
set -euo pipefail

# --- Funnel mode ------------------------------------------------------------
# native (DEFAULT): run the Funnel binary as a HOST process. No Funnel container,
#   no docker-socket mount => no docker-in-docker. Funnel's local driver still
#   uses the host `docker` CLI to run step containers (normal host docker).
# docker (legacy): run Funnel as a container with the docker socket mounted.
FUNNEL_MODE="${FUNNEL_MODE:-native}"

FUNNEL_IMAGE="${FUNNEL_IMAGE:-quay.io/ohsu-comp-bio/funnel:latest}"
RUNNER_IMAGE="${RUNNER_IMAGE:-quay.io/calypr/turbine-nextflow:local}"
TEST_WORKSPACE="${TEST_WORKSPACE:-${TMPDIR:-/tmp}/turbine-nf-test}"

# Where the native Funnel binary lives (managed by funnel.sh / `make funnel`).
FUNNEL_WORKDIR="${FUNNEL_WORKDIR:-${TMPDIR:-/tmp}/turbine-funnel}"
FUNNEL_BIN="${FUNNEL_BIN:-${FUNNEL_WORKDIR}/bin/funnel}"
FUNNEL_GET="${FUNNEL_GET:-fetch}"
FUNNEL_VERSION="${FUNNEL_VERSION:-v0.11.14}"
FUNNEL_SCRIPT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/funnel.sh"
FUNNEL_PID=""

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TEST_DIR="${REPO_ROOT}/runners/nextflow/test"

NET="turbine-nf-test"
FUNNEL_NAME="turbine-funnel-test"
# In docker mode the runner reaches Funnel over the test network alias "funnel".
# In native mode Funnel binds on the host loopback, so the runner (in a
# container) reaches the host via the docker bridge gateway, mapped to
# host.docker.internal (see --add-host on the runner docker run below).
if [[ "${FUNNEL_MODE}" == "native" ]]; then
  FUNNEL_HOSTNAME="host.docker.internal"
else
  FUNNEL_HOSTNAME="funnel"
fi
TES_ENDPOINT="http://${FUNNEL_HOSTNAME}:8000"

# Each run uses an isolated work dir under TEST_WORKSPACE (created below). This
# is deliberate: the runner writes as root, so files it drops on a bind-mount
# are root-owned and the next run could not `rm -rf` a shared fixed dir. A fresh
# dir per run also means Nextflow never sees a pre-existing work dir (which
# would let it skip "up-to-date" processes), keeping the smoke test repeatable.
RUN_DIR=""

log() { printf '\033[1;34m[local-test]\033[0m %s\n' "$*"; }
die() { printf '\033[1;31m[local-test] ERROR:\033[0m %s\n' "$*" >&2; exit 1; }

command -v docker >/dev/null 2>&1 || die "docker is not installed or not in PATH"
docker info >/dev/null 2>&1 || die "the docker daemon is not reachable; is it running?"
docker image inspect "$RUNNER_IMAGE" >/dev/null 2>&1 \
  || die "runner image ${RUNNER_IMAGE} not found (run 'make runner-nextflow' first)"

cleanup() {
  local rc=$?
  # Stop the native Funnel process if we started one.
  if [[ -n "${FUNNEL_PID}" ]]; then
    kill "${FUNNEL_PID}" >/dev/null 2>&1 || true
  fi
  docker rm -f "$FUNNEL_NAME" >/dev/null 2>&1 || true
  docker network rm "$NET" >/dev/null 2>&1 || true
  # Best-effort: the work dir may contain root-owned files the caller cannot
  # remove; a leftover here does not affect a subsequent (isolated) run.
  [[ -n "$RUN_DIR" ]] && rm -rf "$RUN_DIR" 2>/dev/null || true
  exit "$rc"
}
trap cleanup EXIT

# --- prepare workspace ------------------------------------------------------
mkdir -p "$TEST_WORKSPACE"
RUN_DIR="$(mktemp -d "${TEST_WORKSPACE}/run.XXXXXX")"
SHARED_HOST="${RUN_DIR}/shared"   # mounted at /shared in BOTH containers
OUT_HOST="${RUN_DIR}/out"         # mounted at /nf-out in the runner
log "work dir: ${RUN_DIR}"
mkdir -p "$SHARED_HOST" "$OUT_HOST"

# --- network ----------------------------------------------------------------
# Only needed in docker mode (runner talks to Funnel over the alias "funnel").
# In native mode the runner uses the host network and reaches Funnel on the
# host loopback directly.
if [[ "${FUNNEL_MODE}" == "docker" ]]; then
  docker network inspect "$NET" >/dev/null 2>&1 || docker network create "$NET" >/dev/null
fi

if [[ "${FUNNEL_MODE}" == "native" ]]; then
  # --- Funnel: NATIVE (host process) ----------------------------------------
  command -v curl >/dev/null 2>&1 || die "curl is required for the native mode readiness check"
  # IDENTITY PATH: the runner (a container) bind-mounts SHARED_HOST at its REAL
  # host path, and NXF_WORK points at SHARED_HOST/nf. Funnel runs on the host,
  # so it reads that same host path directly; its local driver also runs `docker`
  # on the host to bind-mount the task workdir. No Funnel container, no socket
  # mount => no docker-in-docker.
  if [[ ! -x "${FUNNEL_BIN}" ]]; then
    log "Funnel binary not found at ${FUNNEL_BIN}; fetching/building it"
    FUNNEL_WORKDIR="${FUNNEL_WORKDIR}" FUNNEL_BIN="${FUNNEL_BIN}" \
      FUNNEL_GET="${FUNNEL_GET}" FUNNEL_VERSION="${FUNNEL_VERSION}" \
      bash "${FUNNEL_SCRIPT}" ensure
  fi
  command -v docker >/dev/null 2>&1 \
    || die "native mode needs the host 'docker' CLI (Funnel's local driver uses it to run step containers)"

  mkdir -p "${SHARED_HOST}/funnel"
  cat > "${TEST_WORKSPACE}/funnel.config.yaml" <<YAML
Database: boltdb
Compute: local
EventWriters: [log]

BoltDB:
  Path: ${SHARED_HOST}/funnel.db

Server:
  HostName: 0.0.0.0
  HTTPPort: "8000"
  RPCPort: "9090"

Worker:
  WorkDir: ${SHARED_HOST}/funnel
  DriverCommand: docker

LocalStorage:
  AllowedDirs:
    - ${SHARED_HOST}
YAML

  log "starting Funnel NATIVELY (host process) on 127.0.0.1:8000 — no di-d"
  "${FUNNEL_BIN}" server run --config "${TEST_WORKSPACE}/funnel.config.yaml" \
    >"${TEST_WORKSPACE}/funnel.native.log" 2>&1 &
  FUNNEL_PID=$!

  log "waiting for Funnel to become ready at 127.0.0.1:8000"
  for i in $(seq 1 60); do
    if curl -fsS "http://127.0.0.1:8000/ga4gh/tes/v1/service-info" >/dev/null 2>&1; then
      break
    fi
    if ! kill -0 "${FUNNEL_PID}" >/dev/null 2>&1; then
      tail -n 80 "${TEST_WORKSPACE}/funnel.native.log" 2>/dev/null || true
      die "native Funnel process exited before becoming ready"
    fi
    sleep 1
  done
  curl -fsS "http://127.0.0.1:8000/ga4gh/tes/v1/service-info" >/dev/null 2>&1 \
    || { tail -n 80 "${TEST_WORKSPACE}/funnel.native.log" 2>/dev/null || true; die "native Funnel did not become ready in time"; }
  log "Funnel is ready"
else
  # --- Funnel: DOCKER (legacy, requires docker-in-docker) -------------------
  cat > "${TEST_WORKSPACE}/funnel.config.yaml" <<YAML
Database: boltdb
Compute: local
EventWriters: [log]

BoltDB:
  Path: ${SHARED_HOST}/funnel.db

Server:
  HostName: localhost
  HTTPPort: "8000"
  RPCPort: "9090"

Worker:
  WorkDir: ${SHARED_HOST}/funnel
  DriverCommand: docker

LocalStorage:
  AllowedDirs:
    - ${SHARED_HOST}
YAML

  log "starting Funnel in docker (${FUNNEL_IMAGE}) — legacy mode, uses docker socket"
  docker run -d --name "$FUNNEL_NAME" \
    --network "$NET" \
    --network-alias "$FUNNEL_HOSTNAME" \
    -p 8000:8000 \
    -v /var/run/docker.sock:/var/run/docker.sock \
    -v "${SHARED_HOST}:${SHARED_HOST}" \
    -v "${TEST_WORKSPACE}/funnel.config.yaml:/funnel.config.yaml:ro" \
    "$FUNNEL_IMAGE" server run --config /funnel.config.yaml \
    >/dev/null

  log "waiting for Funnel to become ready at ${TES_ENDPOINT}"
  for i in $(seq 1 60); do
    if curl -fsS "http://127.0.0.1:8000/ga4gh/tes/v1/service-info" >/dev/null 2>&1; then
      break
    fi
    if ! docker ps --format '{{.Names}}' | grep -qx "$FUNNEL_NAME"; then
      docker logs --tail 80 "$FUNNEL_NAME" || true
      die "Funnel container exited before becoming ready"
    fi
    sleep 1
  done
  curl -fsS "http://127.0.0.1:8000/ga4gh/tes/v1/service-info" >/dev/null 2>&1 \
    || { docker logs --tail 80 "$FUNNEL_NAME" || true; die "Funnel did not become ready in time"; }
  log "Funnel is ready"
fi

# --- run the Nextflow runner image ------------------------------------------
log "running Nextflow runner (${RUNNER_IMAGE}) against the smoke pipeline"
log "  workflow: ${TEST_DIR}/main.nf"
log "  TES endpoint (as seen by runner): ${TES_ENDPOINT}"
WF_NAME="${WORKFLOW_NAME:-Turbine}"
WF_PARAMS="${WORKFLOW_PARAMS:-$(printf '{"name": "%s"}' "$WF_NAME")}"
log "  params: ${WF_PARAMS}"
RC=0
# NXF_WORK is the REAL host path (identity mount) so that the task workdir
# string the runner submits via TES is a host path Funnel's local driver can
# bind-mount into each step container.
if [[ "${FUNNEL_MODE}" == "native" ]]; then
  # The runner container must reach the NATIVE Funnel on the host loopback.
  # On Linux, map host.docker.internal to the docker bridge gateway IP so the
  # container can reach the host's 127.0.0.1:8000.
  BRIDGE_GW="$(docker network inspect bridge --format '{{range .IPAM.Config}}{{.Gateway}}{{end}}' 2>/dev/null || true)"
  ADD_HOST_ARGS=()
  if [[ -n "${BRIDGE_GW}" ]]; then
    ADD_HOST_ARGS=(--add-host "host.docker.internal:${BRIDGE_GW}")
    log "  mapping host.docker.internal -> ${BRIDGE_GW} (host gateway)"
  else
    log "  WARNING: could not resolve the docker bridge gateway; host.docker.internal may be unavailable"
  fi
  docker run --rm --name turbine-runner-test \
    "${ADD_HOST_ARGS[@]}" \
    -v "${SHARED_HOST}:${SHARED_HOST}" \
    -v "${OUT_HOST}:/nf-out" \
    -v "${TEST_DIR}:/pipeline:ro" \
    -e TES_ENDPOINT="$TES_ENDPOINT" \
    -e WORKFLOW_URL="/pipeline/main.nf" \
    -e WORKFLOW_PARAMS="$WF_PARAMS" \
    -e NXF_WORK="${SHARED_HOST}/nf" \
    -e NXF_OUT="/nf-out" \
    -e TES_POLL_INTERVAL="5s" \
    -e TES_TIMEOUT="10" \
    ${NF_GA4GH_VERSION:+-e NF_GA4GH_VERSION="$NF_GA4GH_VERSION"} \
    "$RUNNER_IMAGE" || RC=$?
else
  docker run --rm --name turbine-runner-test \
    --network "$NET" \
    -v "${SHARED_HOST}:${SHARED_HOST}" \
    -v "${OUT_HOST}:/nf-out" \
    -v "${TEST_DIR}:/pipeline:ro" \
    -e TES_ENDPOINT="$TES_ENDPOINT" \
    -e WORKFLOW_URL="/pipeline/main.nf" \
    -e WORKFLOW_PARAMS="$WF_PARAMS" \
    -e NXF_WORK="${SHARED_HOST}/nf" \
    -e NXF_OUT="/nf-out" \
    -e TES_POLL_INTERVAL="5s" \
    -e TES_TIMEOUT="10" \
    ${NF_GA4GH_VERSION:+-e NF_GA4GH_VERSION="$NF_GA4GH_VERSION"} \
    "$RUNNER_IMAGE" || RC=$?
fi

# --- assert results ---------------------------------------------------------
echo
UPPER_FILE="$(find "$OUT_HOST" -name 'upper.txt' -print -quit 2>/dev/null || true)"
TRACE_FILE="$(find "$OUT_HOST" -name 'trace.txt' -print -quit 2>/dev/null || true)"

if [[ $RC -ne 0 ]]; then
  echo "--- runner exit code: ${RC} ---"
  echo "--- NXF_OUT contents ---"
  find "$OUT_HOST" -maxdepth 3 -print 2>/dev/null || true
  exit "$RC"
fi

[[ -n "$UPPER_FILE" ]] || die "expected upper.txt in NXF_OUT, but it was not found"
[[ -n "$TRACE_FILE" ]] || die "expected trace.txt in NXF_OUT, but it was not found"

echo "=== upper.txt ==="
cat "$UPPER_FILE"
echo
echo "=== trace.txt (first 40 lines) ==="
head -n 40 "$TRACE_FILE" || true
echo
log "PASS: smoke pipeline completed via Nextflow -> TES (Funnel) -> docker"
