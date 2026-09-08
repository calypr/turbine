#!/usr/bin/env bash
# =============================================================================
# runner-test.sh — SHARED runner-against-Funnel harness
#
# Runner-agnostic end-to-end test core used by every Turbine workflow runner.
# It starts a local Funnel TES server, runs a RUNNER image against that Funnel
# (the runner dispatches its work as TES tasks back to Funnel), and lets the
# runner assert on the outputs. This is the centralized framework shared across
# runners (e.g. Nextflow, and future engines) so the Funnel-launching + runner-
# launching machinery is written exactly once.
#
# HOW IT IS USED
# -------------
# A thin, runner-specific wrapper script (e.g. runners/nextflow/local-test.sh)
# defines a small "runner contract" (a few shell functions) and then sources
# this file. This file runs the full lifecycle and calls back into those
# functions at the runner-specific points. Nothing in this file is runner-
# specific: every runner-specific decision is delegated to the contract.
#
# RUNNER CONTRACT (defined by the wrapper, in the same shell)
# ------------------------------------------------------------
#   runner_name      (optional)  Print a short display name (default: "runner").
#   runner_check     (optional)  Validate the runner image / prerequisites.
#   runner_env       (REQUIRED)  Populate the shared associative array
#                                RUNNER_ENV with container env vars (KEY=VAL)
#                                the runner needs (its workflow URL, params,
#                                work/output locations, etc.).
#   runner_mounts    (optional)  Append extra bind mounts to RUNNER_MOUNT_SPECS.
#                                Each element is the FULL value for a `docker`
#                                `-v` flag, e.g. "/abs/pipeline:/pipeline:ro".
#   RUNNER_OUT_CONTAINER (var)   Container path for the output dir
#                                (default /nf-out); the harness binds OUT_HOST
#                                to it. Set from the contract if a runner needs
#                                a different in-container path.
#   runner_pre_run   (optional)  Any last-moment prep before `docker run`.
#   runner_assert    (REQUIRED)  Assert on the outputs; receive $OUT_HOST (the
#                                host path bound to the runner's output dir).
#
# SHARED STATE AVAILABLE TO THE CONTRACT
# --------------------------------------
#   RUNNER_ENV           associative array  runner's container env vars
#   RUNNER_MOUNT_SPECS   indexed array      extra bind mounts ("host:container")
#   TES_ENDPOINT         the Funnel URL as the runner should reach it
#   SHARED_HOST          real host path shared with the runner + Funnel
#   OUT_HOST             host path bound to the runner's output dir
#
# ENV OVERRIDES (all optional; see the "local end-to-end test" docs)
#   FUNNEL_GET           fetch|build
#   FUNNEL_VERSION       release tag to fetch
#   RUNNER_IMAGE         the runner image to execute (set by the wrapper)
#   RUNNER_TEST_WORKSPACE  per-run scratch dir (default <repo>/.runner-test)
#   FUNNEL_WORKDIR       Funnel install dir (default <repo>/.funnel); the binary is
#                        fetched ONCE here and reused across runs (no re-download)
#   RUNNER_USER          uid:gid to run the runner as (default: the host user)
#   S3_ENABLED           Enable the local S3 (S2) backend for Funnel (default 1);
#                        set 0 to run a pure local-storage harness.
#   S2_PORT/S2_USER/S2_PASSWORD/S2_BUCKET/S2_REPO/S2_COMMIT
#                        Local S3 (S2) server settings (default: kellrott/s2 pinned
#                        to the minio-go SigV4 fix; see test/s2.sh).
# =============================================================================
set -euo pipefail

# --- shared framework locations (this file lives in <repo>/test) ------------
# The native Funnel binary is managed by the sibling funnel.sh / `make funnel`.
FRAMEWORK_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# Repo root = one level up from <repo>/test. Deriving the install location from
# the script's own position (not $PWD / $TMPDIR) keeps it consistent no matter
# where the test is launched from, so the Funnel binary is fetched ONCE into a
# stable <repo>/.funnel dir and reused — instead of being re-downloaded into a
# throwaway tmp dir every run.
REPO_ROOT="$(cd "${FRAMEWORK_DIR}/.." && pwd)"
FUNNEL_SCRIPT="${FRAMEWORK_DIR}/funnel.sh"
RUNNER_NAME="${RUNNER_NAME:-runner}"

# --- runner-agnostic defaults ----------------------------------------------
# Funnel always runs as a HOST process (native). No Funnel container, no
#   docker-socket mount => no docker-in-docker. Funnel's local driver still
#   uses the host `docker` CLI to run step containers (normal host docker).
# Where the native Funnel binary lives (managed by funnel.sh / `make funnel`).
# Default: a consistent, gitignored subdir of the repo (<repo>/.funnel) so the
# binary is downloaded once and reused across runs (override with FUNNEL_WORKDIR).
FUNNEL_WORKDIR="${FUNNEL_WORKDIR:-${REPO_ROOT}/.funnel}"
FUNNEL_BIN="${FUNNEL_BIN:-${FUNNEL_WORKDIR}/bin/funnel}"
FUNNEL_GET="${FUNNEL_GET:-fetch}"
FUNNEL_VERSION="${FUNNEL_VERSION:-v0.11.14}"
FUNNEL_PID=""
S2_STARTED=""   # set when THIS harness brings S2 up (so cleanup can stop it)

# --- local S3 (S2) backend ---------------------------------------------------
# The runner harness connects Funnel to a local S3 server (S2) by default so a
# runner's `s3://` inputs/outputs can be exercised without real AWS. S2 is a
# HOST process started alongside Funnel (managed by the sibling s2.sh). Crucially
# only Funnel (the host process) talks S3: the runner container merely declares
# `s3://` URLs in the TES tasks it submits, so the runner never needs to reach
# S2 directly. Set S3_ENABLED=0 to run a pure local-storage harness as before.
S3_ENABLED="${S3_ENABLED:-1}"
S2_PORT="${S2_PORT:-9000}"
S2_USER="${S2_USER:-s2user}"
S2_PASSWORD="${S2_PASSWORD:-s2pass}"
S2_BUCKET="${S2_BUCKET:-funnel}"
S2_WORKDIR="${S2_WORKDIR:-${REPO_ROOT}/.s2}"
S2_REPO="${S2_REPO:-https://github.com/kellrott/s2}"
S2_COMMIT="${S2_COMMIT:-5be530006e81201bb6bbebe5fccf5aa5ddb65ddf}"
S2_BIN="${S2_BIN:-${S2_WORKDIR}/bin/s2-server}"
S2_ROOT="${S2_ROOT:-${S2_WORKDIR}/data}"
S2_SRC="${S2_SRC:-${S2_WORKDIR}/src}"
S2_BUILD="${S2_BUILD:-}"
# Where Funnel (host) reaches S2: host loopback by default.
S3_ENDPOINT_HOST="${S3_ENDPOINT_HOST:-127.0.0.1}"
S2_SCRIPT="${S2_SCRIPT:-${FRAMEWORK_DIR}/s2.sh}"

# Run the S2 lifecycle script as a subprocess with a fixed environment, so
# start/stop/status calls always agree on where the instance lives.
s2_run() {
  S2_WORKDIR="${S2_WORKDIR}" S2_BIN="${S2_BIN}" S2_PORT="${S2_PORT}" \
  S2_USER="${S2_USER}" S2_PASSWORD="${S2_PASSWORD}" S2_BUCKET="${S2_BUCKET}" \
  S2_ROOT="${S2_ROOT}" S2_REPO="${S2_REPO}" S2_COMMIT="${S2_COMMIT}" \
  S2_SRC="${S2_SRC}" S2_BUILD="${S2_BUILD}" \
    bash "${S2_SCRIPT}" "$@"
}

# Per-run scratch dir (work/out dirs + the funnel config/log). Default is the
# same consistent gitignored subdir base (<repo>/.runner-test); a fresh run.*
# subdir is created inside it each run and removed by the *-clean targets.
RUNNER_TEST_WORKSPACE="${RUNNER_TEST_WORKSPACE:-${REPO_ROOT}/.runner-test}"
# Run the runner container as the HOST user so anything it drops on the shared
# bind-mount (its work dir, outputs) is owned by the same uid that runs the
# NATIVE Funnel host process. Otherwise Funnel cannot write task results back
# into the runner's root-owned work dir ("permission denied" on upload).
# Set RUNNER_USER=root:root (or any uid:gid) to override; empty = run as root.
RUNNER_USER="${RUNNER_USER:-$(id -u):$(id -g)}"

# Funnel runs natively and binds on the host loopback, so the runner (in a
# container) reaches the host via the docker bridge gateway, mapped to
# host.docker.internal (see the --add-host on the runner `docker run` below).
FUNNEL_HOSTNAME="host.docker.internal"
TES_ENDPOINT="http://${FUNNEL_HOSTNAME}:8000"

# Shared, runner-agnostic state. A fresh isolated dir per run is deliberate: a
# runner running as a different uid could leave files the next run cannot
# `rm -rf` on a shared fixed dir. A fresh dir per run also keeps the smoke test
# repeatable (no "up-to-date" short-circuits).
RUN_DIR=""

# RUNNER CONTRACT STATE (populated by the wrapper's runner_env / runner_mounts)
declare -A RUNNER_ENV=()
declare -a RUNNER_MOUNT_SPECS=()
# Container path for the runner's output dir (the harness binds OUT_HOST to it).
# A runner may override before sourcing completes by defining it in its contract.
RUNNER_OUT_CONTAINER="${RUNNER_OUT_CONTAINER:-/nf-out}"

log() { printf '\033[1;34m[runner-test]\033[0m %s\n' "$*"; }
die() { printf '\033[1;31m[runner-test] ERROR:\033[0m %s\n' "$*" >&2; exit 1; }

# --- contract presence ------------------------------------------------------
if ! command -v runner_env >/dev/null 2>&1; then
  die "no runner contract defined: source runner-test.sh AFTER defining runner_env() and runner_assert() (see the 'runner contract' block above)"
fi
if ! command -v runner_assert >/dev/null 2>&1; then
  die "no runner contract defined: runner_assert() is required"
fi
if ! command -v runner_name >/dev/null 2>&1; then
  runner_name() { echo "runner"; }
fi
RUNNER_NAME="$(runner_name)"

command -v docker >/dev/null 2>&1 || die "docker is not installed or not in PATH"
docker info >/dev/null 2>&1 || die "the docker daemon is not reachable; is it running?"

cleanup() {
  local rc=$?
  # Stop the native Funnel process if we started one.
  if [[ -n "${FUNNEL_PID}" ]]; then
    kill "${FUNNEL_PID}" >/dev/null 2>&1 || true
  fi
  # Stop the local S2 instance if THIS harness brought it up (leave a
  # user-managed instance running on the same port untouched).
  if [[ -n "${S2_STARTED:-}" ]]; then
    s2_run stop >/dev/null 2>&1 || true
  fi
  # Best-effort: the work dir may hold files owned by the runner's uid that the
  # caller cannot remove; a leftover here does not affect a subsequent (isolated)
  # run.
  [[ -n "$RUN_DIR" ]] && rm -rf "$RUN_DIR" 2>/dev/null || true
  exit "$rc"
}
trap cleanup EXIT

# --- runner prerequisite check (optional) -----------------------------------
if command -v runner_check >/dev/null 2>&1; then
  runner_check
fi

# --- prepare workspace ------------------------------------------------------
mkdir -p "$RUNNER_TEST_WORKSPACE"
RUN_DIR="$(mktemp -d "${RUNNER_TEST_WORKSPACE}/run.XXXXXX")"
SHARED_HOST="${RUN_DIR}/shared"   # bind-mounted at its REAL host path by both
OUT_HOST="${RUN_DIR}/out"         # bind-mounted to the runner's output dir
log "runner:      ${RUNNER_NAME}"
log "work dir:    ${RUN_DIR}"
log "TES endpoint (as seen by runner): ${TES_ENDPOINT}"
mkdir -p "$SHARED_HOST" "$OUT_HOST"

# --- Funnel (host process) --------------------------------------------------
command -v curl >/dev/null 2>&1 || die "curl is required for the Funnel readiness check"
# IDENTITY PATH: the runner (a container) bind-mounts SHARED_HOST at its REAL
# host path, and the runner's shared work dir points at SHARED_HOST/... Funnel
# runs on the host, so it reads that same host path directly; its local driver
# also runs `docker` on the host to bind-mount the task workdir. No Funnel
# container, no socket mount => no docker-in-docker.
if [[ ! -x "${FUNNEL_BIN}" ]]; then
  log "Funnel binary not found at ${FUNNEL_BIN}; fetching/building it"
  FUNNEL_WORKDIR="${FUNNEL_WORKDIR}" FUNNEL_BIN="${FUNNEL_BIN}" \
    FUNNEL_GET="${FUNNEL_GET}" FUNNEL_VERSION="${FUNNEL_VERSION}" \
    bash "${FUNNEL_SCRIPT}" ensure
fi
command -v docker >/dev/null 2>&1 \
  || die "the host 'docker' CLI is required (Funnel's local driver uses it to run step containers)"

# --- local S3 (S2): bring it up BEFORE Funnel (host process) -----------------
# S2 must be reachable before Funnel serves any `s3://` task I/O. Start it only
# if it isn't already running (reuse a pre-started instance on the same port).
if [[ "${S3_ENABLED}" == "1" ]]; then
  if ! s2_run status >/dev/null 2>&1; then
    log "starting local S3 (S2) on :${S2_PORT} for Funnel's S3 backend"
    s2_run start
    S2_STARTED=1
  else
    log "reusing S2 already running on :${S2_PORT}"
  fi
fi

mkdir -p "${SHARED_HOST}/funnel"
{
cat <<YAML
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

# --- local S3 (S2) backend ---------------------------------------------------
# Funnel's AmazonS3 backend is enabled by default and claims `s3://` even with
# empty creds, so it collides with our GenericS3 endpoint ("request supported by
# multiple backends"). Disable it, then add a GenericS3 backend at local S2. Only
# Funnel (host) talks S3; the runner merely declares s3:// URLs in TES tasks.
if [[ "${S3_ENABLED}" == "1" ]]; then
  cat <<YAML

AmazonS3:
  Disabled: true

GenericS3:
  - Disabled: false
    Endpoint: "${S3_ENDPOINT_HOST}:${S2_PORT}"
    Key: "${S2_USER}"
    Secret: "${S2_PASSWORD}"
YAML
fi
} > "${RUNNER_TEST_WORKSPACE}/funnel.config.yaml"

log "starting Funnel (host process) on 127.0.0.1:8000"
"${FUNNEL_BIN}" server run --config "${RUNNER_TEST_WORKSPACE}/funnel.config.yaml" \
  >"${RUNNER_TEST_WORKSPACE}/funnel.native.log" 2>&1 &
FUNNEL_PID=$!

log "waiting for Funnel to become ready at 127.0.0.1:8000"
for i in $(seq 1 60); do
  if curl -fsS "http://127.0.0.1:8000/ga4gh/tes/v1/service-info" >/dev/null 2>&1; then
    break
  fi
  if ! kill -0 "${FUNNEL_PID}" >/dev/null 2>&1; then
    tail -n 80 "${RUNNER_TEST_WORKSPACE}/funnel.native.log" 2>/dev/null || true
    die "Funnel process exited before becoming ready"
  fi
  sleep 1
done
curl -fsS "http://127.0.0.1:8000/ga4gh/tes/v1/service-info" >/dev/null 2>&1 \
  || { tail -n 80 "${RUNNER_TEST_WORKSPACE}/funnel.native.log" 2>/dev/null || true; die "Funnel did not become ready in time"; }
log "Funnel is ready"

# --- collect runner env + extra mounts (contract) ---------------------------
RUNNER_ENV[TES_ENDPOINT]="$TES_ENDPOINT"   # every runner here is TES-based
runner_env
if command -v runner_mounts >/dev/null 2>&1; then
  runner_mounts
fi
if command -v runner_pre_run >/dev/null 2>&1; then
  runner_pre_run
fi

# --- build the docker run arguments -----------------------------------------
log "running ${RUNNER_NAME} runner against a local Funnel TES server"
ENV_ARGS=()
for k in "${!RUNNER_ENV[@]}"; do
  ENV_ARGS+=(-e "${k}=${RUNNER_ENV[$k]}")
done
# Extra bind mounts supplied by the runner (each is the full value for `-v`).
MOUNT_ARGS=()
for spec in "${RUNNER_MOUNT_SPECS[@]}"; do
  MOUNT_ARGS+=(-v "${spec}")
done
# Run as the host user (default) so Funnel can write task results back; empty
# RUNNER_USER runs the container as the image default (root).
USER_ARGS=()
if [[ -n "${RUNNER_USER}" ]]; then
  USER_ARGS=(--user "${RUNNER_USER}")
fi
log "  env:    ${#RUNNER_ENV[@]} variable(s)"
log "  mounts: ${#RUNNER_MOUNT_SPECS[@]} extra bind mount(s) + shared/out"
log "  user:   ${RUNNER_USER:-<image default>}"

# The two "always" mounts: the shared work dir (identity, real host path) and
# the output dir (bound to the runner's container-side out dir, which the
# runner picks via the RUNNER_OUT_CONTAINER env var, default /nf-out).
RC=0
# The runner container must reach Funnel on the host loopback. On Linux, map
# host.docker.internal to the docker bridge gateway IP so the container can
# reach the host's 127.0.0.1:8000.
BRIDGE_GW="$(docker network inspect bridge --format '{{range .IPAM.Config}}{{.Gateway}}{{end}}' 2>/dev/null || true)"
ADD_HOST_ARGS=()
if [[ -n "${BRIDGE_GW}" ]]; then
  ADD_HOST_ARGS=(--add-host "host.docker.internal:${BRIDGE_GW}")
  log "  mapping host.docker.internal -> ${BRIDGE_GW} (host gateway)"
else
  log "  WARNING: could not resolve the docker bridge gateway; host.docker.internal may be unavailable"
fi
docker run --rm --name "turbine-runner-${RUNNER_NAME}-test" \
  "${ADD_HOST_ARGS[@]}" \
  "${USER_ARGS[@]}" \
  -v "${SHARED_HOST}:${SHARED_HOST}" \
  -v "${OUT_HOST}:${RUNNER_OUT_CONTAINER}" \
  "${MOUNT_ARGS[@]}" \
  "${ENV_ARGS[@]}" \
  "$RUNNER_IMAGE" || RC=$?

# --- assert results (contract) ----------------------------------------------
if [[ $RC -ne 0 ]]; then
  echo
  log "runner exited with code ${RC}"
  log "--- ${OUT_HOST} contents ---"
  find "$OUT_HOST" -maxdepth 3 -print 2>/dev/null || true
  exit "$RC"
fi

echo
runner_assert "$OUT_HOST"
log "PASS: ${RUNNER_NAME} completed via TES (Funnel)"
