#!/usr/bin/env bash
# =============================================================================
# funnel.sh
#
# Manage a NATIVE (non-docker) Funnel TES server for local testing.
#
# Funnel is a GA4GH Task Execution Service (TES) server used as the backend for
# testing task deployment. Running it natively (as a host process) instead of in
# a docker container avoids docker-in-docker:
#
#   * The old flow ran Funnel INSIDE a container and mounted the docker socket
#     so Funnel could spawn step containers -> docker-in-docker.
#   * Native flow: Funnel runs on the host. Its "local" compute driver still
#     shells out to the host `docker` CLI to run each step container, which is
#     normal host docker — not di-d.
#
# Subcommands:
#   fetch    Download a Funnel release binary into the working directory.
#   build    Build Funnel from source with Go and place it in the working dir.
#   ensure   Ensure a Funnel binary exists (fetch by default; build if FUNNEL_GET=build).
#   run      Start the Funnel server natively (foreground) with a local config.
#   status   Show whether the Funnel server is running, and on which port.
#   version  Print the version of the Funnel binary.
#   clean    Remove the working directory (binary, source, data, logs).
#
# Environment overrides:
#   FUNNEL_VERSION     Release tag to fetch (default v0.11.14).
#   FUNNEL_WORKDIR     Working directory (default <repo>/.funnel, derived from this
#                      script's repo root — a stable, gitignored subdir so the
#                      binary is fetched once and reused rather than re-downloaded).
#   FUNNEL_BIN         Path to the funnel binary (default ${FUNNEL_WORKDIR}/bin/funnel).
#   FUNNEL_GET         Where to get the binary: fetch|build (default fetch).
#   FUNNEL_HOST        Address the server binds to (default 127.0.0.1).
#   FUNNEL_HTTP_PORT   HTTP/TES port (default 8000).
#   FUNNEL_RPC_PORT    RPC/gRPC port (default 9090).
#   FUNNEL_ALLOWED_DIRS Whitespace-separated host dirs the server may access
#                       (default ${FUNNEL_WORKDIR}).
#
# Local S3 (S2) backend — Funnel is connected to a local S3 server by default so
# runners' `s3://` inputs/outputs work in local testing. Managed by the sibling
# test/s2.sh. Set S3_ENABLED=0 to opt out and run a pure local-storage Funnel.
#   S3_ENABLED         Enable the local S3 backend (default 1). 0 disables S3.
#   S2_PORT            S2 S3 API port (default 9000).
#   S2_USER            S2 access key (default "s2user").
#   S2_PASSWORD        S2 secret key (default "s2pass").
#   S2_BUCKET          S2 bucket (default "funnel").
#   S2_WORKDIR         S2 install dir (default <repo>/.s2).
#   S2_REPO / S2_COMMIT  S2 source to build (default: kellrott/s2 pinned to the
#                        minio-go SigV4 fix, upstream PR mojatter/s2#204).
# =============================================================================
set -euo pipefail

# Default install dir: a consistent, gitignored subdir of the repo (<repo>/.funnel).
# This script lives in <repo>/test, so the repo root is one level up. Using a
# stable location (not $TMPDIR) means the Funnel binary is downloaded ONCE and
# reused across runs instead of being re-fetched into a throwaway tmp dir.
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
FUNNEL_VERSION="${FUNNEL_VERSION:-v0.11.14}"
FUNNEL_WORKDIR="${FUNNEL_WORKDIR:-${REPO_ROOT}/.funnel}"
FUNNEL_BIN="${FUNNEL_BIN:-${FUNNEL_WORKDIR}/bin/funnel}"
FUNNEL_GET="${FUNNEL_GET:-fetch}"
FUNNEL_REPO="https://github.com/calypr/funnel"
FUNNEL_HOST="${FUNNEL_HOST:-127.0.0.1}"
FUNNEL_HTTP_PORT="${FUNNEL_HTTP_PORT:-8000}"
FUNNEL_RPC_PORT="${FUNNEL_RPC_PORT:-9090}"

# --- local S3 (S2) backend ---------------------------------------------------
# Funnel is connected to a local S3 server by default so workflow runners'
# `s3://` inputs/outputs work in local testing without a real AWS account. The
# S2 server lifecycle (build/start/stop) lives in the sibling s2.sh and is
# driven as a subprocess (see s2_run below). Set S3_ENABLED=0 to run a pure
# local-storage Funnel (no S3) as before.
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
S2_BUILD="${S2_BUILD:-}"
S2_SRC="${S2_SRC:-${S2_WORKDIR}/src}"
# Point Funnel at S2 on the host loopback (Funnel is a host process in this flow).
S3_ENDPOINT_HOST="${S3_ENDPOINT_HOST:-127.0.0.1}"
S2_SCRIPT="${S2_SCRIPT:-$(dirname "${BASH_SOURCE[0]}")/s2.sh}"

# Run the S2 lifecycle script as a subprocess (it is a self-contained tool, the
# same way the Makefile drives this script). A fixed environment is passed so
# the start/stop/status calls always agree on where the instance lives.
s2_run() {
  S2_WORKDIR="${S2_WORKDIR}" S2_BIN="${S2_BIN}" S2_PORT="${S2_PORT}" \
  S2_USER="${S2_USER}" S2_PASSWORD="${S2_PASSWORD}" S2_BUCKET="${S2_BUCKET}" \
  S2_ROOT="${S2_ROOT}" S2_REPO="${S2_REPO}" S2_COMMIT="${S2_COMMIT}" \
  S2_SRC="${S2_SRC}" S2_BUILD="${S2_BUILD}" \
    bash "${S2_SCRIPT}" "$@"
}

log() { printf '\033[1;34m[funnel]\033[0m %s\n' "$*"; }
die() { printf '\033[1;31m[funnel] ERROR:\033[0m %s\n' "$*" >&2; exit 1; }
need() { command -v "$1" >/dev/null 2>&1 || die "'$1' is required but not in PATH"; }

# Return 0 if something is listening on host:port, 1 otherwise. Uses bash's
# /dev/tcp (no external deps); wraps it in `timeout` when available so a
# black-holed port can't hang the status check.
port_open() {
  local host="$1" port="$2"
  if command -v timeout >/dev/null 2>&1; then
    timeout 3 bash -c "exec 3<>/dev/tcp/${host}/${port}" 2>/dev/null
  else
    (exec 3<>"/dev/tcp/${host}/${port}") 2>/dev/null
  fi
}

detect_os() {
  case "$(uname -s | tr '[:upper:]' '[:lower:]')" in
    linux)  echo linux ;;
    darwin) echo darwin ;;
    *) die "unsupported OS: $(uname -s)" ;;
  esac
}

detect_arch() {
  case "$(uname -m)" in
    x86_64 | amd64)  echo amd64 ;;
    aarch64 | arm64) echo arm64 ;;
    *) die "unsupported arch: $(uname -m)" ;;
  esac
}

cmd_fetch() {
  need curl
  need tar
  local os arch url tarball tmpdir
  os="$(detect_os)"
  arch="$(detect_arch)"
  url="https://github.com/calypr/funnel/releases/download/${FUNNEL_VERSION}/funnel-${os}-${arch}-${FUNNEL_VERSION}.tar.gz"
  log "downloading Funnel ${FUNNEL_VERSION} (${os}/${arch})"
  log "  ${url}"
  mkdir -p "${FUNNEL_WORKDIR}/bin"
  tmpdir="$(mktemp -d "${FUNNEL_WORKDIR}/dl.XXXXXX")"
  tarball="${tmpdir}/funnel-${os}-${arch}-${FUNNEL_VERSION}.tar.gz"
  curl -fL --retry 3 -o "${tarball}" "${url}"

  # Best-effort checksum verification (non-fatal if the network blocks it).
  local cksum_url="${url%/*}/funnel-${FUNNEL_VERSION}-checksums.txt"
  if curl -fsL --retry 1 -o "${tmpdir}/checksums.txt" "${cksum_url}" 2>/dev/null \
     && command -v shasum >/dev/null 2>&1; then
    local expected actual
    expected="$(grep -h "${tarball##*/}" "${tmpdir}/checksums.txt" | awk '{print $1}' || true)"
    actual="$(shasum -a 256 "${tarball}" | awk '{print $1}')"
    [[ -n "${expected}" && "${expected}" == "${actual}" ]] \
      || die "checksum mismatch for ${tarball##*/}"
    log "checksum verified"
  fi

  tar -xzf "${tarball}" -C "${tmpdir}"
  local bin
  bin="$(find "${tmpdir}" -name funnel -type f -print -quit)"
  [[ -n "${bin}" ]] || die "funnel binary not found in the release archive"
  install -m 0755 "${bin}" "${FUNNEL_BIN}"
  rm -rf "${tmpdir}"
  log "installed Funnel -> ${FUNNEL_BIN}"
}

cmd_build() {
  need go
  local src="${FUNNEL_WORKDIR}/src/funnel"
  mkdir -p "${FUNNEL_WORKDIR}/bin"
  if [[ ! -d "${src}/.git" ]]; then
    log "cloning Funnel source (${FUNNEL_REPO} @ ${FUNNEL_VERSION})"
    git clone --depth 1 --branch "${FUNNEL_VERSION}" "${FUNNEL_REPO}" "${src}"
  else
    log "using existing Funnel source at ${src}"
  fi
  log "building Funnel from source with Go (may take a few minutes)"
  # NOTE: Funnel is its own Go module (github.com/ohsu-comp-bio/funnel). Build
  # it in place from the cloned repo — `go install github.com/calypr/funnel`
  # would resolve to a different (empty) module path.
  ( cd "${src}" && go build -buildvcs=false -o "${FUNNEL_BIN}" . )
  log "built Funnel -> ${FUNNEL_BIN}"
}

cmd_ensure() {
  if [[ -x "${FUNNEL_BIN}" ]]; then
    log "Funnel binary already present at ${FUNNEL_BIN}"
    return 0
  fi
  if [[ "${FUNNEL_GET}" == "build" ]]; then
    cmd_build
  else
    cmd_fetch
  fi
}

gen_config() {
  local cfg="$1"
  local allowed_dirs="${FUNNEL_ALLOWED_DIRS:-${FUNNEL_WORKDIR}}"
  {
    echo "Database: boltdb"
    echo "Compute: local"
    echo "EventWriters: [log]"
    echo
    echo "BoltDB:"
    echo "  Path: ${FUNNEL_WORKDIR}/data/funnel.db"
    echo
    echo "Server:"
    echo "  HostName: ${FUNNEL_HOST}"
    echo "  HTTPPort: \"${FUNNEL_HTTP_PORT}\""
    echo "  RPCPort: \"${FUNNEL_RPC_PORT}\""
    echo
    echo "Worker:"
    echo "  WorkDir: ${FUNNEL_WORKDIR}/work"
    echo
    echo "LocalStorage:"
    echo "  AllowedDirs:"
    # shellcheck disable=SC2086  # intentional word-splitting of allowed dirs
    local d
    for d in ${allowed_dirs}; do
      echo "    - ${d}"
    done

    # --- local S3 (S2) backend --------------------------------------------
    # By default Funnel's AmazonS3 backend is ENABLED and (even with empty
    # credentials) it claims `s3://` URLs, so it collides with our GenericS3
    # endpoint ("request supported by multiple backends"). Disable it, then add
    # a GenericS3 backend pointing at the local S2 server. Set S3_ENABLED=0 to
    # skip this block entirely and run a pure local-storage Funnel.
    if [[ "${S3_ENABLED}" == "1" ]]; then
      echo
      echo "AmazonS3:"
      echo "  Disabled: true"
      echo
      echo "GenericS3:"
      echo "  - Disabled: false"
      echo "    Endpoint: \"${S3_ENDPOINT_HOST}:${S2_PORT}\""
      echo "    Key: \"${S2_USER}\""
      echo "    Secret: \"${S2_PASSWORD}\""
    fi
  } > "${cfg}"
}

cmd_run() {
  [[ -x "${FUNNEL_BIN}" ]] || cmd_ensure
  # Funnel's local driver shells out to the host `docker` CLI to run step
  # containers. Warn (don't fail) so the server can still be started for API
  # testing even if steps cannot be executed.
  if ! command -v docker >/dev/null 2>&1; then
    log "WARNING: 'docker' not found on host; step containers cannot be executed."
  fi
  mkdir -p "${FUNNEL_WORKDIR}/data" "${FUNNEL_WORKDIR}/work"
  local cfg="${FUNNEL_WORKDIR}/funnel.config.yaml"

  # --- local S3 (S2) backend: bring the server up before Funnel -------------
  # S2 must be reachable before Funnel serves any `s3://` task I/O. We track
  # whether THIS command started S2 so the teardown below only stops what we
  # started (a pre-existing instance the user manages is left alone).
  local s2_we_started=0
  if [[ "${S3_ENABLED}" == "1" ]]; then
    if ! s2_run status >/dev/null 2>&1; then
      s2_run start
      s2_we_started=1
    else
      log "S2 already running on :${S2_PORT}; reusing it"
    fi
  fi

  gen_config "${cfg}"

  log "starting Funnel NATIVELY (host process, not in docker) on ${FUNNEL_HOST}:${FUNNEL_HTTP_PORT}"
  log "  config:  ${cfg}"
  log "  workdir: ${FUNNEL_WORKDIR}/work"
  if [[ "${S3_ENABLED}" == "1" ]]; then
    log "  S3:      S2 backend on ${S3_ENDPOINT_HOST}:${S2_PORT} (bucket=${S2_BUCKET})"
  fi
  log "  (local driver runs step containers via the host 'docker' CLI — no di-d)"

  # Run Funnel as a (foreground) child and block on it. We can't `exec` here
  # because a bash EXIT trap does not survive exec — we need to run teardown
  # AFTER Funnel exits to stop the S2 instance we started. Running it as a child
  # (and `wait`ing) gives us a reliable post-exit hook while still surfacing
  # Funnel's output and exit code.
  "${FUNNEL_BIN}" server run --config "${cfg}" &
  local funnel_pid=$!
  local rc=0
  wait "${funnel_pid}" || rc=$?

  # Stop the S2 instance only if THIS command brought it up.
  if [[ "${s2_we_started}" == "1" ]]; then
    s2_run stop || true
  fi
  return "${rc}"
}

cmd_status() {
  local host="${FUNNEL_HOST}"
  local base_url="http://${host}:${FUNNEL_HTTP_PORT}"
  local http_up=0 rpc_up=0

  if port_open "${host}" "${FUNNEL_HTTP_PORT}"; then http_up=1; fi
  if port_open "${host}" "${FUNNEL_RPC_PORT}";  then rpc_up=1; fi

  if [[ "${http_up}" == "1" ]]; then
    log "Funnel server IS RUNNING"
    log "  HTTP/TES: ${base_url}  (up)"
  else
    printf '\033[1;31m[funnel] Funnel server is NOT running\033[0m\n'
    log "  HTTP/TES: ${base_url}  (down)"
  fi
  if [[ "${rpc_up}" == "1" ]]; then
    log "  RPC/gRPC: ${host}:${FUNNEL_RPC_PORT}  (up)"
  else
    log "  RPC/gRPC: ${host}:${FUNNEL_RPC_PORT}  (down)"
  fi

  # Bonus: confirm the server actually answers over HTTP, if curl is available.
  if [[ "${http_up}" == "1" ]] && command -v curl >/dev/null 2>&1; then
    local code
    code="$(curl -s -o /dev/null -w '%{http_code}' --max-time 3 "${base_url}/.well-known/tes/1.0.0" 2>/dev/null || echo 000)"
    if [[ "${code}" != "000" ]]; then
      log "  TES endpoint responded with HTTP ${code}"
    else
      log "  (port is open but no HTTP response — server may still be starting)"
    fi
  fi

  # Exit non-zero when the HTTP/TES port is down so this is scriptable.
  [[ "${http_up}" == "1" ]]
}

cmd_version() {
  [[ -x "${FUNNEL_BIN}" ]] || die "no Funnel binary at ${FUNNEL_BIN} (run 'funnel-fetch' first)"
  "${FUNNEL_BIN}" version
}

cmd_clean() {
  # Stop a locally-started S2 instance (if any) and remove its working dir too,
  # so a full clean returns the repo to a pristine state.
  s2_run clean >/dev/null 2>&1 || true
  log "removing Funnel working directory: ${FUNNEL_WORKDIR}"
  rm -rf "${FUNNEL_WORKDIR}"
}

usage() {
  cat <<'USAGE'
funnel.sh <subcommand>

Subcommands:
  fetch    Download a Funnel release binary into the working directory.
  build    Build Funnel from source with Go (requires a matching Go toolchain).
  ensure   Ensure a Funnel binary exists (fetch by default; build if FUNNEL_GET=build).
  run      Start the Funnel server natively (foreground) with a generated local config.
  status   Show whether the Funnel server is running, and on which port.
  version  Print the version of the Funnel binary.
  clean    Stop a local S2 instance and remove both working directories.

Environment: FUNNEL_VERSION, FUNNEL_WORKDIR, FUNNEL_BIN, FUNNEL_GET (fetch|build),
             FUNNEL_HOST, FUNNEL_HTTP_PORT, FUNNEL_RPC_PORT, FUNNEL_ALLOWED_DIRS
             S3_ENABLED (default 1), S2_PORT, S2_USER, S2_PASSWORD, S2_BUCKET,
             S2_WORKDIR, S2_REPO, S2_COMMIT  (local S3 via S2, see test/s2.sh)
USAGE
}

main() {
  local sub="${1:-help}"
  [[ $# -gt 0 ]] && shift || true
  case "${sub}" in
    fetch | download) cmd_fetch ;;
    build)            cmd_build ;;
    ensure)           cmd_ensure ;;
    run | start | serve) cmd_run ;;
    status)           cmd_status ;;
    version)          cmd_version ;;
    clean)            cmd_clean ;;
    help | -h | --help) usage ;;
    *) die "unknown subcommand: ${sub} (try: fetch, build, ensure, run, version, clean)" ;;
  esac
}

main "$@"
