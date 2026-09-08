#!/usr/bin/env bash
# =============================================================================
# s2.sh
#
# Manage a LOCAL S3-compatible server (S2) for testing Funnel's S3 storage path.
#
# S2 (github.com/mojatter/s2) is a lightweight, MinIO-compatible S3 server. We
# use it as a stand-in for AWS S3 so that Funnel's `s3://` input/output paths
# in workflow runners can be exercised locally, with no real AWS account.
#
# WHY BUILD FROM SOURCE (not the published image):
#   The upstream `parseAuthHeader` in `server/middleware/sigv4.go` splits the
#   SigV4 `Authorization` header on ", " (comma + space). boto3 emits ", " so
#   reads worked, but minio-go (Funnel's S3 client) emits a comma with NO space,
#   so every PUT ("malformed Authorization header") failed. The fix — splitting
#   on "," and trimming each field — lives in the kellrott/s2 fork (upstream PR
#   mojatter/s2#204). We build S2 from that source at a pinned commit so the
#   minio-go write path works.
#
# This script is a sibling of funnel.sh and is intentionally runner-agnostic.
# Both funnel.sh (make funnel-run) and runner-test.sh source it to bring an S2
# instance up alongside Funnel and point Funnel's `GenericS3` backend at it.
#
# Subcommands:
#   ensure   Ensure an s2-server binary is available (build from source, or use
#            the S2_BUILD prebuilt binary). Idempotent.
#   start    Start s2-server in the background (no-op if already running) and
#            wait until it is ready. Records a PID file for `stop`.
#   stop     Stop the instance started by `start` (via the PID file).
#   run      Start s2-server in the foreground (blocks; traps SIGINT/SIGTERM).
#   status   Report whether the S2 S3 API port is up.
#   version  Print the s2-server binary version (if it supports --version).
#   clean    Stop a running instance and remove the working directory.
#
# Environment overrides:
#   S2_WORKDIR      Working directory (default <repo>/.s2, a gitignored subdir
#                   of the repo — a stable location so the built binary is
#                   reused rather than re-built on every run).
#   S2_BIN          Path to the s2-server binary (default ${S2_WORKDIR}/bin/s2-server).
#   S2_PORT         S3 API listen port (default 9000).
#   S2_USER         S2 access key / S3 access key id (default "s2user").
#   S2_PASSWORD     S2 secret key / S3 secret access key (default "s2pass").
#   S2_BUCKET       Bucket name (default "funnel").
#   S2_ROOT         S2 data root directory (default ${S2_WORKDIR}/data).
#   S2_REPO         S2 source repo to build (default https://github.com/kellrott/s2,
#                   the fork carrying the minio-go SigV4 fix).
#   S2_COMMIT       Ref to build S2 at (default: the pinned fixed commit).
#   S2_SRC          Local S2 source dir (default ${S2_WORKDIR}/src; auto-clone).
#   S2_BUILD        Path to a prebuilt s2-server binary (if set, skips the go build).
#   S2_CONSOLE      Also enable the S2 web console on :9001 when "1" (default off).
# =============================================================================
set -euo pipefail

# This script lives in <repo>/test, so the repo root is one level up. Deriving
# the install location from the script's own position (not $PWD / $TMPDIR) keeps
# it consistent regardless of where the caller launched from, and pins the built
# binary to a stable, gitignored <repo>/.s2 dir so it is built ONCE and reused.
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
S2_WORKDIR="${S2_WORKDIR:-${REPO_ROOT}/.s2}"
S2_BIN="${S2_BIN:-${S2_WORKDIR}/bin/s2-server}"

S2_PORT="${S2_PORT:-9000}"
S2_USER="${S2_USER:-s2user}"
S2_PASSWORD="${S2_PASSWORD:-s2pass}"
S2_BUCKET="${S2_BUCKET:-funnel}"
S2_ROOT="${S2_ROOT:-${S2_WORKDIR}/data}"

S2_REPO="${S2_REPO:-https://github.com/kellrott/s2}"
# Pinned to the kellrott/s2 fork head that contains the minio-go SigV4 fix
# (upstream PR mojatter/s2#204): "Header parsing change to improve
# compatibility with minio-go client library" (+ regression test). Override
# S2_COMMIT / S2_REPO to build a different revision.
S2_COMMIT="${S2_COMMIT:-5be530006e81201bb6bbebe5fccf5aa5ddb65ddf}"
S2_SRC="${S2_SRC:-${S2_WORKDIR}/src}"
S2_BUILD="${S2_BUILD:-}"
S2_CONSOLE="${S2_CONSOLE:-0}"

PID_FILE="${S2_WORKDIR}/s2.pid"
S2_LOG="${S2_WORKDIR}/s2.log"

log() { printf '\033[1;32m[s2]\033[0m %s\n' "$*"; }
die() { printf '\033[1;31m[s2] ERROR:\033[0m %s\n' "$*" >&2; exit 1; }
need() { command -v "$1" >/dev/null 2>&1 || die "'$1' is required but not in PATH"; }

# Return 0 if something is listening on host:port, 1 otherwise. Uses bash's
# /dev/tcp (no external deps); wraps it in `timeout` when available so a
# black-holed port can't hang the check.
port_open() {
  local host="$1" port="$2"
  if command -v timeout >/dev/null 2>&1; then
    timeout 3 bash -c "exec 3<>/dev/tcp/${host}/${port}" 2>/dev/null
  else
    (exec 3<>"/dev/tcp/${host}/${port}") 2>/dev/null
  fi
}

# Return 0 if an S2 instance we manage (via the PID file) is still running.
running() {
  [[ -f "${PID_FILE}" ]] || return 1
  local pid
  pid="$(cat "${PID_FILE}" 2>/dev/null || true)"
  [[ -n "${pid}" ]] && kill -0 "${pid}" >/dev/null 2>&1
}

# Build (or locate) the s2-server binary and print its path to stdout.
#
# NOTE: this function's STDOUT is captured by callers via $(ensure_binary), so
# every human-facing log line goes to STDERR (logerr) — only the final binary
# path is written to stdout. Do not add plain `log` calls inside this function.
logerr() { printf '\033[1;32m[s2]\033[0m %s\n' "$*" >&2; }

ensure_binary() {
  # A caller-supplied prebuilt binary wins; nothing to do.
  if [[ -n "${S2_BUILD}" ]]; then
    [[ -x "${S2_BUILD}" ]] || die "S2_BUILD set but '${S2_BUILD}' is not an executable file"
    logerr "using prebuilt s2-server: ${S2_BUILD}"
    printf '%s' "${S2_BUILD}"
    return 0
  fi

  # Already built at the standard location.
  if [[ -x "${S2_BIN}" ]]; then
    logerr "s2-server binary already present at ${S2_BIN}"
    printf '%s' "${S2_BIN}"
    return 0
  fi

  need go
  need git

  # Clone/fetch the pinned revision.
  if [[ ! -d "${S2_SRC}/.git" ]]; then
    logerr "cloning S2 source (${S2_REPO} @ ${S2_COMMIT}) -> ${S2_SRC}"
    rm -rf "${S2_SRC}"
    git clone --quiet --no-checkout "${S2_REPO}" "${S2_SRC}"
    git -C "${S2_SRC}" fetch --quiet --depth 1 origin "${S2_COMMIT}"
    git -C "${S2_SRC}" checkout --quiet FETCH_HEAD
  else
    # Re-pin to the exact commit in case the working copy drifted.
    logerr "reusing existing S2 source at ${S2_SRC} (pinned @ ${S2_COMMIT})"
    git -C "${S2_SRC}" fetch --quiet --depth 1 origin "${S2_COMMIT}"
    git -C "${S2_SRC}" checkout --quiet FETCH_HEAD
  fi

  logerr "building s2-server (go build ./cmd/s2-server) — first build can take a few minutes"
  mkdir -p "${S2_WORKDIR}/bin"
  ( cd "${S2_SRC}" && go build -o "${S2_BIN}" ./cmd/s2-server )
  logerr "built s2-server -> ${S2_BIN}"
  printf '%s' "${S2_BIN}"
}

# Common env used to launch s2-server (S3 API + optional console).
launch_env() {
  export S2_SERVER_USER="${S2_USER}"
  export S2_SERVER_PASSWORD="${S2_PASSWORD}"
  export S2_SERVER_BUCKETS="${S2_BUCKET}"
  export S2_SERVER_ROOT="${S2_ROOT}"
  # Disable the built-in web console by default (no port needed); a caller can
  # opt in with S2_CONSOLE=1 to also expose the console on :9001.
  if [[ "${S2_CONSOLE}" == "1" ]]; then
    export S2_SERVER_CONSOLE_LISTEN=":9001"
  else
    export S2_SERVER_CONSOLE_LISTEN=""
  fi
}

wait_ready() {
  local i
  for i in $(seq 1 60); do
    if port_open "127.0.0.1" "${S2_PORT}"; then
      log "S2 is ready on 127.0.0.1:${S2_PORT} (bucket=${S2_BUCKET})"
      return 0
    fi
    sleep 0.5
  done
  return 1
}

cmd_ensure() {
  ensure_binary >/dev/null
}

cmd_start() {
  if running; then
    log "S2 already running (pid $(cat "${PID_FILE}") on :${S2_PORT}); nothing to do"
    return 0
  fi
  local bin
  bin="$(ensure_binary)"
  mkdir -p "${S2_ROOT}"
  launch_env
  log "starting s2-server (background) on :${S2_PORT} (root=${S2_ROOT}, bucket=${S2_BUCKET})"
  S2_SERVER_ROOT="${S2_ROOT}" \
    "${bin}" -listen ":${S2_PORT}" > "${S2_LOG}" 2>&1 &
  local pid=$!
  printf '%s' "${pid}" > "${PID_FILE}"
  if ! wait_ready; then
    log "s2-server log (tail):"
    tail -n 40 "${S2_LOG}" 2>/dev/null || true
    kill "${pid}" >/dev/null 2>&1 || true
    rm -f "${PID_FILE}"
    die "S2 did not come up on :${S2_PORT}"
  fi
  log "S2 started (pid ${pid})"
}

cmd_stop() {
  if ! running; then
    log "no managed S2 instance to stop"
    return 0
  fi
  local pid
  pid="$(cat "${PID_FILE}")"
  log "stopping s2-server (pid ${pid})"
  kill "${pid}" >/dev/null 2>&1 || true
  # Give it a moment to exit before removing the PID file.
  for _ in $(seq 1 20); do
    kill -0 "${pid}" >/dev/null 2>&1 || break
    sleep 0.2
  done
  kill -9 "${pid}" >/dev/null 2>&1 || true
  rm -f "${PID_FILE}"
  log "S2 stopped"
}

cmd_run() {
  local bin
  bin="$(ensure_binary)"
  mkdir -p "${S2_ROOT}"
  launch_env
  log "starting s2-server (foreground) on :${S2_PORT} (root=${S2_ROOT}, bucket=${S2_BUCKET})"
  # exec so s2-server replaces this shell and receives signals cleanly.
  exec "${bin}" -listen ":${S2_PORT}"
}

cmd_status() {
  if port_open "127.0.0.1" "${S2_PORT}"; then
    log "S2 S3 API IS UP on 127.0.0.1:${S2_PORT}"
    running && log "  (managed by s2.sh, pid $(cat "${PID_FILE}"))" || log "  (not started via s2.sh, or PID file stale)"
  else
    printf '\033[1;31m[s2] S2 S3 API is NOT running on 127.0.0.1:%s\033[0m\n' "${S2_PORT}"
    return 1
  fi
}

cmd_version() {
  local bin="${S2_BIN}"
  [[ -x "${bin}" ]] || bin="$(ensure_binary)"
  log "s2-server binary: ${bin}"
  "${bin}" version 2>/dev/null || "${bin}" --version 2>/dev/null || log "(s2-server does not expose a version subcommand)"
}

cmd_clean() {
  cmd_stop >/dev/null 2>&1 || true
  log "removing S2 working directory: ${S2_WORKDIR}"
  rm -rf "${S2_WORKDIR}"
}

usage() {
  cat <<'USAGE'
s2.sh <subcommand>

Subcommands:
  ensure   Ensure an s2-server binary is available (build from source, or use S2_BUILD).
  start    Start s2-server in the background (no-op if already running) and wait for readiness.
  stop     Stop the instance started by `start`.
  run      Start s2-server in the foreground.
  status   Report whether the S2 S3 API port is up.
  version  Print the s2-server binary version.
  clean    Stop a running instance and remove the working directory.

Environment: S2_WORKDIR, S2_BIN, S2_PORT, S2_USER, S2_PASSWORD, S2_BUCKET, S2_ROOT,
             S2_REPO, S2_COMMIT, S2_SRC, S2_BUILD, S2_CONSOLE
USAGE
}

main() {
  local sub="${1:-help}"
  [[ $# -gt 0 ]] && shift || true
  case "${sub}" in
    ensure)   cmd_ensure ;;
    start)    cmd_start ;;
    stop)     cmd_stop ;;
    run | start-fg | serve) cmd_run ;;
    status)   cmd_status ;;
    version)  cmd_version ;;
    clean)    cmd_clean ;;
    help | -h | --help) usage ;;
    *) die "unknown subcommand: ${sub} (try: ensure, start, stop, run, status, version, clean)" ;;
  esac
}

main "$@"
