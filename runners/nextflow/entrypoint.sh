#!/usr/bin/env bash
#
# Turbine Nextflow runner entrypoint.
#
# Runs a Nextflow pipeline (identified by WORKFLOW_URL) through the GA4GH TES
# executor (nf-ga4gh plugin) against the TES endpoint in TES_ENDPOINT.
#
# Required env:
#   TES_ENDPOINT    TES/Funnel base URL, no trailing slash (e.g. http://127.0.0.1:8000)
#   WORKFLOW_URL    git URL or local path to a Nextflow pipeline repo (with main.nf)
#
# Optional env:
#   WORKFLOW_REVISION     branch/tag/commit to run (default: repo default)
#   WORKFLOW_PARAMS       JSON object string of Nextflow params (writes --params-file)
#   WORKFLOW_PARAMS_FILE  path to an existing params file (takes precedence)
#   TES_POLL_INTERVAL     default '5s'
#   TES_TIMEOUT           default '10' (seconds)
#   TES_AUTH_MODE         'bearer' | 'basic' (optional)
#   TES_AUTH_TOKEN        bearer token (when TES_AUTH_MODE=bearer)
#   TES_BASIC_USER        basic username (when TES_AUTH_MODE=basic)
#   TES_BASIC_PASS        basic password (when TES_AUTH_MODE=basic)
#   NXF_WORK              shared work dir, default /nf-work
#   NXF_OUT               pipeline output dir, default /nf-out
#   NEXTFLOW_EXTRA_CONFIG extra --config file to append (optional)
#   TES_CONFIG_TEMPLATE   template path, default /opt/runner/tes.config.tpl
#   NF_GA4GH_VERSION      plugin version to pin in config, default 1.5.0
#                         (must match the version baked into the image)
#   DEBUG                 '1' to enable verbose Nextflow logging to $NXF_OUT/nextflow.log

set -euo pipefail

log() { printf '[turbine-runner] %s\n' "$*" >&2; }
die() { log "ERROR: $*"; exit 1; }

# --- required ---------------------------------------------------------------
: "${TES_ENDPOINT:?TES_ENDPOINT is required (e.g. http://127.0.0.1:8000)}"
: "${WORKFLOW_URL:?WORKFLOW_URL is required (git URL or local path to a Nextflow pipeline repo)}"

# --- optional with defaults -------------------------------------------------
WORKFLOW_REVISION="${WORKFLOW_REVISION:-}"
WORKFLOW_PARAMS="${WORKFLOW_PARAMS:-}"
WORKFLOW_PARAMS_FILE="${WORKFLOW_PARAMS_FILE:-}"
TES_POLL_INTERVAL="${TES_POLL_INTERVAL:-5s}"
TES_TIMEOUT="${TES_TIMEOUT:-10}"
TES_AUTH_MODE="${TES_AUTH_MODE:-}"
TES_AUTH_TOKEN="${TES_AUTH_TOKEN:-}"
TES_BASIC_USER="${TES_BASIC_USER:-}"
TES_BASIC_PASS="${TES_BASIC_PASS:-}"
NXF_WORK="${NXF_WORK:-/nf-work}"
NXF_OUT="${NXF_OUT:-/nf-out}"
NEXTFLOW_EXTRA_CONFIG="${NEXTFLOW_EXTRA_CONFIG:-}"
NF_GA4GH_VERSION="${NF_GA4GH_VERSION:-1.5.0}"
DEBUG="${DEBUG:-0}"
TEMPLATE="${TES_CONFIG_TEMPLATE:-/opt/runner/tes.config.tpl}"

# Strip an accidental trailing slash so TES URLs normalize correctly.
TES_ENDPOINT="${TES_ENDPOINT%/}"

# The nf-ga4gh plugin reads `tes.timeout` as an integer number of seconds
# (`config.navigate('tes.timeout') as int`). A duration-style value such as
# "10s" would throw `For input string: "10s"` during executor init and silently
# cause Nextflow to fall back to the local executor, so normalize to a bare
# integer here.
if [[ ! "$TES_TIMEOUT" =~ ^[0-9]+$ ]]; then
    TES_TIMEOUT="$(sed -E 's/[^0-9].*$//' <<<"$TES_TIMEOUT")"
fi
[[ -n "$TES_TIMEOUT" ]] || die "TES_TIMEOUT must be a positive integer (seconds): got '$TES_TIMEOUT'"

[[ -f "$TEMPLATE" ]] || die "TES config template not found: $TEMPLATE"

# --- working + output dirs --------------------------------------------------
mkdir -p "$NXF_WORK" "$NXF_OUT"

# --- temp files + cleanup ---------------------------------------------------
RUNTIME_CONFIG="$(mktemp -t turbine-tes-config.XXXXXX)"
AUTH_LINES="$(mktemp -t turbine-auth-lines.XXXXXX)"
PARAMS_FILE=""
cleanup() { rm -f "$RUNTIME_CONFIG" "$AUTH_LINES" "$PARAMS_FILE"; }
trap cleanup EXIT

# --- optional auth block ----------------------------------------------------
case "$TES_AUTH_MODE" in
    "" ) : > "$AUTH_LINES" ;;
    bearer)
        : "${TES_AUTH_TOKEN:?TES_AUTH_TOKEN is required when TES_AUTH_MODE=bearer}"
        printf "    oauthToken = '%s'\n" "$TES_AUTH_TOKEN" > "$AUTH_LINES"
        ;;
    basic)
        : "${TES_BASIC_USER:?TES_BASIC_USER is required when TES_AUTH_MODE=basic}"
        : "${TES_BASIC_PASS:?TES_BASIC_PASS is required when TES_AUTH_MODE=basic}"
        printf "    basicUsername = '%s'\n    basicPassword = '%s'\n" \
            "$TES_BASIC_USER" "$TES_BASIC_PASS" > "$AUTH_LINES"
        ;;
    *) die "unsupported TES_AUTH_MODE: '$TES_AUTH_MODE' (expected 'bearer' or 'basic')" ;;
esac

# --- assemble runtime config ------------------------------------------------
# The plugin is pre-installed in the image (see Dockerfile); the id in the
# config must name the same version that was baked in, so it defaults to the
# 1.5.0 release and can be overridden with NF_GA4GH_VERSION.
NF_GA4GH_ID="nf-ga4gh@${NF_GA4GH_VERSION}"

# Substitute scalar placeholders, then splice the (possibly empty) auth lines
# in place of the __TES_AUTH__ marker line. `sed r`/`sed d` keep this portable
# and safe for multi-line auth blocks.
sed -e "s|__NF_GA4GH_ID__|${NF_GA4GH_ID}|g" \
    -e "s|{{TES_ENDPOINT}}|${TES_ENDPOINT}|g" \
    -e "s|{{TES_POLL_INTERVAL}}|${TES_POLL_INTERVAL}|g" \
    -e "s|__TES_TIMEOUT__|${TES_TIMEOUT}|g" \
    -e "/__TES_AUTH__/r ${AUTH_LINES}" \
    -e "/__TES_AUTH__/d" \
    "$TEMPLATE" > "$RUNTIME_CONFIG"

# --- params -----------------------------------------------------------------
if [[ -n "$WORKFLOW_PARAMS_FILE" ]]; then
    [[ -f "$WORKFLOW_PARAMS_FILE" ]] || die "WORKFLOW_PARAMS_FILE not found: $WORKFLOW_PARAMS_FILE"
    PARAMS_FILE="$WORKFLOW_PARAMS_FILE"
elif [[ -n "$WORKFLOW_PARAMS" ]]; then
    PARAMS_FILE="$(mktemp -t turbine-params.XXXXXX)"
    printf '%s\n' "$WORKFLOW_PARAMS" > "$PARAMS_FILE"
fi

# --- build + run ------------------------------------------------------------
# Global options (before the `run` subcommand). Nextflow 25.10 has no `-debug`
# flag, so DEBUG=1 switches on verbose logging to a file instead.
GLOBAL_OPTS=()
if [[ "$DEBUG" == "1" ]]; then
    GLOBAL_OPTS+=(-log "$NXF_OUT/nextflow.log")
fi

CMD=(nextflow "${GLOBAL_OPTS[@]}" run "$WORKFLOW_URL")
[[ -n "$WORKFLOW_REVISION" ]] && CMD+=(--revisions "$WORKFLOW_REVISION")
# NOTE: use `-c` (append config), NOT `--config`. In Nextflow 25.10 the
# `plugins { id 'nf-ga4gh@...' }` requirement is only registered when the config
# is passed with `-c`; `--config` bypasses plugin resolution, so the TES
# executor is never loaded and Nextflow silently falls back to `local`.
CMD+=(-c "$RUNTIME_CONFIG")
[[ -n "$PARAMS_FILE" ]] && CMD+=(--params-file "$PARAMS_FILE")
CMD+=(
    --with-trace "${NXF_OUT}/trace.txt"
    -work-dir "$NXF_WORK"
    --outdir "$NXF_OUT"
)
[[ -n "$NEXTFLOW_EXTRA_CONFIG" ]] && CMD+=(-c "$NEXTFLOW_EXTRA_CONFIG")

log "TES endpoint : $TES_ENDPOINT"
log "Workflow     : $WORKFLOW_URL${WORKFLOW_REVISION:+ @ $WORKFLOW_REVISION}"
log "Work dir     : $NXF_WORK"
log "Out dir      : $NXF_OUT"
log "cmd          : ${CMD[*]}"

# Run and propagate the exit code while still cleaning up temp files.
set +e
"${CMD[@]}"
rc=$?
set -e
exit "$rc"
