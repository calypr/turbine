#!/bin/sh
#
# Turbine Sprocket runner entrypoint.
#
# Runs the workflow with `sprocket run` using a `sprocket.toml` that Turbine
# (the Go runner) already rendered and uploaded to S3. Funnel materializes that
# config (and the workflow inputs JSON, when present) into the container as TES
# FILE inputs, so this script only needs to point Sprocket at the mounted files.
#
# This design keeps the S3 credentials OUT of the process environment: they
# live inside the mounted `sprocket.toml` under [run.storage.s3.auth], not in a
# SPROCKET_S3_ACCESS_KEY/SECRET_KEY env var (which would be logged by Turbine
# and Funnel when the TES task is submitted).
#
# The script is portable POSIX sh so it runs on the alpine-based Sprocket image
# with no extra runtime dependencies (no bash, no python).
#
# Environment contract (see runner_images/sprocket/README.md):
#   Required:
#     WORKFLOW_URL         WDL workflow source — a cloud URL or a local path
#                          under /turbine/pipeline (Funnel syncs it in).
#     SPROCKET_CONFIG_PATH Container path of the rendered sprocket.toml
#                          (default /turbine/config/sprocket.toml).
#   Optional:
#     SPROCKET_INPUTS_PATH Container path of the rendered inputs.json, passed
#                          to Sprocket as `@<path>`. Absent => no inputs.
#     SPROCKET_OUTPUT_DIR  Top-level output dir (default /turbine/outputs).
#     SPROCKET_SCRATCH     rw scratch dir for cwd + TMPDIR (default
#                          /turbine/scratch).
#     SPROCKET_S3_ENDPOINT S3 endpoint (non-secret); exported as
#                          AWS_ENDPOINT_URL so Sprocket's S3 client reaches a
#                          non-AWS endpoint (S2/MinIO). Sprocket's TOML has no
#                          endpoint field, so this MUST come via env.
#     SPROCKET_S3_REGION   S3 region (non-secret); exported as
#                          AWS_DEFAULT_REGION. Defaults to us-east-1.
#     DEBUG                Non-empty => verbose Sprocket logging (-vv).

set -eu

log() {
  printf 'sprocket-entrypoint: %s\n' "$*" >&2
}

err() {
  printf 'sprocket-entrypoint: ERROR: %s\n' "$*" >&2
}

# --- Required ---------------------------------------------------------------
: "${WORKFLOW_URL:?required env var WORKFLOW_URL is not set}"
: "${SPROCKET_CONFIG_PATH:=/turbine/config/sprocket.toml}"

# The config is a mounted TES input, so it must already be present.
if [ ! -f "$SPROCKET_CONFIG_PATH" ]; then
  err "config not found at '$SPROCKET_CONFIG_PATH' (expected a mounted S3 input)"
  exit 1
fi

# --- Optional defaults ------------------------------------------------------
: "${SPROCKET_OUTPUT_DIR:=/turbine/outputs}"
: "${SPROCKET_SCRATCH:=/turbine/scratch}"

# Scratch is Sprocket's cwd + TMPDIR; it must be writable (it is a TES volume).
if ! mkdir -p "$SPROCKET_SCRATCH" 2>/dev/null; then
  err "scratch dir '$SPROCKET_SCRATCH' is not writable"
  exit 1
fi
export TMPDIR="$SPROCKET_SCRATCH/tmp"
mkdir -p "$TMPDIR"
# Sprocket (rust) places the WDL-engine download cache under XDG_CACHE_HOME
# (defaulting to ~/.cache, which is not writable in the read-only container).
export XDG_CACHE_HOME="$SPROCKET_SCRATCH/cache"
mkdir -p "$XDG_CACHE_HOME"

# --- AWS SDK env (non-secret reachability only) ----------------------------
# Sprocket's TOML config carries no S3 endpoint; a non-AWS endpoint is
# reachable only via the standard AWS SDK env vars. These are non-secret
# (endpoint + region); the actual credentials live in the config file.
if [ -n "${SPROCKET_S3_ENDPOINT:-}" ]; then
  export AWS_ENDPOINT_URL="$SPROCKET_S3_ENDPOINT"
fi
if [ -n "${SPROCKET_S3_REGION:-}" ]; then
  export AWS_DEFAULT_REGION="$SPROCKET_S3_REGION"
fi

# --- Verbose logging --------------------------------------------------------
VERBOSE=""
if [ -n "${DEBUG:-}" ]; then
  VERBOSE="-vv"
fi

# --- Resolve workflow inputs ------------------------------------------------
# When Turbine rendered workflow params it mounted inputs.json and set
# SPROCKET_INPUTS_PATH; Sprocket's `run` accepts an input file prefixed with `@`.
INPUTS_ARG=""
if [ -n "${SPROCKET_INPUTS_PATH:-}" ]; then
  if [ ! -f "$SPROCKET_INPUTS_PATH" ]; then
    err "inputs not found at '$SPROCKET_INPUTS_PATH'"
    exit 1
  fi
  INPUTS_ARG="@${SPROCKET_INPUTS_PATH}"
fi

# --- Run --------------------------------------------------------------------
log "workflow : $WORKFLOW_URL"
log "config   : $SPROCKET_CONFIG_PATH"
log "output   : $SPROCKET_OUTPUT_DIR"
if [ -n "$INPUTS_ARG" ]; then
  log "inputs   : $INPUTS_ARG"
else
  log "inputs   : <none>"
fi

# cd into scratch so any relative Sprocket artifacts (cache, db) land in a
# writable location.
cd "$SPROCKET_SCRATCH"

# Disable errexit just around the invocation so we can report the exit code,
# then restore it.
set +e
if [ -n "$INPUTS_ARG" ]; then
  set -x
  sprocket run "$WORKFLOW_URL" \
    --config "$SPROCKET_CONFIG_PATH" \
    --skip-config-search \
    --output-dir "$SPROCKET_OUTPUT_DIR" \
    ${VERBOSE} \
    "$INPUTS_ARG"
  rc=$?
  set +x
else
  set -x
  sprocket run "$WORKFLOW_URL" \
    --config "$SPROCKET_CONFIG_PATH" \
    --skip-config-search \
    --output-dir "$SPROCKET_OUTPUT_DIR" \
    ${VERBOSE}
  rc=$?
  set +x
fi
set -e

if [ "$rc" -ne 0 ]; then
  err "sprocket run exited with status $rc"
  exit "$rc"
fi

log "sprocket run completed successfully"
exit 0
