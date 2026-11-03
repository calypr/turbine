#!/bin/sh
#
# Turbine Sprocket runner entrypoint.
#
# Renders a `sprocket.toml` from the Turbine-provided environment and runs
# the workflow with `sprocket run`, dispatching each task step as a TES task
# to the configured TES endpoint (typically a Funnel server).
#
# The script is written in portable POSIX sh so it runs on the alpine-based
# Sprocket image without any extra runtime dependencies (no bash, no python).
#
# Environment contract (see runner_images/sprocket/README.md):
#   Required:
#     TES_ENDPOINT         Base URL of the TES/Funnel server, e.g. http://funnel:8085
#     WORKFLOW_URL         WDL workflow source — a cloud URL (s3://...), an
#                          http(s) URL, or a local path under /turbine/pipeline
#                          (Funnel syncs it into the container before exec).
#   Optional:
#     SPROCKET_OUTPUT_DIR  Top-level output dir (default /turbine/outputs)
#     SPROCKET_SCRATCH     rw scratch dir for the rendered config + tmp (default /turbine/scratch)
#     SPROCKET_S3_ACCESS_KEY / SPROCKET_S3_SECRET_KEY / SPROCKET_S3_REGION /
#     SPROCKET_S3_ENDPOINT S3 storage credentials + custom (non-AWS) endpoint.
#                          Region defaults to us-east-1.
#     SPROCKET_WORK_DIR    Run-scoped S3 root (s3://<bucket>/<prefix>/work/<runID>/)
#                          used as the TES backend inputs/outputs root.
#     WORKFLOW_REVISION    Git revision pin (informational; workflow is already
#                          synced by Funnel, so not consumed here).
#     WORKFLOW_PARAMS      JSON object of top-level workflow input parameters.
#                          Passed to sprocket via an `@inputs.json` file.
#     DEBUG                Non-empty => verbose Sprocket logging (-vv).

set -eu

log() {
  printf 'sprocket-entrypoint: %s\n' "$*" >&2
}

err() {
  printf 'sprocket-entrypoint: ERROR: %s\n' "$*" >&2
}

# --- Required ---------------------------------------------------------------
: "${TES_ENDPOINT:?required env var TES_ENDPOINT is not set}"
: "${WORKFLOW_URL:?required env var WORKFLOW_URL is not set}"

# Strip a trailing slash from the endpoint so `url/path` composes cleanly.
TES_ENDPOINT="${TES_ENDPOINT%/}"

# --- Optional defaults ------------------------------------------------------
: "${SPROCKET_OUTPUT_DIR:=/turbine/outputs}"
: "${SPROCKET_SCRATCH:=/turbine/scratch}"

# Scratch must be writable (we write the rendered config + tmp here).
if ! mkdir -p "$SPROCKET_SCRATCH" 2>/dev/null; then
  err "scratch dir '$SPROCKET_SCRATCH' is not writable"
  exit 1
fi
SCRATCH="$SPROCKET_SCRATCH"
# Sprocket uses a cache/temp dir under its config root; keep it inside scratch
# so nothing depends on a writable root-owned HOME.
export TMPDIR="$SCRATCH/tmp"
mkdir -p "$TMPDIR"

# S3 storage root for the TES backend inputs/outputs. Prefer the run-scoped
# work dir (s3://<bucket>/<prefix>/work/<runID>/); fall back to a run-scoped
# slice of the output dir. Ensure a trailing slash (Sprocket validates this).
if [ -n "${SPROCKET_WORK_DIR:-}" ]; then
  S3_ROOT="${SPROCKET_WORK_DIR%/}/"
else
  S3_ROOT="${SPROCKET_OUTPUT_DIR%/}/"
fi

# --- Render sprocket.toml ---------------------------------------------------
CONFIG_FILE="$SCRATCH/sprocket.toml"

# Sprocket's TOML schema is strict: `deny_unknown_fields` on every section, and
# the TES backend REQUIRES `url`, `inputs`, and `outputs` (each a supported
# cloud URL with a trailing slash). So the rendered config is exactly the
# minimal valid shape for a TES backend + optional S3 storage + optional TES
# auth. Do not add ad-hoc keys.
{
  printf '[run]\n'
  printf 'backend = "default"\n'
  printf 'output_dir = "%s"\n' "$SPROCKET_OUTPUT_DIR"
  printf '\n'
  printf '[run.backends.default]\n'
  printf 'type = "tes"\n'
  printf 'url = "%s"\n' "$TES_ENDPOINT"
  printf 'inputs = "%s"\n' "$S3_ROOT"
  printf 'outputs = "%s"\n' "$S3_ROOT"
  # Non-https TES endpoints (e.g. an http Funnel in local testing) require
  # insecure = true; https endpoints accept either, so it is safe to always set.
  printf 'insecure = true\n'
} >"$CONFIG_FILE"

# Optional: S3 storage (region + auth). Sprocket reads these into its S3 client
# config; the custom endpoint is applied via the AWS_ENDPOINT_URL env var below
# (S3StorageConfig has no endpoint field).
if [ -n "${SPROCKET_S3_ACCESS_KEY:-}" ] && [ -n "${SPROCKET_S3_SECRET_KEY:-}" ]; then
  : "${SPROCKET_S3_REGION:=us-east-1}"
  {
    printf '\n'
    printf '[run.storage.s3]\n'
    printf 'region = "%s"\n' "$SPROCKET_S3_REGION"
    printf '\n'
    printf '[run.storage.s3.auth]\n'
    printf 'access_key_id = "%s"\n' "$SPROCKET_S3_ACCESS_KEY"
    printf 'secret_access_key = "%s"\n' "$SPROCKET_S3_SECRET_KEY"
  } >>"$CONFIG_FILE"
fi

# --- AWS SDK env (custom S3 endpoint + creds) ------------------------------
# Sprocket builds its S3 client from config.storage.s3, which carries no
# endpoint field. A non-AWS S3 endpoint (S2 / Funnel / MinIO) is therefore
# reachable only via the standard AWS SDK env vars. These are exported so the
# underlying AWS SDK honors the custom endpoint AND creds. When no custom
# endpoint is set, these are harmless (region/creds match config).
if [ -n "${SPROCKET_S3_ENDPOINT:-}" ]; then
  export AWS_ENDPOINT_URL="$SPROCKET_S3_ENDPOINT"
fi
if [ -n "${SPROCKET_S3_ACCESS_KEY:-}" ]; then
  export AWS_ACCESS_KEY_ID="${SPROCKET_S3_ACCESS_KEY}"
fi
if [ -n "${SPROCKET_S3_SECRET_KEY:-}" ]; then
  export AWS_SECRET_ACCESS_KEY="${SPROCKET_S3_SECRET_KEY}"
fi
if [ -n "${SPROCKET_S3_REGION:-}" ]; then
  export AWS_DEFAULT_REGION="${SPROCKET_S3_REGION}"
fi

# --- Verbose logging --------------------------------------------------------
VERBOSE=""
if [ -n "${DEBUG:-}" ]; then
  VERBOSE="-vv"
fi

# --- Resolve workflow inputs ------------------------------------------------
# WORKFLOW_PARAMS is a JSON object of top-level workflow input parameters.
# Sprocket's `run` subcommand accepts an input file prefixed with `@` (e.g.
# `@inputs.json`), so we write the JSON verbatim to a scratch file and pass
# `@file` — letting Sprocket's own (robust, typed) JSON parser handle the
# values. This avoids any shell-side JSON parsing, which would be fragile and
# shell-dependent.
#
# NOTE on input-key prefixes: when inputs are present and no `--target` is
# given, Sprocket requires every key to be prefixed with the workflow/task
# name (e.g. "hello_world_workflow.name"). Turbine passes WES workflow_params
# keys through unchanged, so a workflow with inputs should either receive
# already-prefixed keys or the runner should pass `--target`. The common
# hello-world case has no inputs, so this is a no-op there.
INPUTS_ARG=""
if [ -n "${WORKFLOW_PARAMS:-}" ] && [ "${WORKFLOW_PARAMS}" != "{}" ]; then
  PARAMS_FILE="$SCRATCH/inputs.json"
  # Write the JSON verbatim (printf '%s' avoids trailing-newline issues).
  printf '%s' "$WORKFLOW_PARAMS" >"$PARAMS_FILE"
  INPUTS_ARG="@${PARAMS_FILE}"
fi

# --- Run --------------------------------------------------------------------
log "TES endpoint : $TES_ENDPOINT"
log "workflow     : $WORKFLOW_URL"
log "output dir   : $SPROCKET_OUTPUT_DIR"
log "s3 root      : $S3_ROOT"
if [ -n "$INPUTS_ARG" ]; then
  log "inputs       : $INPUTS_ARG"
else
  log "inputs       : <none>"
fi

# cd into the scratch dir so any relative Sprocket artifacts (cache, db) land
# in a writable location.
cd "$SCRATCH"

# Run sprocket. Capture its exit status explicitly: under `set -e` a failing
# command would otherwise abort the script before we can report it, so we
# disable errexit just for the invocation, capture rc, then restore it.
set +e
if [ -n "$INPUTS_ARG" ]; then
  set -x
  sprocket run "$WORKFLOW_URL" \
    --config "$CONFIG_FILE" \
    --skip-config-search \
    --output-dir "$SPROCKET_OUTPUT_DIR" \
    ${VERBOSE} \
    "$INPUTS_ARG"
  rc=$?
  set +x
else
  set -x
  sprocket run "$WORKFLOW_URL" \
    --config "$CONFIG_FILE" \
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
