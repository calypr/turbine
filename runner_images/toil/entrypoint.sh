#!/usr/bin/env bash
#
# Turbine Toil runner entrypoint.
#
# Runs a CWL workflow (WORKFLOW_URL) through Toil's `toil-cwl-runner` with the
# `tes` batch system, against the TES endpoint in TES_ENDPOINT (typically a
# Funnel server). Each CWL step is dispatched back to that endpoint as its own
# TES task and polled to completion. The top-level manager task is this
# container; the per-step workers are the nested tasks.
#
# This entrypoint does NOT stage any S3 I/O itself. Turbine declares the s3://
# CWL as the task's FILE input and (when an S3 destination is configured) the
# run's output dir as the DIRECTORY output; Funnel materializes the CWL into
# WORKFLOW_URL before this starts and uploads TOIL_OUT to S3 after
# `toil-cwl-runner` finishes.
#
# Environment contract (see runner_images/toil/README.md):
#   Required:
#     TES_ENDPOINT   TES/Funnel base URL, no trailing slash (e.g. http://127.0.0.1:8000)
#                    (mapped to TOIL_TES_ENDPOINT for the plugin)
#     WORKFLOW_URL   local path or HTTP(S) URL of the CWL
#   Optional:
#     TES_USER / TES_PASSWORD  basic auth for the TES endpoint (optional);
#                     passed to Toil as --tesUser/--tesPassword.
#     TOIL_JOB_STORE  the Toil job store locator (default $TOIL_WORKDIR/jobstore); the
#                     shared state dir the manager + workers read/write.
#     TOIL_OUT        Toil --outdir (default /turbine/outputs).
#     TOIL_WORKDIR    rw scratch dir for cwd + TMPDIR + the job file (default
#                     /turbine/scratch).
#     TOIL_INPUTS     CWL job inputs as a JSON string; written to TOIL_INPUTS_PATH
#                     and passed as toil-cwl-runner's job file. Absent => no inputs.
#     TOIL_INPUTS_PATH  where TOIL_INPUTS is written (default $TOIL_WORKDIR/inputs.yaml).
#     TOIL_CLEAN      Toil --clean mode (default onSuccess).
#     DEBUG           '1' for verbose Toil logging.

set -euo pipefail

log() { printf '[turbine-toil-runner] %s\n' "$*" >&2; }
die() { log "ERROR: $*"; exit 1; }

# --- nested Toil worker dispatch --------------------------------------------
# This image is BOTH the manager (Funnel runs it with no args to start
# toil-cwl-runner) and the nested CWL-step worker (the toil-batch-system-tes
# plugin launches each step as a TES task whose executor command is
# ['_toil_contained_executor', <base64 job>]). Because this script is the
# image ENTRYPOINT, Docker passes that command as ARGUMENTS to us, so the
# worker arrives here with $1 == _toil_contained_executor. A real Toil
# appliance has no ENTRYPOINT, so the worker command runs directly; we mirror
# that by exec'ing the worker command verbatim instead of running the manager
# flow (which would fail on the manager-only TES_ENDPOINT/WORKFLOW_URL below).
if [ "${1:-}" = "_toil_contained_executor" ]; then
    exec "$@"
fi

# --- required ---------------------------------------------------------------
: "${TES_ENDPOINT:?TES_ENDPOINT is required (e.g. http://127.0.0.1:8000)}"
: "${WORKFLOW_URL:?WORKFLOW_URL is required (CWL file path or HTTP(S) URL)}"
TES_ENDPOINT="${TES_ENDPOINT%/}"

# --- optional with defaults -------------------------------------------------
TOIL_OUT="${TOIL_OUT:-/turbine/outputs}"
TOIL_WORKDIR="${TOIL_WORKDIR:-/turbine/scratch}"
TOIL_JOB_STORE="${TOIL_JOB_STORE:-${TOIL_WORKDIR%/}/jobstore}"
TOIL_INPUTS_PATH="${TOIL_INPUTS_PATH:-${TOIL_WORKDIR%/}/inputs.yaml}"
TOIL_CLEAN="${TOIL_CLEAN:-onSuccess}"

# The TES endpoint is passed to Toil explicitly via --tesEndpoint (below) so it
# does not depend on the plugin's env-var naming. It is also copied into every
# worker's environment (the plugin does self.environment.copy()), so each nested
# TES worker's `tes` batch system reads it from its own env. TOIL_TES_ENDPOINT
# is exported too for parity / direct env-var use.
export TOIL_TES_ENDPOINT="$TES_ENDPOINT"

# --- scratch (cwd + TMPDIR + job file) --------------------------------------
# Funnel runs the container read-only; TOIL_WORKDIR is a declared rw volume.
mkdir -p "$TOIL_WORKDIR"
export TOIL_WORKDIR
export TMPDIR="${TOIL_WORKDIR%/}/tmp"
mkdir -p "$TMPDIR"

# Toil creates its default config dir at $HOME/.toil at startup. On a
# --read-only container $HOME (usually /root) is not writable, so point HOME at
# the rw scratch volume. This must happen before toil-cwl-runner is invoked.
export HOME="${TOIL_WORKDIR%/}/home"
mkdir -p "$HOME"

# Note: we do NOT pre-create the job store directory. Toil's FileJobStore creates
# and owns the directory itself (for a local path) and refuses to run when one
# already exists (it would be a prior run's store). For a local path the parent
# (/turbine/scratch, a declared rw volume) is writable, so Toil creates the store
# underneath it. For an S3/remote store Toil talks to it via the AWS_* env and no
# local dir is involved.

# --- resolve the CWL job file -----------------------------------------------
INPUTS_ARG=""
if [ -n "${TOIL_INPUTS:-}" ]; then
    if ! printf '%s' "$TOIL_INPUTS" > "$TOIL_INPUTS_PATH"; then
        die "could not write CWL job inputs to $TOIL_INPUTS_PATH"
    fi
    INPUTS_ARG="$TOIL_INPUTS_PATH"
fi

case "$WORKFLOW_URL" in
    http://*|https://*) ;;
    *)
        if [ ! -f "${WORKFLOW_URL%%#*}" ]; then
            die "workflow CWL not found at $WORKFLOW_URL (expected a local path Funnel materialized)"
        fi
        ;;
esac

# --- build + run ------------------------------------------------------------
log "TES endpoint : $TOIL_TES_ENDPOINT"
log "Workflow     : $WORKFLOW_URL"
log "Job store    : $TOIL_JOB_STORE"
log "Out dir      : $TOIL_OUT"
log "Inputs file  : ${INPUTS_ARG:-<none>}"

# toil-cwl-runner [options] WORKFLOW [JOBFILE]. The optional flags (verbose,
# auth, job file) are appended only when set. --tesEndpoint is passed explicitly
# (see above) rather than via env var.
ARGS=(toil-cwl-runner
    --batchSystem tes
    --user-space-docker-cmd turbine-udocker
    --tesEndpoint "$TES_ENDPOINT"
    --jobStore "$TOIL_JOB_STORE"
    --outdir "$TOIL_OUT"
    --clean "$TOIL_CLEAN"
)
if [ -n "${TES_USER:-}" ]; then
    ARGS+=(--tesUser "$TES_USER")
    if [ -z "${TES_PASSWORD:-}" ]; then die "TES_USER set but TES_PASSWORD is empty"; fi
    ARGS+=(--tesPassword "$TES_PASSWORD")
fi
if [ "${DEBUG:-0}" = "1" ]; then ARGS+=(--logDebug); fi
ARGS+=("$WORKFLOW_URL")
if [ -n "$INPUTS_ARG" ]; then ARGS+=("$INPUTS_ARG"); fi

# Run and propagate the exit code (so the TES task's exit code is meaningful).
exec "${ARGS[@]}"
