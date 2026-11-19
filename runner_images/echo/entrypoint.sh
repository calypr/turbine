#!/usr/bin/env bash
#
# Turbine echo runner entrypoint.
#
# A trivial, dependency-free runner for testing the Turbine client and WES/API
# plumbing end to end. It does NOT run a workflow engine. It simply echoes back
# the inputs it was handed -- workflow type/version/url, engine, params, tags --
# both to the log and to a JSON file in the output directory, then exits.
#
# This is the reference "no-op executor": the WES->TES bridge (or a direct
# `docker run`) can use it as a stand-in for a real runner image to prove that
# request submission, routing, status polling, and output retrieval all work.
#
# Env (all optional; sensible defaults are used when unset):
#   WORKFLOW_TYPE            WES workflow_type (e.g. CWL, WDL)
#   WORKFLOW_TYPE_VERSION    WES workflow_type_version (e.g. v1.2, 1.1)
#   WORKFLOW_URL             WES workflow_url
#   WORKFLOW_PARAMS          JSON object string of workflow parameters
#   WORKFLOW_ENGINE          WES workflow_engine (e.g. echo)
#   WORKFLOW_ENGINE_VERSION  WES workflow_engine_version
#   WORKFLOW_ENGINE_PARAMETERS JSON object string of engine parameters
#   TAGS                     JSON object string of run tags
#   ECHO_OUT                 output dir, default /echo-out
#   ECHO_WORK                work dir,   default /echo-work
#   ECHO_FILE                name of the echoed-inputs file written to ECHO_OUT,
#                            default echo-input.json
#   ECHO_EXIT                exit code to return, default 0 (set e.g. to 7 to
#                            simulate an EXECUTOR_ERROR)
#   ECHO_DELAY               seconds to sleep before exiting, default 0 (useful
#                            to exercise status polling: e.g. ECHO_DELAY=5)
#   DEBUG                    '1' to echo every input verbosely

set -euo pipefail

log() { printf '[turbine-echo] %s\n' "$*" >&2; }
die() { log "ERROR: $*"; exit 1; }

# --- optional inputs with defaults -----------------------------------------
WORKFLOW_TYPE="${WORKFLOW_TYPE:-}"
WORKFLOW_TYPE_VERSION="${WORKFLOW_TYPE_VERSION:-}"
WORKFLOW_URL="${WORKFLOW_URL:-}"
WORKFLOW_PARAMS="${WORKFLOW_PARAMS:-}"
WORKFLOW_ENGINE="${WORKFLOW_ENGINE:-echo}"
WORKFLOW_ENGINE_VERSION="${WORKFLOW_ENGINE_VERSION:-}"
WORKFLOW_ENGINE_PARAMETERS="${WORKFLOW_ENGINE_PARAMETERS:-}"
TAGS="${TAGS:-}"
ECHO_OUT="${ECHO_OUT:-/echo-out}"
ECHO_WORK="${ECHO_WORK:-/echo-work}"
ECHO_FILE="${ECHO_FILE:-echo-input.json}"
ECHO_EXIT="${ECHO_EXIT:-0}"
ECHO_DELAY="${ECHO_DELAY:-0}"
DEBUG="${DEBUG:-0}"

# --- working + output dirs --------------------------------------------------
mkdir -p "$ECHO_WORK" "$ECHO_OUT"

# Echo the raw inputs to the log first, so they are always visible even if the
# JSON step below fails.
log "echoing inputs:"
log "  workflow_type           : ${WORKFLOW_TYPE:-<unset>}"
log "  workflow_type_version   : ${WORKFLOW_TYPE_VERSION:-<unset>}"
log "  workflow_url            : ${WORKFLOW_URL:-<unset>}"
log "  workflow_engine         : ${WORKFLOW_ENGINE}"
log "  workflow_engine_version : ${WORKFLOW_ENGINE_VERSION:-<unset>}"
log "  workflow_params         : ${WORKFLOW_PARAMS:-<unset>}"
log "  workflow_engine_params  : ${WORKFLOW_ENGINE_PARAMETERS:-<unset>}"
log "  tags                    : ${TAGS:-<unset>}"

# --- assemble the echoed inputs document ------------------------------------
# Build a JSON document describing the run. When `jq` is available we emit a
# well-formed, pretty-printed object; otherwise we fall back to a plain-text
# record so the runner works on a bare base image without jq.
OUT_PATH="${ECHO_OUT}/${ECHO_FILE}"
HAS_JQ=0
if command -v jq >/dev/null 2>&1; then
  HAS_JQ=1
fi

if [[ "$HAS_JQ" == "1" ]]; then
  # Each value is fed via --arg/--argjson so quoting is handled correctly.
  # Empty JSON fields become null rather than an empty object.
  params_json="${WORKFLOW_PARAMS:-null}"
  engine_params_json="${WORKFLOW_ENGINE_PARAMETERS:-null}"
  tags_json="${TAGS:-null}"

   # An unset string input arrives as the empty string, which jq's `//` treats
   # as truthy (so `"" // null` yields ""). Convert empty -> null explicitly so
   # absent inputs render as JSON null, matching the documented contract.
   # The JSON fields (params/engine_params/tags) already arrive as `null` when
   # unset, so they pass through unchanged.
   jq -n \
      --arg wf_type "${WORKFLOW_TYPE}" \
      --arg wf_type_version "${WORKFLOW_TYPE_VERSION}" \
      --arg wf_url "${WORKFLOW_URL}" \
      --arg wf_engine "${WORKFLOW_ENGINE}" \
      --arg wf_engine_version "${WORKFLOW_ENGINE_VERSION}" \
      --argjson wf_params "${params_json}" \
      --argjson wf_engine_params "${engine_params_json}" \
      --argjson tags "${tags_json}" \
   '{
        workflow_type:           (if ($wf_type // "") == "" then null else $wf_type end),
        workflow_type_version:   (if ($wf_type_version // "") == "" then null else $wf_type_version end),
        workflow_url:            (if ($wf_url // "") == "" then null else $wf_url end),
        workflow_engine:         (if ($wf_engine // "") == "" then null else $wf_engine end),
        workflow_engine_version: (if ($wf_engine_version // "") == "" then null else $wf_engine_version end),
        workflow_params: $wf_params,
        workflow_engine_parameters: $wf_engine_params,
        tags: $tags
      }' > "$OUT_PATH"
else
  log "jq not found; writing a plain-text echo record instead of JSON"
  {
    printf 'workflow_type           : %s\n' "${WORKFLOW_TYPE:-<unset>}"
    printf 'workflow_type_version   : %s\n' "${WORKFLOW_TYPE_VERSION:-<unset>}"
    printf 'workflow_url            : %s\n' "${WORKFLOW_URL:-<unset>}"
    printf 'workflow_engine         : %s\n' "${WORKFLOW_ENGINE}"
    printf 'workflow_engine_version : %s\n' "${WORKFLOW_ENGINE_VERSION:-<unset>}"
    printf 'workflow_params         : %s\n' "${WORKFLOW_PARAMS:-<unset>}"
    printf 'workflow_engine_parameters: %s\n' "${WORKFLOW_ENGINE_PARAMETERS:-<unset>}"
    printf 'tags                    : %s\n' "${TAGS:-<unset>}"
  } > "$OUT_PATH"
fi

# --- show what we wrote -----------------------------------------------------
echo "=== ${ECHO_FILE} (in ${ECHO_OUT}) ==="
cat "$OUT_PATH"
echo

# --- optional delay + exit code --------------------------------------------
# ECHO_DELAY lets a caller exercise status polling: the task stays "running"
# for N seconds before it reports completion.
if [[ -n "$ECHO_DELAY" && "$ECHO_DELAY" -gt 0 ]]; then
  log "sleeping ${ECHO_DELAY}s before exit"
  sleep "$ECHO_DELAY"
fi

log "echo complete (exit ${ECHO_EXIT})"
if [[ "$DEBUG" == "1" ]]; then
  log "out dir contents:"
  ls -la "$ECHO_OUT" >&2 || true
fi

exit "$ECHO_EXIT"
