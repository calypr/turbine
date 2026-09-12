#!/usr/bin/env bash
#
# Turbine Nextflow runner entrypoint.
#
# Runs a Nextflow pipeline (identified by WORKFLOW_URL) through the GA4GH TES
# executor (nf-ga4gh plugin) against the TES endpoint in TES_ENDPOINT.
#
# Remote (s3://) workflow + input handling
#   Nextflow 25.10 in this image cannot (a) `run` a pipeline located at an
#   s3:// URL, and (b) resolve s3:// strings as `path` process inputs (the
#   S3 provider returns a type Nextflow rejects, and S2 additionally rejects
#   the AWS-SDK-v2 SigV4 requests the provider emits). So both are handled
#   here, in the entrypoint, with boto3:
#     * WORKFLOW_URL s3://  -> staged to a local dir (the pipeline objects).
#     * s3:// param values  -> staged to local files and substituted into the
#                              `params { ... }` config block.
#   The Go/TES side never sees s3:// URLs: Nextflow only ever receives local
#   paths, so the TES task I/O stays local too.
#
# Required env:
#   TES_ENDPOINT    TES/Funnel base URL, no trailing slash (e.g. http://127.0.0.1:8000)
#   WORKFLOW_URL    local path or s3:// URL of a Nextflow pipeline (with main.nf)
#
# Optional env:
#   WORKFLOW_REVISION     branch/tag/commit to run (only meaningful for git URLs)
#   WORKFLOW_PARAMS       JSON object of Nextflow params, e.g. {"file": "s3://..."}
#   WORKFLOW_PARAMS_FILE  path to an existing params file (takes precedence)
#   TES_POLL_INTERVAL     default '5s'
#   TES_TIMEOUT           default '10' (seconds, or a duration string like '10s')
#   TES_AUTH_MODE         'bearer' | 'basic' (optional)
#   TES_AUTH_TOKEN        bearer token (when TES_AUTH_MODE=bearer)
#   TES_BASIC_USER        basic username (when TES_AUTH_MODE=basic)
#   TES_BASIC_PASS        basic password (when TES_AUTH_MODE=basic)
#   NXF_WORK              shared work dir, default /nf-work
#   NXF_OUT               pipeline output dir, default /nf-out
#   NXF_S3_ENDPOINT       S3-compatible endpoint for resolving s3:// URLs
#   NXF_S3_ACCESS_KEY     S3 access key id
#   NXF_S3_SECRET_KEY     S3 secret access key
#   NXF_S3_REGION         S3 region (default 'us-east-1')
#   NEXTFLOW_EXTRA_CONFIG extra config file to append (optional)
#   TES_CONFIG_TEMPLATE   template path, default /opt/runner/tes.config.tpl
#   NF_GA4GH_VERSION      plugin version to pin in config, default 1.5.0
#   DEBUG                 '1' for verbose Nextflow logging to $NXF_OUT/nextflow.log

set -euo pipefail

log() { printf '[turbine-runner] %s\n' "$*" >&2; }
die() { log "ERROR: $*"; exit 1; }

# --- required ---------------------------------------------------------------
: "${TES_ENDPOINT:?TES_ENDPOINT is required (e.g. http://127.0.0.1:8000)}"
: "${WORKFLOW_URL:?WORKFLOW_URL is required (local path or s3:// URL of a pipeline)}"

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
NXF_S3_ENDPOINT="${NXF_S3_ENDPOINT:-}"
NXF_S3_ACCESS_KEY="${NXF_S3_ACCESS_KEY:-}"
NXF_S3_SECRET_KEY="${NXF_S3_SECRET_KEY:-}"
NXF_S3_REGION="${NXF_S3_REGION:-us-east-1}"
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
PARAMS_SOURCE_FILE="$(mktemp -t turbine-params-source.XXXXXX)"
# Staged s3:// inputs MUST live under the shared, Funnel-visible work dir — NOT
# the container-private $TMPDIR. Funnel (a host process) runs the TES task via
# its `docker` driver and reads the task's input paths from its own filesystem;
# its LocalStorage.AllowedDirs covers the runner's shared work dir (NXF_WORK),
# so any input path handed to a TES task must be under NXF_WORK. Staging to the
# container-local /tmp makes the path invisible to Funnel ("path is not in
# allowed directories").
STAGE_ROOT="${NXF_WORK}/.turbine-staged.$$"
mkdir -p "$STAGE_ROOT"
STAGE_ROOT="${STAGE_ROOT%/}"
cleanup() {
    rm -f "$RUNTIME_CONFIG" "$PARAMS_SOURCE_FILE"
    rm -rf "$STAGE_ROOT"
    return 0
}
trap cleanup EXIT

# --- resolve the params source ----------------------------------------------
# Nextflow 25.10's `--params-file` (JSON / .nf / YAML) and the `--params k=v`
# CLI do NOT apply values reliably in this image (params stay null even when
# the file is registered on the run). A `params { ... }` block in a config file
# loaded via `-c`, on the other hand, works. So: read the params source (file
# or JSON string) into one temp file; the Python step below stages any s3://
# values and renders a Groovy `params { ... }` block into the runtime config.
if [[ -n "$WORKFLOW_PARAMS_FILE" ]]; then
    [[ -f "$WORKFLOW_PARAMS_FILE" ]] || die "WORKFLOW_PARAMS_FILE not found: $WORKFLOW_PARAMS_FILE"
    cp "$WORKFLOW_PARAMS_FILE" "$PARAMS_SOURCE_FILE"
elif [[ -n "$WORKFLOW_PARAMS" ]]; then
    printf '%s\n' "$WORKFLOW_PARAMS" > "$PARAMS_SOURCE_FILE"
else
    : > "$PARAMS_SOURCE_FILE"
fi

# --- build the runtime config + stage s3:// params (single Python step) -----
# One Python step: (1) stages the s3:// WORKFLOW_URL pipeline objects to a
# local dir (when applicable), (2) stages any s3:// param values to local
# files (or a dir for a prefix) and rewrites them in the params, (3) renders
# the template — scalar placeholders, the auth block in place of
# __TES_AUTH__, and the top-level `params { ... }` block spliced immediately
# before the `tes {` line. Emitting an s3:// value into a `params {}` block
# would make Nextflow's S3 provider handle the process input, which this
# S2 + AWS-SDK-v2 combo rejects (403 / "Not a valid path value type"), so we
# substitute local paths instead. Staging into $STAGE_ROOT (cleaned on exit)
# keeps the container self-contained.
# Emits "STAGED_WORKFLOW_URL=<path>" on stdout for the caller to capture.
PYCFG_OUT="$( \
    NF_GA4GH_ID="nf-ga4gh@${NF_GA4GH_VERSION}" \
    TES_ENDPOINT="$TES_ENDPOINT" TES_POLL_INTERVAL="$TES_POLL_INTERVAL" TES_TIMEOUT="$TES_TIMEOUT" \
    TES_AUTH_MODE="$TES_AUTH_MODE" TES_AUTH_TOKEN="$TES_AUTH_TOKEN" \
    TES_BASIC_USER="$TES_BASIC_USER" TES_BASIC_PASS="$TES_BASIC_PASS" \
    TEMPLATE_PATH="$TEMPLATE" OUT_PATH="$RUNTIME_CONFIG" \
    PARAMS_SOURCE_PATH="$PARAMS_SOURCE_FILE" \
    STAGE_ROOT="$STAGE_ROOT" WORKFLOW_URL="$WORKFLOW_URL" \
    NXF_S3_ENDPOINT="$NXF_S3_ENDPOINT" NXF_S3_ACCESS_KEY="$NXF_S3_ACCESS_KEY" \
    NXF_S3_SECRET_KEY="$NXF_S3_SECRET_KEY" NXF_S3_REGION="$NXF_S3_REGION" \
    python3 <<'PYCFG'
import json, os, sys

def log(msg):
    print("[turbine-runner] " + msg, file=sys.stderr)

def gv(v):
    if v is None:
        return "null"
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (int, float)):
        return repr(v)
    if isinstance(v, str):
        return "'" + v.replace("\\", "\\\\").replace("'", "\\'") + "'"
    if isinstance(v, list):
        return "[" + ", ".join(gv(x) for x in v) + "]"
    if isinstance(v, dict):
        return "[" + ", ".join(f"{gv(k)}: {gv(x)}" for k, x in v.items()) + "]"
    raise TypeError(f"unsupported type: {type(v)}")

stage_root = os.environ.get("STAGE_ROOT", "")
s3_endpoint = os.environ.get("NXF_S3_ENDPOINT", "")
s3_ak = os.environ.get("NXF_S3_ACCESS_KEY", "")
s3_sk = os.environ.get("NXF_S3_SECRET_KEY", "")
s3_region = os.environ.get("NXF_S3_REGION", "us-east-1") or "us-east-1"

# Lazily-created S3 client (path-style addressing, SigV4) for staging.
_client = None
def s3_client():
    global _client
    if _client is None:
        import boto3
        from botocore.config import Config
        _client = boto3.client(
            "s3",
            endpoint_url=s3_endpoint,
            aws_access_key_id=s3_ak or None,
            aws_secret_access_key=s3_sk or None,
            region_name=s3_region,
            config=Config(s3={"addressing_style": "path"}),
        )
    return _client

def parse_s3(url):
    assert url.startswith("s3://"), url
    rest = url[len("s3://"):]
    if "/" in rest:
        bucket, key = rest.split("/", 1)
    else:
        bucket, key = rest, ""
    return bucket, key

def stage_prefix(bucket, key, sub):
    """Download all objects under prefix `key` into a local dir; return its path."""
    client = s3_client()
    prefix = key + "/" if key else ""
    local_dir = os.path.join(stage_root, sub, "dir") if sub else os.path.join(stage_root, "dir")
    count = 0
    paginator = client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            k = obj["Key"]
            if k == prefix or k.endswith("/"):
                continue
            rel = (k[len(prefix):] if prefix else k).lstrip("/")
            if not rel:
                continue
            dest = os.path.join(local_dir, rel)
            os.makedirs(os.path.dirname(dest) or local_dir, exist_ok=True)
            client.download_file(bucket, k, dest)
            count += 1
            log(f"  staged s3://{bucket}/{k} -> {dest}")
    if count == 0:
        raise SystemExit(f"no objects found under s3://{bucket}/{prefix}")
    log(f"staged {count} object(s) from s3://{bucket}/{prefix}")
    return local_dir

def stage_object(bucket, key, sub):
    """Download a single S3 object to a local file; return its path."""
    client = s3_client()
    base = os.path.basename(key.rstrip("/")) or "object"
    local = os.path.join(stage_root, sub, base) if sub else os.path.join(stage_root, base)
    os.makedirs(os.path.dirname(local) or stage_root, exist_ok=True)
    client.download_file(bucket, key, local)
    log(f"  staged s3://{bucket}/{key} -> {local}")
    return local

def stage_s3_value(url):
    """Resolve an s3:// URL to a local path. Single object -> file; else -> dir."""
    if not s3_endpoint:
        raise SystemExit(f"NXF_S3_ENDPOINT is required to stage s3:// value {url}")
    bucket, key = parse_s3(url)
    if not key:
        return stage_prefix(bucket, "", "")
    client = s3_client()
    try:
        client.head_object(Bucket=bucket, Key=key)
        return stage_object(bucket, key, "")
    except Exception:
        # Not a single object (e.g. a bucket/prefix) — stage as a directory.
        return stage_prefix(bucket, key, "")

# --- 0) stage the s3:// workflow URL, if any --------------------------------
staged_workflow_url = os.environ.get("WORKFLOW_URL", "")
if staged_workflow_url.startswith("s3://"):
    staged_workflow_url = stage_s3_value(staged_workflow_url)
    # A staged pipeline is a directory; Nextflow runs `main.nf` in it.
    if os.path.isdir(staged_workflow_url):
        main_nf = os.path.join(staged_workflow_url, "main.nf")
        if os.path.isfile(main_nf):
            staged_workflow_url = main_nf

# --- 1) resolve s3:// param values to local paths ---------------------------
params_src = open(os.environ["PARAMS_SOURCE_PATH"]).read().strip()
params = {}
if params_src:
    try:
        params = json.loads(params_src)
    except json.JSONDecodeError as e:
        raise SystemExit(f"WORKFLOW_PARAMS is not valid JSON: {e}; source: {params_src[:200]}")
    if not isinstance(params, dict):
        raise SystemExit("WORKFLOW_PARAMS must be a JSON object of param key/value pairs")
    for k, v in list(params.items()):
        if isinstance(v, str) and v.startswith("s3://"):
            local = stage_s3_value(v)
            log(f"  param {k}: {v} -> {local}")
            params[k] = local

# --- 2) render the runtime config -------------------------------------------
tpl_path = os.environ["TEMPLATE_PATH"]
out_path = os.environ["OUT_PATH"]
gf_id = os.environ["NF_GA4GH_ID"]
endpoint = os.environ.get("TES_ENDPOINT", "").rstrip("/")
poll = os.environ.get("TES_POLL_INTERVAL", "5s")
timeout = os.environ.get("TES_TIMEOUT", "10")

tpl = open(tpl_path).read()
tpl = tpl.replace("__NF_GA4GH_ID__", gf_id)
tpl = tpl.replace("{{TES_ENDPOINT}}", endpoint)
tpl = tpl.replace("{{TES_POLL_INTERVAL}}", poll)
tpl = tpl.replace("__TES_TIMEOUT__", timeout)

auth_mode = os.environ.get("TES_AUTH_MODE", "")
auth = ""
if auth_mode == "bearer":
    token = os.environ.get("TES_AUTH_TOKEN", "")
    if not token:
        raise SystemExit("TES_AUTH_MODE=bearer requires TES_AUTH_TOKEN")
    auth = "    oauthToken = '%s'\n" % token
elif auth_mode == "basic":
    u = os.environ.get("TES_BASIC_USER", "")
    p = os.environ.get("TES_BASIC_PASS", "")
    if not u or not p:
        raise SystemExit("TES_AUTH_MODE=basic requires TES_BASIC_USER and TES_BASIC_PASS")
    auth = "    basicUsername = '%s'\n    basicPassword = '%s'\n" % (u, p)
elif auth_mode:
    raise SystemExit(f"unsupported TES_AUTH_MODE: {auth_mode}")
if "    __TES_AUTH__\n" in tpl:
    tpl = tpl.replace("    __TES_AUTH__\n", auth)
elif "    __TES_AUTH__" in tpl:
    tpl = tpl.replace("    __TES_AUTH__", "")

extra_blocks = ""
if params:
    p_lines = ["params {"]
    for k, v in params.items():
        p_lines.append(f"    {k} = {gv(v)}")
    p_lines.append("}")
    extra_blocks += "\n".join(p_lines) + "\n\n"
    log(f"applying {len(params)} workflow param(s)")

if extra_blocks:
    marker = "tes {"
    idx = tpl.find(marker)
    if idx < 0:
        raise SystemExit("template is missing the 'tes {' line — cannot splice params block")
    tpl = tpl[:idx] + extra_blocks + tpl[idx:]

open(out_path, "w").write(tpl)
# Signal the resolved workflow path back to the shell (last stdout line).
print("STAGED_WORKFLOW_URL=" + staged_workflow_url)
PYCFG
)"

# Extract the staged workflow path (fall back to the original if unset).
WORKFLOW_URL="$(printf '%s\n' "$PYCFG_OUT" | awk -F= '/^STAGED_WORKFLOW_URL=/{v=$2} END{print v}')"
[[ -n "$WORKFLOW_URL" ]] || die "could not resolve WORKFLOW_URL after staging"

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
