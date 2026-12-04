#!/usr/bin/env bash
#
# Turbine Nextflow runner entrypoint.
#
# Runs a Nextflow pipeline (identified by WORKFLOW_URL) through the GA4GH TES
# executor (nf-ga4gh plugin) against the TES endpoint in TES_ENDPOINT.
#
# I/O model (v3 — full recursive, S3-backed)
#   This entrypoint does NOT stage any S3 I/O itself. The Turbine server
#   declares the pipeline as the TES task's DIRECTORY input and the run's
#   results as the DIRECTORY output; Funnel (the TES server) materializes the
#   s3:// pipeline + its input files into WORKFLOW_URL (a local dir) BEFORE this
#   starts, and uploads the NXF_OUT directory (where the pipeline's publishDir
#   lands its artifacts) back to S3 after `nextflow run` finishes. See
#   runner_images/nextflow/test/main.nf for the publishDir wiring and
#   pkg/runner/nextflow.go (buildTask) for the TES task I/O declarations.
#
#   The NXF_S3_* variables are still honored (Nextflow's S3 provider may use
#   them for any s3:// references inside pipeline sub-processes), but this
#   entrypoint no longer performs boto3 staging against them.
#
# Required env:
#   TES_ENDPOINT    TES/Funnel base URL, no trailing slash (e.g. http://127.0.0.1:8000)
#   WORKFLOW_URL    local path (a directory containing main.nf, materialized by
#                   Funnel from the s3:// pipeline, or an absolute local path)
#
# Optional env:
#   WORKFLOW_REVISION     branch/tag/commit to run (only meaningful for git URLs)
#   WORKFLOW_PARAMS       JSON object of Nextflow params, e.g. {"file": "/turbine/pipeline/checksum-input.txt"}
#   WORKFLOW_PARAMS_FILE  path to an existing params file (takes precedence)
#   TES_POLL_INTERVAL     default '5s'
#   TES_TIMEOUT           default '10' (seconds, or a duration string like '10s')
#   TES_AUTH_MODE         'bearer' | 'basic' (optional)
#   TES_AUTH_TOKEN        bearer token (when TES_AUTH_MODE=bearer)
#   TES_BASIC_USER        basic username (when TES_AUTH_MODE=basic)
#   TES_BASIC_PASS        basic password (when TES_AUTH_MODE=basic)
#   NXF_WORK              Nextflow -work-dir; local path or s3:// URL, default /tmp/turbine-work
#   NXF_LOCAL_SCRATCH     local rw scratch dir for Nextflow's own launch state
#                         (cwd, $TMPDIR, plugin/secrets cache, staged config);
#                         default /tmp/turbine-scratch
#   NXF_OUT               pipeline output dir, default /tmp/turbine-outputs
#   NXF_S3_ENDPOINT       S3-compatible endpoint (for Nextflow's S3 provider)
#   NXF_S3_ACCESS_KEY     S3 access key id (for Nextflow's S3 provider)
#   NXF_S3_SECRET_KEY     S3 secret access key (for Nextflow's S3 provider)
#   NXF_S3_REGION         S3 region (default 'us-east-1')
#   NEXTFLOW_EXTRA_CONFIG extra config file to append (optional)
#   TES_CONFIG_TEMPLATE   template path, default /opt/runner/tes.config.tpl
#   NF_GA4GH_VERSION      plugin version to pin in config, default 1.5.0
#   TURBINE_RUN_ID        WES run id (optional); rendered as a `tes.tags`
#                         entry so every nested TES task carries the
#                         `turbine.run_id` tag, letting Turbine enumerate the
#                         run's per-task logs
#   DEBUG                 '1' for verbose Nextflow logging to $NXF_OUT/nextflow.log

set -euo pipefail

log() { printf '[turbine-runner] %s\n' "$*" >&2; }
die() { log "ERROR: $*"; exit 1; }

# --- required ---------------------------------------------------------------
: "${TES_ENDPOINT:?TES_ENDPOINT is required (e.g. http://127.0.0.1:8000)}"
: "${WORKFLOW_URL:?WORKFLOW_URL is required (local path of a pipeline dir with main.nf)}"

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
NXF_WORK="${NXF_WORK:-/tmp/turbine-work}"
NXF_LOCAL_SCRATCH="${NXF_LOCAL_SCRATCH:-/tmp/turbine-scratch}"
NXF_OUT="${NXF_OUT:-/tmp/turbine-outputs}"
NXF_S3_ENDPOINT="${NXF_S3_ENDPOINT:-}"
NXF_S3_ACCESS_KEY="${NXF_S3_ACCESS_KEY:-}"
NXF_S3_SECRET_KEY="${NXF_S3_SECRET_KEY:-}"
NXF_S3_REGION="${NXF_S3_REGION:-us-east-1}"
NEXTFLOW_EXTRA_CONFIG="${NEXTFLOW_EXTRA_CONFIG:-}"
NF_GA4GH_VERSION="${NF_GA4GH_VERSION:-1.5.0}"
DEBUG="${DEBUG:-0}"
TEMPLATE="${TES_CONFIG_TEMPLATE:-/opt/runner/tes.config.tpl}"
export TEMPLATE NF_GA4GH_VERSION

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

# WORKFLOW_URL must resolve to the main.nf to execute. When it is an s3://
# pipeline URL, stage the referenced prefix/object under the shared work dir and
# then validate the staged local path (either a directory with main.nf or a file
# itself). A local path is used as-is.
if [[ "$WORKFLOW_URL" =~ ^s3:// ]]; then
    STAGED_WORKFLOW_ROOT="${NXF_LOCAL_SCRATCH%/}/.turbine-staged.$$"
    mkdir -p "$STAGED_WORKFLOW_ROOT"
    WORKFLOW_URL="$(python3 - "$WORKFLOW_URL" "$STAGED_WORKFLOW_ROOT" <<'PY'
import os, sys
from pathlib import Path
import boto3
from botocore.config import Config

s3_url = sys.argv[1]
stage_root = Path(sys.argv[2])
endpoint = os.environ.get('NXF_S3_ENDPOINT', '')
access = os.environ.get('NXF_S3_ACCESS_KEY', '')
secret = os.environ.get('NXF_S3_SECRET_KEY', '')
region = os.environ.get('NXF_S3_REGION', 'us-east-1')
if not s3_url.startswith('s3://'):
    raise SystemExit(f'unsupported S3 URL: {s3_url}')
if not endpoint or not access or not secret:
    raise SystemExit('s3:// WORKFLOW_URL requires NXF_S3_ENDPOINT, NXF_S3_ACCESS_KEY, and NXF_S3_SECRET_KEY')

parsed = s3_url.replace('s3://', '', 1)
bucket, _, key = parsed.partition('/')
if not bucket or not key:
    raise SystemExit(f'bad s3:// workflow URL: {s3_url}')
key = key.strip('/')

client = boto3.client(
    's3',
    endpoint_url=endpoint,
    aws_access_key_id=access,
    aws_secret_access_key=secret,
    region_name=region,
    config=Config(signature_version='s3v4', s3={'addressing_style': 'path'}),
)
resp = client.list_objects_v2(Bucket=bucket, Prefix=key)
objs = resp.get('Contents') or []
if not objs:
    raise SystemExit(f'workflow not found in s3:// URL: {s3_url}')

# Download each matching object under the temporary staging root, preserving the
# relative object path so a prefix like s3://bucket/pipeline is materialized as
# a local directory containing pipeline/main.nf.
for obj in objs:
    src_key = obj['Key']
    if key:
        rel = src_key[len(key):].lstrip('/') if src_key.startswith(key) else Path(src_key).name
    else:
        rel = src_key
    if not rel:
        rel = Path(src_key).name
    local_path = stage_root / rel
    local_path.parent.mkdir(parents=True, exist_ok=True)
    client.download_file(bucket, src_key, str(local_path))

# If the URL represented a prefix or a directory, return the staged prefix dir.
# For a single file object, return the file itself.
if key and any(obj['Key'].startswith(key + '/') for obj in objs):
    staged_dir = stage_root / key
    if staged_dir.exists():
        print(staged_dir)
    else:
        print(stage_root)
else:
    first = objs[0]['Key']
    print(stage_root / Path(first).name)
PY
)"
    WORKFLOW_URL="${WORKFLOW_URL%/}"
fi

if [[ -d "$WORKFLOW_URL" ]]; then
    MAIN_NF="${WORKFLOW_URL%/}/main.nf"
    [[ -f "$MAIN_NF" ]] || die "workflow dir has no main.nf: $MAIN_NF"
    WORKFLOW_URL="$MAIN_NF"
elif [[ ! -f "$WORKFLOW_URL" ]]; then
    die "WORKFLOW_URL is neither a directory nor an existing file: $WORKFLOW_URL"
fi

# --- temp files + cleanup ---------------------------------------------------
# Funnel runs this container with `--read-only`, so /tmp (mktemp's default) is
# not writable. NXF_LOCAL_SCRATCH is always a declared rw volume (NXF_WORK may
# now be a remote s3:// URL), so stage the runtime config + params source there.
mkdir -p "$NXF_LOCAL_SCRATCH"
RUNTIME_CONFIG="$(mktemp -p "$NXF_LOCAL_SCRATCH" turbine-tes-config.XXXXXX)"
PARAMS_SOURCE_FILE="$(mktemp -p "$NXF_LOCAL_SCRATCH" turbine-params-source.XXXXXX)"
export RUNTIME_CONFIG PARAMS_SOURCE_FILE
cleanup() {
    rm -f "$RUNTIME_CONFIG" "$PARAMS_SOURCE_FILE"
    return 0
}
trap cleanup EXIT

# --- resolve the params source ----------------------------------------------
# Nextflow 25.10's `--params-file` (JSON / .nf / YAML) and the `--params k=v`
# CLI do NOT apply values reliably in this image, so a `params { ... }` block in
# a config file loaded via `-c` is used instead. Read the params source (file or
# JSON string) into one temp file; the Python step below renders it into the
# runtime config as a `params { ... }` block.
if [[ -n "$WORKFLOW_PARAMS_FILE" ]]; then
    [[ -f "$WORKFLOW_PARAMS_FILE" ]] || die "WORKFLOW_PARAMS_FILE not found: $WORKFLOW_PARAMS_FILE"
    cp "$WORKFLOW_PARAMS_FILE" "$PARAMS_SOURCE_FILE"
elif [[ -n "$WORKFLOW_PARAMS" ]]; then
    printf '%s\n' "$WORKFLOW_PARAMS" > "$PARAMS_SOURCE_FILE"
else
    : > "$PARAMS_SOURCE_FILE"
fi

# When the workflow params include s3:// references, stage them into the shared
# work dir and rewrite the JSON to the local paths Nextflow should read. The
# runner container never talks to S3 directly for workflow execution; Nextflow
# only sees absolute local file paths once the param block is generated.
if [[ -s "$PARAMS_SOURCE_FILE" ]]; then
    python3 - "$PARAMS_SOURCE_FILE" "$NXF_LOCAL_SCRATCH" <<'PY'
import json, os, sys
from pathlib import Path
import boto3
from botocore.config import Config

params_path = Path(sys.argv[1])
work_root = Path(sys.argv[2])
if not params_path.exists():
    raise SystemExit(f'params source not found: {params_path}')

with params_path.open() as fh:
    data = json.load(fh)
if not isinstance(data, dict):
    raise SystemExit('WORKFLOW_PARAMS must be a JSON object of param key/value pairs')

endpoint = os.environ.get('NXF_S3_ENDPOINT', '')
access = os.environ.get('NXF_S3_ACCESS_KEY', '')
secret = os.environ.get('NXF_S3_SECRET_KEY', '')
region = os.environ.get('NXF_S3_REGION', 'us-east-1')

staging_root = work_root / '.turbine-staged-params'
staging_root.mkdir(parents=True, exist_ok=True)

client = None
if endpoint and access and secret:
    client = boto3.client(
        's3',
        endpoint_url=endpoint,
        aws_access_key_id=access,
        aws_secret_access_key=secret,
        region_name=region,
        config=Config(signature_version='s3v4', s3={'addressing_style': 'path'}),
    )


def stage_value(value):
    if not isinstance(value, str) or not value.startswith('s3://'):
        return value
    if client is None:
        raise SystemExit(f'S3 workflow param {value} requires NXF_S3_* credentials')
    parsed = value.replace('s3://', '', 1)
    bucket, _, key = parsed.partition('/')
    if not bucket or not key:
        raise SystemExit(f'bad s3:// workflow param: {value}')
    local_file = staging_root / Path(key).name
    local_file.parent.mkdir(parents=True, exist_ok=True)
    client.download_file(bucket, key, str(local_file))
    return str(local_file)

for key, value in list(data.items()):
    if isinstance(value, dict):
        data[key] = {k: stage_value(v) if isinstance(v, str) and v.startswith('s3://') else v for k, v in value.items()}
    elif isinstance(value, list):
        data[key] = [stage_value(v) if isinstance(v, str) and v.startswith('s3://') else v for v in value]
    elif isinstance(value, str) and value.startswith('s3://'):
        data[key] = stage_value(value)

with params_path.open('w') as fh:
    json.dump(data, fh)
PY
fi

# --- build the runtime TES config (single Python step) ----------------------
# One Python step: (1) reads the params source (file or JSON string), (2) renders
# tes.config.tpl — substituting the scalar placeholders, the auth block in place
# of __TES_AUTH__, and splicing a top-level `params { ... }` block immediately
# before the `tes {` line. This keeps the NF_GA4GH_ID / TES_ENDPOINT /
# TES_POLL_INTERVAL / TES_TIMEOUT / auth values consistent with the entrypoint's
# own sanity checks above.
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

tpl_path = os.environ["TEMPLATE"]
out_path = os.environ["RUNTIME_CONFIG"]
gf_id = "nf-ga4gh@" + os.environ["NF_GA4GH_VERSION"]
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

# When Turbine passes TURBINE_RUN_ID, render a `tags { ... }` block so the
# nf-ga4gh executor stamps every nested TES task with `turbine.run_id`. Turbine
# then finds those nested tasks via ListTasks (tag filter) to populate the run's
# task_logs. Left empty when the env var is unset.
run_id = os.environ.get("TURBINE_RUN_ID", "").strip()
tags = ""
if run_id:
    run_id = run_id.replace("\\", "\\\\").replace("'", "\\'")
    tags = (
        "    tags {\n"
        "        \"turbine.run_id\" = '%s'\n"
        "    }\n" % run_id
    )
if "    __TES_TAGS__\n" in tpl:
    tpl = tpl.replace("    __TES_TAGS__\n", tags)
elif "    __TES_TAGS__" in tpl:
    tpl = tpl.replace("    __TES_TAGS__", tags)

# nf-amazon needs its own client config to reach a non-AWS S3-compatible
# endpoint (e.g. S2 in local testing) — required whenever NXF_WORK is an s3://
# URL, and otherwise harmless/unused.
s3_endpoint = os.environ.get("NXF_S3_ENDPOINT", "")
aws_block = ""
if s3_endpoint:
    s3_access_key = os.environ.get("NXF_S3_ACCESS_KEY", "")
    s3_secret_key = os.environ.get("NXF_S3_SECRET_KEY", "")
    s3_region = os.environ.get("NXF_S3_REGION", "us-east-1")
    aws_block = (
        "aws {\n"
        "    region = '%s'\n"
        "    accessKey = '%s'\n"
        "    secretKey = '%s'\n"
        "    client {\n"
        "        endpoint = '%s'\n"
        "        s3PathStyleAccess = true\n"
        "    }\n"
        "}\n\n"
    ) % (s3_region, s3_access_key, s3_secret_key, s3_endpoint)
if "__AWS_CONFIG__\n" in tpl:
    tpl = tpl.replace("__AWS_CONFIG__\n", aws_block)
elif "__AWS_CONFIG__" in tpl:
    tpl = tpl.replace("__AWS_CONFIG__", aws_block)

params_src = open(os.environ["PARAMS_SOURCE_FILE"]).read().strip()
params = {}
if params_src:
    try:
        params = json.loads(params_src)
    except json.JSONDecodeError as e:
        raise SystemExit(f"WORKFLOW_PARAMS is not valid JSON: {e}; source: {params_src[:200]}")
    if not isinstance(params, dict):
        raise SystemExit("WORKFLOW_PARAMS must be a JSON object of param key/value pairs")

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
PYCFG

# --- build + run ------------------------------------------------------------
# Nextflow writes its local launch-dir cache (./.nextflow/history.lock etc.)
# relative to CWD. The image's default WORKDIR ($NXF_HOME aside) is on the
# container's read-only rootfs under Funnel's `--read-only` docker run, so
# launch from NXF_LOCAL_SCRATCH instead — it is always a declared rw volume
# (unlike NXF_WORK, which may now be a remote s3:// URL).
mkdir -p "$NXF_LOCAL_SCRATCH"
cd "$NXF_LOCAL_SCRATCH"

# The nextflow launcher script itself also creates temp files (mktemp-style
# "/tmp/nxf-<id>") honoring $TMPDIR, which defaults to /tmp — not writable
# under Funnel's `--read-only` docker run. Redirect it under NXF_LOCAL_SCRATCH.
export TMPDIR="${NXF_LOCAL_SCRATCH%/}/tmp"
mkdir -p "$TMPDIR"

# NXF_HOME (default /.nextflow, baked in at image build time with the
# nf-ga4gh plugin pre-installed) is also on the read-only rootfs at runtime, so
# Nextflow can't write its secrets store / plugin cache there ("Unable to load
# secrets provider", then a silent non-zero exit). Copy it once into
# NXF_LOCAL_SCRATCH (rw) and point NXF_HOME there so plugin resolution still
# finds nf-ga4gh without needing network access.
if [[ -d "${NXF_HOME:-}" ]]; then
    WRITABLE_NXF_HOME="${NXF_LOCAL_SCRATCH%/}/.nxf-home"
    if [[ ! -d "$WRITABLE_NXF_HOME" ]]; then
        cp -a "$NXF_HOME" "$WRITABLE_NXF_HOME"
    fi
    export NXF_HOME="$WRITABLE_NXF_HOME"
fi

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
# The checker pipeline's `publishDir` reads NXF_OUT from its environment; make
# sure it is set even when the caller did not pass it (falls back to the
# /tmp/turbine-outputs default above, which the runner contract treats as the
# standard output dir when unset).
export NXF_OUT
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
