#!/usr/bin/env bash
#
# local-test.sh — Nextflow-specific thin wrapper over the shared
# "run a runner against a local Funnel TES server" harness.
#
# This is the S3 end-to-end test. It exercises the exact path the real system
# uses: the Nextflow pipeline and the file it processes BOTH live in the local
# S3 (S2) server, and are referenced by `s3://` URLs —
#   * the pipeline:        WORKFLOW_URL    = s3://<bucket>/pipeline
#   * the input file:      WORKFLOW_PARAMS = {"file":"s3://<bucket>/pipeline/checksum-input.txt"}
#
# The pipeline (test/main.nf) is a single CHECKSUM process that emits the md5,
# sha1 and sha256 digests of the input file. Because the test generates the
# input file with deterministic bytes and precomputes those digests on the
# host, the assertion can verify the runner produced the correct checksums —
# proving that (a) the pipeline was pulled from S3, (b) the s3:// input param
# was resolved and staged, and (c) the digest came back through TES correctly.
#
# Data flow (only two processes ever touch S3):
#   host test  --boto3 put--> S2 (127.0.0.1:9000)          [upload script+input]
#   runner     --nextflow S3--> S2 (host.docker.internal:9000)  [pull pipeline+input]
#   Funnel(host) --local bind-mount--> step containers       [TES task I/O]
#
# The runner contract for Nextflow — env, pre-run S3 upload, and assertions —
# is defined here, then the shared harness (test/runner-test.sh) is sourced,
# which launches Funnel + S2, runs this runner's image, and calls back.
#
# Usage:
#   make runner-nextflow-s3-local
#   # or directly:
#   bash runners/nextflow/local-test.sh
#
# Environment (all optional, sensible defaults):
#   RUNNER_IMAGE     Runner image to test (default quay.io/calypr/turbine-nextflow:local)
#   NF_GA4GH_VERSION Pin the nf-ga4gh plugin version (default: latest)
#   + the shared-harness env (RUNNER_TEST_WORKSPACE, FUNNEL_GET, FUNNEL_VERSION, …)
#     and the S2 env (S2_PORT/S2_USER/S2_PASSWORD/S2_BUCKET, …), documented in
#     test/runner-test.sh and test/s2.sh.
#
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TEST_DIR="${SCRIPT_DIR}/test"   # the Nextflow pipeline lives here (test/main.nf)
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
S3_UPLOAD="${REPO_ROOT}/test/s3_upload.py"

# --- runner defaults ---------------------------------------------------------
RUNNER_IMAGE="${RUNNER_IMAGE:-quay.io/calypr/turbine-nextflow:local}"
NF_GA4GH_VERSION="${NF_GA4GH_VERSION:-}"

# --- S3 (S2) layout for this test -------------------------------------------
# The pipeline and its input file live under this bucket/key prefix.
S3_BUCKET="${S3_BUCKET:-funnel}"
S3_PREFIX="${S3_PREFIX:-pipeline}"
PIPELINE_URL="s3://${S3_BUCKET}/${S3_PREFIX}"          # WORKFLOW_URL (pipeline dir)
INPUT_KEY="${S3_PREFIX}/checksum-input.txt"
INPUT_URL="s3://${S3_BUCKET}/${INPUT_KEY}"             # the file to checksum
# Endpoint as seen by the RUNNER (container) — the harness maps
# host.docker.internal to the docker bridge gateway, so this reaches S2 on
# the host. (Funnel/the host use 127.0.0.1:9000 instead.)
NXF_S3_ENDPOINT="${NXF_S3_ENDPOINT:-http://host.docker.internal:${S2_PORT:-9000}}"
S2_HOST_ENDPOINT="${S2_HOST_ENDPOINT:-http://127.0.0.1:${S2_PORT:-9000}}"
# Deterministic input payload (known bytes => precomputable checksums).
INPUT_PAYLOAD='Turbine S3 checksum test input
Hello, Turbine!
Line 2 of deterministic payload
'

# --- runner contract for Nextflow -------------------------------------------
# The shared harness (test/runner-test.sh) calls these back, in this order:
#   runner_name → runner_check → runner_env → runner_mounts → runner_assert
# Shared state available here: RUNNER_ENV (assoc array), RUNNER_MOUNT_SPECS
# (array), SHARED_HOST, OUT_HOST, TES_ENDPOINT, RUNNER_OUT_CONTAINER.

runner_name() {
  printf 'nextflow\n'
}

runner_check() {
  if ! docker image inspect "$RUNNER_IMAGE" >/dev/null 2>&1; then
    die "Nextflow runner image not found: ${RUNNER_IMAGE}. Run 'make runner-nextflow' first."
  fi
}

# The env the nf-ga4gh plugin needs to find and drive the TES server, plus the
# S3 access the pipeline needs to resolve its own s3:// inputs. The harness has
# already populated RUNNER_ENV[TES_ENDPOINT]; add the rest.
runner_env() {
  # The pipeline is referenced by its s3:// URL (a Nextflow pipeline directory).
  RUNNER_ENV[WORKFLOW_URL]="$PIPELINE_URL"
  # The file to checksum is passed as a pipeline param, also an s3:// URL.
  RUNNER_ENV[WORKFLOW_PARAMS]="{\"file\": \"${INPUT_URL}\"}"
  # Identity mount: NXF_WORK is the REAL host path so the task workdir string
  # the runner submits via TES is one Funnel's local driver can bind-mount.
  RUNNER_ENV[NXF_WORK]="${SHARED_HOST}/nf"
  RUNNER_ENV[NXF_OUT]="${RUNNER_OUT_CONTAINER}"
  RUNNER_ENV[TES_POLL_INTERVAL]="5s"
  RUNNER_ENV[TES_TIMEOUT]="10"
  if [[ -n "${NF_GA4GH_VERSION}" ]]; then
    RUNNER_ENV[NF_GA4GH_VERSION]="${NF_GA4GH_VERSION}"
  fi
  # S3 access for Nextflow to pull the s3:// pipeline + s3:// input file.
  RUNNER_ENV[NXF_S3_ENDPOINT]="$NXF_S3_ENDPOINT"
  RUNNER_ENV[NXF_S3_ACCESS_KEY]="${S2_USER:-s2user}"
  RUNNER_ENV[NXF_S3_SECRET_KEY]="${S2_PASSWORD:-s2pass}"
  RUNNER_ENV[NXF_S3_REGION]="us-east-1"
  if [[ -n "${DEBUG:-}" ]]; then
    RUNNER_ENV[DEBUG]="$DEBUG"
  fi
}

# Upload the pipeline script AND the generated input file to S2 (host -> S2).
# This runs on the host (before the runner container starts) via boto3, so the
# container only needs to read from S3. Called by the harness via runner_pre_run.
runner_pre_run() {
  command -v python3 >/dev/null 2>&1 || die "python3 is required to upload to S2"
  [[ -f "$S3_UPLOAD" ]] || die "s3_upload.py not found at $S3_UPLOAD"
  [[ -f "${TEST_DIR}/main.nf" ]] || die "pipeline not found: ${TEST_DIR}/main.nf"

  local input_local
  input_local="$(mktemp "${RUNNER_TEST_WORKSPACE}/input.XXXXXX.txt")"
  printf '%s' "$INPUT_PAYLOAD" > "$input_local"
  EXPECTED_MD5="$(md5sum "$input_local" | awk '{print $1}')"
  EXPECTED_SHA1="$(sha1sum "$input_local" | awk '{print $1}')"
  EXPECTED_SHA256="$(sha256sum "$input_local" | awk '{print $1}')"
  # keep the temp input for debugging; it is inside the per-run dir (auto-cleaned)
  echo "expected checksums (from generated input):"
  echo "  md5    = ${EXPECTED_MD5}"
  echo "  sha1   = ${EXPECTED_SHA1}"
  echo "  sha256 = ${EXPECTED_SHA256}"

  log "uploading pipeline ${TEST_DIR}/main.nf -> ${PIPELINE_URL}/main.nf"
  S3_ENDPOINT="$S2_HOST_ENDPOINT" S3_ACCESS_KEY="${S2_USER:-s2user}" S3_SECRET_KEY="${S2_PASSWORD:-s2pass}" \
    python3 "$S3_UPLOAD" "${TEST_DIR}/main.nf" "${S3_BUCKET}/${S3_PREFIX}/main.nf"

  log "uploading input ${input_local} -> ${INPUT_URL}"
  S3_ENDPOINT="$S2_HOST_ENDPOINT" S3_ACCESS_KEY="${S2_USER:-s2user}" S3_SECRET_KEY="${S2_PASSWORD:-s2pass}" \
    python3 "$S3_UPLOAD" "${input_local}" "${S3_BUCKET}/${INPUT_KEY}"
}

# The checksum pipeline must have produced the correct digests for the input.
# $1 is the host-side output dir (OUT_HOST).
#
# NOTE: with the nf-ga4gh TES executor, emitted files are surfaced in the TES
# task WORK dir (SHARED_HOST), NOT gathered into the Nextflow --outdir — that is
# the GA4GH TES output model (the client reads outputs back from the task, not a
# local outdir dir). So search the work dir first, then the out dir as a
# fallback for runners/executors that do honor --outdir.
runner_assert() {
  local out="$1"

  # Locate each emitted checksum file (newest first, in case of stale copies).
  local md5_file sha1_file sha256_file
  md5_file="$(find "$SHARED_HOST" "$out" -name 'checksums.md5' -type f -print 2>/dev/null | sort | tail -n1 || true)"
  sha1_file="$(find "$SHARED_HOST" "$out" -name 'checksums.sha1' -type f -print 2>/dev/null | sort | tail -n1 || true)"
  sha256_file="$(find "$SHARED_HOST" "$out" -name 'checksums.sha256' -type f -print 2>/dev/null | sort | tail -n1 || true)"

  [[ -n "$md5_file" && -n "$sha1_file" && -n "$sha256_file" ]] \
    || die "expected checksums.{md5,sha1,sha256} (in work dir ${SHARED_HOST} or out dir ${out})"

  echo "=== checksums.md5 (${md5_file}) ===";   cat "$md5_file";   echo
  echo "=== checksums.sha1 (${sha1_file}) ==="; cat "$sha1_file";  echo
  echo "=== checksums.sha256 (${sha256_file}) ==="; cat "$sha256_file"; echo

  local got_md5 got_sha1 got_sha256
  got_md5="$(awk 'NR==1{print $1}' "$md5_file")"
  got_sha1="$(awk 'NR==1{print $1}' "$sha1_file")"
  got_sha256="$(awk 'NR==1{print $1}' "$sha256_file")"

  [[ "$got_md5"    == "$EXPECTED_MD5"    ]] || die "md5 mismatch:    got '${got_md5}'    want '${EXPECTED_MD5}'"
  [[ "$got_sha1"   == "$EXPECTED_SHA1"   ]] || die "sha1 mismatch:   got '${got_sha1}'   want '${EXPECTED_SHA1}'"
  [[ "$got_sha256" == "$EXPECTED_SHA256" ]] || die "sha256 mismatch: got '${got_sha256}' want '${EXPECTED_SHA256}'"

  echo "OK: checksums match the precomputed digests of the uploaded input file"

  # Best-effort: show the Nextflow trace if present.
  local trace
  trace="$(find "$SHARED_HOST" "$out" -name 'trace.txt' -print -quit 2>/dev/null || true)"
  if [[ -n "$trace" ]]; then
    echo "=== trace.txt (first 40 lines) ==="
    head -n 40 "$trace"
  fi
}

# --- hand off to the shared harness -----------------------------------------
# Last line of the wrapper: the harness prepares the workspace, launches
# Funnel, runs $RUNNER_IMAGE against it, and then calls runner_assert.
source "${SCRIPT_DIR}/../../test/runner-test.sh"
