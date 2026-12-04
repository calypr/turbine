# syntax=docker/dockerfile:1
#
# Turbine Toil runner image.
#
# This image runs a CWL workflow (identified by WORKFLOW_URL) through Toil's
# `toil-cwl-runner` using the `tes` batch system. The workflow itself is not
# baked into the image: it is supplied at run time (Funnel materializes an
# s3:// CWL into WORKFLOW_URL), and each CWL step is dispatched as its own TES
# task to the TES endpoint configured via `TES_ENDPOINT` (typically a Funnel
# server).
#
# Two constraints shape this image (see pkg/runner/toil.go and the Toil
# `toil-batch-system-tes` plugin source):
#
#   - Toil 7 + the CWL runner are INCOMPATIBLE with Python 3.13 (see
#     tes_examples/toil/README.md), so the base is pinned to python:3.12.
#   - Each nested TES worker runs `applianceSelf()`, i.e. the image named by
#     TOIL_APPLIANCE_SELF. We set that to this image's own name so Funnel can
#     run the workers from a local image. Because the worker image name is
#     baked in at build time, the built image MUST be tagged with the name in
#     TOIL_APPLIANCE_SELF (the Makefile does this).
#
# See runner_images/toil/README.md for the full environment contract.

ARG BASE_IMAGE=python:3.12-slim
FROM ${BASE_IMAGE}

# Name the image we want the nested TES workers to run from (see
# `applianceSelf()`). Declared AFTER FROM (and passed as a build arg) so it is
# in scope for the ENV below; the Makefile builds with this value and tags the
# image with the same name.
ARG TOIL_IMAGE=quay.io/calypr/turbine-toil:local
ENV TOIL_APPLIANCE_SELF=${TOIL_IMAGE}

# Toil 9 + the TES plugin. The plugin's setup metadata pins `toil[aws]<8,>=7.0`,
# but Toil 9's AWSJobStore is the ONLY job store that works against a bare S3
# backend: Toil 7's AWSJobStore binds an AWS SimpleDB domain
# (boto3 client("sdb")) that S2/MinIO do not implement, so a Toil 7 S3 job store
# cannot be created against S2. Toil 9 dropped SimpleDB entirely (S3-only), so
# the job store can live in object storage and be shared by the manager and every
# nested TES worker (each worker calls resumeJobStore against the same S3 store)
# -- no shared filesystem needed. The plugin's Toil surface is tiny (BatchSystem
# subclass + a few helpers) and imports cleanly under Toil 9, so we install Toil
# 9 and the plugin with --no-deps to bypass the stale <8 pin.
#
# Toil 9 pins `psutil>=6.1,<8`; psutil 7 ships aarch64 wheels, so (unlike Toil
# 7's psutil<6) no compiler is needed on arm64 and the image stays slim.
#
# The TES plugin (toil-batch-system-tes 2.0.0) also pins `py-tes <1`, which
# resolves to py-tes 0.4.2. That old client hardcodes the legacy TES path
# `<endpoint>/v1/tasks/service-info`, which Funnel (>=0.12) no longer serves
# (it serves `/v1/service-info`), so the batch system dies at startup with
# `404 ... /v1/tasks/service-info`. py-tes 1.1.x probes several prefixes
# (`/ga4gh/tes/v1`, `/v1`, ``) and is API-compatible with the plugin's calls
# (create_task->id, get_task(id, view)->Task, cancel_task(id)->None). Install
# the plugin first (so pip is free to pick py-tes 0.4.2), then force the newer
# py-tes with --no-deps to override the stale pin.
#
# Because py-tes is installed with --no-deps, its own runtime deps are not
# pulled in. Of them, only `attrs` is missing from Toil's dependency set
# (requests and python-dateutil already ship with Toil); py-tes's `tes.client`
# does `from attr import attrs, attrib` at import time, so without attrs the TES
# batch system fails to import and Toil falls back to treating `--tesEndpoint`
# as an unknown flag (its value is then parsed as the workflow URL). Install it
# explicitly. `pytest*` deps in py-tes's requirement list are test-only and are
# intentionally skipped.
#
# `toil[cwl]` does not install boto3/botocore (they live in Toil's `aws` extra,
# which also drags in moto + mypy stubs we do not want). The S3 job store needs
# boto3 at runtime, so install it directly. Toil 9 also imports `mypy_boto3_s3`
# / `mypy_boto3_iam` at module scope in `toil.lib.aws.s3`, so those stub
# packages are runtime requirements too. `moto` (an `aws` extra dep) is a test
# mock and is skipped; `ec2_metadata` is only used on EC2 and imports lazily.
RUN pip install --no-cache-dir "toil[cwl]==9.6.0" \
    && pip install --no-cache-dir "attrs" "boto3>=1.28" \
         "mypy-boto3-s3>=1.28" "mypy-boto3-iam>=1.28" \
    && pip install --no-cache-dir --no-deps "toil-batch-system-tes>=2.0,<3.0" "py-tes>=1.1,<2"

# Backport the S3 compatibility fix from DataBiosphere/toil#5723 until Toil
# ships it. These files are the 9.6.0-compatible versions from that PR.
ADD --chmod=0644 --checksum=sha256:1de3a10414fe1ef0ecd2af99a1dcc4463c2d9108f34c9acc02712a7eac5989c3 https://raw.githubusercontent.com/kellrott/toil/2b26b1b43a1b81661af8d2dea1ffca52ab6dbee3/src/toil/lib/aws/utils.py /usr/local/lib/python3.12/site-packages/toil/lib/aws/utils.py
ADD --chmod=0644 --checksum=sha256:413bad701a30b87654ec91c18f9e32475648dc3217a0621344928ee456bd03ab https://raw.githubusercontent.com/kellrott/toil/2b26b1b43a1b81661af8d2dea1ffca52ab6dbee3/src/toil/lib/aws/s3.py /usr/local/lib/python3.12/site-packages/toil/lib/aws/s3.py

# cwltool runs DockerRequirement images through udocker inside each TES worker.
# Bundle the runtime tools at build time. Pulled layers and container files
# live on the worker's writable scratch volume.
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/* \
    && pip install --no-cache-dir "udocker==1.3.17" \
    && UDOCKER_DIR=/opt/udocker udocker --allow-root install

COPY --chmod=0755 udocker-wrapper.sh /usr/local/bin/turbine-udocker
COPY entrypoint.sh /usr/local/bin/turbine-toil-entrypoint
# sitecustomize.py is auto-imported by Python at startup; it makes the TES
# plugin trust the locally-tagged TOIL_APPLIANCE_SELF instead of probing the
# public registry (which 401s for an unpublished local image). See the file.
COPY sitecustomize.py /usr/local/lib/python3.12/site-packages/sitecustomize.py
RUN chmod +x /usr/local/bin/turbine-toil-entrypoint \
    && mkdir -p /turbine/pipeline /turbine/outputs /turbine/jobstore /turbine/scratch \
    && chmod -R a+rwX /turbine

# Writable scratch dir (cwd, TMPDIR, the rendered CWL job file). Funnel runs
# the container read-only, so this must be a declared volume.
VOLUME ["/turbine/scratch"]

WORKDIR /turbine

ENTRYPOINT ["/usr/local/bin/turbine-toil-entrypoint"]
