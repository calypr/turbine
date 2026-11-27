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
# Two constraints shape this image (see runner/toil.go and the Toil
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

# Pin the coherent Toil 7 + TES plugin set the `tes_examples/toil` path proves:
# the plugin's `toil-batch-system-tes` 2.x requires `toil[aws] 7.x` (its setup
# metadata is `toil[aws]<8,>=7.0`). Without an explicit pin, pip resolves the
# newest Toil (9.x) and downgrades the plugin to its 0.x line — an incoherent
# combination. Pin Toil to 7.x and the plugin to 2.x so they agree.
RUN pip install --no-cache-dir "toil[cwl]>=7.0,<8.0" "toil-batch-system-tes>=2.0,<3.0"

COPY entrypoint.sh /usr/local/bin/turbine-toil-entrypoint
RUN chmod +x /usr/local/bin/turbine-toil-entrypoint \
    && mkdir -p /turbine/pipeline /turbine/outputs /turbine/jobstore /turbine/scratch \
    && chmod -R a+rwX /turbine

# Writable scratch dir (cwd, TMPDIR, the rendered CWL job file). Funnel runs
# the container read-only, so this must be a declared volume.
VOLUME ["/turbine/scratch"]

WORKDIR /turbine

ENTRYPOINT ["/usr/local/bin/turbine-toil-entrypoint"]
