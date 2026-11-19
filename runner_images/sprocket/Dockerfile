# syntax=docker/dockerfile:1
#
# Turbine Sprocket runner image.
#
# This image runs a WDL 1.3 workflow (identified by a cloud URL or a local
# path) through Sprocket's GA4GH Task Execution Service (TES) backend. The
# workflow itself is not baked into the image: it is supplied at run time via
# the `WORKFLOW_URL` env var, and each task step is dispatched as its own TES
# task to the TES endpoint configured via `TES_ENDPOINT` (typically a Funnel
# server). Sprocket's engine-level inputs/outputs and cloud storage are wired
# to the S3 bucket/prefix Turbine computes for the run.
#
# See runner_images/sprocket/README.md for the full environment contract.

ARG BASE_IMAGE=ghcr.io/stjude-rust-labs/sprocket
ARG SPROCKET_VERSION=v0.34.1
FROM ${BASE_IMAGE}:${SPROCKET_VERSION}

# The base image is alpine-based and ships the `sprocket` binary on PATH with
# ENTRYPOINT ["sprocket"]. We override the entrypoint with a small POSIX-sh
# wrapper that renders a `sprocket.toml` from the environment and invokes
# `sprocket run`. We deliberately keep the image dependency-light: the wrapper
# uses only busybox/coreutils already present in the alpine base, so no extra
# packages are needed.
COPY entrypoint.sh /usr/local/bin/turbine-sprocket-entrypoint
RUN chmod +x /usr/local/bin/turbine-sprocket-entrypoint \
    && mkdir -p /turbine/pipeline /turbine/outputs /turbine/scratch \
    && chmod -R a+rwX /turbine

# Workflow pipeline dir (mounted/synced by Funnel), top-level output dir, and
# a scratch dir the wrapper can use for the rendered config and temp files.
# Funnel may run the container read-only, so the scratch dir is a rw volume.
VOLUME ["/turbine/scratch"]

WORKDIR /turbine

ENTRYPOINT ["/usr/local/bin/turbine-sprocket-entrypoint"]
