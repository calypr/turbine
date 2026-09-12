# syntax=docker/dockerfile:1
#
# Turbine Nextflow runner image.
#
# This image runs a Nextflow pipeline (identified by a git URL or local path)
# through the GA4GH Task Execution Service (TES) executor provided by the
# `nf-ga4gh` Nextflow plugin. It does not contain the pipeline itself: the
# pipeline is fetched at runtime, and each process step is dispatched as its
# own TES task to the TES endpoint configured via the `TES_ENDPOINT` env var
# (typically a Funnel server).
#
# See runners/nextflow/README.md for the full environment contract.

ARG BASE_IMAGE=nextflow/nextflow
ARG NEXTFLOW_VERSION=25.10.0
FROM ${BASE_IMAGE}:${NEXTFLOW_VERSION}

# Version of the nf-ga4gh plugin to bake into the image. The entrypoint pins
# the config plugin id to this same version by default (overridable at runtime
# via NF_GA4GH_VERSION).
ARG NF_GA4GH_VERSION=1.5.0

SHELL ["/bin/bash", "-o", "pipefail", "-c"]

COPY entrypoint.sh /usr/local/bin/turbine-nextflow-entrypoint
COPY tes.config.tpl /opt/runner/tes.config.tpl
RUN chmod +x /usr/local/bin/turbine-nextflow-entrypoint \
    && mkdir -p /nf-work /nf-out

# Nextflow does NOT auto-install plugins declared via `plugins { id ... }` in a
# config. The plugin must be pre-installed into the Nextflow home plugin dir
# ($NXF_HOME/plugins, i.e. /.nextflow/plugins in the base image) before the
# TES executor becomes available. Install it now so the image is self-contained
# and needs no network at run time.
RUN nextflow plugin install "nf-ga4gh@${NF_GA4GH_VERSION}"

# Nextflow cannot treat an s3:// location as a pipeline (it only accepts a local
# path or a git URL as the project to run/pull). When WORKFLOW_URL is an s3://
# bucket/prefix, the entrypoint stages the pipeline objects to a local dir using
# python3 + boto3, then runs that local dir. Install boto3 now (the base image
# has python3 but no pip, so bootstrap pip first).
RUN python3 -m ensurepip --upgrade \
    && python3 -m pip install --no-cache-dir boto3

# The base image ships its framework (NXF_HOME, /.nextflow) root-owned and
# root-only (the one-jar is mode 0600), so the image only works as root. Nextflow
# also writes runtime state (history.lock, cache, .nextflow.log) into NXF_HOME
# and, relative to the working dir, a local .nextflow/. So make the Nextflow
# home AND the default working dir world-read and world-write. This lets the
# runner run as an arbitrary host uid (the local test harness runs the runner as
# the host user so that a native Funnel process can write task results back into
# the shared work dir).
RUN mkdir -p /nf-run && chmod -R a+rwX /.nextflow /nf-run /nf-work /nf-out

# Shared work directory and pipeline output directory. Both are expected to be
# bind-mounted to a host location that the TES/Funnel worker can also reach
# (Nextflow must read step outputs back from the shared work directory).
ENV NXF_WORK=/nf-work \
    NXF_OUT=/nf-out

VOLUME ["/nf-work", "/nf-out"]

WORKDIR /nf-run

ENTRYPOINT ["/usr/local/bin/turbine-nextflow-entrypoint"]
