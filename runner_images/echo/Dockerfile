# syntax=docker/dockerfile:1
#
# Turbine echo runner image.
#
# A deliberately trivial, self-contained runner used for exercising the Turbine
# client/API surface without a real workflow engine. It does not run a pipeline:
# it simply echoes back the inputs it was handed (workflow type, engine,
# params, tags, ...) to its output directory and to the log, and exits 0.
#
# Unlike the Nextflow/Snakemake runners, this one does NOT dispatch steps to a
# TES/Funnel backend. It is a single, dependency-free task: the WES->TES bridge
# (or a direct `docker run`) can use it as a no-op executor whose only job is to
# prove the request plumbing works end to end. See README.md for the full
# environment contract and the tesTask the bridge should emit.

# Keep the image tiny and dependency-free. echo/coreutils is all that is
# needed; we additionally want `jq` so the entrypoint can pretty-print the
# echoed inputs without hand-rolling JSON parsing.
ARG BASE_IMAGE=alpine:3.20
FROM ${BASE_IMAGE}

# jq is optional at runtime: the entrypoint degrades to a plain-text echo when
# it is unavailable, so the image stays usable on minimal bases.
RUN apk add --no-cache bash jq \
    && mkdir -p /echo-out /echo-work

# Output directory. Expected to be bind-mounted to a host location the caller
# can read the echoed inputs from.
ENV ECHO_OUT=/echo-out \
    ECHO_WORK=/echo-work

VOLUME ["/echo-out", "/echo-work"]

WORKDIR /echo-work

COPY entrypoint.sh /usr/local/bin/turbine-echo-entrypoint
RUN chmod +x /usr/local/bin/turbine-echo-entrypoint

ENTRYPOINT ["/usr/local/bin/turbine-echo-entrypoint"]
