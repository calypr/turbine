# Turbine Nextflow runner

A Docker image that runs a **Nextflow** pipeline through the GA4GH **Task
Execution Service (TES)** executor, using the [`nf-ga4gh` Nextflow plugin](https://github.com/comp-bio-tasks/nf-ga4gh).
It does **not** contain the pipeline: the pipeline is fetched at runtime and
each process step is dispatched as its own TES task to the TES endpoint
configured via the `TES_ENDPOINT` environment variable (typically a
[Funnel](https://github.com/calypr/funnel) server).

This is the first of Turbine's workflow runners. It is intentionally
self-contained so it can be built and validated on its own against a local
Funnel, independent of the Turbine WES→TES bridge.

## How it fits in the Turbine design

```
client (WES)                                   runner container (this image)
   │  POST /ga4gh/wes/v1/runs                       │  nextflow run <url>
   ▼                                                │   (nf-ga4gh: process.executor='tes')
Turbine ── TES task (this image as executor) ──────►│
   │                                                │  POST /ga4gh/tes/v1/tasks  (each step)
   └──────────── Funnel (TES server) ◄──────────────┘
                      │ local compute backend
                      ▼
              docker run quay.io/nextflow/bash   (executes each step)
```

Turbine submits a **single** top-level TES task whose `executors[0].image` is
this runner image. Inside, Nextflow submits each pipeline step as its own TES
task back to Funnel, which spawns per-step containers.

## Build

```bash
make runner-nextflow
# equivalent:
#   docker build \
#     --build-arg BASE_IMAGE=nextflow/nextflow \
#     --build-arg NEXTFLOW_VERSION=25.10.0 \
#     -t quay.io/calypr/turbine-nextflow:local runners/nextflow
```

Build args:

| Arg                | Default                | Description                              |
| ------------------ | ---------------------- | ---------------------------------------- |
| `BASE_IMAGE`       | `nextflow/nextflow`    | Base Nextflow image repository           |
| `NEXTFLOW_VERSION` | `25.10.0`                        | Nextflow version tag on the base image   |

## Run

```bash
docker run --rm \
  -v /path/to/shared:/nf-work \
  -v /path/to/out:/nf-out \
  -e TES_ENDPOINT="http://127.0.0.1:8000" \
  -e WORKFLOW_URL="https://github.com/comp-bio-tasks/nf-core-demo" \
  -e WORKFLOW_PARAMS='{"input": "samples.csv"}' \
  quay.io/calypr/turbine-nextflow:local
```

### Environment contract

| Variable                | Required | Default                   | Description                                                                                          |
| ----------------------- | -------- | ------------------------- | ---------------------------------------------------------------------------------------------------- |
| `TES_ENDPOINT`          | **yes**  | —                         | TES/Funnel base URL, **no trailing slash** (e.g. `http://127.0.0.1:8000`)                             |
| `WORKFLOW_URL`          | **yes**  | —                         | Git URL, local path, or `s3://` URL of a Nextflow pipeline (must contain a `main.nf`)                 |
| `WORKFLOW_REVISION`     | no       | repo default              | Branch / tag / commit to run                                                                           |
| `WORKFLOW_PARAMS`       | no       | —                         | JSON object string of Nextflow params. Rendered into a `params { ... }` block in the runtime config (Nextflow 25.10's `--params-file`/`--params` don't apply reliably). Any `s3://` string value is staged locally first (see `NXF_S3_*`) and the local path substituted in                          |
| `WORKFLOW_PARAMS_FILE`  | no       | —                         | Path to an existing params file (JSON; takes precedence over `WORKFLOW_PARAMS`)                          |
| `TES_POLL_INTERVAL`     | no       | `5s`                      | nf-ga4gh task poll interval                                                                            |
| `TES_TIMEOUT`           | no       | `10`                      | nf-ga4gh HTTP timeout (seconds)                                                                        |
| `TES_AUTH_MODE`         | no       | —                         | `bearer` \| `basic` (omit for no auth)                                                                 |
| `TES_AUTH_TOKEN`        | no       | —                         | Bearer token (required when `TES_AUTH_MODE=bearer`)                                                    |
| `TES_BASIC_USER`        | no       | —                         | Basic username (required when `TES_AUTH_MODE=basic`)                                                   |
| `TES_BASIC_PASS`        | no       | —                         | Basic password (required when `TES_AUTH_MODE=basic`)                                                   |
| `NXF_WORK`              | no       | `/nf-work`                | Shared work directory (bind-mount a location the TES/Funnel worker can also reach)                     |
| `NXF_OUT`               | no       | `/nf-out`                 | Pipeline output directory (`-outdir`)                                                                  |
| `NXF_S3_ENDPOINT`       | no       | —                         | S3-compatible endpoint (e.g. `http://host:9000`). When a `WORKFLOW_URL` or `WORKFLOW_PARAMS` value is an `s3://` URL, the entrypoint stages it locally via boto3 (path-style addressing) using these credentials — Nextflow never sees the `s3://` URL |
| `NXF_S3_ACCESS_KEY`     | no       | —                         | S3 access key id used for `s3://` staging (only consulted when staging `s3://` URLs)                    |
| `NXF_S3_SECRET_KEY`     | no       | —                         | S3 secret access key used for `s3://` staging (only consulted when staging `s3://` URLs)                 |
| `NXF_S3_REGION`         | no       | `us-east-1`               | S3 region for request signing during `s3://` staging                                                      |
| `NEXTFLOW_EXTRA_CONFIG` | no       | —                         | Path to an extra Nextflow `--config` file to append after the generated TES config                     |
| `NF_GA4GH_VERSION`      | no       | latest release            | Pin the `nf-ga4gh` plugin version (e.g. `1.5.0`)                                                       |
| `TES_CONFIG_TEMPLATE`   | no       | `/opt/runner/tes.config.tpl` | Path to the TES config template                                                                      |
| `DEBUG`                 | no       | `0`                       | `1` to enable Nextflow `-debug`                                                                        |

The runner builds the equivalent of:

```bash
nextflow run "$WORKFLOW_URL" \
  [--revisions "$WORKFLOW_REVISION"] \
  -c <generated-tes-config> \        # TES executor + a rendered `params { ... }` block
  --with-trace "$NXF_OUT/trace.txt" \
  -work-dir "$NXF_WORK" \
  -outdir "$NXF_OUT"
```

Two behaviors are worth calling out (both are Nextflow 25.10.0 constraints):

- **`s3://` inputs are staged locally, not resolved by Nextflow.** An `s3://`
  `WORKFLOW_URL` or any `s3://` value in `WORKFLOW_PARAMS` is downloaded with
  boto3 into `$NXF_WORK/.turbine-staged.$$` and the resulting local path is
  substituted into the `params { ... }` block. Nextflow therefore only ever
  sees local paths, and the TES task I/O it emits stays local (reachable by the
  Funnel worker). This staging target *must* be under `$NXF_WORK` — the shared
  work dir — because Funnel reads the TES task's input paths from the host
  filesystem and its `LocalStorage.AllowedDirs` covers `$NXF_WORK`, not the
  container's private `/tmp`.
- **`-c`, not `--config`.** The generated TES config is loaded with `-c` so the
  `nf-ga4gh` plugin and TES executor register correctly.

### Shared work directory

> **Important (nf-ga4gh constraint):** While the TES API abstracts workflow
> managers from direct storage access, **Nextflow still needs to access the
> shared work directory used by the TES endpoint.** Bind-mount the same host
> location into both the runner container (at `/nf-work`) and the Funnel/worker
> container, otherwise Nextflow cannot read the step outputs Funnel produces.

## Local end-to-end test

`make runner-nextflow-local` exercises the **full S3 pipeline + input flow**:
it starts a local Funnel server and a local S3 server (S2), uploads the
included [`test/main.nf`](test/main.nf) checksum pipeline **and** a generated
input file to S2 (via [`test/s3_upload.py`](../../test/s3_upload.py), boto3),
then runs the pipeline by its `s3://` URL — passing the input file to checksum
as an `s3://` workflow param — through the TES executor against local Funnel,
and asserts the emitted `checksums.{md5,sha1,sha256}` match the precomputed
digests of the uploaded input.

This validates the exact shape the Turbine WES→TES bridge must emit for a
remote workflow: a `s3://` `WORKFLOW_URL` plus a `s3://` file reference inside
`WORKFLOW_PARAMS`. It is a **thin, Nextflow-specific wrapper**
([`local-test.sh`](local-test.sh)) over a shared, runner-agnostic harness in
[`test/runner-test.sh`](../../test/runner-test.sh) — the same "run a runner
against a local Funnel TES server" core every workflow runner reuses. The
wrapper only defines the Nextflow contract (the `nf-ga4gh` env, the S3 access
env, the `s3://` URL/params, the pre-run S2 upload, and the checksum
assertion) and then `source`s the harness. The next runner just needs its own
small contract file.

```bash
make runner-nextflow            # build once (rebuild after Dockerfile/entrypoint changes)
make runner-nextflow-local      # S2 + Funnel + s3:// pipeline + checksum assert
make runner-nextflow-clean      # remove image, test workspace, and test containers
```

Requires a running Docker daemon and the `quay.io/nextflow/bash` image
(pulled by Funnel at run time).

> **Local S3 (S2) backend:** the harness starts a local S3-compatible server
> ([S2](https://github.com/mojatter/s2)) alongside Funnel by default so
> runners' `s3://` inputs/outputs work in local testing without a real AWS
> account. Funnel's `GenericS3` backend is pointed at S2 and its built-in
> `AmazonS3` backend is disabled (otherwise the two `s3://` backends collide).
> Only the host Funnel process talks to S3 — the runner merely declares `s3://`
> URLs in the TES tasks it submits. S2 is built from source at the `kellrott/s2`
> fork (upstream PR `mojatter/s2#204` fixes the minio-go SigV4 write path that
> breaks the stock image). Set `S3_ENABLED=0` to run a pure local-storage
> harness instead. Lifecycle is managed by [`test/s2.sh`](../../test/s2.sh)
> (`make s2-ensure`, `s2-run`, `s2-status`, `s2-clean`); the full set of `S2_*`
> / `S3_ENABLED` env overrides is documented there and in the Makefile.

> **Where the outputs land (TES executor):** under `nf-ga4gh`, emitted files are
> surfaced in the **shared TES task work dir** (the identity-mounted work dir),
> not gathered into a Nextflow `--outdir` — that is the GA4GH TES output model
> (the client reads outputs back from the task). The assertion therefore looks
> in the shared work dir first, then the out dir.
>
> **Host-user run:** the harness runs the runner container as the host user
> (`RUNNER_USER`, default `$(id -u):$(id -g)`) so the native Funnel process can
> write task results back into the shared work dir. The runner image ships its
> Nextflow home + default dirs world-writable so it can run as any uid
> (see the `Dockerfile`).

## For the Turbine WES→TES bridge

When Turbine's WES `POST /ga4gh/wes/v1/runs` handler delegates a workflow to a
TES backend, it should emit a task shaped like the following. The
`executors[0].image` is this runner image; `env` carries the runner's
environment contract above.

```json
{
  "id": "turbine-run-0001",
  "executors": [
    {
      "image": "quay.io/calypr/turbine-nextflow:local",
      "command": "",
      "workdir": "",
      "env": {
        "TES_ENDPOINT": "http://funnel:8000",
        "WORKFLOW_URL": "https://github.com/org/pipeline",
        "WORKFLOW_REVISION": "v1.0.0",
        "WORKFLOW_PARAMS": "{\"input\": \"samples.csv\"}",
        "NXF_WORK": "/nf-work",
        "NXF_OUT": "/nf-out"
      },
      "ignore_error": false
    }
  ],
  "resources": {
    "cpu_cores": 4,
    "ram_gb": 8,
    "disk_gb": 50
  },
  "volumes": [
    { "name": "nf-work", "mount_path": "/nf-work", "read_only": false },
    { "name": "nf-out",  "mount_path": "/nf-out",  "read_only": false }
  ],
  "tags": {
    "turbine/workflow_engine": "nextflow"
  }
}
```

Notes for the bridge author:

- The runner has an `ENTRYPOINT`, so `command` can be empty; the entrypoint
  reads its full configuration from `env`.
- The two volumes must point at storage the Funnel worker can also reach (the
  shared work-dir constraint above).
- `TES_ENDPOINT` inside the runner must be reachable **from the runner
  container's network namespace** (use a hostname/DNS alias if Funnel is
  reached over a private network rather than the host's loopback).
