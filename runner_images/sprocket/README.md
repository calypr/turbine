# Turbine Sprocket runner

A Docker image that runs a **WDL 1.3** pipeline through the GA4GH **Task
Execution Service (TES)** executor, using the [Sprocket](https://github.com/stjude-rust-labs/sprocket)
engine (a Rust WDL interpreter). It does **not** contain the pipeline: the
workflow is fetched at runtime by its URL, and Sprocket's `tes` backend
dispatches each task step as its own TES task to the TES endpoint configured
via the `TES_ENDPOINT` environment variable (typically a
[Funnel](https://github.com/calypr/funnel) server).

This is one of Turbine's workflow runners. Like the
[Nextflow runner](../nextflow/README.md) it is intentionally self-contained
so it can be built and validated on its own against a local Funnel,
independent of the Turbine WES→TES bridge.

## How it fits in the Turbine design

```
client (WES)                                   runner container (this image)
   │  POST /ga4gh/wes/v1/runs                       │  sprocket run <url>
   ▼                                                │   (backend = tes)
Turbine ── TES task (this image as executor) ──────►│
   │                                                │  POST /ga4gh/tes/v1/tasks  (each step)
   └──────────── Funnel (TES server) ◄──────────────┘
                      │ compute backend
                      ▼
              per-step container   (executes each WDL task)
```

Turbine submits a **single** top-level TES task whose `executors[0].image` is
this runner image. Inside, Sprocket resolves the workflow and submits each WDL
task step as its own TES task back to Funnel, which spawns per-step containers.
Sprocket does this natively via its `tes` backend — no per-step plugin is
required, unlike Nextflow's `nf-ga4gh`.

## Build

```bash
make runner-sprocket
# equivalent:
#   docker build \
#     --build-arg BASE_IMAGE=ghcr.io/stjude-rust-labs/sprocket \
#     --build-arg SPROCKET_VERSION=v0.31.0 \
#     -t quay.io/calypr/turbine-sprocket:local runner_images/sprocket
```

Build args:

| Arg                | Default                                 | Description                            |
| ------------------ | --------------------------------------- | -------------------------------------- |
| `BASE_IMAGE`       | `ghcr.io/stjude-rust-labs/sprocket`     | Base Sprocket image repository         |
| `SPROCKET_VERSION` | `v0.31.0`                               | Sprocket version tag on the base image |

The image is built **FROM the official Sprocket image**, so the `sprocket`
binary is already on `PATH` at `/opt/sprocket/bin/sprocket`. The only thing the
wrapper adds is the Turbine entrypoint and the conventional `/turbine/*`
directories.

> **The base image is alpine-based and ships neither `bash` nor `python3`.**
> The entrypoint is therefore written in portable POSIX `sh` (busybox
> compatible) and is syntax-checked with `dash -n`, `sh -n`, and `bash -n`.

## Run

```bash
docker run --rm \
  -v /path/to/shared:/turbine/scratch \
  -v /path/to/out:/turbine/outputs \
  -e TES_ENDPOINT="http://127.0.0.1:8000" \
  -e WORKFLOW_URL="/turbine/pipeline/hello_world.wdl" \
  -e SPROCKET_WORK_DIR="s3://bucket/turbine/work/run-42/" \
  -e SPROCKET_S3_ENDPOINT="http://s2:8000" \
  -e SPROCKET_S3_ACCESS_KEY="AKIAEXAMPLE" \
  -e SPROCKET_S3_SECRET_KEY="SECRETEXAMPLE" \
  quay.io/calypr/turbine-sprocket:local
```

### Environment contract

The runner (Go side, `runner/sprocket.go`) emits this contract into the TES
task's `env`; the entrypoint consumes it.

| Variable                | Required | Default           | Description                                                                                          |
| ----------------------- | -------- | ----------------- | ---------------------------------------------------------------------------------------------------- |
| `TES_ENDPOINT`          | **yes**  | —                 | TES/Funnel base URL, **no trailing slash** (e.g. `http://funnel:8085`)                                |
| `WORKFLOW_URL`          | **yes**  | —                 | Path/URL of the Sprocket workflow (WDL). A single-object `s3://` URL is mounted to `/turbine/pipeline/<name>`; a directory prefix is mounted to `/turbine/pipeline` |
| `SPROCKET_OUTPUT_DIR`   | no       | `/turbine/outputs` | Directory for Sprocket `--output-dir` (local artifacts; TES outputs are the source of truth)          |
| `SPROCKET_SCRATCH`      | no       | `/turbine/scratch` | Working scratch dir; `TMPDIR` is set under it and the rendered `sprocket.toml` + `inputs.json` live here |
| `SPROCKET_WORK_DIR`     | no       | `SPROCKET_OUTPUT_DIR` | Run-scoped S3 root (`s3://<bucket>/<prefix>/work/<runID>/`). Rendered as the TES backend `inputs`/`outputs` |
| `SPROCKET_S3_ENDPOINT`  | no       | —                 | S3-compatible endpoint (e.g. `http://s2:8000`). Exported as `AWS_ENDPOINT_URL` so Sprocket's S3 client targets it instead of AWS |
| `SPROCKET_S3_ACCESS_KEY`| no       | —                 | S3 access key id. Rendered into `[run.storage.s3.auth]` and exported as `AWS_ACCESS_KEY_ID`            |
| `SPROCKET_S3_SECRET_KEY`| no       | —                 | S3 secret access key. Rendered into `[run.storage.s3.auth]` and exported as `AWS_SECRET_ACCESS_KEY`     |
| `SPROCKET_S3_REGION`    | no       | `us-east-1`       | S3 region. Rendered into `[run.storage.s3]` and exported as `AWS_DEFAULT_REGION`                       |
| `WORKFLOW_REVISION`     | no       | —                 | *(currently informational — Sprocket resolves the workflow by `WORKFLOW_URL`)*                          |
| `WORKFLOW_PARAMS`       | no       | —                 | JSON object of workflow inputs. Written verbatim to `inputs.json` and passed as Sprocket's `@inputs.json` |
| `DEBUG`                 | no       | —                 | Set (any value) to add Sprocket `-vv` verbosity                                                        |

The S3 variables are only emitted by the Go runner when an S3 output is
configured (`r.S3.AccessKey != "" && r.S3.Endpoint != ""`); otherwise the
runner runs with local storage only.

### What the entrypoint does

1. Validates `TES_ENDPOINT` and `WORKFLOW_URL`.
2. Renders a **minimal valid** `sprocket.toml` (Sprocket config is
   `deny_unknown_fields`, so only known keys are emitted):

   ```toml
   [run]
   backend = "default"
   output_dir = "<SPROCKET_OUTPUT_DIR>"

   [run.backends.default]
   type = "tes"
   url = "<TES_ENDPOINT>"
   inputs  = "<SPROCKET_WORK_DIR>/"   # must end with /
   outputs = "<SPROCKET_WORK_DIR>/"   # must end with /
   insecure = true                    # because url is not https

   [run.storage.s3]                   # only when SPROCKET_S3_ACCESS_KEY/SECRET_KEY set
   region = "<SPROCKET_S3_REGION>"

   [run.storage.s3.auth]
   access_key_id     = "<SPROCKET_S3_ACCESS_KEY>"
   secret_access_key = "<SPROCKET_S3_SECRET_KEY>"
   ```

3. If `WORKFLOW_PARAMS` is set and not `{}`, writes it verbatim to
   `inputs.json` and passes it as `@inputs.json` (Sprocket's native
   `@file` input mechanism — no shell-side JSON parsing).
4. Exports the AWS SDK env vars (`AWS_ENDPOINT_URL`,
   `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_DEFAULT_REGION`) so
   Sprocket's `cloud_copy`-based S3 client targets the configured endpoint.
5. Runs:

   ```bash
   sprocket run "$WORKFLOW_URL" \
     --config "$SCRATCH/sprocket.toml" \
     --skip-config-search \
     --output-dir "$SPROCKET_OUTPUT_DIR" \
     [@inputs.json]
   ```

### Non-AWS S3 endpoint: best-effort, needs integration validation

Sprocket's TOML config has **no endpoint field** (`S3StorageConfig` is only
`region` + `auth`); it builds its S3 client from `config.storage.s3` via
`cloud_copy`. The only route to a non-AWS S3 endpoint (S2 / Funnel / MinIO)
is the standard AWS SDK environment variables, which the entrypoint exports —
notably `AWS_ENDPOINT_URL`.

> **Open risk:** the `AWS_ENDPOINT_URL` approach is the documented best-effort
> mechanism but has **not been verified** against Sprocket's actual
> `cloud_copy` S3 code path (whether it honors the env endpoint over the
> configured `region`/auth). Validate this with an end-to-end run against a
> local S2/Funnel S3 before relying on it.

## Local end-to-end test

A smoke workflow is included at
[`test/hello_world.wdl`](test/hello_world.wdl) (a WDL 1.3 `hello_world`
workflow with no inputs). A full local S3 + Funnel harness for Sprocket is the
natural next step: [`test/test-runner.py`](../../test/test-runner.py) is
currently Nextflow-specific (checksum pipeline + digest assertions), so a
Sprocket variant would extend that harness to submit the Sprocket runner image,
upload `hello_world.wdl` to local S2, and assert the emitted
`output.txt` matches "Hello World from Sprocket".

```bash
make runner-sprocket          # build the image
make runner-sprocket-clean    # remove the image and test workspace
```

Requires a running Docker daemon.

## For the Turbine WES→TES bridge

`runner/sprocket.go` already emits the top-level TES task (this runner image
as `executors[0].image`, the env contract above in `env`, and a
`/turbine/scratch` volume). A representative task:

```json
{
  "id": "turbine-run-0001",
  "executors": [
    {
      "image": "quay.io/calypr/turbine-sprocket:local",
      "command": ["/usr/local/bin/turbine-sprocket-entrypoint"],
      "workdir": "",
      "env": {
        "TES_ENDPOINT": "http://funnel:8085",
        "WORKFLOW_URL": "/turbine/pipeline/hello_world.wdl",
        "SPROCKET_OUTPUT_DIR": "/turbine/outputs",
        "SPROCKET_SCRATCH": "/turbine/scratch",
        "SPROCKET_WORK_DIR": "s3://funnel/turbine/work/run-42/",
        "SPROCKET_S3_ENDPOINT": "http://s2:8000",
        "SPROCKET_S3_ACCESS_KEY": "AKIAEXAMPLE",
        "SPROCKET_S3_SECRET_KEY": "SECRETEXAMPLE",
        "SPROCKET_S3_REGION": "us-east-1",
        "WORKFLOW_PARAMS": "{}"
      },
      "ignore_error": false
    }
  ],
  "volumes": [
    { "name": "sprocket-scratch", "mount_path": "/turbine/scratch", "read_only": false }
  ],
  "tags": { "turbine/workflow_engine": "sprocket" }
}
```

Notes for the bridge author:

- The runner has an `ENTRYPOINT`, so `command` could be left empty; the Go
  runner currently sets it explicitly to the entrypoint path.
- `TES_ENDPOINT` inside the runner must be reachable **from the runner
  container's network namespace** (use a hostname/DNS alias if Funnel is
  reached over a private network rather than the host's loopback).
