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

> **The config + workflow params are not rendered by the entrypoint.** Turbine
> (the Go runner, `runner/sprocket.go`) renders `sprocket.toml` (including the
> S3 auth block that carries the **secrets**) and `inputs.json`, uploads both to
> the run's S3 work dir, and declares them as TES FILE inputs that Funnel
> materializes into the container. The entrypoint only points Sprocket at those
> mounted files. This is what keeps the S3 credentials out of the TES task
> `env` (and therefore out of Turbine's and Funnel's logs).

## Run

```bash
# Config + params are S3-mounted inputs (see below). The env below is
# non-secret: no S3 access key / secret key, no workflow params.
docker run --rm \
  -v /path/to/shared:/turbine/scratch \
  -v /path/to/out:/turbine/outputs \
  -e WORKFLOW_URL="/turbine/pipeline/hello_world.wdl" \
  -e SPROCKET_CONFIG_PATH="/turbine/config/sprocket.toml" \
  -e SPROCKET_INPUTS_PATH="/turbine/config/inputs.json" \
  -e SPROCKET_S3_ENDPOINT="http://s2:8000" \
  -e SPROCKET_S3_REGION="us-east-1" \
  quay.io/calypr/turbine-sprocket:local
```

### Environment contract

The runner (Go side, `runner/sprocket.go`) emits this **non-secret** contract
into the TES task's `env`; the entrypoint consumes it. The S3 credentials are
**not** in the env — they live inside the mounted `sprocket.toml`.

| Variable                | Required | Default                 | Description                                                                                          |
| ----------------------- | -------- | ----------------------- | ---------------------------------------------------------------------------------------------------- |
| `WORKFLOW_URL`          | **yes**  | —                       | Path/URL of the Sprocket workflow (WDL). A single-object `s3://` URL is mounted to `/turbine/pipeline/<name>`; a directory prefix is mounted to `/turbine/pipeline` |
| `SPROCKET_CONFIG_PATH`  | **yes**  | `/turbine/config/sprocket.toml` | Container path of the rendered `sprocket.toml` (a mounted S3 input) — passed to `sprocket --config` |
| `SPROCKET_INPUTS_PATH`  | no       | —                       | Container path of the rendered `inputs.json` (mounted S3 input), passed to Sprocket as `@<path>`. Absent => no inputs |
| `SPROCKET_OUTPUT_DIR`   | no       | `/turbine/outputs`      | Directory for Sprocket `--output-dir` (local artifacts; TES outputs are the source of truth)         |
| `SPROCKET_SCRATCH`      | no       | `/turbine/scratch`      | Working scratch dir (Sprocket cwd + `TMPDIR`)                                                         |
| `SPROCKET_S3_ENDPOINT`  | no       | —                       | S3-compatible endpoint (e.g. `http://s2:8000`). Non-secret. Exported as `AWS_ENDPOINT_URL` so Sprocket's S3 client targets it instead of AWS |
| `SPROCKET_S3_REGION`    | no       | `us-east-1`             | S3 region. Non-secret. Exported as `AWS_DEFAULT_REGION`                                               |
| `WORKFLOW_REVISION`     | no       | —                       | *(currently informational — Sprocket resolves the workflow by `WORKFLOW_URL`)*                        |
| `DEBUG`                 | no       | —                       | Set (any value) to add Sprocket `-vv` verbosity                                                       |

The S3 credentials are emitted by the Go runner **only inside the rendered
`sprocket.toml`** (uploaded to the run's S3 work dir) when S3 is configured
(`r.S3.AccessKey != ""`); they are never placed in the TES task `env`.
Sprocket therefore **requires** an S3 output destination + a run id to be
configured — without them there is no place to upload the config/params, and
`RunTask` fails.

### What the entrypoint does

1. Validates `WORKFLOW_URL` and that `SPROCKET_CONFIG_PATH` exists (it is a
   mounted S3 input); if `SPROCKET_INPUTS_PATH` is set, validates it exists too.
2. Exports the non-secret AWS SDK env vars `AWS_ENDPOINT_URL` (from
   `SPROCKET_S3_ENDPOINT`) and `AWS_DEFAULT_REGION` (from `SPROCKET_S3_REGION`)
   so Sprocket's `cloud_copy`-based S3 client reaches the configured endpoint.
   (Sprocket's TOML has no endpoint field, so this MUST come via env.)
3. Runs, using the mounted config and (if present) inputs:

   ```bash
   sprocket run "$WORKFLOW_URL" \
     --config "$SPROCKET_CONFIG_PATH" \
     --skip-config-search \
     --output-dir "$SPROCKET_OUTPUT_DIR" \
     [@"$SPROCKET_INPUTS_PATH"]
   ```

The `sprocket.toml` that Turbine renders (with the S3 auth block carrying the
secrets) looks like:

```toml
[run]
backend = "default"
output_dir = "/turbine/outputs"

[run.backends.default]
type = "tes"
url = "<TES_ENDPOINT>"
inputs  = "s3://<bucket>/<prefix>/work/<runID>/"   # must end with /
outputs = "s3://<bucket>/<prefix>/work/<runID>/"   # must end with /
insecure = true                    # because url is not https

[run.storage.s3]                   # only when S3 is configured
region = "<SPROCKET_S3_REGION>"

[run.storage.s3.auth]
access_key_id     = "<access key id>"
secret_access_key = "<secret access key>"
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
        "SPROCKET_CONFIG_PATH": "/turbine/config/sprocket.toml",
        "SPROCKET_S3_ENDPOINT": "http://s2:8000",
        "SPROCKET_S3_REGION": "us-east-1"
      },
      "ignore_error": false
    }
  ],
  "inputs": [
    { "url": "s3://funnel/pipeline/hello_world.wdl", "path": "/turbine/pipeline/hello_world.wdl", "type": "FILE" },
    { "url": "s3://funnel/turbine/work/run-42/sprocket.toml", "path": "/turbine/config/sprocket.toml", "type": "FILE" }
  ],
  "outputs": [
    { "url": "s3://funnel/turbine/runs/run-42/", "path": "/turbine/outputs", "type": "DIRECTORY" }
  ],
  "volumes": [ "/turbine/scratch" ],
  "tags": { "turbine/workflow_engine": "sprocket" }
}
```

Notes for the bridge author:

- The runner has an `ENTRYPOINT`, so `command` could be left empty; the Go
  runner currently sets it explicitly to the entrypoint path.
- `TES_ENDPOINT` inside the runner must be reachable **from the runner
  container's network namespace** (use a hostname/DNS alias if Funnel is
  reached over a private network rather than the host's loopback).
