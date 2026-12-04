# Turbine Toil runner

A Docker image that runs a **CWL** workflow through Toil's
`toil-cwl-runner` with the **GA4GH Task Execution Service (TES)** batch
system (`--batchSystem tes`). The workflow itself is **not** baked into the
image: it is supplied at run time (`WORKFLOW_URL`) and each CWL step is
dispatched as its own TES task to the TES endpoint in `TES_ENDPOINT`
(typically a [Funnel](https://github.com/calypr/funnel) server).

## How it fits in the Turbine design

```
client (WES)                                        runner container (this image)
   │  POST /ga4gh/wes/v1/runs                          │  toil-cwl-runner --batchSystem tes
   ▼                                                   │  (manager)
Turbine ── TES task (this image as executor) ─────────►│
   │                                                   │  POST /ga4gh/tes/v1/tasks  (each CWL step)
   └──────────── Funnel (TES server) ◄─────────────────┘
                      │ local compute backend
                      ▼
              docker run quay.io/calypr/turbine-toil:local   (executes each step)
```

Turbine submits a **single** top-level TES task whose `executors[0].image` is
this image. Inside, `toil-cwl-runner` submits each CWL step as its own TES task
back to Funnel, which spawns a per-step container running **this** image (via
`TOIL_APPLIANCE_SELF`).

CWL steps with a `DockerRequirement` pull and run their declared image through
udocker in the TES worker. The worker uses its scratch volume to store image
layers and needs network access to the image registry. The outer TES container
provides isolation, and the worker runs with standard Docker permissions.

> **`task_logs` are empty by design.** The `toil-batch-system-tes` plugin does
> not tag its nested tasks with Turbine's `turbine.run_id` tag (verified in the
> plugin source), so Turbine cannot enumerate the run's per-step tasks — only the
> top-level `run_log` (the manager task) is populated. This matches the Sprocket
> runner's behavior (see `DEVELOP.md` → "Workflow log capture").
>
> **The job store lives in object storage (`aws:`).** Turbine's goal is that
> runners work through object storage, not shared filesystem mounts, so the
> runner points Toil at an **`aws:` (S3) job store** (Toil 9's S3-only
> `AWSJobStore`, reached via `AWS_ENDPOINT_URL` at the S2/MinIO endpoint). Each
> nested worker calls `Toil.resumeJobStore(<locator>)`, so the store must be
> visible to every worker container — object storage is what makes that work
> without a shared mount. This requires **Toil 9**: Toil 7's `AWSJobStore` binds
> an AWS SDB domain (`boto3_session.client("sdb", ...)`) that S2/MinIO do not
> implement, so a Toil 7 S3 store cannot be created against them. When S3 is
> *not* configured the runner falls back to a local file job store (a subdir of
> the scratch volume), which only works for single-process CWL (no nested
> workers).

## Build

```bash
make runner-toil
# equivalent:
#   docker build \
#     --build-arg BASE_IMAGE=python:3.12-slim \
#     --build-arg TOIL_IMAGE=quay.io/calypr/turbine-toil:local \
#     -t quay.io/calypr/turbine-toil:local runner_images/toil
```

> **The build tag must match `TOIL_APPLIANCE_SELF`.** Each nested TES worker
> runs `applianceSelf()`, the image named by `TOIL_APPLIANCE_SELF` (baked in at
> build time). The `--build-arg TOIL_IMAGE` is set to the image tag, and the
> build must tag the image with that same name so Funnel can run the workers
> from a local image. The `make runner-toil` target does this.
>
> **Python 3.12.** Toil + the CWL runner are incompatible with Python 3.13
> (see `tes_examples/toil/README.md`), so the base is pinned to `python:3.12`.

## Run

```bash
docker run --rm \
  -v /path/to/pipeline:/turbine/pipeline:ro \
  -v /path/to/scratch:/turbine/scratch:rw \
  -v /path/to/out:/turbine/outputs:rw \
  -e TES_ENDPOINT="http://127.0.0.1:8000" \
  -e WORKFLOW_URL="/turbine/pipeline/hello_world.cwl" \
  -e TOIL_INPUTS='{"message": "Hello World"}' \
  quay.io/calypr/turbine-toil:local
```

### Environment contract

| Variable             | Required | Default                | Description |
| -------------------- | -------- | ---------------------- | ----------- |
| `TES_ENDPOINT`       | **yes**  | —                      | TES/Funnel base URL, no trailing slash. Passed to Toil as `--tesEndpoint`. |
| `WORKFLOW_URL`       | **yes**  | —                      | Local path or HTTP(S) URL of the CWL. Funnel stages an `s3://` workflow at a local path. |
| `TOIL_JOB_STORE`     | no       | `$TOIL_WORKDIR/jobstore` | The Toil job store locator. Turbine sets this to an `aws:<region>:<name>` object-storage store when S3 is configured (and also sets the `AWS_*` vars below); the default local path is only used as a no-S3 fallback for single-process CWL. |
| `TOIL_OUT`           | no       | `/turbine/outputs`     | Toil `--outdir`. |
| `TOIL_WORKDIR`       | no       | `/turbine/scratch`     | rw scratch dir for cwd + TMPDIR + the job file. |
| `TOIL_INPUTS`        | no       | —                      | CWL job inputs as a JSON string; written to `TOIL_INPUTS_PATH` and passed as the job file. |
| `TOIL_INPUTS_PATH`   | no       | `$TOIL_WORKDIR/inputs.yaml` | Where `TOIL_INPUTS` is written. |
| `TOIL_CLEAN`         | no       | `onSuccess`            | Toil `--clean` mode. |
| `TES_USER` / `TES_PASSWORD` | no | —          | Basic auth for the TES endpoint (optional; local Funnel needs none). |
| `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` / `AWS_DEFAULT_REGION` / `AWS_ENDPOINT_URL` | no | — | Set by Turbine when S3 is configured, so the `aws:` job store can authenticate. Turbine sets `AWS_ENDPOINT_URL` for a custom S3 endpoint and leaves it unset for AWS. The image's `sitecustomize.py` copies every `AWS_*` var from the manager into each nested worker's env, so workers can resume the same store. |
| `DEBUG`              | no       | `0`                    | `1` for verbose Toil logging. |

When S3 is configured the runner emits an `aws:<region>:<name>` job store (name
derived from the run id; Toil derives the bucket as `<name>--toil`) plus the
`AWS_*` vars above, and the manager and every nested worker share that store
over object storage. Without S3 config the runner falls back to a local file
store under the scratch volume, which cannot be seen by nested workers and so
only supports single-process CWL. The run's *output* destination (the `s3://`
`outputs` declaration Funnel uploads after the run) is handled by Funnel with
its own S3 config, independent of the job store.

## Local integration test

The image pins Toil 9.6.0 and applies the S3 compatibility fix from the upstream
pull request. Toil can then provision its job store against stock S2.
[DataBiosphere/toil#5723](https://github.com/DataBiosphere/toil/pull/5723)

Prepare the local S2 and Funnel services before running the CWL fixture.
[Quickstart setup](../../docs/quickstart.md#set-up)

```bash
make build
make runner-toil
make runner-toil-local
```

For a failing run, use the WES run log to inspect executor stderr.
[Inspect a live stack](../../docs/local-runner-tests.md#inspect-a-live-stack)

## For the Turbine WES→TES bridge

When Turbine's WES `POST /ga4gh/wes/v1/runs` handler delegates a CWL workflow to
the Toil runner, it emits a task shaped like the following. The
`executors[0].image` is this image; `env` carries the contract above.

```json
{
  "id": "turbine-run-0001",
  "executors": [
    {
      "image": "quay.io/calypr/turbine-toil:local",
      "command": ["/usr/local/bin/turbine-toil-entrypoint"],
      "env": {
        "TES_ENDPOINT": "http://funnel:8000",
        "WORKFLOW_URL": "/turbine/pipeline/hello_world.cwl",
        "TOIL_JOB_STORE": "aws:us-east-1:turbine-run-0001",
        "AWS_ACCESS_KEY_ID": "s2user",
        "AWS_SECRET_ACCESS_KEY": "s2pass",
        "AWS_DEFAULT_REGION": "us-east-1",
        "AWS_ENDPOINT_URL": "http://host.docker.internal:9000",
        "TOIL_OUT": "/turbine/outputs",
        "TOIL_WORKDIR": "/turbine/scratch",
        "TOIL_INPUTS_PATH": "/turbine/scratch/inputs.yaml",
        "TOIL_INPUTS": "{\"message\": \"Hello World\"}"
      },
      "ignoreError": false
    }
  ],
  "inputs": [
    { "url": "s3://funnel/pipeline/hello_world.cwl", "path": "/turbine/pipeline/hello_world.cwl", "type": "FILE" }
  ],
  "outputs": [
    { "url": "s3://funnel/turbine/runs/run-0001/", "path": "/turbine/outputs", "type": "DIRECTORY" }
  ],
  "volumes": ["/turbine/scratch"],
  "tags": { "turbine.run_id": "run-0001" }
}
```

Notes for the bridge author:

- `TOIL_JOB_STORE` is an **`aws:<region>:<name>` object-storage locator** when S3
  is configured (Turbine derives `<name>` from the run id; Toil derives the
  bucket as `<name>--toil`). The manager creates it and every nested worker
  resumes the same store over S3, so no shared filesystem is needed. The
  `AWS_*` vars above point boto3 at the S3-compatible endpoint; the image's
  `sitecustomize.py` forwards them from the manager to each worker (Toil does
  not forward arbitrary manager env on its own). Only when S3 is *not*
  configured does the runner fall back to a local file store, which supports
  single-process CWL only.
- `TOIL_INPUTS` carries the CWL job inputs (the WES `workflow_params`) as a
  **JSON object** (a plain dictionary keyed by input name — the cwltool job-file
  shape for a CommandLineTool, matching `tes_examples/toil/example-job.yaml`).
  cwltool rejects a JSON *array* here. The entrypoint writes it to `TOIL_INPUTS_PATH`
  and passes it as `toil-cwl-runner`'s job file.
