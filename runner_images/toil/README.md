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

The TES plugin leaves nested tasks untagged. Turbine reports the manager's
`run_log` and returns an empty `task_logs` list.
[Workflow log capture](../../docs/development.md#workflow-log-capture)

Configure `s3.access_key` and `s3.secret_key` before enabling Toil. The
manager and workers share a Toil S3 job store. The credentials need permission
to create and manage its bucket. Set `s3.runner_endpoint` to the S3-compatible
endpoint the containers can reach, or omit both S3 endpoints to use AWS.
[Example Turbine configuration](../../configs/turbine.example.yaml)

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

## Run

To launch the image directly with Docker Desktop and local S3-compatible
storage, export `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` in your shell.
On Linux, use TES and S3 addresses reachable from the runner container. Choose a
fresh job-store name for each run.

```bash
docker run --rm \
  -v /path/to/pipeline:/turbine/pipeline:ro \
  -v /path/to/scratch:/turbine/scratch:rw \
  -v /path/to/out:/turbine/outputs:rw \
  -e TES_ENDPOINT="http://host.docker.internal:8000" \
  -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY \
  -e AWS_DEFAULT_REGION=us-east-1 \
  -e AWS_ENDPOINT_URL="http://host.docker.internal:9000" \
  -e TOIL_JOB_STORE="aws:us-east-1:example-cwl-run-a1b2c3" \
  -e WORKFLOW_URL="/turbine/pipeline/hello_world.cwl" \
  -e TOIL_INPUTS='{"message": "Hello World"}' \
  quay.io/calypr/turbine-toil:local
```

### Environment contract

| Variable             | Required | Default                | Description |
| -------------------- | -------- | ---------------------- | ----------- |
| `TES_ENDPOINT`       | **yes**  | —                      | TES/Funnel base URL, no trailing slash. Passed to Toil as `--tesEndpoint`. |
| `WORKFLOW_URL`       | **yes**  | —                      | Local path or HTTP(S) URL of the CWL. Funnel stages an `s3://` workflow at a local path. Use a fragment such as `#main` to select a packed CWL entrypoint. |
| `TOIL_JOB_STORE`     | no       | `$TOIL_WORKDIR/jobstore` | The Toil job store locator. Turbine sets this to an `aws:<region>:<name>` locator. Use a local path only if all TES containers share that filesystem. |
| `TOIL_OUT`           | no       | `/turbine/outputs`     | Toil `--outdir`. |
| `TOIL_WORKDIR`       | no       | `/turbine/scratch`     | rw scratch dir for cwd + TMPDIR + the job file. |
| `TOIL_INPUTS`        | no       | —                      | CWL job inputs as a JSON string; written to `TOIL_INPUTS_PATH` and passed as the job file. |
| `TOIL_INPUTS_PATH`   | no       | `$TOIL_WORKDIR/inputs.yaml` | Where `TOIL_INPUTS` is written. |
| `TOIL_CLEAN`         | no       | `onSuccess`            | Toil `--clean` mode. |
| `TES_USER` / `TES_PASSWORD` | no | —          | Basic auth for the TES endpoint (optional; local Funnel needs none). |
| `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` / `AWS_DEFAULT_REGION` / `AWS_ENDPOINT_URL` | no | — | Credentials and region for the S3 job store. Turbine sets `AWS_ENDPOINT_URL` for a custom S3 endpoint and leaves it unset for AWS. The image's `sitecustomize.py` copies every `AWS_*` var from the manager into each nested worker's env, so workers can resume the same store. |
| `DEBUG`              | no       | `0`                    | `1` for verbose Toil logging. |

Turbine derives the store name from the persisted dispatch token, and Toil adds
`--toil` to form the bucket name. Funnel publishes the workflow outputs using
its own S3 configuration when a TES output destination is declared.

## Local integration test

The image installs Toil from the upstream `master` branch, which includes the
S3 compatibility fix. The `toil-conformance` CI job and the local test check
that Toil can provision its job store against stock S2 and run the packed CWL
fixture through Funnel.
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
  "executors": [
    {
      "image": "quay.io/calypr/turbine-toil:local",
      "command": ["/usr/local/bin/turbine-toil-entrypoint"],
      "env": {
        "TES_ENDPOINT": "http://funnel:8000",
        "WORKFLOW_URL": "/turbine/pipeline/hello_world.cwl#main",
        "TOIL_JOB_STORE": "aws:us-east-1:turbine-0123456789abcdef0123456789abcdef0123456789abcdef",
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

When the workflow URL has a fragment such as `#main`, the TES input URL and
path identify the file. `WORKFLOW_URL` carries the fragment so Toil can select
the entrypoint. `TOIL_INPUTS` carries WES `workflow_params` as a JSON object
keyed by CWL input name.
