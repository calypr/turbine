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

> **`task_logs` are empty by design.** The `toil-batch-system-tes` plugin does
> not tag its nested tasks with Turbine's `turbine.run_id` tag (verified in the
> plugin source), so Turbine cannot enumerate the run's per-step tasks — only the
> top-level `run_log` (the manager task) is populated. This matches the Sprocket
> runner's behavior (see `DEVELOP.md` → "Workflow log capture").
>
> **The job store is local to the manager container.** The plugin inlines each
> worker's job into its TES command (`pack_job` → a base64-encoded pickled dict
> passed as the `_toil_contained_executor` argument), so the workers do not read
> the manager's job store to recover their work. The Toil 7 S3 job store
> (`aws:<region>:<prefix>`) is *not* usable against a bare S3 backend like
> S2/MinIO: it binds an AWS SDB domain (`boto3_session.client("sdb", ...)`)
> which such backends do not implement (`Method Not Allowed`). The runner
> therefore always uses a local file job store (a subdir of the scratch volume),
> exactly as the proven `tes_examples/toil/run-tes.sh` does.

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
> **Python 3.12.** Toil 7 + the CWL runner are incompatible with Python 3.13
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
| `WORKFLOW_URL`       | **yes**  | —                      | Local path of the CWL (Funnel materializes the `s3://` CWL here). |
| `TOIL_JOB_STORE`     | no       | `$TOIL_WORKDIR/jobstore` | The Toil job store (local file store, a subdir of the rw scratch volume). The manager's own bookkeeping — workers get their jobs inline (see note below). |
| `TOIL_OUT`           | no       | `/turbine/outputs`     | Toil `--outdir`. |
| `TOIL_WORKDIR`       | no       | `/turbine/scratch`     | rw scratch dir for cwd + TMPDIR + the job file. |
| `TOIL_INPUTS`        | no       | —                      | CWL job inputs as a JSON string; written to `TOIL_INPUTS_PATH` and passed as the job file. |
| `TOIL_INPUTS_PATH`   | no       | `$TOIL_WORKDIR/inputs.yaml` | Where `TOIL_INPUTS` is written. |
| `TOIL_CLEAN`         | no       | `onSuccess`            | Toil `--clean` mode. |
| `TES_USER` / `TES_PASSWORD` | no | —          | Basic auth for the TES endpoint (optional; local Funnel needs none). |
| `DEBUG`              | no       | `0`                    | `1` for verbose Toil logging. |

The job store is always local (a subdir of the rw scratch volume). The runner
does **not** set any `AWS_*` env: the Toil 7 S3 job store requires AWS SDB,
which a bare S3 backend (S2/MinIO) does not implement, so the runner never
attempts an S3 job store. S3 reachability is only needed for the run's *output*
destination (the `s3://` `outputs` declaration Funnel uploads after the run),
which Funnel itself handles with its own S3 config.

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
        "TOIL_JOB_STORE": "/turbine/scratch/jobstore",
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

- `TOIL_JOB_STORE` is the **manager's local** job store (a subdir of the rw
  scratch volume). It is *not* shared with the workers: the plugin inlines each
  worker's job into its TES command (`pack_job`), so the workers never read it.
  It is therefore a local file store, not an S3 one — the S3 job store (`aws:`)
  requires AWS SDB, which a bare S3 backend does not implement.
- `TOIL_INPUTS` carries the CWL job inputs (the WES `workflow_params`) as a
  **JSON object** (a plain dictionary keyed by input name — the cwltool job-file
  shape for a CommandLineTool, matching `tes_examples/toil/example-job.yaml`).
  cwltool rejects a JSON *array* here. The entrypoint writes it to `TOIL_INPUTS_PATH`
  and passes it as `toil-cwl-runner`'s job file.
