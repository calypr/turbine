# Turbine echo runner

A deliberately trivial, self-contained Docker image used for **client and API
testing**. It does **not** run a workflow engine. It simply echoes back the
inputs it was handed — workflow type, engine, params, tags — both to the log and
to a JSON file in its output directory, then exits. It is the reference
"no-op executor": the Turbine WES→TES bridge (or a direct `docker run`) can use
it as a stand-in for a real runner to prove that request submission, routing,
status polling, and output retrieval all work end to end.

It is the second of Turbine's workflow runners, after
[Nextflow](../nextflow/README.md). Where Nextflow dispatches each pipeline step
back through a [Funnel](https://github.com/calypr/funnel) (TES) backend, the
echo runner is a **single, dependency-free task** — no TES, no Funnel, no shared
work-dir constraint, no per-step containers.

## How it differs from the Nextflow runner

```
client (WES)                                   echo runner container (this image)
    │  POST /ga4gh/wes/v1/runs                        │  echo inputs -> /echo-out/echo-input.json
Turbine ── single TES task (this image) ────────────►│  exit 0 (or ECHO_EXIT)
    │                                                 │  (no per-step dispatch, no Funnel)
```

| Concern              | Nextflow runner        | Echo runner               |
| ------------------- | ---------------------- | ------------------------- |
| Runs an engine       | yes (`nf-ga4gh`→TES)   | no                        |
| Needs a TES/Funnel   | yes                    | no                        |
| Shared work dir      | required               | not required              |
| Per-step containers  | yes                    | no (single task)          |
| Purpose              | run real pipelines     | exercise client/API plumbing |

## Build

```bash
make runner-echo
# equivalent:
#   docker build -t quay.io/calypr/turbine-echo:local runner_images/echo
```

Build args:

| Arg          | Default    | Description                          |
| ------------ | --------- | ------------------------------------ |
| `BASE_IMAGE` | `alpine:3.20` | Base image repository            |

## Run

```bash
docker run --rm \
   -v /path/to/out:/echo-out \
   -e WORKFLOW_TYPE="WDL" \
   -e WORKFLOW_TYPE_VERSION="1.1" \
   -e WORKFLOW_URL="https://example.test/echo.wdl" \
   -e WORKFLOW_ENGINE="echo" \
   -e WORKFLOW_PARAMS='{"greeting": "hello"}' \
  quay.io/calypr/turbine-echo:local
```

On success the runner prints the echoed inputs to stdout and writes
`/echo-out/echo-input.json`:

```json
{
  "workflow_type": "WDL",
  "workflow_type_version": "1.1",
  "workflow_url": "https://example.test/echo.wdl",
  "workflow_engine": "echo",
  "workflow_engine_version": null,
  "workflow_params": { "greeting": "hello" },
  "workflow_engine_parameters": null,
  "tags": null
}
```

### Environment contract

All variables are **optional** — the runner uses sensible defaults and echoes
whatever it is given, so a completely empty invocation is a valid smoke test.

| Variable               | Required | Default            | Description                                                                                  |
| --------------------- | -------- | ----------------- | ------------------------------------------------------------------------------------------ |
| `WORKFLOW_TYPE`        | no        | (unset → null)     | WES `workflow_type` (e.g. `CWL`, `WDL`)                                                      |
| `WORKFLOW_TYPE_VERSION`| no        | (unset → null)     | WES `workflow_type_version` (e.g. `v1.2`, `1.1`)                                             |
| `WORKFLOW_URL`         | no        | (unset → null)     | WES `workflow_url` (any string is echoed back; never fetched)                                |
| `WORKFLOW_PARAMS`      | no        | (unset → null)     | JSON object string of workflow parameters, echoed back verbatim                              |
| `WORKFLOW_ENGINE`      | no        | `echo`             | WES `workflow_engine`                                                                         |
| `WORKFLOW_ENGINE_VERSION`| no       | (unset → null)     | WES `workflow_engine_version`                                                                 |
| `WORKFLOW_ENGINE_PARAMETERS`| no   | (unset → null)     | JSON object string of engine parameters, echoed back verbatim                                |
| `TAGS`                 | no        | (unset → null)     | JSON object string of run tags, echoed back verbatim                                         |
| `ECHO_OUT`             | no        | `/echo-out`        | Output directory the JSON record is written to (bind-mount to read it back)                  |
| `ECHO_WORK`            | no        | `/echo-work`       | Work directory                                                                                |
| `ECHO_FILE`            | no        | `echo-input.json`  | Name of the echoed-inputs file written to `ECHO_OUT`                                          |
| `ECHO_EXIT`            | no        | `0`                | Exit code to return; set to a non-zero value (e.g. `7`) to simulate an `EXECUTOR_ERROR`      |
| `ECHO_DELAY`           | no        | `0`                | Seconds to sleep before exiting — use to exercise status polling (e.g. `5`)                  |
| `DEBUG`                | no        | `0`                | `1` to list the output directory contents at the end                                          |

The image installs `jq` so it can emit a well-formed, pretty-printed JSON record.
When `jq` is unavailable (a bare base image), the entrypoint degrades to a
plain-text record in the same file, so the runner is still usable.

## Local smoke test

`make runner-echo-local` builds the image (if needed) and runs it **directly**
with `docker run` (no Funnel), asserting that the echoed-inputs file is produced
and that the inputs round-trip.

```bash
make runner-echo             # build once
make runner-echo-local       # run + assert the echoed inputs
make runner-echo-clean       # remove image and test workspace
```

Requires a running Docker daemon. No Funnel, no `quay.io/nextflow/bash`, no
shared work dir.

## For the Turbine WES→TES bridge

When Turbine's WES `POST /ga4gh/wes/v1/runs` handler is configured to route a run
to the echo runner (e.g. a test/dev mode), it should emit a task shaped like the
following. The `executors[0].image` is this runner image; `env` carries the
contract above; there are **no per-step tasks and no shared work-dir volume**.

```json
{
  "id": "turbine-echo-0001",
  "executors": [
    {
      "image": "quay.io/calypr/turbine-echo:local",
      "command": "",
      "workdir": "",
      "env": {
        "WORKFLOW_TYPE": "WDL",
        "WORKFLOW_TYPE_VERSION": "1.1",
        "WORKFLOW_URL": "https://example.test/echo.wdl",
        "WORKFLOW_ENGINE": "echo",
        "WORKFLOW_PARAMS": "{\"greeting\": \"hello\"}",
        "WORKFLOW_ENGINE_PARAMETERS": "{\"retries\": \"1\"}",
        "TAGS": "{\"team\": \"qa\"}",
        "ECHO_OUT": "/echo-out",
        "ECHO_DELAY": "0",
        "ECHO_EXIT": "0"
      },
      "ignore_error": false
    }
  ],
  "resources": {
    "cpu_cores": 1,
    "ram_gb": 1,
    "disk_gb": 1
  },
  "volumes": [
    { "name": "echo-out", "mount_path": "/echo-out", "read_only": false }
  ],
  "tags": {
    "turbine/workflow_engine": "echo"
  }
}
```

Notes for the bridge author:

- The runner has an `ENTRYPOINT`, so `command` can be empty; the entrypoint
  reads its full configuration from `env`.
- Only the output volume is needed — the runner neither reads a pipeline nor
  dispatches sub-steps, so the Nextflow shared work-dir constraint does **not**
  apply.
- `ECHO_DELAY` is the recommended knob for polling tests: it holds the task in a
  "running" state for N seconds before completion, so a client can observe a
  state transition (`INITIALIZING` → `RUNNING` → `COMPLETE`) rather than
  instant completion.
- `ECHO_EXIT` non-zero lets a test assert that an executor failure surfaces as a
  WES `EXECUTOR_ERROR` (or equivalent) run state.
