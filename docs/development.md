# Turbine — Developer Guide

For build and run commands, see the [CLI guide](cli.md). For server
configuration, see [Configure Turbine](configuration.md).

## 1. Codebase overview

Turbine is a single Go module (`github.com/calypr/turbine`) that builds one
`turbine` binary. The HTTP surface is **generated** from the canonical GA4GH
OpenAPI spec pinned by the submodule under `api/wes/`. The handlers use a pluggable
`storage.Database` (in-memory or Postgres). A background watcher dispatches
runs to their runner and polls to completion.

```mermaid
flowchart LR
    subgraph Client
        CLI["turbine submit / list / engines"]
    end
    subgraph Turbine["Turbine (WES server, :9080)"]
        API["Generated WES handlers<br/>(pkg/server/generated/wes)"]
        S["WESServer + Watcher<br/>(storage.Database store)"]
        R["runner.Runner<br/>(nextflow + sprocket + toil + 3 stubs)"]
    end
    subgraph Backend["Funnel (TES server, :8000)"]
        F["local compute driver<br/>(host docker CLI)"]
        S2["S2 local S3 (:9000)"]
    end
    Runner["Runner image<br/>(echo / nextflow / …)"]

    CLI -->|POST /ga4gh/wes/v1/runs| API
    API --> S
    S -->|RunTask + poll Status| R
    R -->|single top-level TES task| F
    Runner -->|per-step TES tasks| F
    F -->|s3:// I/O| S2
```

### Directory map

| Path | What it is |
|------|------------|
| `main.go` | Entrypoint → `cmd.RootCmd.Execute()`. |
| `cmd/` | Cobra CLI. `root.go` registers subcommands + the persistent `--server` flag; `server/main.go` = `serve` (loads config, opens the `storage.Database`, builds the `WESServer`, starts the watcher, mounts the generated WES handler on Fiber v3 at `/ga4gh/wes/v1`, listens on `:9080`); `submit/main.go`, `list/main.go`, `engines/main.go`. |
| `pkg/server/wes_server.go` | `WESServer` — the WES handler implementation (reads/writes run state through `storage.Database` + the runner `engines` map). Persists `INITIALIZING` (on submit) and `CANCELING` (on cancel). |
| `pkg/server/watcher.go` | `Watcher` — the single background goroutine that submits unsubmitted runs (`runner.RunTask`) and polls their `Status` with per-run exponential backoff; finalizes `CANCELING → CANCELED`. |
| `pkg/server/runner_setup.go` | `SetupRunners(cfg)` — registers one `runner.Runner` per configured engine, selecting the runner by which sub-config is set (priority `nextflow` > `galaxy` > `cromwell` > `sprocket` > `toil` > `snakemake`). |
| `pkg/runner/` | The `Runner` interface; `nextflow.go`, `sprocket.go`, and `toil.go` are the working engine runners; `galaxy.go` / `cromwell.go` / `snakemake.go` are stubs; `status.go` maps TES→WES states. |
| `pkg/storage/` | Database contract, run records, and memory and Postgres stores. `cmd/server` selects the backend and defaults to memory. |
| `pkg/storage/postgres/generated/ent/` | **Generated** ent client (schemas in `pkg/storage/postgres/schema/`). Committed and tracked — do not hand-edit; regenerate with `make gen-ent`. |
| `pkg/client/tes/` | GA4GH TES client the runners use to submit and inspect tasks in Funnel. |
| `pkg/client/s3/` | S3 client the Sprocket runner uses to stage workflow inputs. |
| `pkg/config/base.go`, `configs/turbine.example.yaml` | Config structs (incl. `DatabaseConfig`) and the example config file. TES and S3 have separate host and runner-container endpoint fields. |
| `api/wes/` | Pinned GA4GH WES schema submodule and oapi-codegen configs. |
| `pkg/client/generated/wes/`, `pkg/server/generated/wes/` | Generated WES OpenAPI bindings. |
| `pkg/client/wes/` | Constructs a WES client from a server base URL. |
| `runner_images/` | Runner **images** (Dockerfile + entrypoint + README). `echo`, `nextflow`, `sprocket`, and `toil` are complete; `snakemake`, `cromwell`, `galaxy` are README-only stubs. |
| `test/` | The funnel/s2 test harness (see [§3](#3-setup-and-testing-with-the-funnels2-framework)). |

### The `Runner` interface

Implement the [Runner interface](../pkg/runner/interface.go).

- `Setup()` — run once at registration (wiring/health; Nextflow validates it has an image + TES endpoint).
- `RunTask(task)` — execute a WES `RunRequest` via the runner's backend; returns the backend task id the watcher polls.
- `Status(backendID)` — report the current WES state for a submitted run (safe to call repeatedly).
- `Logs(backendID, runID)` — once the run is terminal, return its top-level `run_log` (stdout/stderr, exit code, timing) plus one `TaskLog` per workflow step. TES-backed runners read these from the TES backend (`?view=FULL` + `ListTasks`); see **Workflow log capture** below.
- `Version()` / `SetVersion(v)` — the version fed to / overridden for the `service-info` `WorkflowEngineVersions`.

There are two **flavors** of runner:

- **Engine runners** (`nextflow`, `snakemake`, `sprocket`): the runner *image* runs
   the engine and dispatches each step back to a local TES/Funnel backend. Config
   carries a Docker `image`. A shared work dir is bind-mounted into both the runner
   and the Funnel worker.
- **Proxy runners** (`cromwell`, `galaxy`): the runner forwards the workflow to a
   *remote* engine REST API and maps its status back to WES. Config carries a remote
   `server` URL. No local TES/Funnel, no shared work dir.

### Config system (`pkg/config/base.go`)

Config is loaded from a YAML file (`--config` flag, else `$TURBINE_CONFIG`; empty ⇒
no engines). Engine runners carry an `image`; proxy runners carry a `server` URL.
The `database` block selects the persistence backend (`memory` or `postgres`);
when unset, `cmd/server` uses the in-memory store. The Postgres backend
(`pkg/storage/postgres/store.go`) takes a `dsn`; on `Connect` it applies the versioned goose
migrations in `pkg/storage/postgres/migrations/` (goose takes a session lock, so concurrent
instances are safe) and opens the generated ent client over a pgx-backed pool.
There is no separate migration step. Create the database before you point
Turbine at it.

Before submitting a TES task, the watcher records a dispatch claim in the
database and tags the manager task with that claim. If the TES response or the
write of the task ID fails, the watcher looks up the manager by its tag. It
does not submit a second task for the same claim. If TES remains reachable but
reports no matching task after the recovery window, Turbine marks the run
`SYSTEM_ERROR`. See `configs/turbine.example.yaml` for the engine config layout, such as
`engines.nextflow.nextflow.image`.

TES and S3 each distinguish the address Turbine uses from the address a runner
container uses. For local Docker, the host-facing endpoint is commonly
`127.0.0.1:<port>` while the runner-facing endpoint is the address the
container uses to reach the host. The local test harness
(`test/test-runner.py`) picks this per platform: on macOS/Windows it uses
`host.docker.internal` (resolved by Docker Desktop), and on Linux it auto-detects
the default bridge network's gateway (`docker network inspect bridge`) since
`host.docker.internal` does not resolve there by default. Set
`TURBINE_RUNNER_HOST` to override (e.g. podman's slirp4netns `10.0.2.2` or a
custom network's gateway).

The `s3.endpoint` value is also used by Turbine's own upload client. The
runner-facing endpoint is injected into Nextflow as `NXF_S3_ENDPOINT` and into
Sprocket as `SPROCKET_S3_ENDPOINT`. Nextflow also derives `NXF_WORK` from the
run’s S3 destination so nested TES tasks can reach the work directory. With
no S3 destination, the local work directory supports single-process workflows.

### Workflow log capture

Turbine captures each run's workflow logs and reports them through the WES
`GetRunLog` endpoint (`GET /runs/{run_id}`) — the `run_log` field holds the
run's top-level log and `task_logs` holds one entry per workflow step. `ListTasks`
(`GET /runs/{run_id}/tasks`) and `GetTask` (`GET /runs/{run_id}/tasks/{task_id}`)
serve the per-task entries.

**Where the bytes come from.** Turbine does not capture logs itself. For
TES-backed runners (Nextflow, Sprocket, Toil) the logs are read from the TES backend
(Funnel), which captures each executor's stdout/stderr, exit code, and timing
in `task.logs[]` per the GA4GH TES spec. `pkg/runner/teslogs.go` (`tesLogsHelper`)
is the shared implementation:

1. **Top-level `run_log`** — `GetTask(backendID)` with `?view=FULL` returns the
   manager task's `logs[]`; the last entry (final attempt) supplies
   `start_time`/`end_time`/`system_logs`, and its first executor log supplies
   `stdout`/`stderr`/`exit_code`. Per the TES spec, `stdout`/`stderr` may be
   the raw content **or** a URL reference; Turbine passes whatever Funnel
   returns through (in practice a URL).
2. **Per-task `task_logs`** — `ListTasks` filtered by the tag
   `turbine.run_id = <run id>` (Turbine stamps that tag on the manager task's
   `Tags` in `buildTask`) enumerates the run's nested tasks; the manager is
   excluded, the rest become `TaskLog` entries (id, name, stdout/stderr,
   exit code, timing).

**Lifecycle.** The background watcher (`pkg/server/watcher.go`) calls
`Runner.Logs(backendID, runID)` once a run transitions to a terminal state
(`COMPLETE`/`EXECUTOR_ERROR`/`SYSTEM_ERROR`/`CANCELED`/`PREEMPTED`) and stores
the result via `Database.SetLog`. It is best-effort: a failure to read logs does not
change the run's terminal state — the run is left log-less and the error is
logged. `storage.RunRecord` carries `RunLog` + `TaskLogs`; the in-memory impl
deep-copies them (`cloneLog`/`cloneTaskLogs`) and the Postgres impl gets the same
"detached from stored state" guarantee for free, because ent materializes fresh
structs for every query — so a backend swap needs no handler changes.

**Caveat — per-engine tag propagation.** Nested-task enumeration depends on the
engine propagating Turbine's `turbine.run_id` tag onto the nested TES tasks it
submits:

- **Nextflow** — `nf-ga4gh` copies the executor's `tes.tags` config map onto
  each nested task (`TesExecutor.getTags()` → `body.setTags(...)`). Turbine
  makes the tag reachable by setting `TURBINE_RUN_ID` in the runner env
  (`buildTask`); the entrypoint splices
  `tags { "turbine.run_id" = '<run id>' }` into the `tes { }` block of the
  rendered config (the `__TES_TAGS__` placeholder in `tes.config.tpl`). So
  nested tasks carry the tag and `task_logs` populates.
- **Sprocket** — its TES backend (Crankshaft) does **not** support
  user-supplied task tags: the config schema (`crankshaft-config`
  `backend::tes::Config`) has no `tags` key, and Crankshaft only ever inserts
  its own internal grouping tag (`crankshaft_engine_id`). As of
  `SPROCKET_VERSION v0.34.1`, `task_logs` for Sprocket runs is therefore
  **empty by design** — only the top-level `run_log` is populated. Revisit if
  Crankshaft/Sprocket gains a tags config option.

When a nested task carries no tag, the `ListTasks` filter returns only the
manager and `task_logs` is empty — the `run_log` (the manager) is still
reported. The harness (`test/test-runner.py`) treats a non-empty `run_log` as a
hard requirement and `task_logs` as best-effort (`expect_tasks: true` in a
`test_config.yaml` asserts it).

**What is not captured.** Turbine does not resolve stdout/stderr URLs to S3
objects or stream log content through the WES API — the WES `run_log`
`stdout`/`stderr` fields carry the URLs Funnel reports. A dedicated
`/runs/{run_id}/logs` streaming endpoint is intentionally out of scope.

---

## 2. Major development tasks still to be done

- Implement the Snakemake engine runner and the Cromwell and Galaxy proxy
  runners. Nextflow and Sprocket provide working engine references.
- Finish config wiring in `pkg/server/runner_setup.go`. Add the proxy branch,
  pass the configured server to proxy runners, and use `Runner.SetVersion`.

### Building a new runner (from the `nextflow` template)

`runner_images/nextflow/` is the canonical "complete runner." Replicate this set:

1. **`Dockerfile`** — multi-arg base (`BASE_IMAGE`, engine version); bake the engine's
   TES plugin **at build time** (so no network at runtime); make work dirs
   world-writable so the image runs as any host uid (required by the local test
   harness); declare `VOLUME`s for shared work/out; set the `ENTRYPOINT` to the runner script.
2. **`entrypoint.sh`** — read the **environment contract** (required `TES_ENDPOINT`,
   `WORKFLOW_URL`; optional `WORKFLOW_PARAMS`, `TES_POLL_INTERVAL`, `TES_TIMEOUT`,
   auth, work/out dirs), normalize values, and invoke the engine.
3. **`tes.config.tpl`** (engine runners only) — single source of truth for TES executor
   wiring; `{{...}}` placeholders substituted by the entrypoint at runtime.
4. **`test/test-runner.py`** — the local end-to-end harness. It starts S2, Funnel,
   and Turbine, then runs every `test/*/test_config.yaml` (or a single named one):
   each config declares the workflow to stage into S3, the inputs to submit, and
   the outputs to verify under the run's S3 output dir.
5. **`test/`** — a minimal smoke pipeline used by the local test.
6. **`README.md`** — the environment contract (full variable table) and the `tesTask`
   JSON Turbine must emit to launch the runner.
7. **Makefile** — `runner-<engine>` (build), `runner-<engine>-local` (end-to-end),
   `runner-<engine>-clean`.

See the [TES deployment examples](https://github.com/vsmalladi/tes_examples)
for engine configurations.

### Sprocket S3 compatibility

The Sprocket runner intentionally uses the official `v0.34.1` image. That
release provides Sprocket's `--aws-endpoint-url` option, which the POSIX-sh
entrypoint uses for non-AWS S3 endpoints. Earlier guidance attempted to rely on
`AWS_ENDPOINT_URL`; do not restore that for Sprocket v0.31.0. S3 credentials are
rendered by `pkg/runner/sprocket.go` into a `sprocket.toml` stored in the run's S3
work directory and materialized as a TES FILE input, rather than exposed in the
logged task environment.

The `sprocket-checksum` config in `test/test-runner.py` exercises this path
against S2, Funnel, and the Sprocket runner. Keep the Sprocket version aligned
in the Makefile and `runner_images/sprocket/Dockerfile`. If changing the
Sprocket release, run that end-to-end case rather than relying only on unit
tests or a locally invoked container.

---

## 3. Setup and testing with the funnel/s2 framework

Run `make test` for the Go suite or `make coverage` for per-package Go coverage.
Docker is required for [local workflow tests](local-runner-tests.md) and full
OpenAPI regeneration.

### CI checks

GitHub Actions checks pull requests and pushes to `main` on the latest Go 1.26
patch. Run `make lint`, `make lint-contracts`, `make lint-workflows`, and
`make vulncheck` locally. Install golangci-lint v2.15.0 for `make lint`.

`make lint-contracts` checks WES and Ent generation against the tracked Go
files and checks that the default S2 release supports Nextflow directory
markers. It uses Python 3 and Docker to check the pinned WES schema.

Go lint covers unchecked errors, ineffective assignments, unused code,
`go vet`, Staticcheck, and targeted SQL and TLS checks. Generated files are
excluded from lint. The unit tests, Postgres integration tests, and workflow
runner conformance run alongside these checks.

### Runner image CI and Quay publishing

All four published images — the Turbine server image (`turbine`) and the
runner images — are built through the shared reusable workflow
`.github/workflows/oci-image.yml`. `.github/workflows/build-turbine-image.yml`
and `.github/workflows/runner-images.yml` are thin callers that compute tags
and smoke tests; `oci-image.yml` builds each requested platform natively, runs
the optional smoke test, and pushes only when the caller asks it to.

`.github/workflows/runner-images.yml` builds the Nextflow, Sprocket, and Toil
runner images for pull requests targeting `main`. PR builds validate the
Dockerfiles without pushing or requiring Quay credentials. Nextflow is built
for `linux/amd64` only because its pinned upstream base image does not publish
an ARM64 manifest; Sprocket and Toil are built for both `linux/amd64` and
`linux/arm64` on native GitHub-hosted runners.

A push to `main` runs the same image matrix and publishes to Quay. Each image
gets an immutable `sha-<full commit SHA>` tag and a `latest` tag. The Sprocket
and Toil `latest` tags are combined multi-architecture manifests; Nextflow's
`latest` tag contains its AMD64 image. Every image published from `main`
(the server image included) moves its `latest` tag, so a squash-merged pull
request updates `latest` too. The workflow uses these repository settings:

- **Secret:** `QUAY_USERNAME`, set to the Quay robot account username in
  the form `calypr+<robot-name>`.
- **Secret:** `QUAY_ROBOT_TOKEN`, containing that robot account's token.
- The robot account must have write access to `quay.io/calypr/turbine`,
  `quay.io/calypr/turbine-nextflow`,
  `quay.io/calypr/turbine-sprocket`, and
  `quay.io/calypr/turbine-toil`.

Pull requests from forks (and dependabot pull requests) cannot push to Quay, so
the Turbine image build exports the built image as an artifact and
`.github/workflows/publish-turbine-image.yml`, triggered by `workflow_run`,
copies it to `quay.io/calypr/turbine` under a `pr-<number>-<sha>` tag from a
job that holds the credentials. Runner-image pull requests stay build-only.

Create or rotate the credentials in the Quay organization's **Robot Accounts**
view, then add them in GitHub under **Settings → Secrets and variables →
Actions**. Do not commit the token or use a personal account credential.

After a successful `main` build, consume an image with:

```bash
docker pull quay.io/calypr/turbine-nextflow:latest
docker pull quay.io/calypr/turbine-sprocket:latest
docker pull quay.io/calypr/turbine-toil:latest
```

Use a `sha-<commit>` tag to run the exact image produced by a particular main
commit. The PR workflow remains build-only; it never updates these tags.

### Merging into main

Merge through a pull request after `quality`, `vulnerabilities`, `test`,
`conformance`, and `toil-conformance` pass on the latest commit. Check the PR's **Checks** tab or
run `gh pr checks --watch` from its branch.

Until the GitHub plan supports branch protection for this private repository,
maintainers check these results before merging. When available, protect `main`
with required pull requests and those five required status checks.
[GitHub branch protection](https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/managing-protected-branches/about-protected-branches)

### Postgres tests

`pkg/storage/postgres/store_test.go` is a **real-server** integration suite: it skips unless
`TURBINE_TEST_PG_DSN` is set, so `make test` stays green without a database. The
harness can stand one up in Docker (no `psql`/local install needed):

```bash
python3 test/test-runner.py postgres launch                       # docker run postgres:16-alpine
TURBINE_TEST_PG_DSN=$(python3 test/test-runner.py postgres dsn) \
  CGO_ENABLED=1 go test -v -count=1 -run 'TestPostgres' ./pkg/storage/postgres
python3 test/test-runner.py postgres stop
```

The suite runs against whatever schema is already there, so point it at a **scratch
database** — `Connect` applies the goose migrations in `pkg/storage/postgres/migrations/` and the
tests `TRUNCATE` the tables between cases. If you reuse a database created by the
older hand-written backend (which had `runs` + `id_counter` tables and no
`goose_db_version`), drop the old tables first or use a fresh database.
`postgres` also accepts `ensure|run|status|version|clean`, and the container/port
is configurable (`--postgres-image`, `--postgres-port`, `--postgres-container`) so
several harnesses can run side by side. CI runs this in the `test` job
(`.github/workflows/ci.yml`).

To run the **whole end-to-end harness** against Postgres instead of the in-memory
store, pass `--database postgres`; the harness starts the container, writes a
`database.postgres.dsn` block into the generated Turbine config, and tears any container it started down with the other services:

```bash
python3 test/test-runner.py --database postgres test nextflow-checksum
```

Point at a server you already run instead by giving an explicit DSN — then nothing
is launched locally:

```bash
python3 test/test-runner.py --database postgres --postgres-dsn 'postgres://u:p@db:5432/turbine?sslmode=disable' test
```

## Regenerating codegen (brief)

The [WES schema submodule](../api/wes/workflow-execution-service-schemas)
pins the official GA4GH schema. Redocly reads it from the checkout and resolves
the external Service Info reference. Make streams the result to oapi-codegen.
Commit the generated Go bindings.

```bash
make init-schemas     # check out the pinned WES submodule
make gen              # regenerate both bindings from the submodule
make gen-server       # regenerate the WES server binding
make gen-client       # regenerate the WES client binding
make gen-ent          # regenerate the Postgres Ent client
```

WES generation uses Docker and network access to resolve the Service Info
reference. Use `make gen AUTO_INIT_SUBMODULE=1` to initialize the submodule and
generate in one command. CI checks out the submodule before checking the
bindings. oapi-codegen is pinned at `v2.8.0`.

The Postgres backend keeps the source schema, migrations, and generated client
in separate directories.

```text
pkg/storage/postgres/
├── schema/          Handwritten Ent schema
├── migrations/      Versioned Goose SQL
└── generated/ent/   Generated Ent client
```

Edit the Go files in `schema/`, then run `make gen-ent` and commit its output.
For a database change, add a matching SQL migration in `migrations/`.

CI runs `make gen-ent-check` to verify that generation matches the committed
files. The Postgres integration job runs Goose and compares the ent-managed
tables against the model. If they differ, the test prints the proposed SQL for review.
You can run the same schema comparison locally by setting `TURBINE_TEST_PG_DSN`
to a scratch Postgres database and running:

```bash
CGO_ENABLED=1 go test -run '^TestPostgresEntSchemaMatchesMigrations$' ./pkg/storage/postgres
```
