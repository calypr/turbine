# Turbine — Developer Guide

This is the developer/agent-oriented guide for **Turbine**: a Go 1.26 implementation
of the [GA4GH Workflow Execution Service (WES) v1.1.0](https://ga4gh.github.io/workflow-execution-service-schemas/)
API. It has three parts:

1. [Codebase overview](#1-codebase-overview)
2. [Major development tasks still to be done](#2-major-development-tasks-still-to-be-done)
3. [Setup and testing with the funnel/s2 framework](#3-setup-and-testing-with-the-funnels2-framework)

See the [README](README.md) for the user-facing quickstart (build, run the server,
submit/list runs). This guide is for **contributors** — it explains how the pieces fit
together, what is not yet built, and how to run the tests.

---

## Current state in one paragraph

Turbine is a **working WES control plane**: it serves the full WES HTTP surface
(submit / list / status / log / cancel / service-info) over a pluggable
`dbi.Database` (in-memory or Postgres), and its CLI (`serve` / `submit` / `list` /
`engines`) talks to it end-to-end. A submitted run is recorded, then a single
background **watcher** dispatches it to its `runner.Runner` (`RunTask`) and polls
the backend (`Status`) to a terminal state. The **Nextflow runner** is fully
implemented, as is the **Sprocket runner** (WDL 1.3 via Sprocket's native TES
backend; it renders the `sprocket.toml` + workflow params, uploads them to the
run's S3 work dir, and declares them as TES FILE inputs — keeping the S3 secrets
out of the logged task env; this requires an S3 output destination to be
configured); **Snakemake, Cromwell, and Galaxy are still stubs**. The
mature, tested pieces are the **runner images** (`echo`, `nextflow`,
`sprocket`) and the **Funnel/S2 test harness**. The remaining work is the three stub
runners and config-driven wiring (see
[§2](#2-major-development-tasks-still-to-be-done)).

---

## TES deployment examples

Examples of how various workflow engines can be configured to use TES can be found under
https://github.com/vsmalladi/tes_examples These can provide material for the development of 
the workflow runner containers. A submodule link to this repo can be found under `runner_images/tes_examples`

---

## 1. Codebase overview

Turbine is a single Go module (`github.com/calypr/turbine`) that builds one
`turbine` binary. The HTTP surface is **generated** from the canonical GA4GH
OpenAPI spec (oapi-codegen → `apigen/`); the business logic is a small handler
layer over a pluggable `dbi.Database` (in-memory or Postgres) plus a single background
watcher that dispatches runs to their runner and polls to completion.

```mermaid
flowchart LR
    subgraph Client
        CLI["turbine submit / list / engines"]
    end
    subgraph Turbine["Turbine (WES server, :9080)"]
        API["Generated WES handlers<br/>(apigen/server/wes)"]
        S["WESServer + Watcher<br/>(dbi.Database store)"]
        R["runner.Runner<br/>(nextflow + sprocket + 3 stubs)"]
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
| `cmd/` | Cobra CLI. `root.go` registers subcommands + the persistent `--server` flag; `server/main.go` = `serve` (loads config, opens the `dbi.Database`, builds the `WESServer`, starts the watcher, mounts the generated WES handler on Fiber v3 at `/ga4gh/wes/v1`, listens on `:9080`); `submit/main.go`, `list/main.go`, `engines/main.go`. |
| `server/wes_server.go` | `WESServer` — the WES handler implementation (reads/writes run state through `dbi.Database` + the runner `engines` map). Persists `INITIALIZING` (on submit) and `CANCELING` (on cancel). |
| `server/watcher.go` | `Watcher` — the single background goroutine that submits unsubmitted runs (`runner.RunTask`) and polls their `Status` with per-run exponential backoff; finalizes `CANCELING → CANCELED`. |
| `server/runner_setup.go` | `SetupRunners(cfg)` — registers one `runner.Runner` per configured engine, selecting the runner by which sub-config is set (priority `nextflow` > `galaxy` > `cromwell` > `sprocket` > `snakemake`). |
| `runner/` | The `Runner` interface; `nextflow.go` and `sprocket.go` are the **working** engine runners; `galaxy.go` / `cromwell.go` / `snakemake.go` are stubs; `status.go` maps TES→WES states. |
| `dbi/` | Shared database contract, run records, and storage errors. |
| `internal/storage/` | In-memory and Postgres stores. `cmd/server` selects the backend and defaults to memory. |
| `internal/storage/postgres/internal/generated/ent/` | **Generated** ent client (schemas in `internal/storage/postgres/schema/`). Committed and tracked — do not hand-edit; regenerate with `make gen-ent`. |
| `internal/tesclient` | Minimal hand-rolled GA4GH **TES** client (`CreateTask` / `GetTask`) the engine runners use to talk to Funnel. Deliberately not generated. |
| `config/base.go`, `default_config.yaml` | Config structs (incl. `DatabaseConfig`) and the example config file. TES and S3 have separate host and runner-container endpoint fields. |
| `apigen/` | **Generated** OpenAPI bindings (`server/wes/wes.gen.go`, `client/wes/wes.gen.go`) + codegen configs. **Committed and tracked — do not hand-edit or gitignore.** |
| `internal/wesclient` | Thin wrapper over the generated client (`NewClient`, `APIPath = /ga4gh/wes/v1`) so the CLI subcommands don't import `cmd`. |
| `runner_images/` | Runner **images** (Dockerfile + entrypoint + README). `echo`, `nextflow`, and `sprocket` are complete; `snakemake`, `cromwell`, `galaxy` are README-only stubs. |
| `test/` | The funnel/s2 test harness (see [§3](#3-setup-and-testing-with-the-funnels2-framework)). |
| `ga4gh/workflow-execution-service-schemas/` | GA4GH schemas git submodule — the OpenAPI spec source of truth for codegen. |

### The `Runner` interface

The pluggable runner contract is intentionally small (`runner/interface.go`):

```go
type Runner interface {
    Setup() error
    // RunTask executes the run via the runner's backend and returns the
    // backend's task id (e.g. the TES task id). The watcher stores it and
    // later polls Status.
    RunTask(task generated_wes.RunRequest) (string, error)
    // Status reports the WES state for the run identified by backendID.
    Status(backendID string) (generated_wes.State, error)
    // Logs returns the run's top-level log (run_log) and its per-task logs
    // (task_logs), identified by the manager task id + WES run id. Called by
    // the watcher once the run reaches a terminal state.
    Logs(backendID string, runID string) (generated_wes.Log, []generated_wes.TaskLog, error)
    Version() string
    SetVersion(v string)
}
```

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

### Config system (`config/base.go`)

```go
type Config struct {
    Server   string                   `json:"server"`   // Reserved; the HTTP listener currently uses cmd/server.Port
    Tes      TesConfig                `json:"tes"`
    S3       S3Config                 `json:"s3"`
    Engines  map[string]EngineConfig  `json:"engines"`
    Database DatabaseConfig           `json:"database"` // memory | postgres (empty = in-memory fallback)
}

type TesConfig struct {
    Endpoint       string `json:"endpoint"`        // Turbine's host/container endpoint
    RunnerEndpoint string `json:"runner_endpoint"` // Endpoint visible inside the runner container
}

type EngineConfig struct {
    Version   string            `json:"version"`
    Nextflow  *NextflowConfig   `json:"nextflow"`   // { image }
    Snakemake *SnakemakeConfig  `json:"snakemake"`  // { image }
    Galaxy    *GalaxyConfig     `json:"galaxy"`     // { server }
    Cromwell  *CromwellConfig   `json:"cromwell"`   // { server }
    Sprocket  *SprocketConfig   `json:"sprocket"`   // { image }
    Proxy     *ProxyConfig      `json:"proxy"`      // { server }
}
```

Config is loaded from a YAML file (`--config` flag, else `$TURBINE_CONFIG`; empty ⇒
no engines). Engine runners carry an `image`; proxy runners carry a `server` URL.
The `database` block selects the persistence backend (`memory` or `postgres`);
when unset, `cmd/server` falls back to `the in-memory store`. The Postgres backend
(`internal/storage/postgres/store.go`) takes a `dsn`; on `Connect` it applies the versioned goose
migrations in `internal/storage/postgres/migrations/` (goose takes a session lock, so concurrent
instances are safe) and opens the generated ent client over a pgx-backed pool.
There is no separate migration step. Create the database before you point
Turbine at it.

Before submitting a TES task, the watcher records a dispatch claim in the
database and tags the manager task with that claim. If the TES response or the
write of the task ID fails, the watcher looks up the manager by its tag. It
does not submit a second task for the same claim. If TES remains reachable but
reports no matching task after the recovery window, Turbine marks the run
`SYSTEM_ERROR`. `default_config.yaml` shows the
nesting: each engine nests its sub-config one level deeper under its own key,
e.g. `engines.nextflow.nextflow.image`.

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
Sprocket as `SPROCKET_S3_ENDPOINT`.

### Workflow log capture

Turbine captures each run's workflow logs and reports them through the WES
`GetRunLog` endpoint (`GET /runs/{run_id}`) — the `run_log` field holds the
run's top-level log and `task_logs` holds one entry per workflow step. `ListTasks`
(`GET /runs/{run_id}/tasks`) and `GetTask` (`GET /runs/{run_id}/tasks/{task_id}`)
serve the per-task entries.

**Where the bytes come from.** Turbine does not capture logs itself. For
TES-backed runners (Nextflow, Sprocket) the logs are read from the TES backend
(Funnel), which captures each executor's stdout/stderr, exit code, and timing
in `task.logs[]` per the GA4GH TES spec. `runner/teslogs.go` (`tesLogsHelper`)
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

**Lifecycle.** The background watcher (`server/watcher.go`) calls
`Runner.Logs(backendID, runID)` once a run transitions to a terminal state
(`COMPLETE`/`EXECUTOR_ERROR`/`SYSTEM_ERROR`/`CANCELED`/`PREEMPTED`) and stores
the result via `dbi.SetLog`. It is best-effort: a failure to read logs does not
change the run's terminal state — the run is left log-less and the error is
logged. `dbi.RunRecord` carries `RunLog` + `TaskLogs`; the in-memory impl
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

Status legend: **DONE** · **PARTIAL** · **NOT STARTED**. Evidence points at the
source so a contributor can start immediately.

| # | Task | Status | Evidence / where to start |
|---|------|--------|---------------------------|
| 1 | **WES→TES dispatch bridge** — turn `POST /ga4gh/wes/v1/runs` into a backend task and drive it to completion | **DONE** | `server/watcher.go` submits via `runner.RunTask`, stores the `BackendID`, then polls `runner.Status`; `RunWorkflow` (`server/wes_server.go`) records the run and returns the id. |
| 2 | **Implement `Runner.RunTask`** — replace the stubs | **PARTIAL** | `runner/nextflow.go` and `runner/sprocket.go` are fully implemented (build a top-level TES task, `Status` via `GetTask` + `MapTESStatus`). `galaxy` / `cromwell` / `snakemake` return `"not implemented"` errors. |
| 3 | **Multi-engine routing** — pick the right runner per run | **DONE** | `WESServer.engineFor` / `Watcher.engineFor` resolve the requested engine (or the sole configured one); `RunWorkflow` records the chosen `EngineName` on the run. |
| 4 | **Honor config in runners** — use `image`/`server`/`version`/TES/S3 config | **PARTIAL** | Nextflow and Sprocket consume their runner config plus TES/S3 settings. The three stubs ignore their `server`/`image`; `SetupRunners` has **no `Proxy` branch**, and `runner_setup.go` still sets versions with a `switch r.(type)` instead of `Runner.SetVersion`. |
| 5 | **New runners** — Snakemake (engine); Cromwell, Galaxy (proxy) | **PARTIAL** | `runner_images/sprocket/` is complete and has a config-driven end-to-end S2/Funnel test. `runner_images/{snakemake,cromwell,galaxy}/` are still README-only stubs. |
| 6 | **Database interface** — abstract storage for requests + job history | **DONE** | `dbi/interface.go` defines `Database`; `internal/storage/memory/store.go` is the working in-memory impl; `cmd/server` selects the backend. |
| 7 | **Postgres backend** — implement that interface | **DONE** | `internal/storage/postgres/store.go` implements `Database` on the **ent** ORM (generated client in `internal/storage/postgres/internal/generated/ent/`, schemas in `internal/storage/postgres/schema/`) over pgx v5, with a fully normalized schema: `runs` (one column per scalar, JSONB only for the arbitrary maps the WES spec defines), a 1:1 `run_logs` row, and one `task_logs` row per WES task (ordered by `position`). Run ids come from the `run_id_seq` Postgres sequence. DDL lives in versioned **goose** migrations (`internal/storage/postgres/migrations/`, embedded and applied on `Connect`); `make gen-ent` regenerates the client after schema changes (a new migration is also needed — ent's auto-migration is not used). `cmd/server` selects this backend when `database.postgres` is configured. `internal/storage/postgres/store_test.go` covers the contract against a real server via `TURBINE_TEST_PG_DSN` (skipped otherwise). The harness runs a Docker Postgres (`test-runner.py postgres …`) and can drive the whole end-to-end suite against it with `--database postgres`; CI runs the integration tests in the `test` job. |
| 8 | **Hygiene / loose ends** | **PARTIAL** | `Makefile` references non-existent `tests/endpoints` (`test-unit` exclusion) and `scripts/run_coverage.sh` (`coverage*` targets); `internal/version` LDFLAGS target isn't in-tree (harmless no-op). |

### Priority order

The dispatch path end-to-end (run → `RunTask` → `Status` → terminal) **works for
Nextflow and Sprocket**. The remaining thread is **breadth**: **#5 implement the three stub
runners**, and **#4 finish config wiring** (add the `Proxy` branch, have the
proxy runners use their `server`, and switch `runner_setup.go` to
`Runner.SetVersion`). Start
with a stub runner as the first execution target: the **echo runner** is the
cheapest (no TES backend) and `nextflow` is the full Funnel + S2 reference. Clean
up **#8** opportunistically.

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

Proxy runners (`cromwell`, `galaxy`) skip the TES/Funnel pieces: they forward to a
remote REST API and map its status to WES, with no local TES/shared work dir.

### Sprocket S3 compatibility

The Sprocket runner intentionally uses the official `v0.34.1` image. That
release provides Sprocket's `--aws-endpoint-url` option, which the POSIX-sh
entrypoint uses for non-AWS S3 endpoints. Earlier guidance attempted to rely on
`AWS_ENDPOINT_URL`; do not restore that for Sprocket v0.31.0. S3 credentials are
rendered by `runner/sprocket.go` into a `sprocket.toml` stored in the run's S3
work directory and materialized as a TES FILE input, rather than exposed in the
logged task environment.

The `sprocket-checksum` config in `test/test-runner.py` exercises this path
against S2, Funnel, and the Sprocket runner. Keep the Sprocket version aligned
in the Makefile and `runner_images/sprocket/Dockerfile`. If changing the
Sprocket release, run that end-to-end case rather than relying only on unit
tests or a locally invoked container.

---

## 3. Setup and testing with the funnel/s2 framework

### Prerequisites

- **Go 1.26+** (module declares `go 1.26.0`), **Make**, **Git**.
- **Docker** — required for `make gen` (codegen) and for **all runner tests**
   (Funnel's local driver + the runner containers). Not needed to *build/run* Turbine
   itself, since the generated bindings are committed.
- Host tools the scripts assume: `curl` (Funnel readiness), `tar`/`git`
   (Funnel/S2 fetch/build), `jq` optional (the echo assert falls back to `grep`).
- Ports (host loopback, defaults): Funnel HTTP/TES `:8000`, Funnel RPC/gRPC `:9090`,
   S2 S3 API `:9000` (optional console `:9001`), Turbine WES `:9080`.

### Build and run the server

```bash
make init-schemas        # ensure the GA4GH spec submodule (or: make gen AUTO_INIT_SUBMODULE=1)
make build               # -> ./turbine
make serve               # go run . serve  (listens on :9080, mounts /ga4gh/wes/v1)
# or: ./turbine serve --config default_config.yaml
```

### Unit tests

```bash
make test        # go clean -testcache; go test -v ./...   (all packages, verbose)
make test-unit   # same, but excludes /cmd/server and /tests/endpoints
```

Both run with `CGO_ENABLED=1`. Coverage: `make coverage` / `make coverage-meaningful`
/ `make coverage-full` (delegating to `./scripts/run_coverage.sh`).

### CI checks

GitHub Actions checks pull requests and pushes to `main` on the latest Go 1.26
patch. Run the same checks locally with `make lint`, `make lint-workflows`, and
`make vulncheck`. Install golangci-lint v2.15.0 for `make lint`. The other two
targets fetch their pinned tools with Go.

Go lint covers unchecked errors, ineffective assignments, unused code,
`go vet`, Staticcheck, and targeted SQL and TLS checks. Generated files are
excluded from lint. The unit tests, Postgres integration tests, and workflow
runner conformance run alongside these checks.

### Postgres tests

`internal/storage/postgres/store_test.go` is a **real-server** integration suite: it skips unless
`TURBINE_TEST_PG_DSN` is set, so `make test` stays green without a database. The
harness can stand one up in Docker (no `psql`/local install needed):

```bash
python3 test/test-runner.py postgres launch                       # docker run postgres:16-alpine
TURBINE_TEST_PG_DSN=$(python3 test/test-runner.py postgres dsn) \
  CGO_ENABLED=1 go test -v -count=1 -run 'TestPostgres' ./internal/storage/postgres
python3 test/test-runner.py postgres stop
```

The suite runs against whatever schema is already there, so point it at a **scratch
database** — `Connect` applies the goose migrations in `internal/storage/postgres/migrations/` and the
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

### The funnel/s2 concept (brief)

Local runner testing runs the runner image against a **real** TES backend instead of
a mock. Two background services back it:

- **Funnel** ([calypr/funnel](https://github.com/calypr/funnel)) — a GA4GH **Task
  Execution Service (TES)** server, run **natively as a host process** (not in a
  container) to avoid docker-in-docker. Its `local` compute driver still shells out
  to the host `docker` CLI to run each step container — that is normal host docker,
  not di-d. Managed by `python3 test/test-runner.py funnel` and the `make funnel*`
  targets.
- **S2** ([mojatter/s2](https://github.com/mojatter/s2), a MinIO-compatible S3
  server) — lets runners exercise `s3://` inputs/outputs locally with no AWS account.
   Managed by `python3 test/test-runner.py s2` and the `make s2-*` targets.

> **Gotcha — pin S2 at v0.33.0+.** It tracks `mojatter/s2` mainline (the
> SigV4 `Authorization` header-parsing bug that used to require a fork is fixed
> upstream as of `mojatter/s2#204`). Older releases refused S3 "directory
> marker" keys (an object whose key ends in `/`, e.g. the zero-byte "folder"
> object Nextflow's `nf-amazon` S3 provider PUTs for an `s3://` work dir) with
> `400 invalid name` — a deliberate upstream design choice (see `mojatter/s2#275`).
> That was fixed upstream in **v0.33.0** ([`mojatter/s2#531`](https://github.com/mojatter/s2/pull/531)),
> which accepts trailing-slash keys as directory markers. `test/test-runner.py`'s
> `DEFAULTS["s2_commit"]` pins the version; **keep it at v0.33.0 or newer** —
> downgrading to ≤v0.32.0 makes any S3-backed Nextflow work dir fail at session
> init. No local patch is needed at v0.33.0.

The local end-to-end harness is [`test/test-runner.py`](test/test-runner.py).
It starts S2, Funnel, and Turbine, then runs each `test/*/test_config.yaml`
(config-driven: `engine`, `workflow_type`, `staging`, `workflow`, `inputs`,
`outputs`). For each config it stages the workflow and inputs into S3, submits
the WES run, waits for `COMPLETE`, and verifies the declared outputs exist in
the reported S3 output directory. `--list` prints the discovered configs; pass a
name (e.g. `nextflow-checksum`) to run a single one.

The checked-in cases currently cover both Nextflow and Sprocket. Install the
Python dependencies from `test/requirements.txt`, build the relevant runner
images, and ensure the S2 and Funnel binaries before running the harness:

```bash
python3 -m pip install -r test/requirements.txt
make runner-nextflow
make runner-sprocket
./test/test-runner.py s2 ensure
./test/test-runner.py funnel ensure
make build
make test-runner
```

```mermaid
sequenceDiagram
   participant T as test-runner.py
    participant S2 as S2 (:9000)
    participant F as Funnel (:8000)
    participant R as runner container
    T->>S2: start local S3 (S3_ENABLED=1)
    T->>F: start Funnel (native), wait for /service-info
   T->>R: Turbine submits runner image to Funnel
    R->>F: submit per-step TES tasks
    F->>R: run each step via host docker
   R->>T: WES reaches COMPLETE
   T->>T: verify checksum objects in S3
```

Set **`S3_ENABLED=0`** to run a pure local-storage harness (no S3).


### Standalone Funnel / S2 / Turbine lifecycle

### Running Turbine manually against a local S2 + Funnel

This is the debugging loop: bring up the TES backend by hand, then point a
real Turbine server at it and drive a run from the CLI. It is the same stack the
runner harness uses, but you keep Turbine and the backend alive yourself so you
can watch each side.

**Ports (host loopback):** S2 S3 `:9000` (console `:9001` opt-in) · Funnel
HTTP/TES `:8000` · Funnel gRPC `:9090` · Turbine WES `:9080`.

**1. Bring up S2** (only needed for `s3://` task I/O — skip with `S3_ENABLED=0`):

```bash
 ./test/test-runner.py s2 run
```

**2. Bring up Funnel** natively (host process; its `local` driver shells out to
the host `docker` CLI for step containers):

```bash
./test/test-runner.py funnel run
```

Verify it answers:

```bash
curl -s http://127.0.0.1:8000/ga4gh/tes/v1/service-info   # Funnel service-info
```

**3. Point Turbine at Funnel and run it.**

```bash
./test/test-runner.py turbine run
```

**4. Submit a workflow**

Submit a Nextflow Job
```bash
./test/test-runner.py submit nextflow-checksum
```

Submit a Sprocket Job
```bash
./test/test-runner.py submit sprocket-checksum
```


> **The TES config has two perspectives.** `tes.endpoint` is the URL Turbine
> uses from the host to submit its top-level task. `tes.runner_endpoint`
> becomes the `TES_ENDPOINT` handed to the runner image. On the host one is
> commonly `127.0.0.1:8000`; inside a container it is commonly
> `host.docker.internal:8000`. If a run appears in Funnel but nested tasks
> cannot connect, check the runner-facing endpoint.

To check the Turbine WES endpoint:
```bash
curl -s http://localhost:9080/ga4gh/wes/v1/service-info   # Turbine service-info
```

**5. Submit a run and watch it progress:**

```bash
./turbine submit \
  --workflow-type CWL --workflow-type-version v1.2 \
  --workflow-url http://127.0.0.1:8000/<path>/workflow.cwl \
  --workflow-engine nextflow \
  --workflow-params '{"param":"value"}'

./turbine list          # poll run state
./turbine engines       # service-info: advertised engines + versions
```

Submit returns a run id immediately; the background watcher in
`server/watcher.go` then submits it to Funnel and polls it to a terminal state.
Cross-check the same run on the Funnel side (`GET /ga4gh/tes/v1/tasks/<id>` on
`:8000`) to see the backend's view.

**6. Teardown** (reverse order):

```bash
# Ctrl-C the Turbine server, then:
make funnel-clean       # stop Funnel + remove .funnel
make s2-clean           # stop S2 + remove .s2
```

### Useful env overrides (all optional)

- Runner: `RUNNER_IMAGE`, `RUNNER_NF_VERSION` (`25.10.0`),
   `RUNNER_TEST_WORKSPACE` (`$(PWD)/.runner-test`), `RUNNER_USER` (default host
   uid:gid), `WORKFLOW_URL`, `WORKFLOW_NAME` (`Turbine`), `ECHO_EXIT`, `ECHO_DELAY`.
- Funnel: `FUNNEL_GET` (`fetch|build`), `FUNNEL_VERSION` (`v0.11.14`),
   `FUNNEL_WORKDIR` (`$(PWD)/.funnel`), `FUNNEL_HOST`/`FUNNEL_HTTP_PORT`/`FUNNEL_RPC_PORT`.
- S3/S2: `S3_ENABLED` (`1`; set `0` for pure local storage), `S2_PORT` (`9000`),
   `S2_USER`/`S2_PASSWORD` (`s2user`/`s2pass`), `S2_BUCKET` (`funnel`),
   `S2_REPO`/`S2_COMMIT` (mainline, pinned at v0.33.0+ — see gotcha above).

---

## Regenerating codegen (brief)

The WES bindings are generated from the GA4GH OpenAPI spec and **must stay tracked**
— do not hand-edit `apigen/**/wes.gen.go`.

```bash
make init-schemas     # git submodule update --init the GA4GH schemas
make gen              # Docker: bundle spec with Redocly + yq patch, then gen-server + gen-client
make gen-server       # regenerate apigen/server/wes/wes.gen.go (Fiber v3 strict) only
make gen-client       # regenerate apigen/client/wes/wes.gen.go only
make gen-ent          # regenerate the internal/storage/postgres/internal/generated/ent client from internal/storage/postgres/schema/*.go
```

`make gen` requires Docker (Redocly + `mikefarah/yq` images) and the spec file; run
`make gen AUTO_INIT_SUBMODULE=1` to auto-fetch the submodule. `oapi-codegen` is pinned
at `v2.8.0`.

The Postgres backend keeps the source schema, migrations, and generated client
in separate directories.

```text
internal/storage/postgres/
├── schema/                 Hand-written ent schema
├── migrations/             Versioned Goose SQL
└── internal/generated/ent/ Generated ent client
```

Edit the Go files in `schema/`, then run `make gen-ent` and commit its output.
For a database change, add a matching SQL migration in `migrations/`.

CI runs `make gen-ent-check` to verify that generation matches the committed
files. The Postgres integration job runs Goose and compares the ent-managed
tables against the model. If they differ, the test prints the proposed SQL for review.
You can run the same schema comparison locally by setting `TURBINE_TEST_PG_DSN`
to a scratch Postgres database and running:

```bash
CGO_ENABLED=1 go test -run '^TestPostgresEntSchemaMatchesMigrations$' ./internal/storage/postgres
```

---

## Make target quick reference

| Group | Targets |
|-------|---------|
| Build / install | `build` (default → `./turbine`), `install` |
| Codegen | `init-schemas`, `gen`, `gen-server`, `gen-client`, `gen-ent`, `gen-ent-check` |
| Run | `serve` |
| Tests / coverage / docs | `test`, `test-unit`, `coverage`, `coverage-meaningful`, `coverage-full`, `docs`, `docs-serve` |
| Plugins | `build-plugins`, `build-local-auth-plugin`, `build-gen3-auth-plugin` |
| Runners | `runner-nextflow`, `runner-nextflow-local`, `runner-nextflow-clean`, `runner-echo`, `runner-echo-local`, `runner-echo-clean` |
| Funnel | `funnel`, `funnel-fetch`, `funnel-build`, `funnel-run`, `funnel-version`, `funnel-clean` |
| S2 (local S3) | `s2` (= `s2-ensure`), `s2-run`, `s2-start`, `s2-stop`, `s2-status`, `s2-clean` |
| Release | `release-apigen`, `release-client` (+ `release-*` checks) |

See [README.md](README.md) for the end-user quickstart and the roadmap list.
