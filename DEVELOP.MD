# Turbine — Developer Guide

This is the developer/agent-oriented guide for **Turbine**: a Go 1.25 implementation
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
(submit / list / status / log / cancel / service-info) over an in-memory store, and
its CLI (`serve` / `submit` / `list` / `engines`) talks to it end-to-end. The
**pluggable runner seam is wired but not yet executed** — the server registers
runners and advertises them in `service-info`, but a submitted run is only ever
recorded as `INITIALIZING`; it is never dispatched to a runner. The two mature,
tested pieces are the **runner images** (`echo`, `nextflow`) and the
**funnel/s2 test harness**. The biggest open work items are the
**WES→TES dispatch bridge** and **persistence** (see
[§2](#2-major-development-tasks-still-to-be-done)).

---

## 1. Codebase overview

Turbine is a single Go module (`github.com/calypr/turbine`) that builds one
`turbine` binary. The HTTP surface is **generated** from the canonical GA4GH
OpenAPI spec (oapi-codegen → `apigen/`); the business logic is a small in-memory
store. There is no persistence yet.

```mermaid
flowchart LR
    subgraph Client
        CLI["turbine submit / list / engines"]
    end
    subgraph Turbine["Turbine (WES server, :9080)"]
        API["Generated WES handlers<br/>(apigen/server/wes)"]
        S["WESServer<br/>in-memory store"]
        R["runner.Runner<br/>(stub today)"]
    end
    subgraph Backend["Funnel (TES server, :8000)"]
        F["local compute driver<br/>(host docker CLI)"]
        S2["S2 local S3 (:9000)"]
    end
    Runner["Runner image<br/>(echo / nextflow / …)"]

    CLI -->|POST /ga4gh/wes/v1/runs| API
    API --> S
    S -.->|dispatch — NOT YET| R
    R -->|single top-level TES task| F
    Runner -->|per-step TES tasks| F
    F -->|s3:// I/O| S2
```

### Directory map

| Path | What it is |
|------|------------|
| `main.go` | Entrypoint → `cmd.RootCmd.Execute()`. |
| `cmd/` | Cobra CLI. `root.go` registers subcommands + the persistent `--server` flag; `server/main.go` = `serve` (loads config, mounts the generated WES handler on Fiber v3 at `/ga4gh/wes/v1`, listens on `:9080`); `submit/main.go`, `list/main.go`, `engines/main.go`. |
| `server/wes_server.go` | `WESServer` — the in-memory store (`runs` / `tasks` / `requests` maps + `sync.RWMutex`) and all WES business logic. Writes two states: `INITIALIZING` (on submit) and `CANCELING` (on cancel). |
| `server/runner_setup.go` | `SetupRunners(cfg)` — registers one `runner.Runner` per configured engine, selecting the runner by which sub-config is set (priority `nextflow` > `galaxy` > `cromwell` > `sprocket` > `snakemake`). |
| `runner/` | The `Runner` interface and five **stub** implementations. |
| `config/base.go`, `default_config.yaml` | Config structs and the example config file. |
| `apigen/` | **Generated** OpenAPI bindings (`server/wes/wes.gen.go`, `client/wes/wes.gen.go`) + codegen configs. **Committed and tracked — do not hand-edit or gitignore.** |
| `internal/wesclient` | Thin wrapper over the generated client (`NewClient`, `APIPath = /ga4gh/wes/v1`) so the CLI subcommands don't import `cmd`. |
| `runners/` | Runner **images** (Dockerfile + entrypoint + README). `echo` and `nextflow` are complete; `snakemake`, `sprocket`, `cromwell`, `galaxy` are README-only stubs. |
| `test/` | The funnel/s2 test harness (see [§3](#3-setup-and-testing-with-the-funnels2-framework)). |
| `ga4gh/workflow-execution-service-schemas/` | GA4GH schemas git submodule — the OpenAPI spec source of truth for codegen. |

### The `Runner` interface

The pluggable runner contract is intentionally small (`runner/interface.go`):

```go
type Runner interface {
    Setup() error
    RunTask(task generated_wes.RunRequest) error
    Version() string
}
```

- `Setup()` — run once at registration (wiring/health).
- `RunTask(task)` — execute a WES `RunRequest` via the runner's backend.
- `Version()` — feeds the `service-info` `WorkflowEngineVersions`.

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
    Server    string                   `json:"server"`      // IP:port of the server
    TesServer string                   `json:"tes_server"`  // URL of the TES server
    Engines   map[string]EngineConfig  `json:"engines"`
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
`default_config.yaml` shows the nesting: each engine nests its sub-config one level
deeper under its own key, e.g. `engines.nextflow.nextflow.image`.

---

## 2. Major development tasks still to be done

Status legend: **DONE** · **PARTIAL** · **NOT STARTED**. Evidence points at the
source so a contributor can start immediately.

| # | Task | Status | Evidence / where to start |
|---|------|--------|---------------------------|
| 1 | **WES→TES dispatch bridge** — turn `POST /ga4gh/wes/v1/runs` into the documented `tesTask` and invoke a runner | **NOT STARTED** | `server/wes_server.go::RunWorkflow` stores the run as `INITIALIZING` and **never calls `engines[name].RunTask`**. This is the single biggest gap. |
| 2 | **Implement `Runner.RunTask`** — replace the stubs | **NOT STARTED** | `RunTask` `panic("unimplemented")` in all five `runner/*.go`; `Setup` is a no-op in four and `panic`s in `nextflow.go`. |
| 3 | **Multi-engine routing** — pick the right runner per run | **PARTIAL** | `SetupRunners` (`server/runner_setup.go`) + `GetServiceInfo` *advertise* engines, but there is no per-run routing/selection, and `RunWorkflow` doesn't dispatch. |
| 4 | **Honor config in runners** — use `image`/`server`/`version`/`TesServer` | **PARTIAL** | `config/base.go` fields are parsed but ignored: constructors hardcode `VersionString: "latest"` (`runner/nextflow.go`), and `EngineConfig.Version`, `Config.TesServer`, and `EngineConfig.Proxy` are unused (`runner_setup.go` has no `Proxy` branch). |
| 5 | **New runners** — Snakemake, Sprocket (engine); Cromwell, Galaxy (proxy) | **NOT STARTED** | `runners/{snakemake,sprocket,cromwell,galaxy}/` are README-only (each README says "Status: stub — not yet implemented"). No Dockerfile/entrypoint yet. |
| 6 | **Database interface** — abstract storage for requests + job history | **NOT STARTED** | No storage abstraction; `server/wes_server.go` is in-memory maps only. |
| 7 | **Postgres backend** — implement that interface | **NOT STARTED** | Nothing exists yet (superset of #6). |
| 8 | **Hygiene / loose ends** | **PARTIAL** | Filename typo `runner/sproket.go` (type/ctor are `Sprocket*`); `Makefile` references non-existent `tests/endpoints` (`test-unit` exclusion) and `scripts/run_coverage.sh` (`coverage*` targets). |

### Priority order

Work top-down: **#1 → #2 → #3** are one continuous thread (a run actually executes
once the bridge calls a real `RunTask` and routing picks the right engine). **#4**
lets runners be driven by config. **#5** multiplies that across engines.
**#6/#7** add durability. Start with the **echo runner** as the first real
execution target because it needs no TES backend — it is the cheapest path to
proving the dispatch bridge end-to-end.

### Building a new runner (from the `nextflow` template)

`runners/nextflow/` is the canonical "complete runner." Replicate this set:

1. **`Dockerfile`** — multi-arg base (`BASE_IMAGE`, engine version); bake the engine's
   TES plugin **at build time** (so no network at runtime); make work dirs
   world-writable so the image runs as any host uid (required by the local test
   harness); declare `VOLUME`s for shared work/out; set the `ENTRYPOINT` to the runner script.
2. **`entrypoint.sh`** — read the **environment contract** (required `TES_ENDPOINT`,
   `WORKFLOW_URL`; optional `WORKFLOW_PARAMS`, `TES_POLL_INTERVAL`, `TES_TIMEOUT`,
   auth, work/out dirs), normalize values, and invoke the engine.
3. **`tes.config.tpl`** (engine runners only) — single source of truth for TES executor
   wiring; `{{...}}` placeholders substituted by the entrypoint at runtime.
4. **`local-test.sh`** — a thin runner-specific wrapper that defines the contract
   (`runner_env`, `runner_assert` required; `runner_name`/`runner_check`/`runner_mounts`
   optional) and then `source`s the shared `test/runner-test.sh` harness.
5. **`test/`** — a minimal smoke pipeline used by the local test.
6. **`README.md`** — the environment contract (full variable table) and the `tesTask`
   JSON Turbine must emit to launch the runner.
7. **Makefile** — `runner-<engine>` (build), `runner-<engine>-local` (end-to-end),
   `runner-<engine>-clean`.

Proxy runners (`cromwell`, `galaxy`) skip the TES/Funnel pieces: they forward to a
remote REST API and map its status to WES, with no local TES/shared work dir.

---

## 3. Setup and testing with the funnel/s2 framework

### Prerequisites

- **Go 1.25+** (module declares `go 1.25.0`), **Make**, **Git**.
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

### The funnel/s2 concept (brief)

Local runner testing runs the runner image against a **real** TES backend instead of
a mock. Two background services back it:

- **Funnel** ([calypr/funnel](https://github.com/calypr/funnel)) — a GA4GH **Task
  Execution Service (TES)** server, run **natively as a host process** (not in a
  container) to avoid docker-in-docker. Its `local` compute driver still shells out
  to the host `docker` CLI to run each step container — that is normal host docker,
  not di-d. Managed by [`test/funnel.sh`](test/funnel.sh).
- **S2** ([mojatter/s2](https://github.com/mojatter/s2), a MinIO-compatible S3
  server) — lets runners exercise `s3://` inputs/outputs locally with no AWS account.
  Managed by [`test/s2.sh`](test/s2.sh).

> **Gotcha — S2 is pinned to a fork.** It builds from the `kellrott/s2` fork at
> commit `5be530006e81201bb6bbebe5fccf5aa5ddb65ddf` (upstream PR
> `mojatter/s2#204`) because upstream's SigV4 `Authorization` header parsing breaks
> **minio-go** (Funnel's S3 client) on `PUT` writes. **Do not "fix" this to the stock
> image** — that reintroduces the bug.

The shared harness is [`test/runner-test.sh`](test/runner-test.sh): a
**runner-agnostic** driver. Each `runners/<engine>/local-test.sh` defines a small
**contract** (`runner_env` and `runner_assert` are required; `runner_name`,
`runner_check`, `runner_mounts` are optional) and then `source`s the harness, which
starts S2 (if `S3_ENABLED=1`) → starts Funnel → runs the runner image (reaching Funnel
over `host.docker.internal:8000`) → calls `runner_assert` on the output dir → cleans up.

```mermaid
sequenceDiagram
    participant T as runner-test.sh
    participant S2 as S2 (:9000)
    participant F as Funnel (:8000)
    participant R as runner container
    T->>S2: start local S3 (S3_ENABLED=1)
    T->>F: start Funnel (native), wait for /service-info
    T->>R: docker run <runner image> (TES_ENDPOINT=host.docker.internal:8000)
    R->>F: submit per-step TES tasks
    F->>R: run each step via host docker
    R->>T: outputs in shared work dir
    T->>T: runner_assert $OUT_HOST
```

Set **`S3_ENABLED=0`** to run a pure local-storage harness (no S3).

### Run the runners end-to-end

```bash
# echo runner — no Funnel, no S3: direct docker run, assert the echoed inputs
make runner-echo-local       # builds + runs quay.io/calypr/turbine-echo:local
make runner-echo-clean       # remove image + .runner-test

# nextflow runner — full funnel + s2 flow: run test/main.nf, assert upper.txt
make runner-nextflow         # build quay.io/calypr/turbine-nextflow:local
make runner-nextflow-local   # start Funnel + S2, run smoke pipeline, assert upper.txt
make runner-nextflow-clean   # remove image + .runner-test + test container
# or directly: bash runners/nextflow/local-test.sh
```

### Standalone Funnel / S2 lifecycle

Useful when driving the backend by hand or debugging.

| Target | Does |
|--------|------|
| `make funnel` | Ensure a Funnel binary exists (default: fetch). |
| `make funnel-fetch` / `make funnel-build` | Download a release binary / build from source. |
| `make funnel-run` | Start Funnel natively in the foreground (with local S3). |
| `make funnel-version` / `make funnel-clean` | Print version / stop S2 + remove `.funnel`. |
| `make s2` (= `make s2-ensure`) | Build `s2-server` from source (or use `S2_BUILD`). |
| `make s2-run` / `make s2-start` / `make s2-stop` | Run foreground / start background (+ PID) / stop. |
| `make s2-status` / `make s2-clean` | Report whether `:9000` is up / stop + remove `.s2`. |

### Useful env overrides (all optional)

- Runner: `RUNNER_IMAGE`, `RUNNER_NF_VERSION` (`25.10.0`),
   `RUNNER_TEST_WORKSPACE` (`$(PWD)/.runner-test`), `RUNNER_USER` (default host
   uid:gid), `WORKFLOW_URL`, `WORKFLOW_NAME` (`Turbine`), `ECHO_EXIT`, `ECHO_DELAY`.
- Funnel: `FUNNEL_GET` (`fetch|build`), `FUNNEL_VERSION` (`v0.11.14`),
   `FUNNEL_WORKDIR` (`$(PWD)/.funnel`), `FUNNEL_HOST`/`FUNNEL_HTTP_PORT`/`FUNNEL_RPC_PORT`.
- S3/S2: `S3_ENABLED` (`1`; set `0` for pure local storage), `S2_PORT` (`9000`),
   `S2_USER`/`S2_PASSWORD` (`s2user`/`s2pass`), `S2_BUCKET` (`funnel`),
   `S2_REPO`/`S2_COMMIT` (pinned fork — see gotcha above).

---

## Regenerating codegen (brief)

The WES bindings are generated from the GA4GH OpenAPI spec and **must stay tracked**
— do not hand-edit `apigen/**/wes.gen.go`.

```bash
make init-schemas     # git submodule update --init the GA4GH schemas
make gen              # Docker: bundle spec with Redocly + yq patch, then gen-server + gen-client
make gen-server       # regenerate apigen/server/wes/wes.gen.go (Fiber v3 strict) only
make gen-client       # regenerate apigen/client/wes/wes.gen.go only
```

`make gen` requires Docker (Redocly + `mikefarah/yq` images) and the spec file; run
`make gen AUTO_INIT_SUBMODULE=1` to auto-fetch the submodule. `oapi-codegen` is pinned
at `v2.8.0`.

---

## Make target quick reference

| Group | Targets |
|-------|---------|
| Build / install | `build` (default → `./turbine`), `install` |
| Codegen | `init-schemas`, `gen`, `gen-server`, `gen-client` |
| Run | `serve` |
| Tests / coverage / docs | `test`, `test-unit`, `coverage`, `coverage-meaningful`, `coverage-full`, `docs`, `docs-serve` |
| Plugins | `build-plugins`, `build-local-auth-plugin`, `build-gen3-auth-plugin` |
| Runners | `runner-nextflow`, `runner-nextflow-local`, `runner-nextflow-clean`, `runner-echo`, `runner-echo-local`, `runner-echo-clean` |
| Funnel | `funnel`, `funnel-fetch`, `funnel-build`, `funnel-run`, `funnel-version`, `funnel-clean` |
| S2 (local S3) | `s2` (= `s2-ensure`), `s2-run`, `s2-start`, `s2-stop`, `s2-status`, `s2-clean` |
| Release | `release-apigen`, `release-client` (+ `release-*` checks) |

See [README.md](README.md) for the end-user quickstart and the roadmap list.
