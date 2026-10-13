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
(submit / list / status / log / cancel / service-info) over a pluggable
`dbi.Database` (in-memory today), and its CLI (`serve` / `submit` / `list` /
`engines`) talks to it end-to-end. A submitted run is recorded, then a single
background **watcher** dispatches it to its `runner.Runner` (`RunTask`) and polls
the backend (`Status`) to a terminal state. The **Nextflow runner** is fully
implemented, as is the **Sprocket runner** (WDL 1.3 via Sprocket's native TES
backend); **Snakemake, Cromwell, and Galaxy are still stubs**. The
mature, tested pieces are the **runner images** (`echo`, `nextflow`) and the
**funnel/s2 test harness**. The remaining work is the four stub runners,
config-driven wiring, and a Postgres backend (see
[§2](#2-major-development-tasks-still-to-be-done)).

---

## TES deployment examples

Examples of how various workflow engines can be configured to use TES can be found under
https://github.com/vsmalladi/tes_examples These can provide material for the development of 
the workflow runner containers. A submodule link to this repo can be found under `runners/tes_examples`

---

## 1. Codebase overview

Turbine is a single Go module (`github.com/calypr/turbine`) that builds one
`turbine` binary. The HTTP surface is **generated** from the canonical GA4GH
OpenAPI spec (oapi-codegen → `apigen/`); the business logic is a small handler
layer over a pluggable `dbi.Database` (in-memory today) plus a single background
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
| `dbi/` | `Database` interface (`interface.go`) + the in-memory impl (`memory.go`) — the persistence seam. `StartDatabase` returns `nil` when no backend is configured so the caller falls back to memory. |
| `internal/tesclient` | Minimal hand-rolled GA4GH **TES** client (`CreateTask` / `GetTask`) the engine runners use to talk to Funnel. Deliberately not generated. |
| `config/base.go`, `default_config.yaml` | Config structs (incl. `DatabaseConfig`) and the example config file. |
| `apigen/` | **Generated** OpenAPI bindings (`server/wes/wes.gen.go`, `client/wes/wes.gen.go`) + codegen configs. **Committed and tracked — do not hand-edit or gitignore.** |
| `internal/wesclient` | Thin wrapper over the generated client (`NewClient`, `APIPath = /ga4gh/wes/v1`) so the CLI subcommands don't import `cmd`. |
| `runners/` | Runner **images** (Dockerfile + entrypoint + README). `echo`, `nextflow`, and `sprocket` are complete; `snakemake`, `cromwell`, `galaxy` are README-only stubs. |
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
    Version() string
    SetVersion(v string)
}
```

- `Setup()` — run once at registration (wiring/health; Nextflow validates it has an image + TES endpoint).
- `RunTask(task)` — execute a WES `RunRequest` via the runner's backend; returns the backend task id the watcher polls.
- `Status(backendID)` — report the current WES state for a submitted run (safe to call repeatedly).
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
    Server    string                   `json:"server"`      // IP:port of the server
    TesServer string                   `json:"tes_server"`  // URL of the TES server (engine runners' TES_ENDPOINT)
    Engines   map[string]EngineConfig  `json:"engines"`
    Database  DatabaseConfig           `json:"database"`    // memory | postgres (empty = in-memory fallback)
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
when unset, `cmd/server` falls back to `dbi.NewMemory()`. `default_config.yaml`
shows the nesting: each engine nests its sub-config one level deeper under its own
key, e.g. `engines.nextflow.nextflow.image`.

---

## 2. Major development tasks still to be done

Status legend: **DONE** · **PARTIAL** · **NOT STARTED**. Evidence points at the
source so a contributor can start immediately.

| # | Task | Status | Evidence / where to start |
|---|------|--------|---------------------------|
| 1 | **WES→TES dispatch bridge** — turn `POST /ga4gh/wes/v1/runs` into a backend task and drive it to completion | **DONE** | `server/watcher.go` submits via `runner.RunTask`, stores the `BackendID`, then polls `runner.Status`; `RunWorkflow` (`server/wes_server.go`) records the run and returns the id. |
| 2 | **Implement `Runner.RunTask`** — replace the stubs | **PARTIAL** | `runner/nextflow.go` and `runner/sprocket.go` are fully implemented (build a top-level TES task, `Status` via `GetTask` + `MapTESStatus`). `galaxy` / `cromwell` / `snakemake` return `"not implemented"` errors. |
| 3 | **Multi-engine routing** — pick the right runner per run | **DONE** | `WESServer.engineFor` / `Watcher.engineFor` resolve the requested engine (or the sole configured one); `RunWorkflow` records the chosen `EngineName` on the run. |
| 4 | **Honor config in runners** — use `image`/`server`/`version`/`TesServer` | **PARTIAL** | Nextflow consumes `image` + `TesServer` + `version`. The four stubs ignore their `server`/`image`; `SetupRunners` has **no `Proxy` branch**, and `runner_setup.go` still sets versions with a `switch r.(type)` instead of `Runner.SetVersion`. |
| 5 | **New runners** — Snakemake (engine); Cromwell, Galaxy (proxy) | **PARTIAL** | `runners/sprocket/` is complete (Dockerfile, POSIX-sh entrypoint, test WDL, README). `runners/{snakemake,cromwell,galaxy}/` are still README-only stubs. |
| 6 | **Database interface** — abstract storage for requests + job history | **DONE** | `dbi/interface.go` defines `Database`; `dbi/memory.go` is the working in-memory impl; `StartDatabase` + the `cmd/server` fallback wire it in. |
| 7 | **Postgres backend** — implement that interface | **NOT STARTED** | `config.PostgresConfig{DSN}` is defined but unused: `StartDatabase` returns `nil` (→ memory) for everything except `memory`. Implement `Database` over Postgres. |
| 8 | **Hygiene / loose ends** | **PARTIAL** | `Makefile` references non-existent `tests/endpoints` (`test-unit` exclusion) and `scripts/run_coverage.sh` (`coverage*` targets); `internal/version` LDFLAGS target isn't in-tree (harmless no-op). |

### Priority order

The dispatch path end-to-end (run → `RunTask` → `Status` → terminal) **works for
Nextflow**. The remaining thread is **breadth**: **#5 implement the four stub
runners**, and **#4 finish config wiring** (add the `Proxy` branch, have the
proxy runners use their `server`, and switch `runner_setup.go` to
`Runner.SetVersion`). Then **#7** adds a Postgres `Database` (superset of #6). Start
with a stub runner as the first execution target: the **echo runner** is the
cheapest (no TES backend) and `nextflow` is the full Funnel + S2 reference. Clean
up **#8** opportunistically.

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
4. **`test/test-runner.py`** — the local end-to-end harness. It starts S2, Funnel,
   and Turbine, uploads the workflow and input, submits a WES run, and verifies
   the resulting S3 checksums.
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
  not di-d. Managed by `python3 test/test-runner.py funnel` and the `make funnel*`
  targets.
- **S2** ([mojatter/s2](https://github.com/mojatter/s2), a MinIO-compatible S3
  server) — lets runners exercise `s3://` inputs/outputs locally with no AWS account.
   Managed by `python3 test/test-runner.py s2` and the `make s2-*` targets.

> **Gotcha — S2 needs a local patch.** It tracks `mojatter/s2` mainline (the
> SigV4 `Authorization` header-parsing bug that used to require a fork is fixed
> upstream as of `mojatter/s2#204`), but mainline still rejects S3 "directory
> marker" keys (an object whose key ends in `/`, e.g. the zero-byte "folder"
> object Nextflow's `nf-amazon` S3 provider PUTs for an `s3://` work dir) with
> `400 invalid name` — a deliberate upstream design choice, not a bug they've
> fixed. `test/test-runner.py`'s `s2 ensure` applies
> [`test/s2-dirmarker-fix.patch`](test/s2-dirmarker-fix.patch) automatically
> after checkout to restore that compatibility locally. **Do not remove this
> patch step** — without it, any S3-backed Nextflow work dir fails at session
> init.

The local end-to-end harness is [`test/test-runner.py`](test/test-runner.py).
It starts S2, Funnel, and Turbine, uploads the Nextflow workflow and deterministic
input, submits the WES run, waits for `COMPLETE`, and verifies the three checksum
objects in the reported S3 output directory.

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

### Run the runners end-to-end

```bash
# echo runner — no Funnel, no S3: direct docker run, assert the echoed inputs
make runner-echo-local       # builds + runs quay.io/calypr/turbine-echo:local
make runner-echo-clean       # remove image + .runner-test

# nextflow runner — full funnel + s2 flow: run test/main.nf, assert upper.txt
make runner-nextflow         # build quay.io/calypr/turbine-nextflow:local
make runner-nextflow-local   # start Funnel + S2, run smoke pipeline, assert upper.txt
make runner-nextflow-clean   # remove image + .runner-test + test container
# or directly: python3 test/test-runner.py test
```

### Standalone Funnel / S2 lifecycle

Useful when driving the backend by hand or debugging.

| Target | Does |
|--------|------|
| `make funnel` | Ensure a Funnel binary exists (default: fetch). |
| `make funnel-fetch` / `make funnel-build` | Download a release binary / build from source. |
| `make funnel-run` | Start Funnel natively in the foreground (with local S3). |
| `make funnel-version` / `make funnel-clean` | Print version / stop + remove `.funnel`. |
| `make s2` (= `make s2-ensure`) | Build `s2-server` from source (or use `S2_BUILD`). |
| `make s2-run` / `make s2-start` / `make s2-stop` | Run foreground / start background (+ PID) / stop. |
| `make s2-status` / `make s2-clean` | Report whether `:9000` is up / stop + remove `.s2`. |

### Running Turbine manually against a local S2 + Funnel

This is the debugging loop: bring up the TES backend by hand, then point a
real Turbine server at it and drive a run from the CLI. It is the same stack the
runner harness uses, but you keep Turbine and the backend alive yourself so you
can watch each side.

**Ports (host loopback):** S2 S3 `:9000` (console `:9001` opt-in) · Funnel
HTTP/TES `:8000` · Funnel gRPC `:9090` · Turbine WES `:9080`.

**1. Bring up S2** (only needed for `s3://` task I/O — skip with `S3_ENABLED=0`):

```bash
make s2          # build/locate s2-server (idempotent; reuses .s2/bin)
make s2-start    # start in background on :9000, wait until ready, record PID
make s2-status   # confirm :9000 is up (exit 0 when ready)
```

**2. Bring up Funnel** natively (host process; its `local` driver shells out to
the host `docker` CLI for step containers):

```bash
make s2-start     # bring up S2 first (only for `s3://` task I/O — skip with S3_ENABLED=0)
make funnel       # ensure a Funnel binary exists (default: fetch v0.11.14)
make funnel-run   # runs in the FOREGROUND (S3 config on when S3_ENABLED=1)
```

`funnel-run` generates a Funnel config (local compute driver, bolt DB, and —
when `S3_ENABLED=1` — a `GenericS3` backend pointed at S2 on
`127.0.0.1:9000`). It blocks, so run it in its own terminal and leave it running.
Verify it answers:

```bash
curl -s http://127.0.0.1:8000/ga4gh/tes/v1/service-info   # Funnel service-info
```

**3. Point Turbine at Funnel and run it.** A run only dispatches if the config
names an engine and a `tes_server`, so you must supply one — `serve` with no
config starts with no engines. Start from `default_config.yaml`; the one field
that matters for a host-side run is `tes_server`:

```yaml
tes_server: http://127.0.0.1:8000        # Funnel as seen from the HOST
engines:
  nextflow:
    nextflow:
      image: quay.io/calypr/turbine-nextflow:local
```

```bash
make build
./turbine serve --config ./manual.yaml    # or: TURBINE_CONFIG=./manual.yaml make serve
# listens on :9080, mounts /ga4gh/wes/v1
```

> **`tes_server` is dual-use.** It is the URL Turbine (on the host) submits its
> top-level TES task to, **and** the `TES_ENDPOINT` handed to the runner image.
> On the host that is `127.0.0.1:8000`; but a runner image inside a container
> reaches the host Funnel via `host.docker.internal:8000`. `default_config.yaml`
> uses the latter form for exactly this reason. If a run shows up in Funnel but
> the runner image's per-step tasks fail to connect, the cause is this
> host-vs-container URL — adjust `tes_server` to what both sides can reach.

To check for Turnbine WES endpoint
```bash
curl -s http://localhost:9080/ga4gh/wes/v1/service-info   # Turbine service-info
```

**4. Submit a run and watch it progress:**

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

**5. Teardown** (reverse order):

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
