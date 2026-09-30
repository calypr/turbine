# AGENTS.md — Turbine

**Start here.** Two docs do the heavy lifting — read both before editing:

- [`DEVELOP.md`](DEVELOP.md) — the developer/agent guide: architecture, the
  `Runner` contract, the config system, the funnel/s2 test harness, and the roadmap.
- [`README.md`](README.md) — the user quickstart: build, run the server, submit/list runs.

**What Turbine is:** a Go 1.25 GA4GH **WES v1.1.0** front-end. One `turbine`
binary (Cobra CLI: `serve`/`submit`/`list`/`engines`) that serves the WES HTTP
surface and routes runs to pluggable workflow **runners**, which execute engines
via a [Funnel (TES)](https://github.com/calypr/funnel) backend.

## Where the code is

| Path | What |
|------|------|
| `cmd/` | Cobra CLI. `serve` mounts the generated WES handlers on Fiber v3 at `/ga4gh/wes/v1` on `:9080`. |
| `server/` | `WESServer` handlers (`wes_server.go`), the **dispatch/poll loop** (`watcher.go`), engine registration (`runner_setup.go`). |
| `runner/` | The `Runner` interface (`interface.go`), `nextflow.go` (the working runner), `status.go` (TES→WES map), + 4 stubs. |
| `dbi/` | `Database` interface (`interface.go`) + in-memory impl (`memory.go`) — the persistence seam. |
| `internal/tesclient` | Hand-rolled minimal GA4GH TES client (intentionally **not** generated). |
| `runners/` | Runner **images** (Dockerfile + entrypoint + README). `echo`/`nextflow` complete; others README-only stubs. |
| `apigen/` | **Generated** OpenAPI bindings — committed, **do not hand-edit.** |

## Run it

```bash
make build                 # -> ./turbine  (Makefile sets CGO_ENABLED=1)
make serve                 # go run . serve  -> :9080, /ga4gh/wes/v1
make test                  # go test -v ./...
make runner-echo-local     # cheapest end-to-end (no TES backend needed)
make runner-nextflow-local # full Funnel + S2 harness
```
Docker is required **only** for `make gen` (codegen) and the runner tests — **not**
to build or run Turbine itself (generated bindings are committed).

## Gotchas (read these first)

- **`apigen/**/wes.gen.go` is generated.** Never hand-edit; regenerate with
  `make gen` (Docker + Redocly + `yq`; `oapi-codegen` v2.8.0). Keep it tracked.
- **`DEVELOP.md` §2's status table lags the code — trust the source.** The
  WES→TES **dispatch bridge is implemented** (`server/watcher.go` calls
  `runner.RunTask`, then polls `Status`) and the **DB abstraction exists**
  (`dbi/`). `NextflowRunner` is fully working. What remains is the **4 stub
  runners** — `snakemake`, `sprocket`, `cromwell`, `galaxy` — whose
  `RunTask`/`Status` return `"not implemented"` errors, plus wiring them to config.
- **`runner/sproket.go` is a filename typo** — the type/ctor are `Sprocket*`.
  Fix only as part of the sprocket work.
- **`runner_setup.go` still sets versions with a `switch r.(type)`** even though
  `Runner` now has `SetVersion`. It works; it's a known inconsistency to clean up.
- **S2 is pinned to a fork** (`kellrott/s2` @ `5be53000…`, see `DEVELOP.md §3`).
  Do **not** switch to the stock image — upstream SigV4 parsing breaks
  minio-go's `PUT`.
- **`CGO_ENABLED=1`** is required for build/test (Fiber/fasthttp). The Makefile
  handles it; don't drop it when running `go build`/`go test` by hand.

## Where to start coding

- **Runner pattern:** `runner/nextflow.go` + `runner/interface.go` +
  `runner/status.go`. Its test `runner/nextflow_test.go` (httptest fake TES) is
  the model for testing a runner.
- **Server / dispatch:** `server/wes_server.go` (handlers) +
  `server/watcher.go` (submit/poll loop).
- **Persistence seam:** `dbi/interface.go` + `dbi/memory.go`.
- **New runner image:** copy the `runners/nextflow/` template
  (`Dockerfile`, `entrypoint.sh`, `tes.config.tpl`, `test/`, README) — see
  `DEVELOP.md §2` "Building a new runner". `test/test-runner.py` is the local
  Nextflow integration harness. `runners/echo/` is the trivial reference executor.

## Still to build (per `DEVELOP.md §2`, updated to match the code)

1. **Implement the 4 stub runners** — engine: `snakemake`, `sprocket`;
   proxy: `cromwell`, `galaxy`. Each `runners/<engine>/README.md` documents its
   environment contract and the `tesTask` Turbine must emit.
2. **Drive runners from config** (`image`/`server`/`version`/`TesServer`) in
   `server/runner_setup.go` (including a `proxy` branch, which is still missing).
3. **A Postgres `dbi.Database` impl** — the in-memory one is the reference.
4. **Hygiene:** `runner/sproket.go` typo; Makefile refs to non-existent
   `tests/endpoints` and `scripts/run_coverage.sh`; LDFLAGS `-X` the
   `internal/version` package (not present in-tree — harmless no-op today).

---
Use `/chronicle improve` to refine these instructions from real session history over time.
