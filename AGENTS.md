# AGENTS.md — Turbine

**Start here.** Three docs do the heavy lifting — read them before editing:

- [`DEVELOP.md`](DEVELOP.md) — the developer/agent guide: architecture, the
  `Runner` contract, the config system, the funnel/s2 test harness, and the roadmap.
- [`README.md`](README.md) — the user quickstart: build, run the server, submit/list runs.
- [`notes/handoff.md`](notes/handoff.md) — a point-in-time working pointer with the
  newest P1–P5 priorities. It is a snapshot, not a contract: trust the source over it.

**What Turbine is:** a Go 1.26 GA4GH **WES v1.1.0** front-end. One `turbine`
binary (Cobra CLI: `serve`/`submit`/`list`/`engines`) that serves the WES HTTP
surface and routes runs to pluggable workflow **runners**, which execute engines
via a [Funnel (TES)](https://github.com/calypr/funnel) backend.

## Where the code is

| Path | What |
|------|------|
| `cmd/` | Cobra CLI. `serve` mounts the generated WES handlers on Fiber v3 at `/ga4gh/wes/v1` on `:9080`. |
| `pkg/server/` | `WESServer` handlers (`wes_server.go`), the **dispatch/poll loop** (`watcher.go`), engine registration (`runner_setup.go`). |
| `pkg/runner/` | The `Runner` interface (`interface.go`), `nextflow.go` and `sprocket.go` (working runners), `status.go` (TES→WES map), + 3 stubs. |
| `pkg/storage/` | The `Database` contract and its memory and Postgres implementations. |
| `pkg/client/` | WES, TES, and S3 clients. Generated WES client bindings live in `generated/wes/`. |
| `pkg/config/` | Configuration types. |
| `runner_images/` | Runner **images** (Dockerfile + entrypoint + README). `echo`/`nextflow`/`sprocket` complete; others README-only stubs. |
| `api/wes/` | Bundled WES OpenAPI spec and generator configuration. |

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

- **`pkg/**/generated/wes/wes.gen.go` is generated.** Never hand-edit; regenerate with
  `make gen` (Docker + Redocly + `yq`; `oapi-codegen` v2.8.0). Keep it tracked.
- **`pkg/storage/postgres/generated/ent/**` is generated.** Edit the schemas
  in `pkg/storage/postgres/schema/`, then run `make gen-ent` and keep the output
  tracked. Use `pkg/storage/postgres/migrations/` for matching Goose migrations.
- **`DEVELOP.md` §2's status table lags the code — trust the source.** The
  WES→TES **dispatch bridge is implemented** (`pkg/server/watcher.go` calls
  `runner.RunTask`, then polls `Status`) and the **DB abstraction exists**
  (`pkg/storage/`). `NextflowRunner` and `SprocketRunner` are fully working. What
  remains is the **3 stub runners** — `snakemake`, `cromwell`, `galaxy` — whose
  `RunTask`/`Status` return `"not implemented"` errors, plus wiring them to config.
- **`runner_setup.go` still sets versions with a `switch r.(type)`** even though
  `Runner` now has `SetVersion`. It works; it's a known inconsistency to clean up.
- **S2 tracks `mojatter/s2` mainline, pinned at v0.33.0+** (`DEFAULTS["s2_commit"]`
  in `test/test-runner.py`). The S3 "directory marker" keys (trailing `/`) that
  Nextflow's `nf-amazon` S3 provider PUTs for an `s3://` work dir were refused
  by design in mainline (see `mojatter/s2#275`, closed by `#483` taking the
  opposite direction) **until [`#531`](https://github.com/mojatter/s2/pull/531),
  released in v0.33.0**, which accepts them as directory markers. Keep the pin
  at v0.33.0 or newer — downgrading to ≤v0.32.0 breaks S3-backed Nextflow work
  dirs with `400 invalid name: work/<run>/`; see `DEVELOP.md §3` and
  [`notes/nest-execution-plan.md`](notes/nest-execution-plan.md).
- **Nextflow's work dir is now S3-backed when S3 output is configured**
  (`pkg/runner/nextflow.go` `buildTask` sets `NXF_WORK` to
  `S3Config.RunWorkDir(runID)`) — this is the fix for the nested-TES-sub-task
  path mismatch documented in `nest-execution-plan.md`. It falls back to a
  local container path only when S3 isn't configured, which only works for
  single-process pipelines (no nested TES tasks).
- **`CGO_ENABLED=1`** is required for build/test (Fiber/fasthttp). The Makefile
  handles it; don't drop it when running `go build`/`go test` by hand.

## Where to start coding

- **Runner pattern:** `pkg/runner/nextflow.go` + `pkg/runner/interface.go` +
  `pkg/runner/status.go`. Its test `pkg/runner/nextflow_test.go` (httptest fake TES) is
  the model for testing a runner.
- **Server / dispatch:** `pkg/server/wes_server.go` (handlers) +
  `pkg/server/watcher.go` (submit/poll loop).
- **Persistence seam:** `pkg/storage/interface.go` + `pkg/storage/memory/store.go` + `pkg/storage/postgres/store.go`
  (ent ORM; schemas in `pkg/storage/postgres/schema/`, migrations in `pkg/storage/postgres/migrations/`).
- **New runner image:** copy the `runner_images/nextflow/` template
  (`Dockerfile`, `entrypoint.sh`, `tes.config.tpl`, `test/`, README) — see
  `DEVELOP.md §2` "Building a new runner". `test/test-runner.py` is the local
  Nextflow integration harness. `runner_images/echo/` is the trivial reference executor.

## Still to build (per `DEVELOP.md §2`, updated to match the code)

1. **Validate Sprocket's S3 endpoint integration** — the runner points Sprocket
   at non-AWS S3 via `AWS_ENDPOINT_URL`, but that was **not** verified against
   Sprocket's real S3 client (open risk in `notes/handoff.md` P1). Stand up S2 +
   Funnel, run `runner_images/sprocket/test/hello_world.wdl` end-to-end; if
   `AWS_ENDPOINT_URL` is ignored, render the endpoint into `sprocket.toml`.
2. **Implement the 3 stub runners** — engine: `snakemake`;
   proxy: `cromwell`, `galaxy`. Each `runner_images/<engine>/README.md` documents its
   environment contract and the `tesTask` Turbine must emit.
3. **Drive runners from config** (`image`/`server`/`version`/`TesServer`) in
   `pkg/server/runner_setup.go` (including a `proxy` branch, which is still missing).
4. **Hygiene:** Makefile refs to non-existent
   `tests/endpoints` and `scripts/run_coverage.sh`.

---
Use `/chronicle improve` to refine these instructions from real session history over time.
