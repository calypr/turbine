# AGENTS.md

**The developer/agent guide for Turbine lives in [`Develop.md`](Develop.md).**
Start there for the codebase overview, the outstanding work, and how to run the
tests.

Quick orientation:

- **What:** a Go 1.25 GA4GH Workflow Execution Service (WES) v1.1.0 front-end that
  routes runs to pluggable workflow runners via a Funnel (TES) backend.
- **Where the code is:** `cmd/` (Cobra CLI), `server/` (in-memory WES store +
  `runner_setup.go`), `runner/` (the `Runner` interface + stubs), `runners/`
  (runner images: `echo`/`nextflow` complete; `snakemake`/`sprocket`/`cromwell`/
  `galaxy` stubs), `apigen/` (generated bindings — **do not hand-edit**).
- **Run tests:** `make test` (unit), `make test-unit`, `make runner-echo-local`,
  `make runner-nextflow-local` (funnel/s2 harness — see `Develop.md §3`).
- **Top priority:** wire the **WES→TES dispatch bridge** — `RunWorkflow` in
  `server/wes_server.go` records a run as `INITIALIZING` but never calls
  `runner.RunTask` (all five runners `panic("unimplemented")`). See
  `Develop.md §2`.
