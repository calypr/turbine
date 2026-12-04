# AGENTS.md — Turbine

Read the [developer guide](DEVELOP.md) for architecture and contributor workflows
and the [README](README.md) for the CLI and local quickstart.

## Where to work

| Task | Start here |
|---|---|
| CLI | `cmd/` |
| WES handlers and dispatch | `pkg/server/wes_server.go`, `pkg/server/watcher.go` |
| Runner implementation | `pkg/runner/interface.go`, then `nextflow.go` and `nextflow_test.go` in the same package |
| Runner image | `runner_images/nextflow/` and the [runner template guide](DEVELOP.md#building-a-new-runner-from-the-nextflow-template) |
| Persistence | `pkg/storage/interface.go` and `pkg/storage/{memory,postgres}/` |
| Clients and config | `pkg/client/`, `pkg/config/` |

## Check your changes

- Use `make build` and `make test`. Set `CGO_ENABLED=1` when invoking Go directly.
- Run `make lint-contracts` to check WES and Ent generation and the S2 default.
  Edit the schema sources and regenerate the committed bindings using the
  [code generation guide](DEVELOP.md#regenerating-codegen-brief).
- Use `make runner-echo runner-echo-local` for the echo image contract and
  `make runner-nextflow-local` for the Funnel and S2 smoke test. See
  [runner testing](DEVELOP.md#3-setup-and-testing-with-the-funnels2-framework).

Use `/chronicle improve` to refine these instructions from real session history.
