# Turbine Sprocket runner (stub)

> **Status: stub — not yet implemented.**
> Skeleton for a
> [Sprocket](https://github.com/stjude-rust-labs/sprocket) workflow runner,
> following the [Nextflow runner](../nextflow/) contract. See
> [runners/nextflow/README.md](../nextflow/README.md) for the reference env
> contract and `tesTask` example.

## Intent

A self-contained Docker image that runs a Sprocket workflow by dispatching each
step to a [Funnel](https://github.com/calypr/funnel) (TES) backend, the same
model as the Nextflow runner.

Expected folder layout once implemented:

```
runners/sprocket/
  Dockerfile
  entrypoint.sh
  tes.config.tpl
  funnel.sh
  local-test.sh
  test/
    <smoke workflow>
  README.md
```

## Expected env contract

To be defined and documented here. Anticipated variables (mirroring
Nextflow): `TES_ENDPOINT`, `WORKFLOW_URL`, `WORKFLOW_REVISION`,
`WORKFLOW_PARAMS`, `WORKFLOW_PARAMS_FILE`, `TES_POLL_INTERVAL`, `TES_TIMEOUT`,
`TES_AUTH_MODE`/`TES_AUTH_TOKEN`/`TES_BASIC_USER`/`TES_BASIC_PASS`, plus
Sprocket-specific work/out directory overrides.

## WES→TES bridge

When implemented, the bridge should emit a `tesTask` with this runner image as
`executors[0].image`, the env contract above in `env`, and `volumes` for the
shared work and output directories (the shared work-dir constraint from the
Nextflow README applies).
