# Turbine Snakemake runner (stub)

> **Status: stub — not yet implemented.**
> Skeleton for a [Snakemake](https://snakemake.readthedocs.io/) workflow runner
> following the [Nextflow runner](../nextflow/) contract. See
> [runner_images/nextflow/README.md](../nextflow/README.md) for the reference env
> contract and `tesTask` example.

## Intent

A self-contained Docker image that runs a Snakemake workflow by dispatching each
job to a [Funnel](https://github.com/calypr/funnel) (TES) backend, the same
model as the Nextflow runner (Snakemake's native TES/GA4GH executor plays the
role that `nf-ga4gh` plays for Nextflow).

Expected folder layout once implemented:

```
runner_images/snakemake/
  Dockerfile
  entrypoint.sh
  tes.config.tpl
  funnel.sh
  local-test.sh
  test/
    Snakefile
  README.md
```

## Expected env contract

To be defined and documented here. Anticipated variables (mirroring
Nextflow): `TES_ENDPOINT`, `WORKFLOW_URL`, `WORKFLOW_REVISION`,
`WORKFLOW_PARAMS`, `WORKFLOW_PARAMS_FILE`, `TES_POLL_INTERVAL`, `TES_TIMEOUT`,
`TES_AUTH_MODE`/`TES_AUTH_TOKEN`/`TES_BASIC_USER`/`TES_BASIC_PASS`, plus
Snakemake-specific work/out directory overrides.

## WES→TES bridge

When implemented, the bridge should emit a `tesTask` with this runner image as
`executors[0].image`, the env contract above in `env`, and `volumes` for the
shared work and output directories (the shared work-dir constraint from the
Nextflow README applies).
