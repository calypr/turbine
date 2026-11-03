# Turbine Cromwell proxy runner (stub)

> **Status: stub — not yet implemented.**
> Skeleton for a **proxy** runner that forwards runs to a
> [Cromwell](https://cromwell.readthedocs.io/) API, rather than dispatching
> steps to a local TES/Funnel backend. See
> [runner_images/nextflow/README.md](../nextflow/README.md) for the sibling runner
> model, and note the difference below.

## Intent

Unlike the self-contained Nextflow/Snakemake runners, a proxy runner does **not**
contain the engine and does **not** emit per-step TES tasks. Instead it forwards
a submitted workflow (typically a WDL) to a remote Cromwell server's REST API and
maps Cromwell's job status back onto the WES run model.

Expected folder layout once implemented:

```
runner_images/cromwell/
  Dockerfile
  entrypoint.sh
  README.md
```

## Expected env contract (proxy)

To be defined and documented here. Anticipated variables:

| Variable        | Required | Description                          |
| --------------- | -------- | ------------------------------------ |
| `CROMWELL_URL`  | **yes**  | Cromwell server base URL (no trailing slash) |
| `CROMWELL_AUTH_MODE` | no | `bearer` \| `basic` (omit for no auth) |
| `CROMWELL_AUTH_TOKEN` | no | Bearer token (`CROMWELL_AUTH_MODE=bearer`) |
| `CROMWELL_BASIC_USER`/`CROMWELL_BASIC_PASS` | no | Basic credentials |
| `CROMWELL_POLL_INTERVAL` | no | Job status poll interval |
| `CROMWELL_TIMEOUT` | no | HTTP timeout (seconds) |

## WES proxy behavior

When implemented, the bridge should translate the WES `POST /ga4gh/wes/v1/runs`
payload into a Cromwell submission request, poll Cromwell for status, and return
a WES-shaped run status (queued/running/success/failed). No local TES/Funnel
backend and no shared work-dir volume are required for this proxy.
