# Turbine Galaxy proxy runner (stub)

> **Status: stub — not yet implemented.**
> Skeleton for a **proxy** runner that forwards runs to a
> [Galaxy](https://galaxyproject.org/) API, rather than dispatching steps to a
> local TES/Funnel backend. See
> [runner_images/nextflow/README.md](../nextflow/README.md) for the sibling runner
> model, and note the difference below.

## Intent

Unlike the self-contained Nextflow/Snakemake runners, a proxy runner does **not**
contain the engine and does **not** emit per-step TES tasks. Instead it forwards
a submitted workflow (typically a Galaxy workflow JSON or a WDL via a Galaxy
adapter) to a remote Galaxy server's REST API and maps Galaxy's job status back
onto the WES run model.

Expected folder layout once implemented:

```
runner_images/galaxy/
  Dockerfile
  entrypoint.sh
  README.md
```

## Expected env contract (proxy)

To be defined and documented here. Anticipated variables:

| Variable        | Required | Description                          |
| --------------- | -------- | ------------------------------------ |
| `GALAXY_URL`    | **yes**  | Galaxy server base URL (no trailing slash) |
| `GALAXY_KEY`    | no       | Galaxy API key (`GALAXY_AUTH_MODE=api_key`) |
| `GALAXY_AUTH_MODE` | no | `api_key` \| `basic` \| `bearer` |
| `GALAXY_BASIC_USER`/`GALAXY_BASIC_PASS` | no | Basic credentials |
| `GALAXY_POLL_INTERVAL` | no | Job status poll interval |
| `GALAXY_TIMEOUT` | no | HTTP timeout (seconds) |

## WES proxy behavior

When implemented, the bridge should translate the WES `POST /ga4gh/wes/v1/runs`
payload into a Galaxy workflow submission, poll Galaxy for status, and return a
WES-shaped run status (queued/running/success/failed). No local TES/Funnel
backend and no shared work-dir volume are required for this proxy.
