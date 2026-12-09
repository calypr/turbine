# Use the Turbine CLI

Install Go 1.26 or newer and Make. Run the commands from the repository root.

```bash
make build
./turbine serve
```

The server listens on port `9080` and serves the WES API under `/ga4gh/wes/v1`.
Without a config file, it stores runs in memory and starts without any workflow
engines. To submit workflows, configure at least one engine and a TES backend.
[Configure Turbine](configuration.md)

## Run Turbine in Docker

```bash
docker run --rm -p 9080:9080 quay.io/calypr/turbine:latest
```

The `latest` tag tracks successful builds from `main`. Pull request images
use `pr-<number>-<commit>` tags. Find the published tag in the
`Publish Turbine image` workflow log.
[Quay image tags](https://quay.io/repository/calypr/turbine?tab=tags)

## Submit and track a workflow

Check which engines the server advertises.

```bash
./turbine engines
```

With Nextflow configured, submit a workflow whose files are available to the
runner.

```bash
./turbine submit \
  --workflow-type nextflow \
  --workflow-type-version 1.0 \
  --workflow-engine nextflow \
  --workflow-url s3://funnel/pipeline/main.nf \
  --workflow-params '{"file":"s3://funnel/pipeline/input.txt"}'
```

Supply `--workflow-type`, `--workflow-type-version`, and `--workflow-url`.
Supported types and versions depend on the selected runner. The command
prints a run ID. Set `RUN_ID` to that value to fetch the run log or poll the
current state.

```bash
./turbine list
RUN_ID=run-1
./turbine get "$RUN_ID"
./turbine get --status "$RUN_ID"
```

## Connect to another WES server

The CLI defaults to `http://127.0.0.1:9080`. Pass the server base URL through
`--server` or `WES_SERVER_URL`.

```bash
./turbine --server http://wes.example.org:9080 list
WES_SERVER_URL=http://wes.example.org:9080 ./turbine list
```
