# Turbine

Turbine is a Go implementation of the [GA4GH Workflow Execution Service (WES)
v1.1.0](https://ga4gh.github.io/workflow-execution-service-schemas/) API. It is
a single Go module that builds one `turbine` binary exposing a Cobra CLI with
three commands:

- **`serve`** — start the in-memory WES server (Fiber v3 + generated strict
  OpenAPI handlers).
- **`submit`** — submit a workflow run to a running WES server.
- **`list`** — list workflow runs from a running WES server.

The HTTP surface is generated from the canonical GA4GH OpenAPI spec with
oapi-codegen; the business logic is a small in-memory store
(`server/wes_server.go`). There is no persistence or external I/O yet — a
database-backed store is on the roadmap (see below).

Turbine is intended to be a **multi-engine WES front-end**: it dispatches runs
to a family of pluggable workflow runners (Nextflow today; Snakemake, Sprocket,
Cromwell, and Galaxy next).

## Requirements

- Go 1.25+ (module declares `go 1.25.0`)
- Make
- Docker — only for regenerating codegen (`make gen`); not needed to build or
  run, since generated bindings are committed.

## Build

```bash
make build        # produces ./turbine
```

## Run the server

```bash
# Using the binary
./turbine serve

# Or via go run
make serve        # `go run . serve`
```

The server listens on port **9080** by default and mounts the WES routes under
`/ga4gh/wes/v1`.

## Submit a workflow

```bash
./turbine submit \
  --workflow-type CWL \
  --workflow-type-version v1.2 \
  --workflow-url https://example.test/workflow.cwl \
  --workflow-params '{"param":"value"}'
```

`--workflow-type`, `--workflow-type-version`, and `--workflow-url` are
required. Optional fields: `--workflow-params`, `--tags`,
`--workflow-engine`, `--workflow-engine-version`,
`--workflow-engine-parameters`.

## List workflow runs

```bash
./turbine list
```

## Pointing the CLI at a server

Both `submit` and `list` talk to a server. The base URL is set by the `--server`
flag (default `http://127.0.0.1:9080`) or the `WES_SERVER_URL` environment
variable:

```bash
./turbine --server http://127.0.0.1:9080 list
# or
WES_SERVER_URL=http://127.0.0.1:9080 ./turbine list
```

## Tests

```bash
make test         # full, verbose (go test ./...)
make test-unit    # excludes /cmd/server and /tests/endpoints
```

## Regenerating codegen

`make gen` bundles the canonical OpenAPI spec (Redocly) and regenerates both the
server and client bindings (oapi-codegen). It requires Docker. The generated
files under `apigen/**/wes.gen.go` are committed and **must stay tracked** — do
not hand-edit or gitignore them.

```bash
make init-schemas   # ensure the GA4GH schemas submodule is present
make gen            # bundle spec + regenerate server & client bindings
make gen-server     # regenerate server bindings only
make gen-client     # regenerate client bindings only
```

## Workflow runners

Turbine runs third-party workflow engines by delegating them to a
[Funnel](https://github.com/calypr/funnel) (TES) backend: Turbine submits a
single top-level TES task whose executor is a **runner image**, and that image
runs the actual engine, dispatching each step back through TES.

The first runner is **Nextflow** ([`runners/nextflow/`](runners/nextflow/README.md)),
which runs a pipeline through the GA4GH TES executor via the `nf-ga4gh` plugin.

```bash
make runner-nextflow            # build the Nextflow runner image
make runner-nextflow-local      # end-to-end test: local Funnel + smoke pipeline
make runner-nextflow-clean      # remove image, test workspace, and test containers
```

The **echo** runner ([`runners/echo/`](runners/echo/README.md)) is a trivial,
dependency-free runner for client and API testing: it does not run an engine or
talk to a TES backend — it just echoes back the inputs it was handed to its
output directory and exits. It is the reference "no-op executor" for exercising
the request-submission, status-polling, and output-retrieval plumbing.

```bash
make runner-echo                 # build the echo runner image
make runner-echo-local           # run + assert the echoed inputs (direct docker run)
make runner-echo-clean           # remove image and test workspace
```

Each runner lives under `runners/<engine>/` with its own Dockerfile, entrypoint,
and README describing its environment contract and the `tesTask` JSON Turbine
must emit to launch it.

## Roadmap

The server is built to front **multiple workflow engines** at once. Active work
items:

- **Multi-engine server** — serve several workflow engines concurrently, routing
  each run to the right runner.
- **New runners** (each under `runners/<engine>/`):
  - [Snakemake](https://snakemake.github.io/) — a Snakemake runner.
  - [Sprocket](https://github.com/stjude-rust-labs/sprocket) — a Sprocket runner.
  - **Cromwell** — a **proxy** runner that forwards runs to the Cromwell API.
  - **Galaxy** — a **proxy** runner that forwards runs to the Galaxy API.
- **Config system** — a configuration file format for declaring the set of
  workflow engines the server offers (runner image, engine name/version,
  endpoint, credentials, etc.).
- **Database interface** — an abstract storage layer persisting requests and job
  history (replacing/augmenting the in-memory store).
- **Postgres backend** — a Postgres implementation of that database interface.

## Project layout

```
main.go                    entrypoint → cmd.RootCmd.Execute()
cmd/                       Cobra CLI (root + serve/submit/list)
server/wes_server.go       in-memory WES business logic
runners/                   workflow runner images (nextflow, ...)
apigen/                    generated OpenAPI bindings (do not hand-edit)
internal/wesclient         thin wrapper over the generated client
ga4gh/workflow-execution-service-schemas/   GA4GH schemas git submodule (spec source)
```

See [AGENTS.md](AGENTS.md) for the agent-oriented guide and task outline.
