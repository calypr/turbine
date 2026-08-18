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
(`server/wes_server.go`). There is no persistence or external I/O.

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

## Project layout

```
main.go                    entrypoint → cmd.RootCmd.Execute()
cmd/                       Cobra CLI (root + serve/submit/list)
server/wes_server.go       in-memory WES business logic
apigen/                    generated OpenAPI bindings (do not hand-edit)
internal/wesclient         thin wrapper over the generated client
ga4gh/workflow-execution-schemas/   GA4GH schemas git submodule (spec source)
```

See [AGENTS.md](AGENTS.md) for the agent-oriented guide and task outline.
