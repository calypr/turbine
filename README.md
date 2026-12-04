<p align="center">
  <a href="https://github.com/calypr/turbine/actions/workflows/ci.yml">
    <img src="https://github.com/calypr/turbine/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI status on main">
  </a>
  <a href="https://github.com/calypr/turbine/releases">
    <img src="https://img.shields.io/badge/status-development-orange" alt="Project status: development">
  </a>
  <a href="https://go.dev/doc/go1.26">
    <img src="https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&amp;logoColor=white" alt="Go 1.26">
  </a>
  <a href="https://ga4gh.github.io/workflow-execution-service-schemas/">
    <img src="https://img.shields.io/badge/WES-1.1.0-006B75" alt="GA4GH WES 1.1.0">
  </a>
  <a href="https://ga4gh.github.io/task-execution-schemas/">
    <img src="https://img.shields.io/badge/Backend-TES-006B75" alt="GA4GH TES backend">
  </a>
  <a href="DEVELOP.md#postgres-tests">
    <img src="https://img.shields.io/badge/Storage-PostgreSQL-336791?logo=postgresql&amp;logoColor=white" alt="PostgreSQL storage">
  </a>
  <a href="LICENSE">
    <img src="https://img.shields.io/badge/license-MIT-blue" alt="License: MIT">
  </a>
</p>

<p align="center">
  <img src="docs/turbine-logo.png" alt="Turbine logo" width="280">
</p>

Turbine is a [GA4GH Workflow Execution Service (WES)
v1.1.0](https://ga4gh.github.io/workflow-execution-service-schemas/) server for
submitting and tracking workflows. It provides a common HTTP and CLI interface
in front of workflow engines running on a GA4GH
[Task Execution Service (TES)](https://ga4gh.github.io/task-execution-schemas/)
backend such as [Funnel](https://github.com/calypr/funnel).

Turbine currently has working runners for:

- **Nextflow**
- **Sprocket** (WDL 1.3)

Snakemake, Cromwell, and Galaxy are planned but do not execute workflows yet.

## Try Turbine locally

The included harness starts a complete local stack:

```text
Turbine (WES) -> Funnel (TES) -> Docker runner and task containers
                         \
                          -> S2 (local S3-compatible storage)
```

It stages a test workflow in S3, submits it through WES, waits for completion,
and verifies the output.

### Prerequisites

- Go 1.26 or newer
- Python 3
- Make and Git
- Docker with the daemon running
- `curl`

On macOS, install the Python packages in a virtual environment:

```bash
python3 -m venv .venv
source .venv/bin/activate
python3 -m pip install -r test/requirements.txt
```

### Run the Nextflow smoke test

```bash
make build
make runner-nextflow
./test/test-runner.py s2 ensure
./test/test-runner.py funnel ensure
make runner-nextflow-local
```

The first `s2 ensure` and `funnel ensure` calls download/build the local test
services. Later runs reuse them.

To try Sprocket/WDL instead:

```bash
make build
make runner-sprocket
./test/test-runner.py s2 ensure
./test/test-runner.py funnel ensure
./test/test-runner.py test sprocket-checksum
```

You can run both checked-in workflows after building both runner images:

```bash
make runner-nextflow
make runner-sprocket
make test-runner
```

List the available smoke tests without starting services:

```bash
./test/test-runner.py --list
```

The harness prints the service log paths when something fails. Its work and
logs are written below `.test-runner/`, while service data is kept below
`.s2/` and `.funnel/`.

## Use the CLI

Build the binary:

```bash
make build
```

Start Turbine:

```bash
./turbine serve
```

With no config, Turbine provides the WES API and in-memory run storage, but no
workflow engine is registered. To execute workflows, start it with a config:

```bash
./turbine serve --config config.yaml
```

The following example enables Nextflow. The
[full example](configs/turbine.example.yaml) also shows Postgres and Sprocket settings.

```yaml
tes:
  endpoint: http://127.0.0.1:8000
  runner_endpoint: http://host.docker.internal:8000

s3:
  access_key: s2user
  secret_key: s2pass
  region: us-east-1
  endpoint: http://127.0.0.1:9000
  runner_endpoint: http://host.docker.internal:9000
  output_bucket: funnel
  output_prefix: turbine

engines:
  nextflow:
    nextflow:
      image: quay.io/calypr/turbine-nextflow:local
```

`endpoint` is the address Turbine uses on the host. `runner_endpoint` is the
address a container uses to reach the same service. Keep that distinction in
mind when using Docker, a remote TES service, or a hosted S3 endpoint.

The server listens on port `9080` and exposes WES at
`/ga4gh/wes/v1`.

### Inspect advertised engines

```bash
./turbine engines
```

### Submit a workflow

```bash
./turbine submit \
  --workflow-type nextflow \
  --workflow-type-version 1.0 \
  --workflow-engine nextflow \
  --workflow-url s3://funnel/pipeline/main.nf \
  --workflow-params '{"file":"s3://funnel/pipeline/input.txt"}'
```

`--workflow-type`, `--workflow-type-version`, and `--workflow-url` are
required. The supported values for the first two depend on the selected
runner.

Submit prints a run ID immediately. List runs to observe their state:

```bash
./turbine list
```

The CLI targets `http://127.0.0.1:9080` by default. Use the persistent
`--server` flag or `WES_SERVER_URL` for another server:

```bash
./turbine --server http://wes.example.org:9080 list
WES_SERVER_URL=http://127.0.0.1:9080 ./turbine list
```

## Test or build runner images

Runner images are under [`runner_images/`](runner_images/).

```bash
make runner-nextflow
make runner-nextflow-local

make runner-sprocket

make runner-echo
make runner-echo-local
```

The echo image is a small, no-TES executor for checking the container request
and output contract. It is not registered as a workflow engine by the Turbine
server.

## Run the Go tests

```bash
make test
```

Docker is not required to build Turbine or run its Go tests. It is required for
the runner tests and for regenerating the OpenAPI bindings.

## Developer documentation

See [DEVELOP.md](DEVELOP.md) for architecture, runner contracts, configuration
internals, the Funnel/S2 harness, code generation, and the roadmap.

The `workflow-execution-service-schemas/` submodule pins the upstream WES
OpenAPI source. [Pinned GA4GH revision](https://github.com/ga4gh/workflow-execution-service-schemas/tree/c3fb9fb7294311c7c08ac9d3fb143ab07ec67250)

## License

Turbine is available under the [MIT License](LICENSE).
