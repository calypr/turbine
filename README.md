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
- [**Toil** (CWL 1.0 and 1.2)](runner_images/toil/README.md)

Snakemake, Cromwell, and Galaxy are planned but do not execute workflows yet.

- [Quickstart — run your first Nextflow workflow](docs/quickstart.md)
- [Use the CLI](docs/cli.md)
- [Configure Turbine](docs/configuration.md)
- [Run the local workflow tests](docs/local-runner-tests.md)
- [Develop Turbine](docs/development.md)
