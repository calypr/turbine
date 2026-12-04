# Quickstart

Run a Nextflow workflow through Turbine and verify its checksum outputs.
The test starts Turbine, Funnel, and S2, stages the workflow and input in S3,
and submits it through the WES API.

## Set up

Install Go 1.26 or newer, Python 3, Make, Git, and curl. Start Docker and
free ports `8000`, `9000`, `9080`, and `9090` for the local services.

From the repository root, prepare the Python environment and build Turbine.

```bash
python3 -m venv .venv
source .venv/bin/activate
python3 -m pip install -r test/requirements.txt
make build
```

Download or build the local services and build the Nextflow runner image.
The first run can take a few minutes.

```bash
python3 test/test-runner.py s2 ensure
python3 test/test-runner.py funnel ensure
make runner-nextflow
```

## Run the workflow

```bash
python3 test/test-runner.py test nextflow-checksum
```

Look for `state=COMPLETE` and `outputs=ok` on the success line. The test
checks that the MD5, SHA-1, and SHA-256 output files exist in S3 and stops
the services it started. If it fails, read the service logs under
`.test-runner/`.

Use the [local workflow test guide](local-runner-tests.md) to try Sprocket
or leave the stack running while you inspect it.
