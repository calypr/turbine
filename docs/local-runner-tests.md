# Run the local workflow tests

The harness starts Turbine, Funnel, and S2. It stages a workflow in S3,
submits it through WES, waits for it to finish, and checks its outputs.
Funnel runs natively and starts task containers with Docker.

## Set up the stack

Install Go 1.26 or newer, Python 3, Make, Git, and curl. Start Docker, then
run these commands from the repository root.

```bash
python3 -m venv .venv
source .venv/bin/activate
python3 -m pip install -r test/requirements.txt
make build
python3 test/test-runner.py s2 ensure
python3 test/test-runner.py funnel ensure
```

The first `ensure` calls prepare the local service binaries. Later runs reuse
them. Nextflow needs S2 v0.33.0 or newer for S3 directory markers.
[Upstream fix](https://github.com/mojatter/s2/pull/531)

## Run a smoke test

```bash
make runner-nextflow
make runner-nextflow-local
```

For Sprocket and WDL, build its runner image and select its test case.

```bash
make runner-sprocket
python3 test/test-runner.py test sprocket-checksum
```

Build both images before using `make test-runner` to run the whole suite.
Use `python3 test/test-runner.py --list` to list the available cases.
Each `test/*/test_config.yaml` describes what to stage, submit, and verify.

For a runner image smoke test without Funnel, use the echo image.

```bash
make runner-echo runner-echo-local
```

## Inspect a live stack

Use `launch` to keep the services running between submissions. It prints
their log paths and PID directory. Use the same `--workdir` across commands if
you override it.

```bash
python3 test/test-runner.py launch
python3 test/test-runner.py submit nextflow-checksum
./turbine list
python3 test/test-runner.py stop
```

The default ports are WES `:9080`, TES `:8000`, and S2 S3 `:9000`.
If a nested task cannot reach Funnel, check `tes.runner_endpoint` in the
generated Turbine config. The harness writes logs and generated config to
`.test-runner/`. Local service data lives under `.s2/` and `.funnel/`.
