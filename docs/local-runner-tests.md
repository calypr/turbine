# Run the local workflow tests

The harness starts Turbine, Funnel, and S2. It stages a workflow in S3,
submits it through WES, waits for it to finish, and checks its outputs.
Funnel runs natively and starts task containers with Docker.

Use the [Quickstart](quickstart.md) to set up the local stack and run the
Nextflow checksum test. Nextflow needs S2 v0.33.0 or newer for S3 directory
markers. [Upstream fix](https://github.com/mojatter/s2/pull/531)

## Run other test cases

For Sprocket and WDL, build its runner image and select its test case.

```bash
make runner-sprocket
python3 test/test-runner.py test sprocket-checksum
```

The full `make test-runner` suite also discovers the Toil case. See the
[Toil integration test prerequisites](../runner_images/toil/README.md#local-integration-test).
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
