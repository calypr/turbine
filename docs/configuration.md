# Configure Turbine

Pass a YAML file with `--config` or set `TURBINE_CONFIG`. Start from the
[example configuration](../configs/turbine.example.yaml).

```bash
./turbine serve --config configs/turbine.example.yaml
```

## Configure Nextflow with Funnel and S3

This example uses Funnel and a local S2 test server. Use the endpoints and
credentials for your environment.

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

Turbine uses `endpoint` from the host. Runner containers use `runner_endpoint`.
Set each URL to an address reachable from that process. Build the example runner
image with `make runner-nextflow`. [Local runner tests](local-runner-tests.md)

Sprocket needs an S3 output bucket to stage its workflow configuration.
[Sprocket runner settings](../runner_images/sprocket/README.md)

## Choose run storage

Turbine uses in-memory storage by default. To persist runs across restarts,
create a PostgreSQL database and set `database.postgres.dsn`. Turbine applies
its migrations when it connects. [Postgres integration tests](development.md#postgres-tests)
