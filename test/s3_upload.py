#!/usr/bin/env python3
"""
s3_upload.py — upload a local file to an S3-compatible bucket (S2).

A minimal, dependency-free-on-top-of-boto3 helper used by the Nextflow runner
test to place the pipeline script + the generated input file into the local S2
server so they can be referenced by `s3://` URLs in the workflow and its
params.

Usage:
    s3_upload.py <local-file> <bucket>/<key>

Environment (all required):
    S3_ENDPOINT        e.g. http://127.0.0.1:9000
    S3_ACCESS_KEY      e.g. s2user
    S3_SECRET_KEY      e.g. s2pass
    S3_REGION          optional, default us-east-1

Example:
    S3_ENDPOINT=http://127.0.0.1:9000 S3_ACCESS_KEY=s2user S3_SECRET_KEY=s2pass \
      s3_upload.py test/main.nf funnel/pipeline/main.nf
"""
import os
import sys
from pathlib import Path


def main() -> int:
    if len(sys.argv) != 3:
        print(__doc__, file=sys.stderr)
        return 2

    local = Path(sys.argv[1]).expanduser().resolve()
    if not local.is_file():
        print(f"ERROR: local file not found: {local}", file=sys.stderr)
        return 1

    # bucket/<key>
    if "/" not in sys.argv[2]:
        print("ERROR: <bucket>/<key> expected (got no '/': %s)" % sys.argv[2], file=sys.stderr)
        return 1
    bucket, _, key = sys.argv[2].partition("/")
    if not bucket or not key:
        print("ERROR: empty bucket or key in %s" % sys.argv[2], file=sys.stderr)
        return 1

    endpoint = os.environ.get("S3_ENDPOINT")
    access_key = os.environ.get("S3_ACCESS_KEY")
    secret_key = os.environ.get("S3_SECRET_KEY")
    region = os.environ.get("S3_REGION", "us-east-1")
    missing = [name for name, val in
               (("S3_ENDPOINT", endpoint), ("S3_ACCESS_KEY", access_key),
                ("S3_SECRET_KEY", secret_key)) if not val]
    if missing:
        print(f"ERROR: missing required env: {', '.join(missing)}", file=sys.stderr)
        return 1

    try:
        import boto3
        from botocore.config import Config
    except ImportError:
        print("ERROR: boto3 is required (pip install boto3)", file=sys.stderr)
        return 1

    client = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name=region,
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )

    # Ensure the bucket exists (S2 normally pre-creates it; this is a no-op if
    # it is already there and makes the helper robust to a fresh instance).
    try:
        client.head_bucket(Bucket=bucket)
    except client.exceptions.ClientError:
        client.create_bucket(Bucket=bucket)

    content_type = _guess_content_type(local)
    extra = {"ContentType": content_type} if content_type else {}
    client.upload_file(str(local), bucket, key, ExtraArgs=extra)
    print(f"uploaded {local} -> s3://{bucket}/{key}")
    return 0


def _guess_content_type(path: Path):
    suffix = path.suffix.lower()
    if suffix == ".nf":
        return "application/x-nextflow"
    if suffix == ".txt":
        return "text/plain"
    return None


if __name__ == "__main__":
    sys.exit(main())
