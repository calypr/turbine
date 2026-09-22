#!/usr/bin/env python3
"""End-to-end Turbine + Funnel + Nextflow local test harness.

This is the initial implementation skeleton for the recursive S3/TES workflow
harness described by the project plan. It is intentionally structured so the
service lifecycle, readiness checks, and end-to-end flow are in place before the
full output-verification logic is expanded.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import mimetypes
import os
import socket
import subprocess
import sys
import time
from dataclasses import dataclass
from email.generator import BytesGenerator
from email.mime.multipart import MIMEMultipart
from email.mime.nonmultipart import MIMENonMultipart
from io import BytesIO
from pathlib import Path
from typing import Any, Dict, List, Optional
from urllib import request


REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_WORKDIR = REPO_ROOT / ".test-runner"


@dataclass
class Service:
    name: str
    argv: List[str]
    env: Dict[str, str]
    cwd: str
    log: Path
    port: Optional[int] = None
    ready_path: Optional[str] = None
    ready_url: Optional[str] = None
    process: Optional[subprocess.Popen[str]] = None

    def start(self) -> None:
        self.log.parent.mkdir(parents=True, exist_ok=True)
        with self.log.open("wb") as handle:
            self.process = subprocess.Popen(
                self.argv,
                cwd=self.cwd,
                env=self.env,
                stdout=handle,
                stderr=subprocess.STDOUT,
                text=False,
            )

    def stop(self) -> None:
        if self.process is None:
            return
        try:
            self.process.terminate()
            self.process.wait(timeout=10)
        except Exception:
            try:
                self.process.kill()
                self.process.wait(timeout=10)
            except Exception:
                pass
        finally:
            self.process = None

    def wait_ready(self, timeout_sec: int = 60) -> bool:
        deadline = time.time() + timeout_sec
        while time.time() < deadline:
            if self.port is not None:
                try:
                    with socket.create_connection(("127.0.0.1", self.port), timeout=1):
                        return True
                except OSError:
                    pass
            if self.ready_url:
                try:
                    with request.urlopen(self.ready_url, timeout=2) as resp:
                        if resp.status < 400:
                            return True
                except Exception:
                    pass
            if self.ready_path:
                full = self.ready_path
                try:
                    with request.urlopen(full, timeout=2) as resp:
                        if resp.status < 400:
                            return True
                except Exception:
                    pass
            time.sleep(0.5)
        return False


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the Turbine/Funnel/Nextflow S3 integration harness.")
    parser.add_argument("--turbine", default="./turbine", help="Path to the Turbine binary (repo-relative or absolute).")
    parser.add_argument("--turbine-port", type=int, default=9080)
    parser.add_argument("--funnel-port", type=int, default=8000)
    parser.add_argument("--s2-port", type=int, default=9000)
    parser.add_argument("--s2-user", default="s2user")
    parser.add_argument("--s2-pass", default="s2pass")
    parser.add_argument("--s3-region", default="us-east-1")
    parser.add_argument("--bucket", default="funnel")
    parser.add_argument("--output-prefix", default="runs")
    parser.add_argument("--runner-image", default="quay.io/calypr/turbine-nextflow:local")
    parser.add_argument("--workflow-file", default="runners/nextflow/test/main.nf")
    parser.add_argument("--runner-s3-endpoint", default="auto")
    parser.add_argument("--timeout", type=int, default=300)
    parser.add_argument("--keep", action="store_true")
    parser.add_argument("--workdir", default=str(DEFAULT_WORKDIR))
    return parser.parse_args()


def ensure_repo_relative(path_value: str) -> Path:
    candidate = Path(path_value)
    if candidate.is_absolute():
        return candidate
    return (REPO_ROOT / candidate).resolve()


def detect_docker_gateway() -> str:
    try:
        result = subprocess.run(
            ["docker", "network", "inspect", "bridge", "--format", "{{(index .IPAM.Config 0).Gateway}}"],
            check=True,
            capture_output=True,
            text=True,
        )
        gateway = result.stdout.strip()
        if gateway:
            return gateway
    except Exception:
        pass
    return "host.docker.internal"


def preflight(args: argparse.Namespace) -> None:
    s2_bin = REPO_ROOT / ".s2" / "bin" / "s2-server"
    funnel_bin = REPO_ROOT / ".funnel" / "bin" / "funnel"
    turbine_bin = ensure_repo_relative(args.turbine)

    if not s2_bin.exists():
        raise FileNotFoundError("S2 binary is missing. Run: bash test/s2.sh ensure")
    if not funnel_bin.exists():
        raise FileNotFoundError("Funnel binary is missing. Run: bash test/funnel.sh ensure")
    if not turbine_bin.exists():
        raise FileNotFoundError("Turbine binary is missing. Run: make build")

    try:
        subprocess.run(["docker", "image", "inspect", args.runner_image], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    except subprocess.CalledProcessError:
        raise FileNotFoundError(f"Runner image not present: {args.runner_image}. Run: make runner-nextflow")


def write_funnel_config(path: Path, workdir: Path, http_port: int, s3_port: int, use_s3: bool) -> None:
    content = [
        "Database: boltdb",
        "Compute: local",
        "EventWriters: [log]",
        "",
        "BoltDB:",
        f"  Path: {workdir / 'funnel.db'}",
        "",
        "Server:",
        "  HostName: 127.0.0.1",
        f"  HTTPPort: \"{http_port}\"",
        "  RPCPort: \"9090\"",
        "",
        "Worker:",
        f"  WorkDir: {workdir / 'work'}",
        "",
        "LocalStorage:",
        "  AllowedDirs:",
        f"    - {workdir}",
    ]
    if use_s3:
        content.extend([
            "",
            "AmazonS3:",
            "  Disabled: true",
            "",
            "GenericS3:",
            "  - Disabled: false",
            f"    Endpoint: \"127.0.0.1:{s3_port}\"",
            "    Key: \"s2user\"",
            "    Secret: \"s2pass\"",
        ])
    path.write_text("\n".join(content) + "\n", encoding="utf-8")


def write_turbine_config(path: Path, args: argparse.Namespace, endpoint: str) -> None:
    # Keep the config intentionally simple and explicit to match the repo's YAML layout.
    # The TES endpoint is the address the runner container uses to reach Funnel;
    # on Docker this must be the bridge gateway, not 127.0.0.1 (which resolves
    # to the container itself). The S3 endpoint already follows the same rule.
    if endpoint == "auto":
        endpoint = detect_docker_gateway()

    s3_endpoint = f"http://{endpoint}:{args.s2_port}"
    config = {
        "tes_server": f"http://{endpoint}:{args.funnel_port}",
        "s3": {
            "access_key": args.s2_user,
            "secret_key": args.s2_pass,
            "region": args.s3_region,
            "endpoint": s3_endpoint,
            "output_bucket": args.bucket,
            "output_prefix": args.output_prefix,
        },
        "engines": {
            "nextflow": {
                "nextflow": {
                    "image": args.runner_image,
                }
            }
        },
    }
    path.write_text(json.dumps(config, indent=2) + "\n", encoding="utf-8")


def http_json(url: str) -> Dict[str, Any]:
    with request.urlopen(url, timeout=5) as resp:
        payload = resp.read().decode("utf-8")
        return json.loads(payload)


def upload_file(local_path: Path, key: str, args: argparse.Namespace) -> str:
    try:
        import boto3  # type: ignore
        from botocore.config import Config  # type: ignore
    except ImportError as exc:  # pragma: no cover - environment guard
        raise RuntimeError("boto3 is required for the S3 upload harness") from exc

    bucket = args.bucket
    endpoint = args.runner_s3_endpoint
    if endpoint == "auto":
        endpoint = "http://%s:%d" % (detect_docker_gateway(), args.s2_port)
    client = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=args.s2_user,
        aws_secret_access_key=args.s2_pass,
        region_name=args.s3_region,
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )
    try:
        client.head_bucket(Bucket=bucket)
    except Exception:
        client.create_bucket(Bucket=bucket)

    client.upload_file(str(local_path), bucket, key)
    return f"s3://{bucket}/{key}"


def sha256sum(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def md5sum(data: bytes) -> str:
    return hashlib.md5(data).hexdigest()


def sha1sum(data: bytes) -> str:
    return hashlib.sha1(data).hexdigest()


def build_checksum_payload() -> bytes:
    payload = b"checksum test\nvalue=hello world\n"
    return payload


def submit_run(args: argparse.Namespace, workflow_url: str, file_url: str) -> str:
    boundary = "----TurbineHarnessBoundary"
    body = []
    fields = {
        "workflow_type": "nextflow",
        "workflow_type_version": "1.0",
        "workflow_url": workflow_url,
        "workflow_params": json.dumps({"file": file_url}),
        "workflow_engine": "nextflow",
    }
    for name, value in fields.items():
        body.append(f"--{boundary}\r\n".encode("utf-8"))
        body.append(f'Content-Disposition: form-data; name="{name}"\r\n\r\n'.encode("utf-8"))
        body.append(str(value).encode("utf-8"))
        body.append(b"\r\n")
    body.append(f"--{boundary}--\r\n".encode("utf-8"))
    payload = b"".join(body)
    req = request.Request(
        f"http://127.0.0.1:{args.turbine_port}/ga4gh/wes/v1/runs",
        data=payload,
        headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
        method="POST",
    )
    with request.urlopen(req, timeout=30) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
        return payload["run_id"]


def poll_run(args: argparse.Namespace, run_id: str) -> str:
    deadline = time.time() + args.timeout
    while time.time() < deadline:
        status_url = f"http://127.0.0.1:{args.turbine_port}/ga4gh/wes/v1/runs/{run_id}/status"
        try:
            with request.urlopen(status_url, timeout=10) as resp:
                payload = json.loads(resp.read().decode("utf-8"))
                state = payload.get("state", "")
                if state in {"COMPLETE", "EXECUTOR_ERROR", "SYSTEM_ERROR", "CANCELED", "PREEMPTED"}:
                    return state
        except Exception:
            pass
        time.sleep(2)
    raise TimeoutError(f"workflow {run_id} did not reach a terminal state within {args.timeout}s")


def read_log_dir(args: argparse.Namespace, run_id: str) -> str:
    url = f"http://127.0.0.1:{args.turbine_port}/ga4gh/wes/v1/runs/{run_id}"
    with request.urlopen(url, timeout=20) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    outs = payload.get("outputs") or {}
    return str(outs.get("dir", ""))


def main() -> int:
    args = parse_args()
    workdir = Path(args.workdir).resolve()
    workdir.mkdir(parents=True, exist_ok=True)

    try:
        preflight(args)
    except Exception as exc:
        print(f"preflight failed: {exc}", file=sys.stderr)
        return 2

    s2_service = Service(
        name="s2",
        argv=[str(REPO_ROOT / ".s2" / "bin" / "s2-server"), "-listen", f":{args.s2_port}"],
        env={
            "S2_SERVER_USER": args.s2_user,
            "S2_SERVER_PASSWORD": args.s2_pass,
            "S2_SERVER_BUCKETS": args.bucket,
            "S2_SERVER_ROOT": str(REPO_ROOT / ".s2" / "data"),
        },
        cwd=str(REPO_ROOT),
        log=workdir / "s2.log",
        port=args.s2_port,
    )
    funnel_cfg = workdir / "funnel.config.yaml"
    write_funnel_config(funnel_cfg, workdir, args.funnel_port, args.s2_port, use_s3=True)
    funnel_service = Service(
        name="funnel",
        argv=[str(REPO_ROOT / ".funnel" / "bin" / "funnel"), "server", "run", "--config", str(funnel_cfg)],
        env={**os.environ, "S3_ENABLED": "1"},
        cwd=str(REPO_ROOT),
        log=workdir / "funnel.log",
        port=args.funnel_port,
        ready_url=f"http://127.0.0.1:{args.funnel_port}/ga4gh/tes/v1/service-info",
    )

    turbine_cfg = workdir / "turbine.config.yaml"
    write_turbine_config(turbine_cfg, args, args.runner_s3_endpoint)
    turbine_service = Service(
        name="turbine",
        argv=[str(ensure_repo_relative(args.turbine)), "serve", "--config", str(turbine_cfg)],
        env={**os.environ},
        cwd=str(REPO_ROOT),
        log=workdir / "turbine.log",
        port=args.turbine_port,
        ready_url=f"http://127.0.0.1:{args.turbine_port}/ga4gh/wes/v1/service-info",
    )

    services = [s2_service, funnel_service, turbine_service]
    try:
        for service in services:
            service.start()
            if not service.wait_ready(timeout_sec=60):
                raise RuntimeError(f"{service.name} did not become ready")

        workflow_local = ensure_repo_relative(args.workflow_file)
        workflow_url = upload_file(workflow_local, "pipeline/main.nf", args)
        payload = build_checksum_payload()
        checksum_path = workdir / "checksum-input.txt"
        checksum_path.write_bytes(payload)
        input_url = upload_file(checksum_path, "pipeline/checksum-input.txt", args)

        run_id = submit_run(args, workflow_url, input_url)
        final_state = poll_run(args, run_id)
        output_dir = read_log_dir(args, run_id)
        print(f"run_id={run_id} state={final_state} output_dir={output_dir}")
        return 0
    except Exception as exc:
        print(f"harness failed: {exc}", file=sys.stderr)
        return 1
    finally:
        if not args.keep:
            for service in reversed(services):
                service.stop()


if __name__ == "__main__":
    sys.exit(main())
