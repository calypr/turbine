#!/usr/bin/env python3
"""Turbine + Funnel + Nextflow local test harness.

Subcommand CLI (the subcommand is required):

  test    Full end-to-end harness: start S2, Funnel, and Turbine in-process,
          upload the workflow and input, submit a WES run, poll to a terminal
          state, and tear the services down (unless --keep is set). Takes a
          required engine: `test nextflow` (checksum pipeline, .nf) or
          `test sprocket` (hello-world WDL 1.3 workflow).
  launch  Start S2, Funnel, and Turbine detached (they survive this process
      exiting), write a PID file per service under the workdir, print a
      summary, and exit. Use ``launch s2`` to launch only S2.
  stop    Read the PID files written by `launch` and stop the services in
          reverse order (Turbine -> Funnel -> S2). Idempotent: a missing PID
          file is reported and skipped.
  s2      Manage S2 directly: ``s2 ensure|launch|run|stop|status|version|clean``.
  funnel  Manage the local Funnel TES server:
          ``funnel ensure|launch|run|stop|status|version|clean``.
  turbine Manage the local Turbine WES server (the server in this repo):
          ``turbine ensure|launch|run|stop|status|version|clean``. ``launch``
          / ``run`` generate a WES config in the turbine workdir and start
          ``<turbine> serve --config <config>``; ``stop`` reads the PID file.

All configuration flags are GLOBAL (they appear before the subcommand) and are
merged with this precedence: built-in defaults < YAML file (--config) < CLI flag.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import mimetypes
import os
import signal
import shutil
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
from urllib.parse import urlparse
import platform
import tarfile
import tempfile


REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_WORKDIR = REPO_ROOT / ".test-runner"

# Structured logging for the harness itself. `log()` is the single entry point
# for operator-facing messages: it writes to stderr with a timestamp and level
# so the harness output stays separate from the services' own stdout. The level
# is bumped to DEBUG when --verbose is passed (see `configure_logging`).
logger = logging.getLogger("test-runner")


def configure_logging(verbose: bool) -> None:
    """Point the harness logger at stderr at the requested verbosity (idempotent)."""
    logger.setLevel(logging.DEBUG if verbose else logging.INFO)
    for existing in list(logger.handlers):
        if isinstance(existing, logging.StreamHandler):
            logger.removeHandler(existing)
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(
        logging.Formatter("%(asctime)s %(levelname)-7s %(message)s", datefmt="%Y-%m-%d %H:%M:%S")
    )
    logger.addHandler(handler)
    logger.propagate = False


def log(level: int, message: str) -> None:
    """Emit an operator-facing message through the harness logger."""
    logger.log(level, message)


def info(message: str) -> None:
    log(logging.INFO, message)


def debug(message: str) -> None:
    log(logging.DEBUG, message)


def err(message: str) -> None:
    log(logging.ERROR, message)


def tail(path: Path, n: int) -> str:
    """Return the last ``n`` non-empty lines of ``path`` ("" when unreadable)."""
    try:
        lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return ""
    kept = [line for line in lines if line.strip()]
    return "\n".join(kept[-n:]) if kept else ""


# Built-in defaults for every configurable option. The keys are the argparse
# destination names (dashes from the CLI flags become underscores here) and also
# the accepted keys in a YAML config file.
DEFAULTS: Dict[str, Any] = {
    "turbine": "./turbine",
    "turbine_port": 9080,
    "turbine_workdir": os.environ.get("TURBINE_WORKDIR", str(REPO_ROOT / ".turbine")),
    "funnel_port": 8000,
    "s2_port": int(os.environ.get("S2_PORT", "9000")),
    "s2_user": os.environ.get("S2_USER", "s2user"),
    "s2_pass": os.environ.get("S2_PASSWORD", "s2pass"),
    "s3_region": "us-east-1",
    "bucket": os.environ.get("S2_BUCKET", "funnel"),
    "output_prefix": "runs",
    "runner_image": "quay.io/calypr/turbine-nextflow:local",
    "runner_s3_endpoint": "auto",
    # Separate from runner_s3_endpoint: that one is baked into turbine's config
    # for the RUNNER CONTAINER to reach Funnel/S3 (needs a docker-gateway-style
    # address); this one is used by THIS PROCESS's own boto3 calls (needs a
    # host-reachable address). On Docker Desktop for macOS neither "auto"
    # value is reachable from both sides, so they can't be the same knob.
    "host_s3_endpoint": "auto",
    "timeout": 300,
    "keep": False,
    "workdir": str(DEFAULT_WORKDIR),
    "s2_workdir": os.environ.get("S2_WORKDIR", str(REPO_ROOT / ".s2")),
    "s2_repo": os.environ.get("S2_REPO", "https://github.com/mojatter/s2"),
    "s2_commit": os.environ.get("S2_COMMIT", "v0.22.0"),
    "s2_src": os.environ.get("S2_SRC", ""),
    "s2_build": os.environ.get("S2_BUILD", ""),
    "s2_console": os.environ.get("S2_CONSOLE", "0") == "1",
    "funnel_workdir": os.environ.get("FUNNEL_WORKDIR", str(REPO_ROOT / ".funnel")),
    "funnel_repo": os.environ.get("FUNNEL_REPO", "https://github.com/calypr/funnel"),
    "funnel_commit": os.environ.get("FUNNEL_COMMIT", "v0.11.14"),
    "funnel_src": os.environ.get("FUNNEL_SRC", ""),
    "funnel_build": os.environ.get("FUNNEL_BUILD", ""),
    "funnel_fetch": os.environ.get("FUNNEL_GET", "fetch"),
    "host_funnel_endpoint": "auto",
    "runner_funnel_endpoint": "auto",
    "funnel_http_port": 8000,
    "funnel_rpc_port": 9090,
    # verbose: enable DEBUG-level harness logging (the turbine server itself
    # already logs at slog.LevelDebug to its log file). log_tail: number of log
    # lines to show from each service on failure.
    "verbose": os.environ.get("TEST_RUNNER_VERBOSE", "0") == "1",
    "log_tail": 100,
}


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
    pid_file: Optional[Path] = None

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

    def start_detached(self) -> int:
        """Launch the service in its own session so it outlives this process.

        The child is spawned with ``start_new_session=True`` (a fresh
        process group + session), so the harness can exit immediately and the
        service keeps running. Its PID is written to ``self.pid_file`` for
        later use by ``cmd_stop``.
        """
        self.log.parent.mkdir(parents=True, exist_ok=True)
        with self.log.open("wb") as handle:
            self.process = subprocess.Popen(
                self.argv,
                cwd=self.cwd,
                env=self.env,
                stdout=handle,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        pid = self.process.pid
        if self.pid_file is not None:
            self.pid_file.parent.mkdir(parents=True, exist_ok=True)
            self.pid_file.write_text(f"{pid}\n", encoding="utf-8")
        return pid


def load_yaml_config(path: Path) -> Dict[str, Any]:
    """Load a YAML config file into a flat mapping keyed by option name.

    Two layouts are accepted: a top-level mapping of option names to values, or
    a mapping with a single ``options:``/``config:`` key wrapping the same thing.
    Only known option names are returned; unknown keys are ignored so the file
    can carry extra metadata without tripping the harness.
    """
    try:
        import yaml  # type: ignore
    except ImportError as exc:  # pragma: no cover - environment guard
        raise RuntimeError("PyYAML is required to use --config. Install it with: pip install pyyaml") from exc

    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    if data is None:
        return {}
    if not isinstance(data, dict):
        raise ValueError(f"config file {path} must contain a mapping at the top level")

    for wrapper in ("options", "config"):
        if wrapper in data and isinstance(data[wrapper], dict):
            data = data[wrapper]
            break

    # engine-specific keys (engine, workflow_file) are accepted but not part of
    # the built-in DEFAULTS; the per-engine defaults are resolved in parse_args.
    known = set(DEFAULTS) | {"engine", "workflow_file"}
    return {key: value for key, value in data.items() if key in known}


def ensure_repo_relative(path_value: str) -> Path:
    candidate = Path(path_value)
    if candidate.is_absolute():
        return candidate
    return (REPO_ROOT / candidate).resolve()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="test-runner.py",
        description="Run the Turbine/Funnel/Nextflow S3 integration harness.",
    )
    parser.add_argument("--config", help="Path to a YAML config file supplying any of the options below. CLI flags override the file.")
    parser.add_argument("--turbine", help="Path to the Turbine binary (repo-relative or absolute).")
    parser.add_argument("--turbine-port", type=int, dest="turbine_port")
    parser.add_argument("--turbine-workdir", dest="turbine_workdir",
                        help="Working directory for a Turbine service managed directly via the 'turbine' subcommand (PID/log/config files).")
    parser.add_argument("--funnel-port", type=int, dest="funnel_port")
    parser.add_argument("--s2-port", type=int, dest="s2_port")
    parser.add_argument("--s2-user", dest="s2_user")
    parser.add_argument("--s2-pass", dest="s2_pass")
    parser.add_argument("--s3-region", dest="s3_region")
    parser.add_argument("--bucket")
    parser.add_argument("--output-prefix", dest="output_prefix")
    parser.add_argument("--runner-image", dest="runner_image")
    parser.add_argument("--workflow-file", dest="workflow_file")
    parser.add_argument("--runner-s3-endpoint", dest="runner_s3_endpoint")
    parser.add_argument("--host-s3-endpoint", dest="host_s3_endpoint")
    parser.add_argument("--timeout", type=int)
    parser.add_argument("--workdir")
    parser.add_argument("--s2-workdir", dest="s2_workdir")
    parser.add_argument("--s2-repo", dest="s2_repo")
    parser.add_argument("--s2-commit", dest="s2_commit")
    parser.add_argument("--s2-src", dest="s2_src")
    parser.add_argument("--s2-build", dest="s2_build")
    parser.add_argument("--s2-console", action="store_true", default=None, dest="s2_console")
    parser.add_argument("--funnel-repo", dest="funnel_repo")
    parser.add_argument("--funnel-commit", dest="funnel_commit")
    parser.add_argument("--funnel-src", dest="funnel_src")
    parser.add_argument("--funnel-build", dest="funnel_build")
    parser.add_argument("--funnel-workdir", dest="funnel_workdir")
    parser.add_argument("--runner-funnel-endpoint", dest="runner_funnel_endpoint")
    parser.add_argument("--host-funnel-endpoint", dest="host_funnel_endpoint")
    parser.add_argument("--verbose", action="store_true", default=None, dest="verbose",
                        help="Enable DEBUG-level harness logging (more detail on polling, status transitions, and request failures).")
    parser.add_argument("--log-tail", type=int, default=None, dest="log_tail",
                        help="Number of log lines to display from each service on failure (default: 100).")

    sub = parser.add_subparsers(dest="command", metavar="COMMAND", required=True)
    p_test = sub.add_parser("test", help="Run the full end-to-end test (start services, submit a run, poll, teardown).")
    p_test.add_argument("engine", choices=("nextflow", "sprocket"), help="Which runner to test end-to-end.")
    p_test.add_argument("--keep", action="store_true", default=None, help="Leave the services running after the test completes.")
    p_launch = sub.add_parser("launch", help="Start S2, Funnel, and Turbine detached and exit.")
    p_launch.add_argument("target", nargs="?", choices=("all", "s2"), default="all")
    sub.add_parser("stop", help="Stop services previously started by 'launch' (reads PID files from the workdir).")
    p_s2 = sub.add_parser("s2", help="Manage the local S2-compatible S3 server.")
    p_s2.add_argument("action", choices=("ensure", "launch", "run", "stop", "status", "version", "clean"))

    p_funnel = sub.add_parser("funnel", help="Manage the local Funnel service.")
    p_funnel.add_argument("action", choices=("ensure", "launch", "run", "stop", "status", "version", "clean"))

    p_turbine = sub.add_parser("turbine", help="Manage the local Turbine WES server.")
    p_turbine.add_argument("action", choices=("ensure", "launch", "run", "stop", "status", "version", "clean"))

    p_submit = sub.add_parser("submit", help="Submit a workflow to the local Turbine WES server.")
    p_submit.add_argument("engine", choices=("nextflow", "sprocket"), help="Which runner to use for submission.")

    args = parser.parse_args()
    args.keep = getattr(args, "keep", None)

    # Preserve non-DEFAULTS fields carried by the parsed namespace (the
    # subcommand and the config path) so the rebuilt namespace below keeps them.
    command = getattr(args, "command", None)
    action = getattr(args, "action", None)
    target = getattr(args, "target", None)
    engine = getattr(args, "engine", None)
    config = getattr(args, "config", None)

    # Merge with this precedence: built-in defaults < YAML file < CLI flag.
    file_values = load_yaml_config(ensure_repo_relative(config)) if config else {}
    values: Dict[str, Any] = {}
    for key in DEFAULTS:
        source = getattr(args, key, None)
        if source is None:
            source = file_values.get(key, DEFAULTS[key])
        values[key] = source

    # engine-specific defaults: runner_image and workflow_file per engine.
    engine = engine or (file_values.get("engine") if isinstance(file_values.get("engine"), str) else None) or "nextflow"
    values["engine"] = engine
    if values["runner_image"] == DEFAULTS["runner_image"]:
        values["runner_image"] = {
            "sprocket": "quay.io/calypr/turbine-sprocket:local",
        }.get(engine, DEFAULTS["runner_image"])
    if values.get("workflow_file") is None:
        values["workflow_file"] = {
            "sprocket": "runners/sprocket/test/hello_world.wdl",
        }.get(engine, "runners/nextflow/test/main.nf")

    # --keep is a flag, so a missing flag must not wipe a `keep` from the file.
    keep = getattr(args, "keep", None)
    if keep is None:
        keep = file_values.get("keep", DEFAULTS["keep"])
    values["keep"] = bool(keep)

    values["command"] = command
    values["action"] = action
    values["target"] = target
    values["engine"] = engine
    values["config"] = config

    return argparse.Namespace(**values)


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


def s2_paths(args: argparse.Namespace) -> Dict[str, Path]:
    workdir = Path(args.s2_workdir).resolve()
    configured_binary = args.s2_build or os.environ.get("S2_BIN", "")
    return {
        "workdir": workdir,
        "binary": Path(configured_binary) if configured_binary else workdir / "bin" / "s2-server",
        "source": Path(args.s2_src).resolve() if args.s2_src else workdir / "src",
        "root": Path(os.environ.get("S2_ROOT", str(workdir / "data"))).resolve(),
        "pid": workdir / "s2.pid",
        "log": workdir / "s2.log",
    }


def s2_running(paths: Dict[str, Path]) -> Optional[int]:
    try:
        pid = int(paths["pid"].read_text(encoding="utf-8").strip())
        os.kill(pid, 0)
        return pid
    except (FileNotFoundError, ValueError, ProcessLookupError, PermissionError):
        return None


def port_open(port: int) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=1):
            return True
    except OSError:
        return False


def s2_ensure_binary(args: argparse.Namespace) -> Path:
    paths = s2_paths(args)
    binary = paths["binary"]
    if binary.is_file() and os.access(binary, os.X_OK):
        return binary
    if args.s2_build:
        raise FileNotFoundError(f"S2_BUILD is not an executable file: {args.s2_build}")

    if shutil.which("go") is None or shutil.which("git") is None:
        raise RuntimeError("building S2 requires both go and git")
    source = paths["source"]
    if not (source / ".git").is_dir():
        if source.exists():
            shutil.rmtree(source)
        source.parent.mkdir(parents=True, exist_ok=True)
        subprocess.run(["git", "clone", "--quiet", "--no-checkout", args.s2_repo, str(source)], check=True)
    subprocess.run(["git", "-C", str(source), "fetch", "--quiet", "--depth", "1", "origin", args.s2_commit], check=True)
    subprocess.run(["git", "-C", str(source), "checkout", "--quiet", "--force", "FETCH_HEAD"], check=True)
    binary.parent.mkdir(parents=True, exist_ok=True)
    subprocess.run(["go", "build", "-o", str(binary), "./cmd/s2-server"], cwd=source, check=True)
    return binary


def s2_environment(args: argparse.Namespace, paths: Dict[str, Path]) -> Dict[str, str]:
    env = dict(os.environ)
    env.update({
        "S2_SERVER_USER": args.s2_user,
        "S2_SERVER_PASSWORD": args.s2_pass,
        "S2_SERVER_BUCKETS": args.bucket,
        "S2_SERVER_ROOT": str(paths["root"]),
        "S2_SERVER_CONSOLE_LISTEN": ":9001" if args.s2_console else "",
    })
    return env


def s2_start(args: argparse.Namespace) -> int:
    paths = s2_paths(args)
    existing = s2_running(paths)
    if existing is not None:
        print(f"S2 already running (pid {existing} on :{args.s2_port})")
        return 0
    binary = s2_ensure_binary(args)
    paths["root"].mkdir(parents=True, exist_ok=True)
    paths["workdir"].mkdir(parents=True, exist_ok=True)
    with paths["log"].open("wb") as log:
        process = subprocess.Popen(
            [str(binary), "-listen", f":{args.s2_port}"],
            cwd=str(REPO_ROOT),
            env=s2_environment(args, paths),
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
    paths["pid"].write_text(f"{process.pid}\n", encoding="utf-8")
    deadline = time.time() + 30
    while time.time() < deadline:
        if port_open(args.s2_port):
            print(f"S2 started (pid {process.pid}) on 127.0.0.1:{args.s2_port}")
            return 0
        if process.poll() is not None:
            break
        time.sleep(0.5)
    paths["pid"].unlink(missing_ok=True)
    tail = paths["log"].read_text(encoding="utf-8", errors="replace")[-2000:]
    raise RuntimeError(f"S2 did not start on :{args.s2_port} (full log: {paths['log']})\n{tail}")


def s2_stop(args: argparse.Namespace) -> int:
    paths = s2_paths(args)
    pid = s2_running(paths)
    if pid is None:
        paths["pid"].unlink(missing_ok=True)
        print("S2 is not running")
        return 0
    os.kill(pid, signal.SIGTERM)
    deadline = time.time() + 10
    while time.time() < deadline and s2_running(paths) is not None:
        time.sleep(0.2)
    if s2_running(paths) is not None:
        os.kill(pid, signal.SIGKILL)
    paths["pid"].unlink(missing_ok=True)
    print(f"S2 stopped (pid {pid})")
    return 0


def _detect_platform() -> tuple[str, str]:
    """Return (os, arch) in the naming used by Funnel release assets."""
    system = platform.system().lower()
    if system == "linux":
        os_name = "linux"
    elif system == "darwin":
        os_name = "darwin"
    else:
        raise RuntimeError(f"unsupported OS for Funnel fetch: {system}")
    machine = platform.machine().lower()
    if machine in ("x86_64", "amd64"):
        arch = "amd64"
    elif machine in ("aarch64", "arm64"):
        arch = "arm64"
    else:
        raise RuntimeError(f"unsupported architecture for Funnel fetch: {machine}")
    return os_name, arch


def _curl_download(url: str, dest: Path) -> None:
    """Download ``url`` to ``dest`` via curl (honors the environment's CA/proxy)."""
    if shutil.which("curl") is None:
        raise RuntimeError("'curl' is required to download the Funnel release binary")
    dest.parent.mkdir(parents=True, exist_ok=True)
    subprocess.run(
        ["curl", "-fL", "--retry", "3", "--user-agent", "turbine-test-runner", "-o", str(dest), url],
        check=True,
    )


def _verify_checksum_best_effort(base: str, version: str, tar_path: Path) -> None:
    """Verify the download against the release checksums file; skip if unavailable."""
    if shutil.which("curl") is None:
        return
    try:
        data = subprocess.run(
            ["curl", "-fsL", "--max-time", "30", f"{base}/funnel-{version}-checksums.txt"],
            check=True,
            capture_output=True,
        ).stdout.decode("utf-8", "replace").splitlines()
    except subprocess.CalledProcessError:
        return
    expected = next(
        (parts[0] for line in data if (parts := line.split()) and len(parts) == 2 and parts[1] == tar_path.name),
        None,
    )
    if expected:
        actual = hashlib.sha256(tar_path.read_bytes()).hexdigest()
        if actual != expected:
            raise RuntimeError(f"checksum mismatch for {tar_path.name}: expected {expected}, got {actual}")


def funnel_fetch_binary(args: argparse.Namespace, dest: Path) -> None:
    """Download the Funnel release tarball and install its binary to ``dest``."""
    os_name, arch = _detect_platform()
    version = args.funnel_commit
    base = f"https://github.com/calypr/funnel/releases/download/{version}"
    url = f"{base}/funnel-{os_name}-{arch}-{version}.tar.gz"
    dest.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="funnel-dl-") as tmp:
        tar_path = Path(tmp) / f"funnel-{os_name}-{arch}-{version}.tar.gz"
        _curl_download(url, tar_path)
        _verify_checksum_best_effort(base, version, tar_path)
        with tarfile.open(tar_path, "r:gz") as tar:
            binary_member = next(
                (m for m in tar.getmembers() if m.isfile() and m.name.split("/")[-1] == "funnel"),
                None,
            )
            if binary_member is None:
                raise RuntimeError(f"Funnel binary not found in the {os_name}/{arch} release archive")
            extracted = tar.extractfile(binary_member)
            if extracted is None:
                raise RuntimeError(f"could not extract the Funnel binary from the release archive")
            with dest.open("wb") as out:
                shutil.copyfileobj(extracted, out)
    dest.chmod(0o755)
    print(f"fetched Funnel {version} ({os_name}/{arch}) -> {dest}")


def funnel_paths(args: argparse.Namespace) -> Dict[str, Path]:
    workdir = Path(args.funnel_workdir).resolve()
    configured_binary = args.funnel_build or os.environ.get("FUNNEL_BIN", "")
    return {
        "workdir": workdir,
        "binary": Path(configured_binary) if configured_binary else workdir / "bin" / "funnel",
        "source": Path(args.funnel_src).resolve() if args.funnel_src else workdir / "src",
        "root": Path(os.environ.get("FUNNEL_ROOT", str(workdir))).resolve(),
        "pid": workdir / "funnel.pid",
        "log": workdir / "funnel.log",
    }

def funnel_genconfig(args: argparse.Namespace) -> int:
    # Funnel runs natively on the host in this flow; bind loopback unless a
    # concrete address is requested (the "auto" default does not apply here).
    host = args.host_funnel_endpoint if args.host_funnel_endpoint not in ("", "auto") else "127.0.0.1"

    config = f"""
Database: boltdb
Compute: local
EventWriters: [log]

BoltDB:
    Path: {args.funnel_workdir}/data/funnel.db

Server:
    HostName: {host}
    HTTPPort: \"{args.funnel_http_port}\"
    RPCPort: \"{args.funnel_rpc_port}\"
    
Worker:
    WorkDir: {args.funnel_workdir}/work
"""
    # Local S3 (S2) backend: by default connect Funnel to the local S2 server so
    # runners' `s3://` inputs/outputs work (S3_ENABLED=1 default). Set
    # S3_ENABLED=0 to run a pure local-storage Funnel.
    if os.environ.get("S3_ENABLED", "1") == "1":
        config += f"""
AmazonS3:
    Disabled: true

GenericS3:
    - Disabled: false
      Endpoint: \"127.0.0.1:{args.s2_port}\"
      Key: \"{args.s2_user}\"
      Secret: \"{args.s2_pass}\"
"""
    paths = funnel_paths(args)
    config_path = paths["root"] / "config.yaml"
    config_path.write_text(config, encoding="utf-8")
    return config_path
    

def funnel_start(args: argparse.Namespace, watch: bool = False) -> int:
    """Start Funnel.

    ``watch=False`` (``funnel launch``) spawns a detached, PID-tracked server
    and returns once its port is ready. ``watch=True`` (``funnel run``) runs the
    server in the foreground with inherited I/O, waits until the port is ready,
    then blocks until Funnel exits, returning its exit code.
    """
    paths = funnel_paths(args)
    binary = funnel_ensure_binary(args)
    funnel_config_path = funnel_genconfig(args)
    argv = [str(binary), "server", "run", "--config", str(funnel_config_path)]
    env = funnel_environment(args, paths)

    if not watch:
        paths["workdir"].mkdir(parents=True, exist_ok=True)
        with paths["log"].open("wb") as log:
            process = subprocess.Popen(
                argv,
                cwd=str(REPO_ROOT),
                env=env,
                stdout=log,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        paths["pid"].write_text(f"{process.pid}\n", encoding="utf-8")
        deadline = time.time() + 30
        while time.time() < deadline:
            if port_open(args.funnel_port):
                print(f"Funnel started (pid {process.pid}) on 127.0.0.1:{args.funnel_port}")
                return 0
            if process.poll() is not None:
                break
            time.sleep(0.5)
        paths["pid"].unlink(missing_ok=True)
        tail = paths["log"].read_text(encoding="utf-8", errors="replace")[-2000:]
        raise RuntimeError(f"Funnel did not start on :{args.funnel_port} (full log: {paths['log']})\n{tail}")

    # Foreground: inherited stdout/stderr, then wait for readiness before blocking.
    process = subprocess.Popen(argv, cwd=str(REPO_ROOT), env=env)
    deadline = time.time() + 30
    while time.time() < deadline:
        if port_open(args.funnel_port):
            break
        if process.poll() is not None:
            break
        time.sleep(0.5)
    if not port_open(args.funnel_port):
        rc = process.wait()
        raise RuntimeError(f"Funnel did not start on :{args.funnel_port} (exit code {rc})")
    return process.wait()

def funnel_environment(args: argparse.Namespace, paths: Dict[str, Path]) -> Dict[str, str]:
    env = os.environ.copy()
    env["FUNNEL_ROOT"] = str(paths["root"])
    return env

def funnel_ensure_binary(args: argparse.Namespace) -> Path:
    """Ensure a Funnel binary exists at ``paths['binary']``.

    Fetches the signed release tarball by default; builds from source when
    ``funnel_fetch == 'build'`` (the FUNNEL_GET knob). An existing executable
    binary is always reused.
    """
    paths = funnel_paths(args)
    binary = paths["binary"]
    if binary.is_file() and os.access(binary, os.X_OK):
        return binary
    if str(args.funnel_fetch).lower() in ("build", "source"):
        if shutil.which("go") is None or shutil.which("git") is None:
            raise RuntimeError("building Funnel from source requires both go and git")
        source = paths["source"]
        if not (source / ".git").is_dir():
            if source.exists():
                shutil.rmtree(source)
            source.parent.mkdir(parents=True, exist_ok=True)
            subprocess.run(["git", "clone", "--quiet", "--depth", "1", "--branch", args.funnel_commit, args.funnel_repo, str(source)], check=True)
        binary.parent.mkdir(parents=True, exist_ok=True)
        subprocess.run(["go", "build", "-buildvcs=false", "-o", str(binary), "."], cwd=str(source), check=True)
        print(f"built Funnel {args.funnel_commit} -> {binary}")
        return binary
    funnel_fetch_binary(args, binary)
    return binary

def funnel_stop(args: argparse.Namespace) -> int:
    paths = funnel_paths(args)
    pid = funnel_running(paths)
    if pid is None:
        paths["pid"].unlink(missing_ok=True)
        print("Funnel is not running")
        return 0
    os.kill(pid, signal.SIGTERM)
    deadline = time.time() + 10
    while time.time() < deadline and funnel_running(paths) is not None:
        time.sleep(0.2)
    if funnel_running(paths) is not None:
        os.kill(pid, signal.SIGKILL)
    paths["pid"].unlink(missing_ok=True)
    print(f"Funnel stopped (pid {pid})")
    return 0

def funnel_running(paths: Dict[str, Path]) -> int | None:
    if not paths["pid"].exists():
        return None
    pid = int(paths["pid"].read_text(encoding="utf-8").strip())
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return None
    return pid


def cmd_s2(args: argparse.Namespace) -> int:
    paths = s2_paths(args)
    if args.action == "ensure":
        print(s2_ensure_binary(args))
        return 0
    if args.action == "launch":
        return s2_start(args)
    if args.action == "run":
        binary = s2_ensure_binary(args)
        paths["root"].mkdir(parents=True, exist_ok=True)
        return subprocess.run(
            [str(binary), "-listen", f":{args.s2_port}"],
            cwd=str(REPO_ROOT),
            env=s2_environment(args, paths),
        ).returncode
    if args.action == "stop":
        return s2_stop(args)
    if args.action == "status":
        if not port_open(args.s2_port):
            print(f"S2 S3 API is not running on 127.0.0.1:{args.s2_port}")
            return 1
        pid = s2_running(paths)
        suffix = f" (managed pid {pid})" if pid is not None else ""
        print(f"S2 S3 API is up on 127.0.0.1:{args.s2_port}{suffix}")
        return 0
    if args.action == "version":
        binary = s2_ensure_binary(args)
        result = subprocess.run([str(binary), "version"], capture_output=True, text=True)
        if result.returncode != 0:
            result = subprocess.run([str(binary), "--version"], capture_output=True, text=True)
        print(result.stdout.strip() or result.stderr.strip() or "s2-server does not expose a version")
        return 0
    raise RuntimeError(f"Unknown action: {args.action}")

def cmd_funnel(args: argparse.Namespace) -> int:
    paths = funnel_paths(args)
    if args.action == "ensure":
        print(funnel_ensure_binary(args))
        return 0
    if args.action == "launch":
        return funnel_start(args, watch=False)
    if args.action == "run":
        return funnel_start(args, watch=True)
    if args.action == "stop":
        return funnel_stop(args)
    if args.action == "status":
        if not port_open(args.funnel_port):
            print(f"Funnel API is not running on 127.0.0.1:{args.funnel_port}")
            return 1
        pid = funnel_running(paths)
        suffix = f" (managed pid {pid})" if pid is not None else ""
        print(f"Funnel API is up on 127.0.0.1:{args.funnel_port}{suffix}")
        return 0
    if args.action == "version":
        binary = funnel_ensure_binary(args)
        result = subprocess.run([str(binary), "version"], capture_output=True, text=True)
        if result.returncode != 0:
            result = subprocess.run([str(binary), "--version"], capture_output=True, text=True)
        print(result.stdout.strip() or result.stderr.strip() or "funnel does not expose a version")
        return 0
    if args.action == "clean":
        funnel_stop(args)
        workdir = paths["workdir"]
        print(f"removing Funnel working directory: {workdir}")
        shutil.rmtree(workdir, ignore_errors=True)
        return 0
    raise RuntimeError(f"Unknown action: {args.action}")


def turbine_paths(args: argparse.Namespace) -> Dict[str, Path]:
    workdir = Path(args.turbine_workdir).resolve()
    return {
        "workdir": workdir,
        "binary": ensure_repo_relative(args.turbine),
        "config": workdir / "turbine.config.yaml",
        "pid": workdir / "turbine.pid",
        "log": workdir / "turbine.log",
    }


def turbine_running(paths: Dict[str, Path]) -> Optional[int]:
    try:
        pid = int(paths["pid"].read_text(encoding="utf-8").strip())
        os.kill(pid, 0)
        return pid
    except (FileNotFoundError, ValueError, ProcessLookupError, PermissionError):
        return None


def turbine_ensure_binary(args: argparse.Namespace) -> Path:
    """Resolve the Turbine binary, building it from source if it is missing.

    Unlike S2/Funnel there is no release tarball to fetch: Turbine is this
    repository's Go module, so a missing binary is built with ``go build``
    (``CGO_ENABLED=1`` — required for Fiber).
    """
    binary = ensure_repo_relative(args.turbine)
    if binary.is_file() and os.access(binary, os.X_OK):
        return binary
    if shutil.which("go") is None:
        raise RuntimeError(f"Turbine binary not found at {binary} and 'go' is unavailable to build it. Run: make build")
    binary.parent.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ)
    env["CGO_ENABLED"] = "1"
    subprocess.run(["go", "build", "-buildvcs=false", "-o", str(binary), "."], cwd=str(REPO_ROOT), env=env, check=True)
    print(f"built Turbine -> {binary}")
    return binary


def turbine_start(args: argparse.Namespace, watch: bool = False) -> int:
    """Start the Turbine WES server.

    ``watch=False`` (``turbine launch``) spawns a detached, PID-tracked server
    and returns once its port is ready. ``watch=True`` (``turbine run``) runs
    the server in the foreground with inherited I/O, waits until the port is
    ready, then blocks until Turbine exits, returning its exit code.
    """
    paths = turbine_paths(args)
    binary = turbine_ensure_binary(args)
    # Generate the WES config the server loads (engines + optional S3/TES).
    # The endpoints may not be up yet for a standalone launch — that only
    # matters at dispatch time, not for the server to start.
    paths["workdir"].mkdir(parents=True, exist_ok=True)
    write_turbine_config(paths["config"], args, args.runner_s3_endpoint)
    argv = [str(binary), "serve", "--config", str(paths["config"])]
    env = dict(os.environ)

    if not watch:
        with paths["log"].open("wb") as log:
            process = subprocess.Popen(
                argv,
                cwd=str(REPO_ROOT),
                env=env,
                stdout=log,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        paths["pid"].write_text(f"{process.pid}\n", encoding="utf-8")
        deadline = time.time() + 30
        while time.time() < deadline:
            if port_open(args.turbine_port):
                print(f"Turbine started (pid {process.pid}) on 127.0.0.1:{args.turbine_port}")
                return 0
            if process.poll() is not None:
                break
            time.sleep(0.5)
        paths["pid"].unlink(missing_ok=True)
        tail = paths["log"].read_text(encoding="utf-8", errors="replace")[-2000:]
        raise RuntimeError(f"Turbine did not start on :{args.turbine_port} (full log: {paths['log']})\n{tail}")

    # Foreground: inherited stdout/stderr, then wait for readiness before blocking.
    process = subprocess.Popen(argv, cwd=str(REPO_ROOT), env=env)
    deadline = time.time() + 30
    while time.time() < deadline:
        if port_open(args.turbine_port):
            break
        if process.poll() is not None:
            break
        time.sleep(0.5)
    if not port_open(args.turbine_port):
        rc = process.wait()
        raise RuntimeError(f"Turbine did not start on :{args.turbine_port} (exit code {rc})")
    return process.wait()


def turbine_stop(args: argparse.Namespace) -> int:
    paths = turbine_paths(args)
    pid = turbine_running(paths)
    if pid is None:
        paths["pid"].unlink(missing_ok=True)
        print("Turbine is not running")
        return 0
    os.kill(pid, signal.SIGTERM)
    deadline = time.time() + 10
    while time.time() < deadline and turbine_running(paths) is not None:
        time.sleep(0.2)
    if turbine_running(paths) is not None:
        os.kill(pid, signal.SIGKILL)
    paths["pid"].unlink(missing_ok=True)
    print(f"Turbine stopped (pid {pid})")
    return 0


def cmd_turbine(args: argparse.Namespace) -> int:
    paths = turbine_paths(args)
    if args.action == "ensure":
        print(turbine_ensure_binary(args))
        return 0
    if args.action == "launch":
        return turbine_start(args, watch=False)
    if args.action == "run":
        return turbine_start(args, watch=True)
    if args.action == "stop":
        return turbine_stop(args)
    if args.action == "status":
        if not port_open(args.turbine_port):
            print(f"Turbine WES API is not running on 127.0.0.1:{args.turbine_port}")
            return 1
        pid = turbine_running(paths)
        suffix = f" (managed pid {pid})" if pid is not None else ""
        print(f"Turbine WES API is up on 127.0.0.1:{args.turbine_port}{suffix}")
        return 0
    if args.action == "version":
        binary = turbine_ensure_binary(args)
        result = subprocess.run([str(binary), "version"], capture_output=True, text=True)
        if result.returncode != 0:
            result = subprocess.run([str(binary), "--version"], capture_output=True, text=True)
        print((result.stdout or "").strip() or (result.stderr or "").strip() or "turbine does not expose a version")
        return 0
    if args.action == "clean":
        turbine_stop(args)
        workdir = paths["workdir"]
        print(f"removing Turbine working directory: {workdir}")
        shutil.rmtree(workdir, ignore_errors=True)
        return 0
    raise RuntimeError(f"Unknown action: {args.action}")


def preflight_core(args: argparse.Namespace) -> None:
    s2_bin = s2_paths(args)["binary"]
    funnel_bin = funnel_paths(args)["binary"]
    turbine_bin = ensure_repo_relative(args.turbine)

    if not s2_bin.exists():
        raise FileNotFoundError("S2 binary is missing. Run: python3 test/test-runner.py s2 ensure")
    if not funnel_bin.exists():
        raise FileNotFoundError("Funnel binary is missing. Run: python3 test/test-runner.py funnel ensure")
    if not turbine_bin.exists():
        raise FileNotFoundError("Turbine binary is missing. Run: make build")


def preflight(args: argparse.Namespace) -> None:
    """Full preflight: binaries + the runner docker image."""
    preflight_core(args)
    try:
        subprocess.run(["docker", "image", "inspect", args.runner_image], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    except subprocess.CalledProcessError:
        raise FileNotFoundError(f"Runner image not present: {args.runner_image}. Run: make runner-nextflow (nextflow) or make runner-sprocket (sprocket)")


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

    engine = getattr(args, "engine", None) or "nextflow"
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
            engine: {
                engine: {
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
    endpoint = args.host_s3_endpoint
    if endpoint == "auto":
        endpoint = "http://127.0.0.1:%d" % args.s2_port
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
    engine = getattr(args, "engine", None) or "nextflow"
    if engine == "sprocket":
        workflow_type = "wdl"
        workflow_type_version = "1.3"
        params_json = "{}"
    else:
        workflow_type = "nextflow"
        workflow_type_version = "1.0"
        params_json = json.dumps({"file": file_url})
    fields = {
        "workflow_type": workflow_type,
        "workflow_type_version": workflow_type_version,
        "workflow_url": workflow_url,
        "workflow_params": params_json,
        "workflow_engine": engine,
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
    last_state: Optional[str] = None
    while time.time() < deadline:
        status_url = f"http://127.0.0.1:{args.turbine_port}/ga4gh/wes/v1/runs/{run_id}/status"
        try:
            with request.urlopen(status_url, timeout=10) as resp:
                payload = json.loads(resp.read().decode("utf-8"))
                state = payload.get("state", "")
                if state != last_state:
                    info(f"run {run_id} state -> {state}")
                    last_state = state
                else:
                    debug(f"run {run_id} state={state}")
                if state in {"COMPLETE", "EXECUTOR_ERROR", "SYSTEM_ERROR", "CANCELED", "PREEMPTED"}:
                    return state
        except Exception as exc:
            debug(f"run {run_id} status request failed: {exc!r}")
        time.sleep(2)
    raise TimeoutError(f"workflow {run_id} did not reach a terminal state within {args.timeout}s (last state: {last_state})")


def read_log_dir(args: argparse.Namespace, run_id: str) -> str:
    url = f"http://127.0.0.1:{args.turbine_port}/ga4gh/wes/v1/runs/{run_id}/log"
    with request.urlopen(url, timeout=20) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    outs = payload.get("outputs") or {}
    return str(outs.get("dir", ""))


def download_output(args: argparse.Namespace, output_dir: str, rel_key: str) -> Optional[bytes]:
    """Download a single object under the WES output dir. None when missing."""
    parsed = urlparse(output_dir)
    if parsed.scheme != "s3" or not parsed.netloc or not parsed.path.strip("/"):
        raise RuntimeError(f"WES returned an invalid output directory: {output_dir!r}")

    try:
        import boto3  # type: ignore
        from botocore.config import Config  # type: ignore
    except ImportError as exc:  # pragma: no cover - environment guard
        raise RuntimeError("boto3 is required to verify S3 outputs") from exc

    endpoint = args.host_s3_endpoint
    if endpoint == "auto":
        endpoint = "http://127.0.0.1:%d" % args.s2_port
    client = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=args.s2_user,
        aws_secret_access_key=args.s2_pass,
        region_name=args.s3_region,
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )
    key = f"{parsed.path.strip('/')}/{rel_key.lstrip('/')}"
    try:
        return client.get_object(Bucket=parsed.netloc, Key=key)["Body"].read()
    except Exception:
        return None


def verify_nextflow_outputs(args: argparse.Namespace, output_dir: str, expected: Dict[str, str]) -> None:
    for name, digest in expected.items():
        body = download_output(args, output_dir, f"checksums.{name}")
        if body is None:
            raise RuntimeError(f"missing S3 output under {output_dir!r}: checksums.{name}")
        actual = body.decode("utf-8").split()[0] if body.decode("utf-8").split() else ""
        if actual != digest:
            raise RuntimeError(f"checksum mismatch for {name}: expected {digest}, got {actual}")


def verify_sprocket_outputs(args: argparse.Namespace, output_dir: str) -> None:
    body = download_output(args, output_dir, "output.txt")
    if body is None:
        raise RuntimeError(f"missing S3 output under {output_dir!r}: output.txt")
    text = body.decode("utf-8", errors="replace")
    if "Hello World from Sprocket" not in text:
        raise RuntimeError(f"unexpected sprocket output.txt contents: {text!r}")


def dump_service_logs(args: argparse.Namespace, services: List[Service]) -> None:
    """Print the tail of each service's log file (most recent lines first).

    Called on failure so the operator can see what each service (especially
    Turbine) actually logged, rather than only the harness's own exception.
    """
    n = max(int(getattr(args, "log_tail", 100) or 0), 1)
    for service in services:
        log_path = Path(getattr(service, "log", None))
        if not log_path or not log_path.is_file():
            continue
        body = tail(log_path, n)
        if not body:
            err(f"{service.name}: log {log_path} is empty")
            continue
        err(f"--- {service.name} log ({log_path}, last {n} lines) ---")
        err(body)


def build_services(args: argparse.Namespace, workdir: Path) -> List[Service]:
    """Build (but do not start) the S2, Funnel, and Turbine services.

    Writes ``funnel.config.yaml`` and ``turbine.config.yaml`` into the workdir.
    Shared by ``cmd_test`` and ``cmd_launch`` so the two cannot drift apart.
    """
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
        argv=[str(funnel_paths(args)["binary"]), "server", "run", "--config", str(funnel_cfg)],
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
    return [s2_service, funnel_service, turbine_service]


def submit_workflow(args: argparse.Namespace, workdir: Path) -> None:
    engine = getattr(args, "engine", None) or "nextflow"
    if engine == "sprocket":
        info("uploading workflow runners/sprocket/test/hello_world.wdl -> pipeline/hello_world.wdl")
        workflow_url = upload_file(
            ensure_repo_relative("runners/sprocket/test/hello_world.wdl"),
            "pipeline/hello_world.wdl", args)
        input_url = ""
    else:
        workflow_local = ensure_repo_relative(args.workflow_file)
        info(f"uploading workflow {workflow_local} -> pipeline/main.nf")
        workflow_url = upload_file(workflow_local, "pipeline/main.nf", args)
        payload = build_checksum_payload()
        checksum_path = workdir / "checksum-input.txt"
        checksum_path.write_bytes(payload)
        info("uploading checksum input -> pipeline/checksum-input.txt")
        input_url = upload_file(checksum_path, "pipeline/checksum-input.txt", args)

    """Submit a workflow to the Turbine WES server."""
    wes_url = f"http://127.0.0.1:{args.turbine_port}/ga4gh/wes/v1"

    info(f"submitting WES run to http://127.0.0.1:{args.turbine_port} (engine={engine})")
    run_id = submit_run(args, workflow_url, input_url)
    info(f"submitted run {run_id}; polling for a terminal state (timeout {args.timeout}s)")
    final_state = poll_run(args, run_id)
    info(f"run {run_id} reached terminal state {final_state}")
    if final_state != "COMPLETE":
        raise RuntimeError(f"workflow {run_id} ended in {final_state}")
    output_dir = read_log_dir(args, run_id)
    info(f"output dir: {output_dir}")
    if engine == "sprocket":
        info("verifying sprocket outputs")
        verify_sprocket_outputs(args, output_dir)
        info(f"run_id={run_id} state={final_state} output_dir={output_dir} output=ok")
    else:
        info("verifying nextflow checksum outputs")
        verify_nextflow_outputs(args, output_dir, {
            "md5": md5sum(payload),
            "sha1": sha1sum(payload),
            "sha256": sha256sum(payload),
        })
        info(f"run_id={run_id} state={final_state} output_dir={output_dir} checksums=ok")
    return 0

def cmd_submit(args: argparse.Namespace) -> int:
    engine = getattr(args, "engine", None) or "nextflow"
    return submit_workflow(args, engine)

def cmd_test(args: argparse.Namespace) -> int:
    workdir = Path(args.workdir).resolve()
    workdir.mkdir(parents=True, exist_ok=True)
    debug(f"workdir={workdir} engine={args.engine} turbine={args.turbine} keep={args.keep} verbose={args.verbose}")

    try:
        preflight(args)
    except Exception as exc:
        err(f"preflight failed: {exc}")
        return 2
    info("preflight ok (binaries + runner image present)")

    services = build_services(args, workdir)
    try:
        for service in services:
            debug(f"starting {service.name}: {' '.join(service.argv)}")
            service.start()
            info(f"started {service.name} (pid {service.process.pid if service.process else '?'}) -> log {service.log}")
            if not service.wait_ready(timeout_sec=60):
                raise RuntimeError(f"{service.name} did not become ready")
            info(f"{service.name} is ready")

        engine = getattr(args, "engine", None) or "nextflow"
        if engine == "sprocket":
            info("uploading workflow runners/sprocket/test/hello_world.wdl -> pipeline/hello_world.wdl")
            workflow_url = upload_file(
                ensure_repo_relative("runners/sprocket/test/hello_world.wdl"),
                "pipeline/hello_world.wdl", args)
            input_url = ""
        else:
            workflow_local = ensure_repo_relative(args.workflow_file)
            info(f"uploading workflow {workflow_local} -> pipeline/main.nf")
            workflow_url = upload_file(workflow_local, "pipeline/main.nf", args)
            payload = build_checksum_payload()
            checksum_path = workdir / "checksum-input.txt"
            checksum_path.write_bytes(payload)
            info("uploading checksum input -> pipeline/checksum-input.txt")
            input_url = upload_file(checksum_path, "pipeline/checksum-input.txt", args)

        info(f"submitting WES run to http://127.0.0.1:{args.turbine_port} (engine={engine})")
        run_id = submit_run(args, workflow_url, input_url)
        info(f"submitted run {run_id}; polling for a terminal state (timeout {args.timeout}s)")
        final_state = poll_run(args, run_id)
        info(f"run {run_id} reached terminal state {final_state}")
        if final_state != "COMPLETE":
            raise RuntimeError(f"workflow {run_id} ended in {final_state}")
        output_dir = read_log_dir(args, run_id)
        info(f"output dir: {output_dir}")
        if engine == "sprocket":
            info("verifying sprocket outputs")
            verify_sprocket_outputs(args, output_dir)
            info(f"run_id={run_id} state={final_state} output_dir={output_dir} output=ok")
        else:
            info("verifying nextflow checksum outputs")
            verify_nextflow_outputs(args, output_dir, {
                "md5": md5sum(payload),
                "sha1": sha1sum(payload),
                "sha256": sha256sum(payload),
            })
            info(f"run_id={run_id} state={final_state} output_dir={output_dir} checksums=ok")
        return 0
    except Exception as exc:
        err(f"harness failed: {exc}")
        dump_service_logs(args, services)
        return 1
    finally:
        if not args.keep:
            for service in reversed(services):
                service.stop()
        else:
            info("services left running (--keep); logs under " + str(workdir))


def _read_pid(pid_file: Path) -> Optional[int]:
    try:
        return int(pid_file.read_text(encoding="utf-8").strip())
    except (FileNotFoundError, ValueError):
        return None


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def cmd_launch(args: argparse.Namespace) -> int:
    if args.target == "s2":
        return s2_start(args)
    workdir = Path(args.workdir).resolve()
    workdir.mkdir(parents=True, exist_ok=True)

    try:
        preflight(args)
    except Exception as exc:
        print(f"preflight failed: {exc}", file=sys.stderr)
        return 2

    services = build_services(args, workdir)
    for svc in services:
        svc.pid_file = workdir / f"{svc.name}.pid"

    started: List[Service] = []
    try:
        for svc in services:
            existing = _read_pid(svc.pid_file)  # type: ignore[arg-type]
            if existing is not None and _pid_alive(existing):
                print(f"{svc.name}: already running (pid {existing}); skipping")
                continue
            svc.start_detached()
            if not svc.wait_ready(timeout_sec=60):
                raise RuntimeError(f"{svc.name} did not become ready")
            started.append(svc)
    except Exception as exc:
        print(f"launch failed: {exc}", file=sys.stderr)
        for svc in reversed(started):
            svc.stop()
            try:
                svc.pid_file.unlink()  # type: ignore[union-attr]
            except FileNotFoundError:
                pass
        return 1

    print("launched (detached):")
    for svc in services:
        pid = _read_pid(svc.pid_file)  # type: ignore[arg-type]
        print(f"  {svc.name:8s}  127.0.0.1:{svc.port:<6d}  log: {svc.log}  pid: {pid}")
    print(f"PID dir : {workdir}")
    print("Stop with: python3 test/test-runner.py --workdir "
          f"{workdir} stop")
    return 0


def _stop_one(name: str, workdir: Path) -> None:
    pid_file = workdir / f"{name}.pid"
    pid = _read_pid(pid_file)
    if pid is None:
        print(f"{name}: not running (no PID file)")
        return
    if not _pid_alive(pid):
        print(f"{name}: not running (stale PID file for pid {pid})")
        try:
            pid_file.unlink()
        except FileNotFoundError:
            pass
        return
    try:
        os.kill(pid, signal.SIGTERM)
    except ProcessLookupError:
        pass
    deadline = time.time() + 10
    while time.time() < deadline and _pid_alive(pid):
        time.sleep(0.2)
    if _pid_alive(pid):
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    try:
        pid_file.unlink()
    except FileNotFoundError:
        pass
    print(f"{name}: stopped (pid {pid})")


def cmd_stop(args: argparse.Namespace) -> int:
    workdir = Path(args.workdir).resolve()
    for name in ("turbine", "funnel", "s2"):  # reverse of launch order
        _stop_one(name, workdir)
    return 0


COMMANDS = {
    "test": cmd_test,
    "launch": cmd_launch,
    "stop": cmd_stop,
    "s2": cmd_s2,
    "funnel": cmd_funnel,
    "turbine": cmd_turbine,
    "submit": cmd_submit,
}


def main() -> int:
    args = parse_args()
    configure_logging(bool(args.verbose))
    return COMMANDS[args.command](args)


if __name__ == "__main__":
    sys.exit(main())
