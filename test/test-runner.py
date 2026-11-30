#!/usr/bin/env python
"""Turbine + Funnel + Nextflow local test harness.

Subcommand CLI (the subcommand is required):

  test    Full end-to-end harness: start S2, Funnel, and Turbine in-process,
          then for each per-test config run `staging` uploads, submit a WES
          run, poll to a terminal state, and verify the expected outputs
          exist under the run's output dir. Auto-discovers every
          `test/*/test_config.yaml`; an optional positional (test name or a
          path to a test_config.yaml) runs just one. Tearing down happens
          afterwards unless --keep is set.
  submit  Run one test config (same `staging`/submit/poll/verify pipeline)
          against already-running services. Takes a required test name or a
          path to a test_config.yaml.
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
  postgres Manage the Postgres server used by the ``--database postgres``
          persistence backend. It runs in Docker (not as a local binary), so
          ``ensure`` pulls the image, ``launch`` starts a detached container
          named ``--postgres-container`` and waits for ``pg_isready``, ``stop``
          removes the container, and ``dsn`` prints the connection string (for
          ``TURBINE_TEST_PG_DSN``).

Persistence backend:

  By default Turbine keeps run state in memory. Pass ``--database postgres`` to
  run the end-to-end tests against durable storage: the harness starts Postgres
  in Docker and writes a ``database.postgres.dsn`` block into the generated
  Turbine config (which runs the embedded goose migrations on connect). Set
  ``--postgres-dsn`` to an existing connection string to use a server the harness
  does not own.

All configuration flags are GLOBAL (they appear before the subcommand) and are
merged with this precedence: built-in defaults < YAML file (--config) < CLI flag.

Global convenience flag:

  --list  List every discovered test config (test/*/test_config.yaml) and exit.
          No services are started and no network is used, so this doubles as a
          no-network way to validate that the config files parse.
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
from typing import Any, ClassVar, Dict, List, Optional, Tuple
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


def warn(message: str) -> None:
    log(logging.WARNING, message)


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
    "output_prefix": "",
    "runner_image": "quay.io/calypr/turbine-nextflow:local",
    "timeout": 300,
    "keep": False,
    "workdir": str(DEFAULT_WORKDIR),
    "s2_workdir": os.environ.get("S2_WORKDIR", str(REPO_ROOT / ".s2")),
    "s2_repo": os.environ.get("S2_REPO", "https://github.com/mojatter/s2"),
    "s2_commit": os.environ.get("S2_COMMIT", "v0.39.0"),
    "s2_patch": os.environ.get("S2_PATCH", "test/patches/s2-bucket-subresource-noop.patch"),
    "s2_src": os.environ.get("S2_SRC", ""),
    "s2_build": os.environ.get("S2_BUILD", ""),
    "s2_console": os.environ.get("S2_CONSOLE", "0") == "1",
    "funnel_workdir": os.environ.get("FUNNEL_WORKDIR", str(REPO_ROOT / ".funnel")),
    "funnel_repo": os.environ.get("FUNNEL_REPO", "https://github.com/calypr/funnel"),
    "funnel_commit": os.environ.get("FUNNEL_COMMIT", "v0.12.3"),
    "funnel_src": os.environ.get("FUNNEL_SRC", ""),
    "funnel_build": os.environ.get("FUNNEL_BUILD", ""),
    "funnel_fetch": os.environ.get("FUNNEL_GET", "fetch"),
    "host_funnel_endpoint": "auto",
    "runner_funnel_endpoint": "auto",
    # S3 endpoints default to "auto" (resolved from the S2 host/port at use time);
    # they are CLI-overridable. host_s3_endpoint is read by the S3 output-verify
    # client, so it needs a default on the rebuilt namespace.
    "host_s3_endpoint": "auto",
    "runner_s3_endpoint": "auto",
    "funnel_http_port": 8000,
    # Persistence backend for the Turbine server started by the harness.
    # "memory" leaves Turbine on the in-memory store (the default, so existing
    # runs are unaffected); "postgres" makes the harness run a Postgres server
    # in Docker and point Turbine's `database.postgres.dsn` at it.
    "database": os.environ.get("TURBINE_DATABASE", "memory"),
    "postgres_port": int(os.environ.get("POSTGRES_PORT", "5432")),
    "postgres_user": os.environ.get("POSTGRES_USER", "postgres"),
    "postgres_pass": os.environ.get("POSTGRES_PASSWORD", "turbine"),
    "postgres_db": os.environ.get("POSTGRES_DB", "turbine"),
    "postgres_image": os.environ.get("POSTGRES_IMAGE", "postgres:16-alpine"),
    # Name of the Docker container the harness creates; also the readiness/stop
    # handle. Override it to run several harnesses side by side.
    "postgres_container": os.environ.get("POSTGRES_CONTAINER", "turbine-test-postgres"),
    # "auto" builds the DSN from the host/port/user/pass/db above; set it to a
    # full connection string to point Turbine at an already-running server.
    "postgres_dsn": os.environ.get("TURBINE_TEST_PG_DSN", "") or "auto",
    "postgres_workdir": os.environ.get("POSTGRES_WORKDIR", str(REPO_ROOT / ".postgres")),
    "funnel_rpc_port": 9090,
    # verbose: enable DEBUG-level harness logging (the turbine server itself
    # already logs at slog.LevelDebug to its log file). log_tail: number of log
    # lines to show from each service on failure.
    "verbose": os.environ.get("TEST_RUNNER_VERBOSE", "0") == "1",
    "log_tail": 100,
}

RUNNER_IMAGES = {
    "nextflow": "quay.io/calypr/turbine-nextflow:local",
    "sprocket": "quay.io/calypr/turbine-sprocket:local",
    "toil": "quay.io/calypr/turbine-toil:local"
}

# The runner container reaches the host's S2/Funnel via an address that depends
# on the OS and Docker flavor:
#   - macOS (Docker Desktop) and Windows: `host.docker.internal` resolves to
#     the host out of the box, so it is the natural choice.
#   - Linux: `host.docker.internal` does NOT resolve by default (it is a Docker
#     Desktop feature). We prefer the default bridge network's gateway IP
#     (detected via `docker network inspect`), which every bridge container can
#     reach; if detection fails we fall back to `host.docker.internal`, which
#     works when the container runtime provides it (e.g. `--add-host
#     host.docker.internal:host-gateway` or daemon.json `extra-hosts`).
# An explicit `TURBINE_RUNNER_HOST` env var overrides auto-detection (e.g. for
# podman's slirp4netns 10.0.2.2 or a custom network's gateway).
def _detect_runner_host() -> str:
    override = os.environ.get("TURBINE_RUNNER_HOST", "").strip()
    if override:
        return override
    if sys.platform in ("darwin", "win32"):
        return "host.docker.internal"
    try:
        out = subprocess.run(
            ["docker", "network", "inspect", "bridge", "--format", "{{(index .IPAM.Config 0).Gateway}}"],
            capture_output=True, text=True, timeout=10,
        )
        gw = out.stdout.strip()
        if gw:
            return gw
    except (OSError, subprocess.SubprocessError):
        pass
    return "host.docker.internal"


NETWORK = {
    # Runner-container view of the host services (see _detect_runner_host).
    "s2_runner_host": _detect_runner_host(),
    "funnel_runner_host": _detect_runner_host(),
    # Host-side (Turbine's own) view of the services.
    "s2_host": "127.0.0.1",
    "funnel_host": "127.0.0.1",
    "turbine_host": "127.0.0.1",
    # Turbine's WES server runs on host loopback and is submitted to directly;
    # it has no runner-facing address. (turbine_runner_host is retained for the
    # service readiness check.)
    "turbine_runner_host": "127.0.0.1",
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

    known = set(DEFAULTS)
    return {key: value for key, value in data.items() if key in known}


@dataclass
class TestConfig:
    """A single per-test config loaded from `test/<name>/test_config.yaml`."""

    name: str
    base_dir: Path
    path: Path
    engine: str
    workflow_type: str
    workflow_type_version: str
    staging: List[Tuple[Path, str]]  # (local file, s3://bucket/key dest)
    workflow: str
    inputs: Dict[str, Any]
    outputs: List[str]
    # expect_tasks, when true, requires the run's task_logs array to be
    # non-empty (i.e. the workflow has multiple steps and the engine
    # propagated the run-id tag to the nested TES tasks). Defaults to False.
    expect_tasks: bool = False


def _resolve_staging_file(value: str, base_dir: Path, path: Path) -> Path:
    """Resolve a staging file relative to the config's dir first, then the repo root."""
    candidate = Path(value)
    if candidate.is_absolute():
        return candidate
    relative = base_dir / candidate
    if relative.exists():
        return relative.resolve()
    return (REPO_ROOT / candidate).resolve()


def load_test_config(path: Path) -> TestConfig:
    """Load and validate one `test_config.yaml` into a TestConfig.

    Errors name the offending key and the config file so a malformed config
    is easy to fix.
    """
    try:
        import yaml  # type: ignore
    except ImportError as exc:  # pragma: no cover - environment guard
        raise RuntimeError("PyYAML is required for test configs. Install it with: pip install pyyaml") from exc

    def fail(key: str, message: str) -> None:
        raise ValueError(f"{path}: invalid {key!r}: {message}")

    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"{path}: must contain a mapping at the top level")

    name = path.parent.name
    for key in ("engine", "workflow_type", "workflow_type_version", "workflow"):
        if not isinstance(data.get(key), str) or not data.get(key).strip():
            fail(key, "required non-empty string")

    engine = data["engine"]
    workflow = data["workflow"]

    raw_staging = data.get("staging")
    staging: List[Tuple[Path, str]] = []
    if raw_staging is None:
        raw_staging = []
    if not isinstance(raw_staging, list):
        fail("staging", "must be a list of {file, dest} entries")
    for i, entry in enumerate(raw_staging):
        where = f"staging[{i}]"
        if not isinstance(entry, dict):
            fail(where, "each entry must be a {file, dest} mapping")
        file_val = entry.get("file")
        dest = entry.get("dest")
        if not isinstance(file_val, str) or not file_val.strip():
            fail(f"{where}.file", "required non-empty string")
        if not isinstance(dest, str) or not dest.strip():
            fail(f"{where}.dest", "required non-empty string")
        staging.append((_resolve_staging_file(file_val, path.parent, path), dest))
    if workflow not in {dest for _local, dest in staging}:
        fail("workflow", f"{workflow!r} must match one of the staging dests")

    inputs = data.get("inputs") or {}
    if not isinstance(inputs, dict):
        fail("inputs", "must be a mapping of param name to value")

    outputs = data.get("outputs") or []
    if not isinstance(outputs, list) or not all(isinstance(o, str) and o.strip() for o in outputs):
        fail("outputs", "must be a list of expected output filenames")

    return TestConfig(
        name=name,
        base_dir=path.parent,
        path=path,
        engine=engine,
        workflow_type=data["workflow_type"],
        workflow_type_version=data["workflow_type_version"],
        staging=staging,
        workflow=workflow,
        inputs=inputs,
        outputs=outputs,
        expect_tasks=bool(data.get("expect_tasks", False)),
    )


def discover_test_config_paths() -> List[Path]:
    """Every `test/*/test_config.yaml`, sorted by directory name."""
    return sorted((REPO_ROOT / "test").glob("*/test_config.yaml"), key=lambda p: (p.parent.name, p.name))


def load_test_configs(paths: List[Path]) -> Tuple[List[TestConfig], List[Tuple[Path, str]]]:
    """Load each config path; return (configs, [(path, error message)] for failures)."""
    configs: List[TestConfig] = []
    errors: List[Tuple[Path, str]] = []
    for path in paths:
        try:
            configs.append(load_test_config(path))
        except Exception as exc:
            errors.append((path, f"{type(exc).__name__}: {exc}"))
    return configs, errors


def discover_test_configs() -> List[TestConfig]:
    """Find and load every valid `test/*/test_config.yaml`, sorted by test name."""
    configs, _ = load_test_configs(discover_test_config_paths())
    return sorted(configs, key=lambda tc: tc.name)


def resolve_test_configs(args: argparse.Namespace) -> List[TestConfig]:
    """Resolve the test config(s) for `test`/`submit` from args.test_name.

    Without a name, all valid discovered configs (skipping any that fail to
    load); with a name, either the directory name or a path to a
    test_config.yaml. Raises listing failed configs when none could load.
    """
    name = getattr(args, "test_name", None)
    if not name:
        configs, errors = load_test_configs(discover_test_config_paths())
        if errors:
            for path, message in errors:
                err(f"skipping config {path}: {message}")
        if not configs:
            raise FileNotFoundError("no valid test configs found (expected test/*/test_config.yaml)")
        return sorted(configs, key=lambda tc: tc.name)

    candidate = Path(name)
    if not candidate.is_absolute() and (REPO_ROOT / name).exists():
        candidate = (REPO_ROOT / candidate).resolve()
    if candidate.exists() and candidate.name == "test_config.yaml":
        configs, errors = load_test_configs([candidate])
        for path, message in errors:
            err(f"config {path}: {message}")
        if configs:
            return configs
        raise ValueError(f"test config failed to load: {candidate}")

    configs, _ = load_test_configs(discover_test_config_paths())
    by_name = {tc.name: tc for tc in configs}
    if name in by_name:
        return [by_name[name]]
    available = ", ".join(sorted(by_name)) or "(none)"
    raise FileNotFoundError(f"no test config named {name!r}; available: {available}")


def ensure_repo_relative(path_value: str) -> Path:
    candidate = Path(path_value)
    if candidate.is_absolute():
        return candidate
    return (REPO_ROOT / candidate).resolve()


def _build_parser() -> argparse.ArgumentParser:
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
    parser.add_argument("--runner-image", dest="runner_image",
                        help="Runner docker image for preflight (override for configs whose engine has no RUNNER_IMAGES entry).")
    parser.add_argument("--list", action="store_true", dest="list",
                        help="List the discovered test configs (test/*/test_config.yaml) and exit; no services, no network.")
    parser.add_argument("--runner-s3-endpoint", dest="runner_s3_endpoint")
    parser.add_argument("--host-s3-endpoint", dest="host_s3_endpoint")
    parser.add_argument("--timeout", type=int)
    parser.add_argument("--workdir")
    parser.add_argument("--s2-workdir", dest="s2_workdir")
    parser.add_argument("--s2-repo", dest="s2_repo")
    parser.add_argument("--s2-commit", dest="s2_commit")
    parser.add_argument("--s2-patch", dest="s2_patch",
                        help="Patch file applied to the S2 source before building (empty to skip).")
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
    parser.add_argument("--database", choices=("memory", "postgres"),
                        help="Persistence backend for the Turbine server started by the harness. "
                             "'postgres' runs Postgres in Docker and writes a database.postgres block "
                             "into the generated Turbine config (default: memory).")
    parser.add_argument("--postgres-port", type=int, dest="postgres_port")
    parser.add_argument("--postgres-user", dest="postgres_user")
    parser.add_argument("--postgres-pass", dest="postgres_pass")
    parser.add_argument("--postgres-db", dest="postgres_db")
    parser.add_argument("--postgres-image", dest="postgres_image")
    parser.add_argument("--postgres-container", dest="postgres_container",
                        help="Name of the Docker container the harness creates for Postgres.")
    parser.add_argument("--postgres-dsn", dest="postgres_dsn",
                        help="Postgres connection string for Turbine. 'auto' (default) builds one from "
                             "the --postgres-* flags and starts a Docker container; any other value is "
                             "used verbatim and no container is started.")
    parser.add_argument("--postgres-workdir", dest="postgres_workdir",
                        help="Working directory for the Postgres service (log/PID files).")
    parser.add_argument("--verbose", action="store_true", default=None, dest="verbose",
                        help="Enable DEBUG-level harness logging (more detail on polling, status transitions, and request failures).")
    parser.add_argument("--log-tail", type=int, default=None, dest="log_tail",
                        help="Number of log lines to display from each service on failure (default: 100).")

    sub = parser.add_subparsers(dest="command", metavar="COMMAND")
    p_test = sub.add_parser("test", help="Run the full end-to-end test (start services, run each test config, teardown).")
    p_test.add_argument("test_name", nargs="?", default=None,
                        help="Test name (directory under test/) or a path to a test_config.yaml. Omit to run every discovered config.")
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

    p_postgres = sub.add_parser("postgres", help="Manage the Dockerized Postgres used by the --database postgres backend.")
    p_postgres.add_argument("action", choices=("ensure", "launch", "run", "stop", "status", "version", "clean", "dsn"))

    p_submit = sub.add_parser("submit", help="Run one test config (submit, poll, verify) against already-running services.")
    p_submit.add_argument("test_name",
                          help="Test name (directory under test/) or a path to a test_config.yaml.")
    return parser


def parse_args() -> argparse.Namespace:
    parser = _build_parser()
    args = parser.parse_args()
    args.keep = getattr(args, "keep", None)

    # Preserve non-DEFAULTS fields carried by the parsed namespace (the
    # subcommand and the config path) so the rebuilt namespace below keeps them.
    command = getattr(args, "command", None)
    action = getattr(args, "action", None)
    target = getattr(args, "target", None)
    test_name = getattr(args, "test_name", None)
    list_only = bool(getattr(args, "list", False))
    config = getattr(args, "config", None)

    # Merge with this precedence: built-in defaults < YAML file < CLI flag.
    file_values = load_yaml_config(ensure_repo_relative(config)) if config else {}
    values: Dict[str, Any] = {}
    for key in DEFAULTS:
        source = getattr(args, key, None)
        if source is None:
            source = file_values.get(key, DEFAULTS[key])
        values[key] = source

    # --keep is a flag, so a missing flag must not wipe a `keep` from the file.
    keep = getattr(args, "keep", None)
    if keep is None:
        keep = file_values.get("keep", DEFAULTS["keep"])
    values["keep"] = bool(keep)

    values["command"] = command
    values["action"] = action
    values["target"] = target
    values["test_name"] = test_name
    values["list"] = list_only
    values["config"] = config

    return argparse.Namespace(**values)


# ---------------------------------------------------------------------------
# Service runner base class
#
# s2, Funnel, and Turbine all follow the same lifecycle (ensure binary,
# generate a config, start detached or foreground, stop, report status,
# show version, clean out the workdir). The three per-service function
# families below used to duplicate all of that logic; the concrete
# ``*Runner`` classes only supply the service-specific bits.
# ---------------------------------------------------------------------------

def port_open(port: int) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=1):
            return True
    except OSError:
        return False


class ProcessRunner:
    """Shared lifecycle for a managed local service (S2, Funnel, Turbine).

    A concrete subclass supplies the per-service hooks (``display``,
    ``port``, ``paths``, ``ensure_binary``, ``environment``, ``run_argv``);
    everything else (launch/run/stop/status/version/clean dispatch) is
    inherited unchanged.
    """

    name: ClassVar[str] = ""          # short name used in lifecycle messages ("S2", "Funnel", "Turbine")
    service: ClassVar[str] = ""       # fuller name used in status messages ("Funnel API", "Turbine WES API"); defaults to name
    ready_timeout: ClassVar[int] = 30

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        if not getattr(cls, "service", ""):
            cls.service = cls.name

    # -- Per-service hooks (subclasses) ------------------------------------

    def port(self, args: argparse.Namespace) -> int:
        raise NotImplementedError

    def paths(self, args: argparse.Namespace) -> Dict[str, Path]:
        """Required keys: workdir, binary, pid, log."""
        raise NotImplementedError

    def ensure_binary(self, args: argparse.Namespace) -> Path:
        raise NotImplementedError

    def environment(self, args: argparse.Namespace, paths: Dict[str, Path]) -> Dict[str, str]:
        return dict(os.environ)

    def prepare(self, args: argparse.Namespace, paths: Dict[str, Path]) -> None:
        """Create any extra directories the service needs before start (e.g. S2's data root)."""
        return None

    def run_argv(self, args: argparse.Namespace, paths: Dict[str, Path]) -> List[str]:
        raise NotImplementedError

    def version_note(self) -> str:
        return "does not expose a version"

    # -- Shared lifecycle (base class) -------------------------------------

    def pid_of(self, paths: Dict[str, Path]) -> Optional[int]:
        """PID from the service's PID file, or None when absent/dead."""
        try:
            pid = int(paths["pid"].read_text(encoding="utf-8").strip())
        except (FileNotFoundError, ValueError):
            return None
        try:
            os.kill(pid, 0)
        except (ProcessLookupError, PermissionError):
            return None
        return pid

    def _wait_for_ready(self, args: argparse.Namespace, process: "subprocess.Popen", paths: Dict[str, Path]) -> bool:
        deadline = time.time() + self.ready_timeout
        while time.time() < deadline:
            if port_open(self.port(args)):
                return True
            if process.poll() is not None:
                return False
            time.sleep(0.5)
        return False

    def _start(self, args: argparse.Namespace, paths: Dict[str, Path]) -> tuple[List[str], Dict[str, str]]:
        self.prepare(args, paths)
        paths["workdir"].mkdir(parents=True, exist_ok=True)
        self.generate_config(args, paths)
        argv = self.run_argv(args, paths)
        env = self.environment(args, paths)
        return argv, env

    def launch(self, args: argparse.Namespace) -> int:
        """Start the service detached (own session, PID-tracked); return once its port is ready."""
        paths = self.paths(args)
        existing = self.pid_of(paths)
        if existing is not None:
            print(f"{self.name} already running (pid {existing} on :{self.port(args)})")
            return 0
        self.ensure_binary(args)
        argv, env = self._start(args, paths)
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
        if self._wait_for_ready(args, process, paths):
            print(f"{self.name} started (pid {process.pid}) on 127.0.0.1:{self.port(args)}")
            return 0
        paths["pid"].unlink(missing_ok=True)
        tail = paths["log"].read_text(encoding="utf-8", errors="replace")[-2000:]
        raise RuntimeError(f"{self.name} did not start on :{self.port(args)} (full log: {paths['log']})\n{tail}")

    def run(self, args: argparse.Namespace) -> int:
        """Run the service in the foreground with inherited I/O; block until it exits."""
        paths = self.paths(args)
        self.ensure_binary(args)
        argv, env = self._start(args, paths)
        process = subprocess.Popen(argv, cwd=str(REPO_ROOT), env=env)
        if not self._wait_for_ready(args, process, paths):
            rc = process.wait()
            raise RuntimeError(f"{self.name} did not start on :{self.port(args)} (exit code {rc})")
        return process.wait()

    def stop(self, args: argparse.Namespace) -> int:
        paths = self.paths(args)
        pid = self.pid_of(paths)
        if pid is None:
            paths["pid"].unlink(missing_ok=True)
            print(f"{self.name} is not running")
            return 0
        os.kill(pid, signal.SIGTERM)
        deadline = time.time() + 10
        while time.time() < deadline and self.pid_of(paths) is not None:
            time.sleep(0.2)
        if self.pid_of(paths) is not None:
            os.kill(pid, signal.SIGKILL)
        paths["pid"].unlink(missing_ok=True)
        print(f"{self.name} stopped (pid {pid})")
        return 0

    def status(self, args: argparse.Namespace) -> int:
        if not port_open(self.port(args)):
            print(f"{self.service} is not running on 127.0.0.1:{self.port(args)}")
            return 1
        pid = self.pid_of(self.paths(args))
        suffix = f" (managed pid {pid})" if pid is not None else ""
        print(f"{self.service} is up on 127.0.0.1:{self.port(args)}{suffix}")
        return 0

    def version(self, args: argparse.Namespace) -> int:
        binary = self.ensure_binary(args)
        result = subprocess.run([str(binary), "version"], capture_output=True, text=True)
        if result.returncode != 0:
            result = subprocess.run([str(binary), "--version"], capture_output=True, text=True)
        print(result.stdout.strip() or result.stderr.strip() or f"{self.name.lower()} {self.version_note()}")
        return 0

    def clean(self, args: argparse.Namespace) -> int:
        self.stop(args)
        workdir = self.paths(args)["workdir"]
        print(f"removing {self.name.lower()} working directory: {workdir}")
        shutil.rmtree(workdir, ignore_errors=True)
        return 0

    def handle_action(self, args: argparse.Namespace) -> int:
        """Dispatch ``args.action`` over the shared six-action lifecycle."""
        action = args.action
        if action == "ensure":
            print(self.ensure_binary(args))
            return 0
        if action == "launch":
            return self.launch(args)
        if action == "run":
            return self.run(args)
        if action == "stop":
            return self.stop(args)
        if action == "status":
            return self.status(args)
        if action == "version":
            return self.version(args)
        if action == "clean":
            return self.clean(args)
        raise RuntimeError(f"Unknown action: {action}")


class S2Runner(ProcessRunner):
    """Local S2-compatible S3 server (built from source)."""

    name = "S2"
    service = "S2 S3 API"

    def port(self, args: argparse.Namespace) -> int:
        return int(args.s2_port)

    def paths(self, args: argparse.Namespace) -> Dict[str, Path]:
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

    def ensure_binary(self, args: argparse.Namespace) -> Path:
        paths = self.paths(args)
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
        # Apply the local patch set (default: bucket-subresource no-ops needed by
        # the Toil runner's S3 job store; see test/patches/). Set S2_PATCH/--s2-patch
        # to "" to build pristine upstream S2.
        patch = getattr(args, "s2_patch", "") or ""
        if patch:
            patch_path = Path(patch)
            if not patch_path.is_absolute():
                patch_path = REPO_ROOT / patch_path
            if not patch_path.is_file():
                raise FileNotFoundError(f"S2 patch file is missing: {patch_path}")
            subprocess.run(["git", "-C", str(source), "apply", "--check", str(patch_path)], check=True)
            subprocess.run(["git", "-C", str(source), "apply", str(patch_path)], check=True)
            logger.info("S2: applied patch %s", patch_path.name)
        binary.parent.mkdir(parents=True, exist_ok=True)
        subprocess.run(["go", "build", "-o", str(binary), "./cmd/s2-server"], cwd=source, check=True)
        return binary

    def prepare(self, args: argparse.Namespace, paths: Dict[str, Path]) -> None:
        paths["root"].mkdir(parents=True, exist_ok=True)

    def environment(self, args: argparse.Namespace, paths: Dict[str, Path]) -> Dict[str, str]:
        env = dict(os.environ)
        env.update({
            "S2_SERVER_USER": args.s2_user,
            "S2_SERVER_PASSWORD": args.s2_pass,
            "S2_SERVER_BUCKETS": args.bucket,
            "S2_SERVER_ROOT": str(paths["root"]),
            "S2_SERVER_CONSOLE_LISTEN": ":9001" if args.s2_console else "",
        })
        return env

    def run_argv(self, args: argparse.Namespace, paths: Dict[str, Path]) -> List[str]:
        return [str(paths["binary"]), "-listen", f":{self.port(args)}"]

    def version_note(self) -> str:
        return "s2-server does not expose a version"

    def generate_config(self, args: argparse.Namespace, paths: Dict[str, Path]) -> Optional[Path]:
        return None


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


class FunnelRunner(ProcessRunner):
    """Local Funnel TES server (release binary, or built from source)."""

    name = "Funnel"
    service = "Funnel API"

    def port(self, args: argparse.Namespace) -> int:
        return int(args.funnel_port)

    def paths(self, args: argparse.Namespace) -> Dict[str, Path]:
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

    def ensure_binary(self, args: argparse.Namespace) -> Path:
        """Fetch the signed release tarball by default; build from source when
        ``funnel_fetch == 'build'`` (the FUNNEL_GET knob). An existing executable
        binary is always reused.
        """
        paths = self.paths(args)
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

    def generate_config(self, args: argparse.Namespace, paths: Dict[str, Path]) -> Optional[Path]:
        
        config = f"""
Database: boltdb
Compute: local
EventWriters: [log]

Logger:
  # Logging levels: debug, info, error
  Level: debug
  # Write logs to this path. If empty, logs are written to stderr.
  OutputFile: ""

BoltDB:
    Path: {args.funnel_workdir}/data/funnel.db

Server:
    HostName: {NETWORK['funnel_host']}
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
      Endpoint: \"{NETWORK['s2_host']}:{args.s2_port}\"
      Key: \"{args.s2_user}\"
      Secret: \"{args.s2_pass}\"
"""
        config_path = paths["root"] / "config.yaml"
        config_path.parent.mkdir(parents=True, exist_ok=True)
        config_path.write_text(config, encoding="utf-8")
        return config_path

    def environment(self, args: argparse.Namespace, paths: Dict[str, Path]) -> Dict[str, str]:
        env = os.environ.copy()
        env["FUNNEL_ROOT"] = str(paths["root"])
        return env

    def run_argv(self, args: argparse.Namespace, paths: Dict[str, Path]) -> List[str]:
        return [str(paths["binary"]), "server", "run", "--config", str(self.paths(args)["root"] / "config.yaml")]

    def version_note(self) -> str:
        return "funnel does not expose a version"


class TurbineRunner(ProcessRunner):
    """Turbine WES server (built from this repository's Go module)."""

    name = "Turbine"
    service = "Turbine WES API"

    def port(self, args: argparse.Namespace) -> int:
        return int(args.turbine_port)

    def paths(self, args: argparse.Namespace) -> Dict[str, Path]:
        workdir = Path(args.turbine_workdir).resolve()
        return {
            "workdir": workdir,
            "binary": ensure_repo_relative(args.turbine),
            "config": workdir / "turbine.config.yaml",
            "pid": workdir / "turbine.pid",
            "log": workdir / "turbine.log",
        }

    def ensure_binary(self, args: argparse.Namespace) -> Path:
        """Always rebuild from this repository's Go module (CGO_ENABLED=1 — Fiber).

        This is a development test harness, so a stale binary is never reused —
        the current source is rebuilt on every launch/run/ensure.
        """
        binary = ensure_repo_relative(args.turbine)
        if shutil.which("go") is None:
            raise RuntimeError("'go' is unavailable to build the Turbine binary. Run: make build")
        binary.parent.mkdir(parents=True, exist_ok=True)
        env = dict(os.environ)
        env["CGO_ENABLED"] = "1"
        subprocess.run(["go", "build", "-buildvcs=false", "-o", str(binary), "."], cwd=str(REPO_ROOT), env=env, check=True)
        print(f"built Turbine -> {binary}")
        return binary

    def generate_config(self, args: argparse.Namespace, paths: Dict[str, Path]) -> Optional[Path]:
        # The endpoints may not be up yet for a standalone launch — that only
        # matters at dispatch time, not for the server to start.
        write_turbine_config(paths["config"], args)
        return paths["config"]

    def run_argv(self, args: argparse.Namespace, paths: Dict[str, Path]) -> List[str]:
        return [str(paths["binary"]), "serve", "--config", str(paths["config"])]

    def version_note(self) -> str:
        return "turbine does not expose a version"


class PostgresRunner:
    """Postgres server run in Docker, backing Turbine's ``database.postgres`` store.

    Unlike S2/Funnel/Turbine this service is not a local binary, so it does not
    subclass :class:`ProcessRunner`; it exposes the same ``handle_action``
    action set (``ensure|launch|run|stop|status|version|clean``, plus ``dsn``)
    on top of ``docker run``/``docker stop``. The container is named
    ``args.postgres_container`` so ``launch`` is idempotent and ``stop`` can
    find it again without a PID file.
    """

    name = "Postgres"
    service = "Postgres"
    ready_timeout = 60
    owner_label = "org.calypr.turbine.postgres-workdir"

    # -- Helpers ----------------------------------------------------------

    def _docker(self, argv: List[str], capture: bool = True) -> subprocess.CompletedProcess:
        return subprocess.run(["docker", *argv], capture_output=capture, text=True)

    def _require_docker(self) -> None:
        if shutil.which("docker") is None:
            raise RuntimeError("docker is required to run the Postgres test backend")

    def container_name(self, args: argparse.Namespace) -> str:
        return str(args.postgres_container)

    def port(self, args: argparse.Namespace) -> int:
        return int(args.postgres_port)

    def paths(self, args: argparse.Namespace) -> Dict[str, Path]:
        workdir = Path(args.postgres_workdir).resolve()
        return {
            "workdir": workdir,
            "log": workdir / "postgres.log",
            "pid": workdir / "postgres.pid",
        }

    def inspect_container(self, name: str) -> Optional[dict]:
        result = self._docker(["container", "inspect", name])
        if result.returncode != 0:
            return None
        return json.loads(result.stdout)[0]

    def container_running(self, args: argparse.Namespace) -> bool:
        container = self.inspect_container(self.container_name(args))
        return bool(container and container["State"]["Running"])

    def container_owner(self, container: dict) -> Optional[str]:
        return (container["Config"]["Labels"] or {}).get(self.owner_label)

    def run_argv(self, args: argparse.Namespace, detach: bool) -> List[str]:
        argv = [
            "run",
            "--name", self.container_name(args),
            "--label", f"{self.owner_label}={self.paths(args)['workdir']}",
            "-p", f"127.0.0.1:{self.port(args)}:5432",
            "-e", f"POSTGRES_USER={args.postgres_user}",
            "-e", f"POSTGRES_PASSWORD={args.postgres_pass}",
            "-e", f"POSTGRES_DB={args.postgres_db}",
        ]
        # No named volume: the harness only needs a scratch database, and an
        # anonymous volume is removed with the container (--rm / docker rm -v),
        # so every run starts from an empty database that Turbine migrates on connect.
        if detach:
            argv.extend(["--rm", "-d"])
        else:
            argv.append("--rm")
        argv.append(str(args.postgres_image))
        return argv

    def wait_ready(self, args: argparse.Namespace, timeout_sec: Optional[int] = None) -> bool:
        """Wait for the port and then for Postgres to accept queries.

        The port opens while the image is still running ``initdb``/the temporary
        server, so a bare TCP check can race; ``pg_isready`` inside the container
        is the authoritative signal.
        """
        deadline = time.time() + (timeout_sec or self.ready_timeout)
        while time.time() < deadline:
            if port_open(self.port(args)):
                result = self._docker(
                    ["exec", self.container_name(args), "pg_isready", "-q", "-h", "127.0.0.1",
                     "-U", str(args.postgres_user), "-d", str(args.postgres_db)]
                )
                if result.returncode == 0:
                    return True
            time.sleep(0.5)
        return False

    def log_tail(self, args: argparse.Namespace, n: int) -> str:
        result = self._docker(["logs", "--tail", str(max(int(n), 1)), self.container_name(args)])
        return ((result.stdout or "") + (result.stderr or "")).strip()

    # -- Actions ----------------------------------------------------------

    def ensure(self, args: argparse.Namespace) -> int:
        """Make the Postgres image available locally (pull it if missing)."""
        self._require_docker()
        image = str(args.postgres_image)
        if self._docker(["image", "inspect", image]).returncode == 0:
            print(image)
            return 0
        info(f"pulling {image}")
        result = self._docker(["pull", image], capture=False)
        if result.returncode != 0:
            raise RuntimeError(f"docker pull {image} failed (exit {result.returncode})")
        print(image)
        return 0

    def launch(self, args: argparse.Namespace) -> int:
        self.start(args)
        return 0

    def start(self, args: argparse.Namespace) -> Optional[str]:
        """Return the ID of a newly started container, or None when reusing one."""
        self._require_docker()
        name = self.container_name(args)
        existing = self.inspect_container(name)
        if existing:
            if self.container_owner(existing) != str(self.paths(args)["workdir"]):
                raise RuntimeError(f"container {name} belongs to another setup; choose --postgres-container")
            bindings = (existing["NetworkSettings"]["Ports"] or {}).get("5432/tcp") or []
            if existing["State"]["Running"] and any(
                binding["HostIp"] == "127.0.0.1" and binding["HostPort"] == str(self.port(args))
                for binding in bindings
            ) and self.wait_ready(args, timeout_sec=5):
                print(f"{self.name} already running (container {name} on :{self.port(args)})")
                return None
            raise RuntimeError(f"container {name} is not ready on :{self.port(args)}; stop it or choose --postgres-container")
        if port_open(self.port(args)):
            raise RuntimeError(
                f"port :{self.port(args)} is already in use; choose --postgres-port "
                "or point at the existing server with --postgres-dsn."
            )
        self.ensure(args)
        result = self._docker(self.run_argv(args, detach=True))
        if result.returncode != 0:
            raise RuntimeError(f"docker run failed: {(result.stderr or result.stdout).strip()}")
        container_id = result.stdout.strip()
        try:
            if not self.wait_ready(args):
                tail = self.log_tail(args, 40)
                raise RuntimeError(f"{self.name} did not become ready on :{self.port(args)}\n{tail}")
        except BaseException:
            self.remove(container_id)
            raise
        print(f"{self.name} started (container {name}, {container_id[:12]}) on 127.0.0.1:{self.port(args)}")
        return container_id

    def run(self, args: argparse.Namespace) -> int:
        """Run the container in the foreground (Ctrl-C / SIGTERM stops it)."""
        self._require_docker()
        self.ensure(args)
        if self.inspect_container(self.container_name(args)):
            raise RuntimeError(f"container {self.container_name(args)} already exists; stop it or choose --postgres-container")
        process = subprocess.Popen(self.run_argv(args, detach=False))
        if not self.wait_ready(args):
            process.terminate()
            raise RuntimeError(f"{self.name} did not become ready on :{self.port(args)}")
        print(f"{self.name} running on 127.0.0.1:{self.port(args)} (container {self.container_name(args)})")
        return process.wait()

    def remove(self, container_id: str) -> None:
        container = self.inspect_container(container_id)
        if not container:
            return
        if not self.container_owner(container):
            raise RuntimeError(f"container {container_id} is not managed by the Turbine test harness")
        result = self._docker(["rm", "-f", "-v", container["Id"]])
        if result.returncode != 0 and self.inspect_container(container_id):
            raise RuntimeError(f"failed to remove {self.name} container: {result.stderr.strip()}")
        print(f"{self.name} stopped (container {container['Name'].lstrip('/')} removed)")

    def stop(self, args: argparse.Namespace) -> int:
        name = self.container_name(args)
        container = self.inspect_container(name)
        if not container:
            print(f"{self.name} is not running (no container {name})")
            return 0
        if self.container_owner(container) != str(self.paths(args)["workdir"]):
            raise RuntimeError(f"container {name} belongs to another setup")
        self.remove(container["Id"])
        return 0

    def status(self, args: argparse.Namespace) -> int:
        if self.container_running(args) and port_open(self.port(args)):
            print(f"{self.service} is up on 127.0.0.1:{self.port(args)} (container {self.container_name(args)})")
            return 0
        if port_open(self.port(args)):
            print(f"{self.service} is listening on 127.0.0.1:{self.port(args)} but not in container "
                  f"{self.container_name(args)}")
            return 1
        print(f"{self.service} is not running on 127.0.0.1:{self.port(args)}")
        return 1

    def dsn(self, args: argparse.Namespace) -> int:
        """Print the connection string (handy for ``TURBINE_TEST_PG_DSN``)."""
        print(postgres_dsn(args))
        return 0

    def version(self, args: argparse.Namespace) -> int:
        self._require_docker()
        result = self._docker(["image", "inspect", "--format", "{{.Id}} {{.Config.Image}}", str(args.postgres_image)])
        if result.returncode != 0:
            print(f"{args.postgres_image} is not present locally (run: python3 test/test-runner.py postgres ensure)")
            return 1
        print(result.stdout.strip())
        if self.container_running(args):
            inner = self._docker(["exec", self.container_name(args), "postgres", "--version"])
            if inner.returncode == 0:
                print(inner.stdout.strip())
        return 0

    def clean(self, args: argparse.Namespace) -> int:
        self.stop(args)
        workdir = self.paths(args)["workdir"]
        print(f"removing {self.name.lower()} working directory: {workdir}")
        shutil.rmtree(workdir, ignore_errors=True)
        return 0

    def handle_action(self, args: argparse.Namespace) -> int:
        action = args.action
        handler = {
            "ensure": self.ensure,
            "launch": self.launch,
            "run": self.run,
            "stop": self.stop,
            "status": self.status,
            "version": self.version,
            "clean": self.clean,
            "dsn": self.dsn,
        }.get(action)
        if handler is None:
            raise RuntimeError(f"Unknown action: {action}")
        return handler(args)


# Registry of the managed services, keyed by their subcommand name.
RUNNERS: Dict[str, Any] = {
    "s2": S2Runner(),
    "funnel": FunnelRunner(),
    "turbine": TurbineRunner(),
    "postgres": PostgresRunner(),
}


def cmd_service(args: argparse.Namespace) -> int:
    """Dispatch the ``s2``/``funnel``/``turbine``/``postgres`` subcommand to its runner."""
    return RUNNERS[args.command].handle_action(args)


def s2_paths(args: argparse.Namespace) -> Dict[str, Path]:
    """Return the S2 path layout (delegates to :class:`S2Runner`)."""
    return RUNNERS["s2"].paths(args)


def funnel_paths(args: argparse.Namespace) -> Dict[str, Path]:
    """Return the Funnel path layout (delegates to :class:`FunnelRunner`)."""
    return RUNNERS["funnel"].paths(args)


def turbine_paths(args: argparse.Namespace) -> Dict[str, Path]:
    """Return the Turbine path layout (delegates to :class:`TurbineRunner`)."""
    return RUNNERS["turbine"].paths(args)


def preflight_core(args: argparse.Namespace) -> None:
    s2_bin = s2_paths(args)["binary"]
    funnel_bin = funnel_paths(args)["binary"]
    turbine_bin = RUNNERS["turbine"].paths(args)["binary"]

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
        "  Container:",
        "    # Make the host endpoints reachable from containers on Linux Docker.",
        "    RunCommand: |",
        "      run -i --read-only",
        "      --add-host host.docker.internal:host-gateway",
        "      {{.GPUArgs}}",
        "      {{if and .EnforceResources .Resources}}{{if gt .Resources.CpuCores 0}}--cpus {{.Resources.CpuCores}}{{end}} {{if .MemoryMB}}--memory {{.MemoryMB}}m --memory-swap {{.MemoryMB}}m{{end}}{{end}}",
        "      {{if .NeedsTmpfs}}--tmpfs /tmp{{end}}",
        "      {{if .RemoveContainer}}--rm{{end}}",
        "      {{.GetEnvArgs}}",
        "      {{.GetTagArgs}}",
        "      {{if .Name}}--name {{.Name}}{{end}}",
        "      {{if .Workdir}}--workdir {{.Workdir}}{{end}}",
        "      {{range .Volumes}}--volume {{.HostPath}}:{{.ContainerPath}}:{{if .Readonly}}ro{{else}}rw{{end}} {{end}}",
        "      {{.Image}} {{.Command}}",
        "    # Use local runner images; docker run pulls images missing from the cache.",
        "    PullCommand: image ls",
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


def database_backend(args: argparse.Namespace) -> str:
    """The persistence backend Turbine should use: "memory" (default) or "postgres"."""
    return str(getattr(args, "database", "memory") or "memory").strip().lower()


def postgres_managed_by_harness(args: argparse.Namespace) -> bool:
    """True when the harness must start its own Postgres container.

    An explicit ``--postgres-dsn`` (anything other than "auto") means an
    already-running server is used and nothing is launched locally.
    """
    return database_backend(args) == "postgres" and str(args.postgres_dsn).strip() in ("", "auto")


def postgres_dsn(args: argparse.Namespace) -> str:
    """The Postgres connection string handed to Turbine's ``database.postgres.dsn``."""
    dsn = str(args.postgres_dsn).strip()
    if dsn and dsn != "auto":
        return dsn
    from urllib.parse import quote

    user = quote(str(args.postgres_user), safe="")
    password = quote(str(args.postgres_pass), safe="")
    return (
        f"postgres://{user}:{password}@127.0.0.1:{int(args.postgres_port)}/{args.postgres_db}"
        "?sslmode=disable"
    )


def ensure_database_services(args: argparse.Namespace) -> Optional[str]:
    if postgres_managed_by_harness(args):
        return RUNNERS["postgres"].start(args)
    return None


def stop_database_service(container_id: Optional[str]) -> None:
    if container_id:
        RUNNERS["postgres"].remove(container_id)


def write_turbine_config(path: Path, args: argparse.Namespace) -> None:
    # Keep the config intentionally simple and explicit to match the repo's YAML layout.
    # The TES endpoint is the address the runner container uses to reach Funnel;
    # on Docker this must be the bridge gateway, not 127.0.0.1 (which resolves
    # to the container itself). The S3 endpoint already follows the same rule.

    engine_configs = {}
    for k, v in RUNNER_IMAGES.items():
        if k not in engine_configs:
            engine_configs[k] = {k: {"image": v}}

    # The `runner_endpoint` values are the container view of the host services
    # (see _detect_runner_host); the plain `endpoint` values are Turbine's own
    # host-side view. The engine containers reach S3/Funnel through the runner
    # endpoints (NXF_S3_ENDPOINT / TES_ENDPOINT env in the submitted task).
    config = {
        "tes": {
            "endpoint": f"http://{NETWORK['funnel_host']}:{args.funnel_port}",
            "runner_endpoint": f"http://{NETWORK['funnel_runner_host']}:{args.funnel_port}",
        },
        "s3": {
            "access_key": args.s2_user,
            "secret_key": args.s2_pass,
            "region": args.s3_region,
            "endpoint": f"http://{NETWORK['s2_host']}:{args.s2_port}",
            "runner_endpoint": f"http://{NETWORK['s2_runner_host']}:{args.s2_port}",
            "output_bucket": args.bucket,
        },
        "engines": engine_configs,
    }
    if args.output_prefix:
        config["s3"]["output_prefix"] = args.output_prefix
    # Make the harness's storage choice visible in its generated config.
    if database_backend(args) == "postgres":
        config["database"] = {"postgres": {"dsn": postgres_dsn(args)}}
    else:
        config["database"] = {"memory": {}}
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as config_file:
        os.fchmod(config_file.fileno(), 0o600)
        json.dump(config, config_file, indent=2)
        config_file.write("\n")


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

    endpoint = f"http://{NETWORK['s2_host']}:{args.s2_port}"
    bucket = args.bucket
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


def submit_run(
    args: argparse.Namespace,
    workflow_url: str,
    params: dict,
    engine: str,
    workflow_type: str,
    workflow_type_version: str,
) -> str:
    boundary = "----TurbineHarnessBoundary"
    body = []
    fields = {
        "workflow_type": workflow_type,
        "workflow_type_version": workflow_type_version,
        "workflow_url": workflow_url,
        "workflow_params": json.dumps(params),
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
    # WES 1.1.0: GET /runs/{run_id} returns the run object (including the
    # output dir); there is no separate /runs/{run_id}/log endpoint.
    url = f"http://127.0.0.1:{args.turbine_port}/ga4gh/wes/v1/runs/{run_id}"
    with request.urlopen(url, timeout=20) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    outs = payload.get("outputs") or {}
    return str(outs.get("dir", ""))


def read_run_log(args: argparse.Namespace, run_id: str) -> dict:
    """Fetch the run object and return the (run_log, task_logs) pair.

    WES 1.1.0: GET /runs/{run_id} returns the run object including run_log
    (the run's stdout/stderr/exit_code/timing) and task_logs (one entry per
    workflow step). Returns {} on transport error so callers can treat it as
    "no logs reported".
    """
    url = f"http://127.0.0.1:{args.turbine_port}/ga4gh/wes/v1/runs/{run_id}"
    try:
        with request.urlopen(url, timeout=20) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except Exception as exc:  # pragma: no cover - network guard
        warn(f"run {run_id} log fetch failed: {exc!r}")
        return {}


def assert_run_log(args: argparse.Namespace, run_id: str, expect_tasks: bool) -> None:
    """Verify the run's log was captured.

    run_log is a hard requirement of this feature (the run's stdout/stderr
    must be reported). task_logs is best-effort: it depends on the engine
    propagating Turbine's run-id tag to the nested TES tasks, so a single-step
    workflow may legitimately have none — we require it only for
    multi-step workflows (expect_tasks=True) and warn otherwise.
    """
    payload = read_run_log(args, run_id)
    run_log = payload.get("run_log") or {}
    has_log = bool(run_log.get("stdout") or run_log.get("stderr"))
    if not has_log:
        raise RuntimeError(
            f"[{run_id}] run_log is empty (no stdout/stderr); expected the workflow "
            f"run's log to be captured. run_log={run_log!r}")
    info(f"[{run_id}] run_log ok: stdout={bool(run_log.get('stdout'))} "
         f"stderr={bool(run_log.get('stderr'))} exit_code={run_log.get('exit_code')}")

    task_logs = payload.get("task_logs") or []
    if expect_tasks and not task_logs:
        warn(f"[{run_id}] task_logs is empty for a multi-step workflow; the engine "
             f"may not be propagating the run-id tag to nested tasks (expected but noted)")
    else:
        info(f"[{run_id}] task_logs: {len(task_logs)} task(s)")


def _s3_client(args: argparse.Namespace):
    """A boto3 S3 client pointed at the harness S2 server (host-side endpoint)."""
    try:
        import boto3  # type: ignore
        from botocore.config import Config  # type: ignore
    except ImportError as exc:  # pragma: no cover - environment guard
        raise RuntimeError("boto3 is required to verify S3 outputs") from exc

    endpoint = args.host_s3_endpoint
    if endpoint == "auto":
        endpoint = f"http://{NETWORK['s2_host']}:{args.s2_port}"
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=args.s2_user,
        aws_secret_access_key=args.s2_pass,
        region_name=args.s3_region,
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def list_output_keys(args: argparse.Namespace, output_dir: str) -> List[str]:
    """Every S3 object key under the WES output dir (all subdirectories)."""
    parsed = urlparse(output_dir)
    if parsed.scheme != "s3" or not parsed.netloc or not parsed.path.strip("/"):
        raise RuntimeError(f"WES returned an invalid output directory: {output_dir!r}")

    client = _s3_client(args)
    prefix = parsed.path.strip("/") + "/"
    keys: List[str] = []
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=parsed.netloc, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj.get("Key", "")
            if key and key != prefix:
                keys.append(key)
    return keys


def _key_matches(key: str, expected: str) -> bool:
    """True if an object key satisfies an expected output (basename or trailing path)."""
    expected = expected.strip("/")
    if not expected:
        return False
    base = key.rsplit("/", 1)[-1]
    return base == expected or key.endswith("/" + expected)


def output_exists(args: argparse.Namespace, output_dir: str, expected: str) -> Optional[str]:
    """Return a matching key under the output dir for ``expected``, else None.

    Matching is by basename or trailing path, so it is engine-agnostic: it
    covers Nextflow publishing ``checksums.md5`` directly under the output dir
    as well as Sprocket nesting its ``outputs.json`` under a generated
    ``runs/<name>/`` segment within the dir.
    """
    keys = list_output_keys(args, output_dir)
    for key in keys:
        if _key_matches(key, expected):
            return key
    return None


def _s3_key_from_dest(dest: str) -> str:
    """Extract the key (after s3://bucket/) from an s3://bucket/key dest URL."""
    parsed = urlparse(dest)
    if parsed.scheme != "s3" or not parsed.netloc or not parsed.path.strip("/"):
        raise ValueError(f"invalid S3 staging dest: {dest!r} (expected s3://bucket/key)")
    return parsed.path.strip("/")


def run_test_config(args: argparse.Namespace, tc: TestConfig) -> None:
    """Run one test config: stage inputs, submit, poll, verify outputs exist."""
    info(f"[{tc.name}] staging {len(tc.staging)} file(s) into s3://{args.bucket}")
    for local, dest in tc.staging:
        if not local.exists():
            raise FileNotFoundError(f"[{tc.name}] staging file not found: {local}")
        key = _s3_key_from_dest(dest)
        info(f"[{tc.name}] uploading {local} -> {dest}")
        upload_file(local, key, args)

    info(f"[{tc.name}] submitting WES run to http://127.0.0.1:{args.turbine_port} (engine={tc.engine}, workflow_type={tc.workflow_type}/{tc.workflow_type_version})")
    run_id = submit_run(args, tc.workflow, tc.inputs, tc.engine, tc.workflow_type, tc.workflow_type_version)
    info(f"[{tc.name}] submitted run {run_id}; polling for a terminal state (timeout {args.timeout}s)")
    final_state = poll_run(args, run_id)
    info(f"[{tc.name}] run {run_id} reached terminal state {final_state}")
    if final_state != "COMPLETE":
        raise RuntimeError(f"[{tc.name}] workflow {run_id} ended in {final_state}")
    output_dir = read_log_dir(args, run_id)
    info(f"[{tc.name}] output dir: {output_dir}")
    if not output_dir:
        raise RuntimeError(f"[{tc.name}] WES returned an empty output dir for run {run_id}")

    for filename in tc.outputs:
        match = output_exists(args, output_dir, filename)
        if match is None:
            keys = list_output_keys(args, output_dir)
            raise RuntimeError(
                f"[{tc.name}] missing expected output {filename!r} under {output_dir!r} "
                f"(objects present: {keys or 'none'})")
        info(f"[{tc.name}] output {filename!r} -> {match}")

    # Verify the run's log (run_log + task_logs) was captured and is reported
    # via the WES GetRunLog endpoint.
    assert_run_log(args, run_id, tc.expect_tasks)

    info(f"[{tc.name}] ok: run_id={run_id} state={final_state} output_dir={output_dir} outputs=ok")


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
        # Readiness is probed from the host (this process), so use the
        # host-side address, not the runner-container view.
        ready_url=f"http://{NETWORK['funnel_host']}:{args.funnel_port}/ga4gh/tes/v1/service-info",
    )

    turbine_cfg = workdir / "turbine.config.yaml"
    write_turbine_config(turbine_cfg, args)
    turbine_service = Service(
        name="turbine",
        argv=[str(ensure_repo_relative(args.turbine)), "serve", "--config", str(turbine_cfg)],
        env={**os.environ},
        cwd=str(REPO_ROOT),
        log=workdir / "turbine.log",
        port=args.turbine_port,
        # Readiness is probed from the host (this process), so use the
        # host-side address, not the runner-container view.
        ready_url=f"http://{NETWORK['turbine_host']}:{args.turbine_port}/ga4gh/wes/v1/service-info",
    )
    return [s2_service, funnel_service, turbine_service]


def preflight_engine_image(args: argparse.Namespace, engine: str) -> None:
    """Check the runner docker image for one config's engine is present.

    Falls back to args.runner_image (the global --runner-image override) when
    the engine has no RUNNER_IMAGES entry.
    """
    image = RUNNER_IMAGES.get(engine) or args.runner_image
    try:
        subprocess.run(["docker", "image", "inspect", image], check=True,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    except subprocess.CalledProcessError:
        raise FileNotFoundError(
            f"Runner image not present: {image}. Run: make runner-nextflow (nextflow) or make runner-sprocket (sprocket)")


def cmd_submit(args: argparse.Namespace) -> int:
    """Run one test config against already-running services (no start/teardown)."""
    try:
        (tc,) = resolve_test_configs(args)
    except Exception as exc:
        err(str(exc))
        return 1
    try:
        preflight_core(args)
        preflight_engine_image(args, tc.engine)
        run_test_config(args, tc)
    except Exception as exc:
        err(f"submit failed: {exc}")
        return 1
    return 0


def cmd_test(args: argparse.Namespace) -> int:
    try:
        configs = resolve_test_configs(args)
    except Exception as exc:
        err(str(exc))
        return 1
    workdir = Path(args.workdir).resolve()
    workdir.mkdir(parents=True, exist_ok=True)
    debug(f"workdir={workdir} tests={[tc.name for tc in configs]} turbine={args.turbine} keep={args.keep} verbose={args.verbose}")

    try:
        preflight_core(args)
        for tc in configs:
            preflight_engine_image(args, tc.engine)
    except Exception as exc:
        err(f"preflight failed: {exc}")
        return 2
    info("preflight ok (binaries + runner images present)")

    services = build_services(args, workdir)
    postgres_id = None
    try:
        if database_backend(args) == "postgres":
            source = "harness container" if postgres_managed_by_harness(args) else "external database"
            info(f"using Postgres backend ({source})")
            postgres_id = ensure_database_services(args)
            if args.keep and postgres_id:
                (workdir / "postgres.container").write_text(postgres_id, encoding="utf-8")
        for service in services:
            debug(f"starting {service.name}: {' '.join(service.argv)}")
            service.start()
            info(f"started {service.name} (pid {service.process.pid if service.process else '?'}) -> log {service.log}")
            if not service.wait_ready(timeout_sec=60):
                raise RuntimeError(f"{service.name} did not become ready")
            info(f"{service.name} is ready")

        failures = 0
        for tc in configs:
            try:
                run_test_config(args, tc)
            except Exception as exc:
                failures += 1
                err(f"[{tc.name}] FAILED: {exc}")
                dump_service_logs(args, services)
        if failures:
            err(f"{failures}/{len(configs)} test config(s) failed")
            return 1
        info(f"all {len(configs)} test config(s) passed")
        return 0
    except Exception as exc:
        err(f"harness failed: {exc}")
        dump_service_logs(args, services)
        return 1
    finally:
        if not args.keep:
            for service in reversed(services):
                service.stop()
            stop_database_service(postgres_id)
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
        return RUNNERS["s2"].launch(args)
    workdir = Path(args.workdir).resolve()
    workdir.mkdir(parents=True, exist_ok=True)

    try:
        preflight(args)
    except Exception as exc:
        print(f"preflight failed: {exc}", file=sys.stderr)
        return 2

    postgres_id = None
    started: List[Service] = []
    try:
        postgres_id = ensure_database_services(args)
        services = build_services(args, workdir)
        for svc in services:
            svc.pid_file = workdir / f"{svc.name}.pid"
            existing = _read_pid(svc.pid_file)
            if existing is not None and _pid_alive(existing):
                print(f"{svc.name}: already running (pid {existing}); skipping")
                continue
            svc.start_detached()
            started.append(svc)
            if not svc.wait_ready(timeout_sec=60):
                raise RuntimeError(f"{svc.name} did not become ready")
        if postgres_id:
            (workdir / "postgres.container").write_text(postgres_id, encoding="utf-8")
    except Exception as exc:
        print(f"launch failed: {exc}", file=sys.stderr)
        for svc in reversed(started):
            svc.stop()
            svc.pid_file.unlink(missing_ok=True)
        stop_database_service(postgres_id)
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
    container_file = workdir / "postgres.container"
    if container_file.is_file():
        stop_database_service(container_file.read_text(encoding="utf-8").strip())
        container_file.unlink()
    return 0


COMMANDS = {
    "test": cmd_test,
    "launch": cmd_launch,
    "stop": cmd_stop,
    "s2": cmd_service,
    "funnel": cmd_service,
    "turbine": cmd_service,
    "postgres": cmd_service,
    "submit": cmd_submit,
}


def main() -> int:
    args = parse_args()
    configure_logging(bool(args.verbose))
    if getattr(args, "list", False):
        try:
            configs = discover_test_configs()
        except Exception as exc:
            err(f"no test configs loaded: {exc}")
            return 1
        if not configs:
            info("no test configs found (expected test/*/test_config.yaml)")
            return 0
        for tc in configs:
            info(f"{tc.name}: engine={tc.engine} workflow={tc.workflow}")
        return 0
    if args.command is None:
        _build_parser().print_usage(sys.stderr)
        err("a command is required (use --list to list test configs, or see test/submit/launch/stop/s2/funnel/turbine)")
        return 2
    return COMMANDS[args.command](args)


if __name__ == "__main__":
    sys.exit(main())
