"""Multi-port HttpArena launcher for the Vertebra gRPC protobuf entry."""

import os
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Final

__all__ = ("build_server_specs", "main")

_DEFAULT_CERT_PATH: Final[str] = "/certs/server.crt"
_DEFAULT_KEY_PATH: Final[str] = "/certs/server.key"
_H2C_PORT: Final[int] = 8080
_TLS_PORT: Final[int] = 8443
_SHUTDOWN_GRACE_SECONDS: Final[float] = 5.0


def _resolve_vtb_prefix() -> list[str]:
    """Return the command prefix used to invoke ``vtb``."""
    vtb_bin = shutil.which("vtb")
    if vtb_bin:
        return [vtb_bin]
    return [sys.executable, "-c", "import sys; from vertebra import main_cli; sys.exit(main_cli())"]


def _first_non_empty_env(*names: str) -> str | None:
    """Return the first stripped non-empty environment value among ``names``."""
    for name in names:
        raw = os.environ.get(name, "").strip()
        if raw:
            return raw
    return None


def _resolve_workers() -> int:
    """Resolve worker process count from ``WORKERS``, ``VERTEBRA_WORKERS``, or CPU count."""
    raw = _first_non_empty_env("WORKERS", "VERTEBRA_WORKERS")
    if raw is not None:
        try:
            return max(1, int(raw))
        except ValueError:
            pass
    return max(1, os.cpu_count() or 1)


def build_server_specs(
    *,
    workers: int | None = None,
    cert_path: str = _DEFAULT_CERT_PATH,
    key_path: str = _DEFAULT_KEY_PATH,
) -> list[tuple[list[str], dict[str, str]]]:
    """Build ``(argv, env_overrides)`` tuples for h2c (:8080) and optional TLS (:8443)."""
    prefix = _resolve_vtb_prefix()
    worker_count = _resolve_workers() if workers is None else max(1, workers)
    base_args = [
        *prefix,
        "run",
        "app:app",
        "--host",
        "0.0.0.0",
        "--workers",
        str(worker_count),
        "--no-access-log",
        "--no-banner",
    ]
    specs: list[tuple[list[str], dict[str, str]]] = [
        ([*base_args, "--port", str(_H2C_PORT)], {"VERTEBRA_H2C": "1"}),
    ]
    if Path(cert_path).is_file() and Path(key_path).is_file():
        specs.append(
            (
                [
                    *base_args,
                    "--port",
                    str(_TLS_PORT),
                    "--tls-cert",
                    cert_path,
                    "--tls-key",
                    key_path,
                ],
                {},
            )
        )
    return specs


def main() -> int:
    """Spawn gRPC server processes and forward termination signals."""
    cert_path = _first_non_empty_env("TLS_CERT_FILE", "TLS_CERT_PATH") or _DEFAULT_CERT_PATH
    key_path = _first_non_empty_env("TLS_KEY_FILE", "TLS_KEY_PATH") or _DEFAULT_KEY_PATH
    specs = build_server_specs(cert_path=cert_path, key_path=key_path)
    app_dir = str(Path(__file__).resolve().parent)
    base_env = dict(os.environ)
    base_env["PYTHONPATH"] = f"{app_dir}{os.pathsep}{base_env['PYTHONPATH']}" if base_env.get("PYTHONPATH") else app_dir

    processes: list[subprocess.Popen[bytes]] = []
    shutting_down = False

    def _terminate_all(_signum: int, _frame: object) -> None:
        nonlocal shutting_down
        shutting_down = True
        for proc in processes:
            if proc.poll() is None:
                proc.terminate()

    signal.signal(signal.SIGTERM, _terminate_all)
    signal.signal(signal.SIGINT, _terminate_all)

    processes.extend(
        subprocess.Popen(cmd, cwd=app_dir, env={**base_env, **env_overrides}) for cmd, env_overrides in specs
    )

    exit_code = 0
    try:
        while processes and not shutting_down:
            for proc in list(processes):
                try:
                    ret = proc.wait(timeout=0.5)
                except subprocess.TimeoutExpired:
                    continue
                processes.remove(proc)
                if not shutting_down:
                    exit_code = ret if ret != 0 else 1
                    _terminate_all(signal.SIGTERM, None)
                    break
    except KeyboardInterrupt:
        _terminate_all(signal.SIGINT, None)
    finally:
        for proc in processes:
            if proc.poll() is None:
                proc.terminate()
        deadline = time.monotonic() + _SHUTDOWN_GRACE_SECONDS
        for proc in processes:
            if proc.poll() is not None:
                continue
            remaining = max(0.05, deadline - time.monotonic())
            try:
                proc.wait(timeout=remaining)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
