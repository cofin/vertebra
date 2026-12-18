"""Multi-port HttpArena launcher for the raw ASGI Vertebra engine entry."""

import os
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Final

__all__ = ("build_server_commands", "main")

_DEFAULT_CERT_PATH: Final[str] = "/certs/server.crt"
_DEFAULT_KEY_PATH: Final[str] = "/certs/server.key"
_HTTP_PORT: Final[int] = 8080
_HTTPS_PORT: Final[int] = 8081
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


def build_server_commands(
    *,
    workers: int | None = None,
    cert_path: str = _DEFAULT_CERT_PATH,
    key_path: str = _DEFAULT_KEY_PATH,
) -> list[list[str]]:
    """Build ``vtb run`` commands for HTTP/1.1 (:8080) and optional TLS (:8081)."""
    prefix = _resolve_vtb_prefix()
    worker_count = _resolve_workers() if workers is None else max(1, workers)
    base_args = [
        *prefix,
        "run",
        "app:app",
        "--asgi",
        "--host",
        "0.0.0.0",
        "--workers",
        str(worker_count),
        "--no-access-log",
        "--no-banner",
    ]
    commands: list[list[str]] = [[*base_args, "--port", str(_HTTP_PORT)]]
    if Path(cert_path).is_file() and Path(key_path).is_file():
        commands.append(
            [
                *base_args,
                "--port",
                str(_HTTPS_PORT),
                "--tls-cert",
                cert_path,
                "--tls-key",
                key_path,
            ]
        )
    return commands


def main() -> int:
    """Spawn ASGI server processes and forward termination signals."""
    cert_path = _first_non_empty_env("TLS_CERT_FILE", "TLS_CERT_PATH") or _DEFAULT_CERT_PATH
    key_path = _first_non_empty_env("TLS_KEY_FILE", "TLS_KEY_PATH") or _DEFAULT_KEY_PATH
    commands = build_server_commands(cert_path=cert_path, key_path=key_path)
    app_dir = str(Path(__file__).resolve().parent)
    env = dict(os.environ)
    env["PYTHONPATH"] = f"{app_dir}{os.pathsep}{env['PYTHONPATH']}" if env.get("PYTHONPATH") else app_dir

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

    processes.extend(subprocess.Popen(cmd, cwd=app_dir, env=env) for cmd in commands)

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
