"""Multi-port HttpArena process supervisor for the flagship Vertebra submission.

Spawns ``vtb run`` listener groups for HTTP/1.1 + WebSocket (``:8080``),
cleartext HTTP/2 ``h2c`` (``:8082``), and when TLS certificates are mounted,
HTTPS HTTP/1.1 (``:8081``) and HTTPS HTTP/2 + HTTP/3 QUIC (``:8443``).
"""

import os
import shutil
import signal
import subprocess
import sys
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Final

import msgspec

__all__ = (
    "DEFAULT_HOST",
    "DEFAULT_TLS_CERT",
    "DEFAULT_TLS_KEY",
    "ListenerSpec",
    "build_command",
    "build_listener_specs",
    "main",
    "resolve_worker_count",
)

DEFAULT_HOST: Final[str] = "0.0.0.0"
DEFAULT_TLS_CERT: Final[Path] = Path("/certs/server.crt")
DEFAULT_TLS_KEY: Final[Path] = Path("/certs/server.key")
_DEFAULT_BROKER_POOL_SIZE: Final[int] = 256
_POLL_INTERVAL_SECONDS: Final[float] = 0.2
_SHUTDOWN_GRACE_SECONDS: Final[float] = 5.0


class ListenerSpec(msgspec.Struct, frozen=True, kw_only=True):
    """Immutable specification for one ``vtb run`` protocol listener."""

    port: int
    tls_cert: Path | None = None
    tls_key: Path | None = None
    env_overrides: dict[str, str] = msgspec.field(default_factory=dict)


def resolve_worker_count(raw: str | None = None) -> int:
    """Resolve the worker count per listener from ``WORKERS``, ``VERTEBRA_WORKERS``, or CPU count."""
    candidate = _first_non_empty_env("WORKERS", "VERTEBRA_WORKERS") if raw is None else raw
    return _resolve_positive_int(candidate, max(1, os.cpu_count() or 1))


def build_listener_specs(
    cert_path: Path = DEFAULT_TLS_CERT,
    key_path: Path = DEFAULT_TLS_KEY,
) -> tuple[ListenerSpec, ...]:
    """Build the ordered tuple of HttpArena port and protocol listener specs."""
    specs: list[ListenerSpec] = [
        ListenerSpec(port=8080),
        ListenerSpec(port=8082, env_overrides={"VERTEBRA_H2C": "1"}),
    ]
    if cert_path.is_file() and key_path.is_file():
        specs.append(ListenerSpec(port=8081, tls_cert=cert_path, tls_key=key_path))
        specs.append(
            ListenerSpec(
                port=8443,
                tls_cert=cert_path,
                tls_key=key_path,
                env_overrides={"VERTEBRA_HTTP3": "1"},
            )
        )
    return tuple(specs)


def build_command(
    spec: ListenerSpec,
    *,
    host: str = DEFAULT_HOST,
    workers: int = 1,
    app_target: str = "app:app",
) -> list[str]:
    """Build the ``vtb run`` CLI invocation for a single listener spec."""
    vtb_exe = shutil.which("vtb")
    prefix = [vtb_exe] if vtb_exe is not None else [sys.executable, "-m", "vertebra"]
    cmd = [
        *prefix,
        "run",
        app_target,
        "--host",
        host,
        "--port",
        str(spec.port),
        "--workers",
        str(max(1, workers)),
        "--no-access-log",
        "--no-banner",
    ]
    if spec.tls_cert is not None and spec.tls_key is not None:
        cmd.extend(["--tls-cert", str(spec.tls_cert), "--tls-key", str(spec.tls_key)])
    return cmd


def main() -> int:
    """Spawn all configured HttpArena ``vtb run`` listeners and forward signals."""
    workdir = Path(__file__).resolve().parent
    host = os.environ.get("HOST", DEFAULT_HOST)
    workers = resolve_worker_count()
    cert_path = Path(_first_non_empty_env("TLS_CERT_FILE", "TLS_CERT_PATH") or str(DEFAULT_TLS_CERT))
    key_path = Path(_first_non_empty_env("TLS_KEY_FILE", "TLS_KEY_PATH") or str(DEFAULT_TLS_KEY))
    specs = build_listener_specs(cert_path=cert_path, key_path=key_path)

    children: list[subprocess.Popen[bytes]] = []
    shutting_down = False

    def _handle_signal(_signum: int, _frame: object) -> None:
        nonlocal shutting_down
        shutting_down = True

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    try:
        for spec in specs:
            cmd = build_command(spec, host=host, workers=workers)
            env = _build_env(os.environ, spec.env_overrides, workdir=workdir)
            children.append(subprocess.Popen(cmd, cwd=workdir, env=env))

        while not shutting_down:
            for proc in children:
                code = proc.poll()
                if code is not None:
                    shutting_down = True
                    _terminate_children(children)
                    return code if code != 0 else 1
            time.sleep(_POLL_INTERVAL_SECONDS)
    finally:
        _terminate_children(children)

    return 0


def _first_non_empty_env(*names: str) -> str | None:
    """Return the first stripped non-empty environment value among ``names``."""
    for name in names:
        raw = os.environ.get(name, "").strip()
        if raw:
            return raw
    return None


def _resolve_positive_int(raw: str | None, default: int) -> int:
    """Parse a positive integer environment value with a bounded fallback."""
    if raw is not None and raw.strip():
        try:
            return max(1, int(raw.strip()))
        except ValueError:
            return default
    return default


def _build_env(base_env: Mapping[str, str], overrides: Mapping[str, str], *, workdir: Path) -> dict[str, str]:
    """Assemble child environment variables with listener-specific overrides."""
    env = dict(base_env)
    env.setdefault("VERTEBRA_ACCESS_LOG", "0")
    broker_pool_size = _resolve_positive_int(env.get("DATABASE_MAX_CONN"), _DEFAULT_BROKER_POOL_SIZE)
    env.setdefault("VERTEBRA_BROKER_POOL_SIZE", str(broker_pool_size))
    existing_pythonpath = env.get("PYTHONPATH", "")
    workdir_str = str(workdir)
    if workdir_str not in existing_pythonpath.split(os.pathsep):
        env["PYTHONPATH"] = f"{workdir_str}{os.pathsep}{existing_pythonpath}" if existing_pythonpath else workdir_str
    env.update(overrides)
    return env


def _terminate_children(children: list[subprocess.Popen[bytes]]) -> None:
    """Send ``SIGTERM`` to live child processes and escalate to ``SIGKILL`` after timeout."""
    for proc in children:
        if proc.poll() is None:
            proc.terminate()
    deadline = time.monotonic() + _SHUTDOWN_GRACE_SECONDS
    for proc in children:
        if proc.poll() is not None:
            continue
        remaining = max(0.05, deadline - time.monotonic())
        try:
            proc.wait(timeout=remaining)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


if __name__ == "__main__":
    raise SystemExit(main())
