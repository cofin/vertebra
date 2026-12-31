"""Server targets and runtime topologies for Vertebra HTTP benchmarks."""

import asyncio
import os
import shutil
import subprocess
import sys
import sysconfig
from collections.abc import Callable
from enum import StrEnum
from pathlib import Path
from typing import Any, Protocol

import msgspec

from tools.benchmarks.apps.asgi import JSON_PAYLOAD, STATIC_ROUTES


class Topology(StrEnum):
    """Runtime topologies for Vertebra."""

    NATIVE = "native"
    EMBEDDED = "embedded"
    SHM = "shm"
    FREE_THREADED = "free-threaded"
    BASELINE = "baseline"


class Target:
    """A server target to benchmark."""

    __slots__ = (
        "_cmd_data",
        "_env_data",
        "adapter",
        "broker_mode",
        "category",
        "description",
        "host",
        "name",
        "pool_size",
        "port",
        "protocol",
        "scheme",
        "topology",
        "transport",
        "workers",
    )

    def __init__(
        self,
        name: str,
        cmd: list[str] | Callable[[], list[str]],
        topology: Topology,
        host: str = "127.0.0.1",
        port: int = 8000,
        env: dict[str, str] | Callable[[], dict[str, str]] | None = None,
        description: str = "",
        category: str = "vertebra",
        protocol: str = "http1",
        transport: str = "native",
        adapter: str = "none",
        broker_mode: str = "none",
        pool_size: int | None = None,
        workers: int = 1,
        scheme: str = "http",
    ) -> None:
        self.name = name
        self._cmd_data = cmd
        self.topology = topology
        self.host = host
        self.port = port
        self._env_data = env
        self.description = description
        self.category = category
        self.protocol = protocol
        self.scheme = scheme
        self.transport = transport
        self.adapter = adapter
        self.broker_mode = broker_mode
        self.pool_size = pool_size
        self.workers = workers

    @property
    def cmd(self) -> list[str]:
        """Return the target command list, resolving callable factory if provided."""
        if callable(self._cmd_data):
            return self._cmd_data()
        return self._cmd_data

    @property
    def env(self) -> dict[str, str]:
        """Return the target environment dictionary, resolving callable factory if provided."""
        if callable(self._env_data):
            return self._env_data()
        return self._env_data if self._env_data is not None else {}


class _RsgiScope(Protocol):
    """Minimal RSGI v1.6 scope surface accessed by the benchmark callable."""

    @property
    def proto(self) -> str: ...

    @property
    def path(self) -> str: ...


async def rsgi_app(scope: _RsgiScope, protocol: Any) -> None:
    """Benchmark RSGI v1.6 application matching the standardized ASGI/native routes."""
    if scope.proto != "http":
        return
    path = scope.path
    if path in STATIC_ROUTES:
        body, content_type = STATIC_ROUTES[path]
        protocol.response_bytes(200, [("content-type", content_type)], body)
        return
    if path == "/json":
        protocol.response_bytes(200, [("content-type", "application/json")], msgspec.json.encode(JSON_PAYLOAD))
        return
    if path == "/echo":
        body = await protocol()
        protocol.response_bytes(200, [("content-type", "text/plain")], bytes(body))
        return
    if path == "/io10":
        await asyncio.sleep(0.010)
        protocol.response_bytes(200, [("content-type", "text/plain")], b"ok")
        return
    protocol.response_bytes(404, [("content-type", "text/plain")], b"Not Found")


def _py(*args: str) -> list[str]:
    """Build a command list using the current Python interpreter."""
    return [sys.executable, *args]


def _vertebra_run(
    *args: str,
    topology: str | None = None,
    workers: int | None = None,
) -> list[str]:
    """Build a ``vtb run`` command using the console script in the current venv."""
    vtb_path = Path(sys.executable).parent / "vtb"
    if vtb_path.is_file():
        vtb = str(vtb_path)
    else:
        found = shutil.which("vtb")
        if found:
            vtb = found
        else:
            msg = "vtb CLI not found — run `make install`"
            raise FileNotFoundError(msg)
    cmd = [vtb, "run", *args]
    if topology is not None:
        cmd.extend(["--topology", topology])
    if workers is not None:
        cmd.extend(["--workers", str(workers)])
    cmd.append("--no-banner")
    return cmd


def _ft_server_binary() -> str:
    """Return path to the free-threaded-linked vertebra-server binary."""
    repo = Path(__file__).resolve().parents[2]
    return str(repo / "src" / "rs" / "target-ft" / "release" / "vertebra-server")


def _ft_env() -> dict[str, str]:
    """Environment variables needed to run the free-threaded (3.15t / 3.14t) server binary."""
    uv = shutil.which("uv")
    if uv is None:
        return {}
    explicit = os.environ.get("FT_PYTHON", "").strip()
    candidates = (explicit,) if explicit else ("3.15t", "3.14t")
    py_path = ""
    for candidate in candidates:
        try:
            py_path = subprocess.check_output([uv, "python", "find", candidate], text=True).strip()
            if py_path:
                break
        except (subprocess.CalledProcessError, FileNotFoundError):
            continue
    if not py_path:
        return {}
    lib_dir = (Path(py_path).parent / ".." / "lib").resolve()
    repo = Path(__file__).resolve().parents[2]
    src_py = repo / "src" / "py"
    venv_ft = repo / ".venv-ft"

    site_packages = ""
    if venv_ft.is_dir():
        matches = sorted(venv_ft.glob("lib/python*/site-packages"))
        if matches:
            site_packages = str(matches[0])

    paths = [p for p in [site_packages, str(src_py), str(repo)] if p]
    return {
        "LD_LIBRARY_PATH": str(lib_dir),
        "PYTHONPATH": os.pathsep.join(paths),
    }


def _ft_run(*args: str) -> list[str]:
    """Build a command to run the free-threaded-linked vertebra-server binary."""
    binary = _ft_server_binary()
    if not Path(binary).is_file():
        msg = f"Free-threaded server binary not found at {binary}; run 'make bench-ft' first"
        raise FileNotFoundError(msg)
    return [binary, *args]


def apply_shm_broker_dsn(dsn: str, *, broker_mode: str = "shm_broker") -> str:
    """Append ``shm_broker=true`` to PostgreSQL DSNs when SHM broker pooling is enabled."""
    if broker_mode.strip().lower() != "shm_broker" or not dsn:
        return dsn
    lowered = dsn.strip().lower()
    if not lowered.startswith(("postgres://", "postgresql://", "postgresql+")):
        return dsn
    if "shm_broker=" in dsn:
        return dsn
    separator = "&" if "?" in dsn else "?"
    return f"{dsn}{separator}shm_broker=true"


def _shm_broker_env(
    workers: int,
    total_budget: int = 40,
    *,
    extra_env: dict[str, str] | None = None,
    append_dsn_param: bool = True,
) -> Callable[[], dict[str, str]]:
    """Build a lazy environment factory for SHM broker targets with DSN parity."""

    def _factory() -> dict[str, str]:
        env: dict[str, str] = {
            "VERTEBRA_WORKERS": str(workers),
            "VTB_BENCH_WORKERS": str(workers),
            "VTB_BENCH_BROKER_MODE": "shm_broker",
            "VTB_BENCH_TOTAL_POOL_BUDGET": str(total_budget),
        }
        if extra_env:
            env.update(extra_env)
        dsn = os.environ.get("VTB_BENCH_DB_DSN", "").strip()
        if dsn:
            env["VTB_BENCH_DB_DSN"] = apply_shm_broker_dsn(dsn, broker_mode="shm_broker") if append_dsn_param else dsn
        return env

    return _factory


def _ft_data_env(
    app: str,
    port: int,
    threads: int,
    *,
    interface: str | None = None,
    total_budget: int = 40,
) -> Callable[[], dict[str, str]]:
    """Build a lazy environment factory for strict free-threaded data targets."""

    def _factory() -> dict[str, str]:
        env: dict[str, str] = {
            **_ft_env(),
            "VERTEBRA_APP": app,
            "VERTEBRA_HOST": "127.0.0.1",
            "VERTEBRA_PORT": str(port),
            "VERTEBRA_WORKERS": "0",
            "VERTEBRA_THREADS": str(threads),
            "VERTEBRA_CPU_COUNT": str(threads),
            "VERTEBRA_STRICT_FREE_THREADING": "1",
            "VTB_BENCH_WORKERS": "1",
            "VTB_BENCH_TOTAL_POOL_BUDGET": str(total_budget),
        }
        if interface is not None:
            env["VERTEBRA_INTERFACE"] = interface
        return env

    return _factory


_DATA_PER_WORKER_ENV: dict[str, str] = {
    "VTB_BENCH_WORKERS": "4",
    "VTB_BENCH_BROKER_MODE": "per_worker",
    "VTB_BENCH_TOTAL_POOL_BUDGET": "40",
}
_VTB_DATA_4W_ENV: dict[str, str] = {"VERTEBRA_WORKERS": "4", **_DATA_PER_WORKER_ENV}


def _vtb(
    name: str,
    app: str,
    port: int,
    description: str,
    *,
    topology: Topology = Topology.EMBEDDED,
    workers: int = 1,
    extra_args: tuple[str, ...] = (),
    env: dict[str, str] | Callable[[], dict[str, str]] | None = None,
    category: str = "vertebra",
    protocol: str = "http1",
    scheme: str = "http",
    transport: str = "native",
    adapter: str = "none",
    broker_mode: str = "none",
    pool_size: int | None = None,
    target_workers: int | None = None,
) -> tuple[str, Target]:
    topo_flag = "embedded" if topology is Topology.EMBEDDED else "shm"
    return name, Target(
        name=name,
        topology=topology,
        cmd=_vertebra_run(
            app, *extra_args, "--host", "127.0.0.1", "--port", str(port), topology=topo_flag, workers=workers
        ),
        port=port,
        env=env,
        description=description,
        category=category,
        protocol=protocol,
        scheme=scheme,
        transport=transport,
        adapter=adapter,
        broker_mode=broker_mode,
        pool_size=pool_size,
        workers=workers if target_workers is None else target_workers,
    )


def _vtb_data(
    name: str,
    app: str,
    port: int,
    description: str,
    *,
    transport: str = "native",
    topology: Topology = Topology.EMBEDDED,
    broker: bool = False,
    append_dsn_param: bool = True,
    category: str = "data",
    adapter: str = "none",
    extra_env: dict[str, str] | None = None,
    extra_args: tuple[str, ...] = (),
) -> tuple[str, Target]:
    flags = extra_args or (
        ("--asgi",) if transport == "asgi" else (("--interface", transport) if transport in ("rsgi", "wsgi") else ())
    )
    env: dict[str, str] | Callable[[], dict[str, str]]
    if broker:
        env = _shm_broker_env(
            workers=4,
            total_budget=40,
            extra_env=extra_env,
            append_dsn_param=append_dsn_param,
        )
    else:
        env = {**_VTB_DATA_4W_ENV, **(extra_env or {})}
    return _vtb(
        name,
        app,
        port,
        description,
        topology=topology,
        workers=4,
        extra_args=flags,
        env=env,
        category=category,
        transport=transport,
        adapter=adapter,
        broker_mode="shm_broker" if broker else "per_worker",
        pool_size=40 if broker else 10,
    )


def _is_free_threaded_python() -> bool:
    """Return True when the active interpreter runs with ``Py_GIL_DISABLED``."""
    gil_disabled = sysconfig.get_config_var("Py_GIL_DISABLED")
    if gil_disabled not in (None, 0, "0", ""):
        return True
    gil_check = getattr(sys, "_is_gil_enabled", None)
    return bool(callable(gil_check) and not gil_check())


def _granian_args(
    app: str,
    *,
    port: int,
    interface: str,
    factory: bool = False,
    workers: int | None = None,
    loop: str | None = None,
    workers_kill_timeout: int | None = None,
    blocking_threads: int | None = None,
) -> list[str]:
    """Build Granian 3.0 CLI arguments enforcing free-threaded and ASGI constraints."""
    args: list[str] = ["-m", "granian", app]
    if factory:
        args.append("--factory")
    args.extend(["--interface", interface, "--host", "127.0.0.1", "--port", str(port)])
    if workers is not None:
        args.extend(["--workers", str(workers)])
    if interface != "wsgi" and loop is not None:
        args.extend(["--loop", loop])
    if interface == "asgi":
        effective_blocking = 1 if blocking_threads is None else min(1, max(1, blocking_threads))
        args.extend(["--blocking-threads", str(effective_blocking)])
    elif blocking_threads is not None:
        args.extend(["--blocking-threads", str(max(1, blocking_threads))])
    if workers_kill_timeout is not None and not _is_free_threaded_python():
        args.extend(["--workers-kill-timeout", str(workers_kill_timeout)])
    return args


def _granian_env(base_env: dict[str, str] | None = None) -> dict[str, str]:
    """Mask ``GRANIAN_WORKERS_KILL_TIMEOUT`` on free-threaded Python runtimes."""
    env = dict(base_env) if base_env is not None else {}
    if _is_free_threaded_python():
        env["GRANIAN_WORKERS_KILL_TIMEOUT"] = ""
    return env


def _granian_data(
    name: str,
    app: str,
    port: int,
    interface: str,
    description: str,
    *,
    factory: bool = True,
    category: str = "framework-baseline",
    adapter: str = "none",
    extra_env: dict[str, str] | None = None,
    loop: str = "uvloop",
    workers_kill_timeout: int | None = None,
    blocking_threads: int | None = None,
) -> tuple[str, Target]:
    args = _granian_args(
        app,
        port=port,
        interface=interface,
        factory=factory,
        workers=4,
        loop=loop,
        workers_kill_timeout=workers_kill_timeout,
        blocking_threads=blocking_threads,
    )
    return name, Target(
        name=name,
        topology=Topology.BASELINE,
        cmd=_py(*args),
        port=port,
        env=_granian_env({**_DATA_PER_WORKER_ENV, **(extra_env or {})}),
        description=description,
        category=category,
        transport=interface,
        adapter=adapter,
        broker_mode="per_worker",
        pool_size=10,
        workers=4,
    )


def _uvicorn_data(
    name: str,
    app: str,
    port: int,
    description: str,
    *,
    factory: bool = True,
    category: str = "framework-baseline",
    adapter: str = "none",
    extra_env: dict[str, str] | None = None,
) -> tuple[str, Target]:
    args: list[str] = ["-m", "uvicorn", app]
    if factory:
        args.append("--factory")
    args.extend(
        ["--host", "127.0.0.1", "--port", str(port), "--http", "httptools", "--loop", "uvloop", "--workers", "4"]
    )
    return name, Target(
        name=name,
        topology=Topology.BASELINE,
        cmd=_py(*args),
        port=port,
        env={**_DATA_PER_WORKER_ENV, **(extra_env or {})},
        description=description,
        category=category,
        transport="asgi",
        adapter=adapter,
        broker_mode="per_worker",
        pool_size=10,
        workers=4,
    )


def _ft_data(
    name: str,
    app: str,
    port: int,
    threads: int,
    transport: str,
    description: str,
    *,
    interface: str | None = None,
) -> tuple[str, Target]:
    return name, Target(
        name=name,
        topology=Topology.FREE_THREADED,
        cmd=_ft_run,
        port=port,
        env=_ft_data_env(app, port, threads=threads, interface=interface),
        description=description,
        category="data-freethreaded",
        transport=transport,
        pool_size=40,
        workers=1,
    )


_VTB_APP = "tools.benchmarks.apps.vertebra_app"
_DATA_NATIVE = "tools.benchmarks.apps.data_native:native_data_app"
_DATA_RSGI = "tools.benchmarks.apps.data_rsgi:vertebra_rsgi_app"
_DATA_ASGI = "tools.benchmarks.apps.data_asgi:vertebra_asgi_app"
_DATA_WSGI = "tools.benchmarks.apps.data_wsgi:vertebra_wsgi_app"
_FW = "tools.benchmarks.apps.data_frameworks"

ALL_TARGETS: dict[str, Target] = dict(
    [
        _vtb(
            "vtb-embedded-native",
            f"{_VTB_APP}:native_app",
            8000,
            "Vertebra embedded, native handlers, 1 worker",
            target_workers=1,
        ),
        _vtb(
            "vtb-embedded-native-4w",
            f"{_VTB_APP}:native_app",
            8016,
            "Vertebra embedded SO_REUSEPORT, native handlers, 4 workers",
            workers=4,
            env={"VERTEBRA_WORKERS": "4"},
            target_workers=1,
        ),
        _vtb(
            "vtb-embedded-native-8w",
            f"{_VTB_APP}:native_app",
            8017,
            "Vertebra embedded SO_REUSEPORT, native handlers, 8 workers",
            workers=8,
            env={"VERTEBRA_WORKERS": "8"},
            target_workers=1,
        ),
        _vtb(
            "vtb-embedded-asgi",
            f"{_VTB_APP}:asgi_app",
            8001,
            "Vertebra embedded, ASGI adapter, 1 worker",
            extra_args=("--asgi",),
        ),
        _vtb("vtb-embedded-wsgi", f"{_VTB_APP}:wsgi_app", 8002, "Vertebra embedded, WSGI adapter, 1 worker"),
        _vtb(
            "vtb-shm-native-1w",
            f"{_VTB_APP}:native_app",
            8010,
            "Vertebra SHM, native handlers, 1 worker",
            topology=Topology.SHM,
            workers=1,
            env={"VERTEBRA_WORKERS": "1"},
        ),
        _vtb(
            "vtb-shm-native-4w",
            f"{_VTB_APP}:native_app",
            8011,
            "Vertebra SHM, native handlers, 4 workers",
            topology=Topology.SHM,
            workers=4,
            env={"VERTEBRA_WORKERS": "4"},
            target_workers=1,
        ),
        _vtb(
            "vtb-shm-native-8w",
            f"{_VTB_APP}:native_app",
            8014,
            "Vertebra SHM, native handlers, 8 workers",
            topology=Topology.SHM,
            workers=8,
            env={"VERTEBRA_WORKERS": "8"},
            target_workers=1,
        ),
        _vtb(
            "vtb-shm-asgi-1w",
            f"{_VTB_APP}:asgi_app",
            8018,
            "Vertebra SHM, ASGI, 1 worker",
            topology=Topology.SHM,
            workers=1,
            extra_args=("--asgi",),
            env={"VERTEBRA_WORKERS": "1"},
        ),
        _vtb(
            "vtb-shm-asgi-4w",
            f"{_VTB_APP}:asgi_app",
            8012,
            "Vertebra SHM, ASGI, 4 workers",
            topology=Topology.SHM,
            workers=4,
            extra_args=("--asgi",),
            env={"VERTEBRA_WORKERS": "4"},
            target_workers=1,
        ),
        _vtb(
            "vtb-shm-asgi-8w",
            f"{_VTB_APP}:asgi_app",
            8015,
            "Vertebra SHM, ASGI, 8 workers",
            topology=Topology.SHM,
            workers=8,
            extra_args=("--asgi",),
            env={"VERTEBRA_WORKERS": "8"},
            target_workers=1,
        ),
        _vtb(
            "vtb-shm-wsgi-4w",
            f"{_VTB_APP}:wsgi_app",
            8013,
            "Vertebra SHM, WSGI, 4 workers",
            topology=Topology.SHM,
            workers=4,
            env={"VERTEBRA_WORKERS": "4"},
            target_workers=1,
        ),
        (
            "vtb-ft-native-4w",
            Target(
                name="vtb-ft-native-4w",
                topology=Topology.FREE_THREADED,
                cmd=_ft_run,
                port=8022,
                env=lambda: {
                    **_ft_env(),
                    "VERTEBRA_APP": f"{_VTB_APP}:native_app",
                    "VERTEBRA_HOST": "127.0.0.1",
                    "VERTEBRA_PORT": "8022",
                    "VERTEBRA_WORKERS": "0",
                    "VERTEBRA_THREADS": "4",
                    "VERTEBRA_CPU_COUNT": "4",
                },
                description="Vertebra FT, native handlers, 4 threads",
                category="freethreaded",
            ),
        ),
        _vtb(
            "vtb-h2c",
            f"{_VTB_APP}:native_app",
            8023,
            "Vertebra native HTTP/2 over cleartext",
            protocol="http2",
            env={"VERTEBRA_H2C": "1"},
        ),
        _vtb(
            "vtb-h2-tls",
            f"{_VTB_APP}:native_app",
            8024,
            "Vertebra native HTTP/2 over TLS",
            protocol="http2",
            scheme="https",
        ),
        (
            "granian-asgi",
            Target(
                name="granian-asgi",
                topology=Topology.BASELINE,
                cmd=_py(
                    *_granian_args(
                        "tools.benchmarks.apps.asgi:app",
                        port=8003,
                        interface="asgi",
                        blocking_threads=1,
                    )
                ),
                port=8003,
                env=_granian_env,
                description="Granian ASGI",
                category="baseline",
            ),
        ),
        (
            "granian-asgi-zuvloop",
            Target(
                name="granian-asgi-zuvloop",
                topology=Topology.BASELINE,
                cmd=_py(
                    *_granian_args(
                        "tools.benchmarks.apps.asgi:app",
                        port=8007,
                        interface="asgi",
                        loop="zuvloop",
                        blocking_threads=1,
                    )
                ),
                port=8007,
                env=_granian_env,
                description="Granian ASGI with zuvloop event loop",
                category="loop",
                transport="asgi",
            ),
        ),
        (
            "granian-rsgi",
            Target(
                name="granian-rsgi",
                topology=Topology.BASELINE,
                cmd=_py(
                    *_granian_args(
                        "tools.benchmarks.targets:rsgi_app",
                        port=8006,
                        interface="rsgi",
                    )
                ),
                port=8006,
                env=_granian_env,
                description="Granian RSGI",
                category="baseline",
            ),
        ),
        _vtb(
            "vtb-embedded-asgi-zuvloop",
            f"{_VTB_APP}:asgi_app",
            8005,
            "Vertebra embedded, ASGI adapter, zuvloop event loop, 1 worker",
            extra_args=("--asgi", "--loop", "zuvloop"),
            env={"VERTEBRA_LOOP": "zuvloop"},
            category="loop",
            transport="asgi",
        ),
        (
            "uvicorn-httptools",
            Target(
                name="uvicorn-httptools",
                topology=Topology.BASELINE,
                cmd=_py(
                    "-m",
                    "uvicorn",
                    "tools.benchmarks.apps.asgi:app",
                    "--host",
                    "127.0.0.1",
                    "--port",
                    "8004",
                    "--http",
                    "httptools",
                    "--loop",
                    "uvloop",
                ),
                port=8004,
                description="Uvicorn httptools",
                category="baseline",
            ),
        ),
        _vtb(
            "vtb-embedded-rsgi",
            "tools.benchmarks.targets:rsgi_app",
            8100,
            "Vertebra embedded, RSGI adapter, 1 worker",
            extra_args=("--interface", "rsgi"),
            transport="rsgi",
        ),
        _vtb(
            "vtb-data-embedded-native-1w",
            _DATA_NATIVE,
            8101,
            "Vertebra embedded data, native handlers, 1 worker",
            env={"VERTEBRA_WORKERS": "1", "VTB_BENCH_WORKERS": "1", "VTB_BENCH_TOTAL_POOL_BUDGET": "40"},
            category="data",
            pool_size=40,
        ),
        _vtb_data(
            "vtb-data-embedded-native-4w", _DATA_NATIVE, 8102, "Vertebra embedded data, native handlers, 4 workers"
        ),
        _vtb_data(
            "vtb-data-embedded-rsgi-4w",
            _DATA_RSGI,
            8103,
            "Vertebra embedded data, RSGI adapter, 4 workers",
            transport="rsgi",
        ),
        _vtb_data(
            "vtb-data-embedded-asgi-4w",
            _DATA_ASGI,
            8104,
            "Vertebra embedded data, ASGI adapter, 4 workers",
            transport="asgi",
        ),
        _vtb_data(
            "vtb-data-embedded-wsgi-4w",
            _DATA_WSGI,
            8105,
            "Vertebra embedded data, WSGI adapter, 4 workers",
            transport="wsgi",
        ),
        _vtb_data(
            "vtb-data-shm-native-4w",
            _DATA_NATIVE,
            8110,
            "Vertebra SHM data, native handlers, 4 workers per-worker pool",
            topology=Topology.SHM,
        ),
        _vtb_data(
            "vtb-data-shm-native-4w-broker",
            _DATA_NATIVE,
            8111,
            "Vertebra SHM data, native handlers, 4 workers SHM broker pool",
            topology=Topology.SHM,
            broker=True,
        ),
        _vtb_data(
            "vtb-data-shm-rsgi-4w",
            _DATA_RSGI,
            8112,
            "Vertebra SHM data, RSGI adapter, 4 workers per-worker pool",
            transport="rsgi",
            topology=Topology.SHM,
        ),
        _vtb_data(
            "vtb-data-shm-rsgi-4w-broker",
            _DATA_RSGI,
            8113,
            "Vertebra SHM data, RSGI adapter, 4 workers SHM broker pool",
            transport="rsgi",
            topology=Topology.SHM,
            broker=True,
        ),
        _vtb_data(
            "vtb-data-shm-asgi-4w",
            _DATA_ASGI,
            8114,
            "Vertebra SHM data, ASGI adapter, 4 workers per-worker pool",
            transport="asgi",
            topology=Topology.SHM,
        ),
        _vtb_data(
            "vtb-data-shm-asgi-4w-broker",
            _DATA_ASGI,
            8115,
            "Vertebra SHM data, ASGI adapter, 4 workers SHM broker pool",
            transport="asgi",
            topology=Topology.SHM,
            broker=True,
        ),
        _vtb_data(
            "vtb-data-shm-wsgi-4w",
            _DATA_WSGI,
            8116,
            "Vertebra SHM data, WSGI adapter, 4 workers per-worker pool",
            transport="wsgi",
            topology=Topology.SHM,
        ),
        _vtb(
            "vtb-grpc-asgi",
            "tools.benchmarks.apps.data_grpc:grpc_asgi_app",
            8120,
            "Vertebra gRPC over ASGI with HTTP/2 trailers",
            extra_args=("--asgi",),
            env={"VERTEBRA_H2C": "1", "VTB_BENCH_WORKERS": "1", "VTB_BENCH_TOTAL_POOL_BUDGET": "40"},
            category="grpc",
            protocol="grpc",
            transport="grpc-asgi",
            pool_size=40,
        ),
        _vtb(
            "vtb-grpc-native-h2c",
            "tools.benchmarks.apps.data_grpc:grpc_native_app",
            8121,
            "Vertebra native H2C unary gRPC procedures",
            env={"VERTEBRA_H2C": "1", "VTB_BENCH_WORKERS": "1", "VTB_BENCH_TOTAL_POOL_BUDGET": "40"},
            category="grpc",
            protocol="grpc",
            transport="grpc-native-h2c",
            pool_size=40,
        ),
        _ft_data(
            "vtb-ft-data-native-1t", _DATA_NATIVE, 8125, 1, "native", "Vertebra FT data, native handlers, 1 thread"
        ),
        _ft_data(
            "vtb-ft-data-native-4t", _DATA_NATIVE, 8126, 4, "native", "Vertebra FT data, native handlers, 4 threads"
        ),
        _ft_data(
            "vtb-ft-data-native-8t", _DATA_NATIVE, 8127, 8, "native", "Vertebra FT data, native handlers, 8 threads"
        ),
        _ft_data(
            "vtb-ft-data-rsgi-4t",
            _DATA_RSGI,
            8128,
            4,
            "rsgi",
            "Vertebra FT data, RSGI adapter, 4 threads",
            interface="rsgi",
        ),
        _ft_data(
            "vtb-ft-data-asgi-4t",
            _DATA_ASGI,
            8129,
            4,
            "asgi",
            "Vertebra FT data, ASGI adapter, 4 threads",
            interface="asgi",
        ),
        _granian_data(
            "granian-rsgi-data",
            "tools.benchmarks.apps.data_rsgi:rsgi_app",
            8130,
            "rsgi",
            "Granian RSGI data baseline",
            factory=False,
            category="data-baseline",
        ),
        _granian_data(
            "granian-asgi-data",
            "tools.benchmarks.apps.data_asgi:asgi_app",
            8131,
            "asgi",
            "Granian ASGI data baseline",
            factory=False,
            category="data-baseline",
        ),
        _uvicorn_data(
            "uvicorn-httptools-data",
            "tools.benchmarks.apps.data_asgi:asgi_app",
            8132,
            "Uvicorn httptools data baseline",
            factory=False,
            category="data-baseline",
        ),
        _vtb_data(
            "litestar-vtb-data",
            f"{_FW}:litestar_app",
            8142,
            "Litestar on Vertebra ASGI data framework baseline",
            transport="asgi",
            category="framework-baseline",
        ),
        _granian_data(
            "litestar-granian-data",
            f"{_FW}:create_litestar_app",
            8143,
            "asgi",
            "Litestar on Granian ASGI data framework baseline",
        ),
        _vtb_data(
            "fastapi-vtb-data",
            f"{_FW}:fastapi_app",
            8144,
            "FastAPI on Vertebra ASGI data framework baseline",
            transport="asgi",
            category="framework-baseline",
        ),
        _granian_data(
            "fastapi-granian-data",
            f"{_FW}:create_fastapi_app",
            8145,
            "asgi",
            "FastAPI on Granian ASGI data framework baseline",
        ),
        _uvicorn_data(
            "fastapi-uvicorn-data", f"{_FW}:create_fastapi_app", 8146, "FastAPI on Uvicorn ASGI data framework baseline"
        ),
        _vtb_data(
            "django-vtb-data",
            f"{_FW}:django_app",
            8147,
            "Django on Vertebra ASGI data framework baseline",
            transport="asgi",
            category="framework-baseline",
        ),
        _vtb_data(
            "flask-vtb-data",
            f"{_FW}:flask_app",
            8148,
            "Flask on Vertebra WSGI data framework baseline",
            transport="wsgi",
            category="framework-baseline",
        ),
        _granian_data(
            "django-granian-data",
            f"{_FW}:create_django_app",
            8149,
            "asgi",
            "Regular Django ASGI on Granian data framework baseline",
        ),
        _uvicorn_data(
            "django-uvicorn-data",
            f"{_FW}:create_django_app",
            8150,
            "Regular Django ASGI on Uvicorn data framework baseline",
        ),
        _vtb_data(
            "django-wsgi-vtb-data",
            f"{_FW}:django_wsgi_app",
            8151,
            "Regular Django WSGI on Vertebra data framework baseline",
            transport="wsgi",
            category="framework-baseline",
        ),
        _granian_data(
            "django-wsgi-granian-data",
            f"{_FW}:create_django_wsgi_app",
            8152,
            "wsgi",
            "Regular Django WSGI on Granian data framework baseline",
        ),
        _uvicorn_data(
            "litestar-uvicorn-data",
            f"{_FW}:create_litestar_app",
            8156,
            "Litestar on Uvicorn ASGI data framework baseline",
        ),
        _granian_data(
            "flask-granian-data",
            f"{_FW}:create_flask_app",
            8157,
            "wsgi",
            "Flask on Granian WSGI data framework baseline",
        ),
        _vtb_data(
            "vtb-data-sqlspec-native-4w",
            _DATA_NATIVE,
            8160,
            "Vertebra SHM data, SQLSpec adapter, 4 workers per-worker pool",
            topology=Topology.SHM,
            adapter="sqlspec",
            extra_env={"VTB_BENCH_DB_ADAPTER": "sqlspec", "VTB_BENCH_DB_ADAPTER_FLAVOR": "vertebra"},
        ),
        _vtb_data(
            "vtb-data-sqlspec-shm-4w-broker",
            _DATA_NATIVE,
            8161,
            "Vertebra SHM data, SQLSpec adapter, 4 workers SHM broker pool",
            topology=Topology.SHM,
            broker=True,
            adapter="sqlspec",
            extra_env={"VTB_BENCH_DB_ADAPTER": "sqlspec", "VTB_BENCH_DB_ADAPTER_FLAVOR": "vertebra"},
        ),
        _vtb_data(
            "vtb-data-aa-native-4w",
            _DATA_NATIVE,
            8162,
            "Vertebra SHM data, Advanced Alchemy (+vertebra) adapter, 4 workers per-worker pool",
            topology=Topology.SHM,
            adapter="advanced_alchemy",
            extra_env={"VTB_BENCH_DB_ADAPTER": "advanced_alchemy", "VTB_BENCH_DB_ADAPTER_FLAVOR": "vertebra"},
        ),
        _vtb_data(
            "vtb-data-aa-shm-4w-broker",
            _DATA_NATIVE,
            8163,
            "Vertebra SHM data, Advanced Alchemy (+vertebra) adapter, 4 workers SHM broker pool",
            topology=Topology.SHM,
            broker=True,
            adapter="advanced_alchemy",
            extra_env={"VTB_BENCH_DB_ADAPTER": "advanced_alchemy", "VTB_BENCH_DB_ADAPTER_FLAVOR": "vertebra"},
        ),
        _granian_data(
            "granian-rsgi-data-stdlib",
            "tools.benchmarks.apps.data_rsgi:rsgi_app",
            8170,
            "rsgi",
            "Granian RSGI data baseline (stdlib drivers)",
            factory=False,
            category="data-baseline",
            adapter="stdlib",
            extra_env={"VTB_BENCH_DB_ADAPTER": "stdlib", "VTB_BENCH_DB_ADAPTER_FLAVOR": "upstream"},
        ),
        _granian_data(
            "granian-asgi-data-stdlib",
            "tools.benchmarks.apps.data_asgi:asgi_app",
            8164,
            "asgi",
            "Granian ASGI data baseline (stdlib drivers)",
            factory=False,
            category="data-baseline",
            adapter="stdlib",
            extra_env={"VTB_BENCH_DB_ADAPTER": "stdlib", "VTB_BENCH_DB_ADAPTER_FLAVOR": "upstream"},
        ),
        _granian_data(
            "granian-asgi-data-sqlspec",
            "tools.benchmarks.apps.data_asgi:asgi_app",
            8165,
            "asgi",
            "Granian ASGI data baseline (upstream SQLSpec)",
            factory=False,
            category="data-baseline",
            adapter="sqlspec-upstream",
            extra_env={"VTB_BENCH_DB_ADAPTER": "sqlspec", "VTB_BENCH_DB_ADAPTER_FLAVOR": "upstream"},
        ),
        _granian_data(
            "granian-asgi-data-aa",
            "tools.benchmarks.apps.data_asgi:asgi_app",
            8166,
            "asgi",
            "Granian ASGI data baseline (vanilla Advanced Alchemy)",
            factory=False,
            category="data-baseline",
            adapter="advanced_alchemy-vanilla",
            extra_env={"VTB_BENCH_DB_ADAPTER": "advanced_alchemy", "VTB_BENCH_DB_ADAPTER_FLAVOR": "upstream"},
        ),
        _uvicorn_data(
            "uvicorn-httptools-data-stdlib",
            "tools.benchmarks.apps.data_asgi:asgi_app",
            8167,
            "Uvicorn httptools data baseline (stdlib drivers)",
            factory=False,
            category="data-baseline",
            adapter="stdlib",
            extra_env={"VTB_BENCH_DB_ADAPTER": "stdlib", "VTB_BENCH_DB_ADAPTER_FLAVOR": "upstream"},
        ),
        _uvicorn_data(
            "uvicorn-httptools-data-sqlspec",
            "tools.benchmarks.apps.data_asgi:asgi_app",
            8168,
            "Uvicorn httptools data baseline (upstream SQLSpec)",
            factory=False,
            category="data-baseline",
            adapter="sqlspec-upstream",
            extra_env={"VTB_BENCH_DB_ADAPTER": "sqlspec", "VTB_BENCH_DB_ADAPTER_FLAVOR": "upstream"},
        ),
        _uvicorn_data(
            "uvicorn-httptools-data-aa",
            "tools.benchmarks.apps.data_asgi:asgi_app",
            8169,
            "Uvicorn httptools data baseline (vanilla Advanced Alchemy)",
            factory=False,
            category="data-baseline",
            adapter="advanced_alchemy-vanilla",
            extra_env={"VTB_BENCH_DB_ADAPTER": "advanced_alchemy", "VTB_BENCH_DB_ADAPTER_FLAVOR": "upstream"},
        ),
        _vtb_data(
            "vtb-data-shm-asyncpg-4w",
            _DATA_NATIVE,
            8171,
            "Vertebra SHM data, upstream asyncpg driver, 4 workers per-worker pool",
            topology=Topology.SHM,
            category="pg-ablation",
            adapter="asyncpg",
            extra_env={"VTB_BENCH_DB_ADAPTER": "asyncpg", "VTB_BENCH_DB_ADAPTER_FLAVOR": "upstream"},
        ),
        _vtb_data(
            "vtb-data-shm-psycopg-4w",
            _DATA_NATIVE,
            8172,
            "Vertebra SHM data, upstream psycopg driver, 4 workers per-worker pool",
            topology=Topology.SHM,
            category="pg-ablation",
            adapter="psycopg",
            extra_env={"VTB_BENCH_DB_ADAPTER": "psycopg", "VTB_BENCH_DB_ADAPTER_FLAVOR": "upstream"},
        ),
        _vtb_data(
            "vtb-data-sqlspec-asyncpg-4w",
            _DATA_NATIVE,
            8173,
            "Vertebra SHM data, upstream SQLSpec AsyncpgConfig, 4 workers per-worker pool",
            topology=Topology.SHM,
            category="pg-ablation",
            adapter="sqlspec-upstream",
            extra_env={"VTB_BENCH_DB_ADAPTER": "sqlspec", "VTB_BENCH_DB_ADAPTER_FLAVOR": "upstream_asyncpg"},
        ),
        _vtb_data(
            "vtb-data-sqlspec-asyncpg-shm-broker-4w",
            _DATA_NATIVE,
            8174,
            "Vertebra SHM data, SQLSpec ProxyAsyncConfig (asyncpg), 4 workers SHM broker pool",
            topology=Topology.SHM,
            broker=True,
            append_dsn_param=False,
            category="pg-ablation",
            adapter="sqlspec-asyncpg-shm",
            extra_env={"VTB_BENCH_DB_ADAPTER": "sqlspec", "VTB_BENCH_DB_ADAPTER_FLAVOR": "upstream_asyncpg"},
        ),
        _vtb_data(
            "vtb-data-sqlspec-psycopg-shm-broker-4w",
            _DATA_NATIVE,
            8175,
            "Vertebra SHM data, SQLSpec ProxyAsyncConfig (psycopg), 4 workers SHM broker pool",
            topology=Topology.SHM,
            broker=True,
            append_dsn_param=False,
            category="pg-ablation",
            adapter="sqlspec-psycopg-shm",
            extra_env={"VTB_BENCH_DB_ADAPTER": "sqlspec", "VTB_BENCH_DB_ADAPTER_FLAVOR": "upstream_psycopg"},
        ),
    ]
)

VERTEBRA_TARGETS: list[str] = [name for name, t in ALL_TARGETS.items() if t.category == "vertebra"]
BASELINE_TARGETS: list[str] = [name for name, t in ALL_TARGETS.items() if t.category == "baseline"]
FREETHREADED_TARGETS: list[str] = [name for name, t in ALL_TARGETS.items() if t.category == "freethreaded"]
DATA_TARGETS: list[str] = [name for name, t in ALL_TARGETS.items() if t.category == "data"]
DATA_BASELINE_TARGETS: list[str] = [name for name, t in ALL_TARGETS.items() if t.category == "data-baseline"]
DATA_FREETHREADED_TARGETS: list[str] = [name for name, t in ALL_TARGETS.items() if t.category == "data-freethreaded"]
FRAMEWORK_TARGETS: list[str] = [name for name, t in ALL_TARGETS.items() if t.category == "framework-baseline"]
GRPC_TARGETS: list[str] = [name for name, t in ALL_TARGETS.items() if t.category == "grpc"]
LOOP_TARGETS: list[str] = [name for name, t in ALL_TARGETS.items() if t.category == "loop"]
PG_ABLATION_TARGETS: list[str] = [
    "vtb-data-shm-native-4w",
    "vtb-data-shm-native-4w-broker",
    "vtb-data-shm-asyncpg-4w",
    "vtb-data-shm-psycopg-4w",
    "vtb-data-sqlspec-native-4w",
    "vtb-data-sqlspec-shm-4w-broker",
    "vtb-data-sqlspec-asyncpg-4w",
    "vtb-data-sqlspec-asyncpg-shm-broker-4w",
    "vtb-data-sqlspec-psycopg-shm-broker-4w",
    "vtb-data-aa-native-4w",
    "vtb-data-aa-shm-4w-broker",
    "granian-asgi-data-stdlib",
    "granian-asgi-data-sqlspec",
    "granian-asgi-data-aa",
]
