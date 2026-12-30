"""Fixtures launching embedded and SHM vertebra-server binaries over loopback sockets."""

import contextlib
import errno
import os
import selectors
import signal
import socket
import subprocess
import sys
import textwrap
import threading
import time
from collections.abc import Generator, Iterator, Mapping
from pathlib import Path

import msgspec
import pytest

import vertebra.cli as _vtb_cli
from vertebra.supervisor import EmbeddedPythonRuntime, find_server_binary

__all__ = (
    "HttpExchange",
    "LiveServerHandle",
    "VtbRun",
    "http_get",
    "http_request",
    "kill_process_group",
    "launch_vertebra_server",
    "live_vertebra_server",
    "recv_until_eof",
    "serve_vtb_run",
    "spawn_vtb_run",
)

_ = _vtb_cli

_STREAMING_FIXTURE_MODULE = textwrap.dedent(
    """\
    import asyncio
    import threading
    from collections.abc import AsyncIterator
    from typing import Any

    from vertebra._vertebra import RsgiHttpProtocol, RsgiScope
    from vertebra.framework.app import Vertebra
    from vertebra.server.protocols.asgi._sse import SseEvent, SseResponse


    class _CrossThreadGate:
        def __init__(self) -> None:
            self._lock = threading.Lock()
            self._is_set = False
            self._waiters: list[tuple[asyncio.AbstractEventLoop, asyncio.Event]] = []

        async def wait(self) -> None:
            loop = asyncio.get_running_loop()
            ev = asyncio.Event()
            with self._lock:
                if self._is_set:
                    return
                self._waiters.append((loop, ev))
            await ev.wait()

        def set(self) -> None:
            with self._lock:
                self._is_set = True
                waiters = list(self._waiters)
                self._waiters.clear()
            for loop, ev in waiters:
                loop.call_soon_threadsafe(ev.set)


    _GATES_LOCK = threading.Lock()
    _GATES: dict[str, _CrossThreadGate] = {}


    def _gate_for(stream_id: str) -> _CrossThreadGate:
        with _GATES_LOCK:
            gate = _GATES.get(stream_id)
            if gate is None:
                gate = _CrossThreadGate()
                _GATES[stream_id] = gate
            return gate


    async def _asgi_sse_app(scope: Any, receive: Any, send: Any) -> None:
        raw_qs = scope.get("query_string", b"")
        qs = raw_qs.decode("latin-1") if isinstance(raw_qs, bytes) else str(raw_qs)
        stream_id = qs.removeprefix("id=") or "default-asgi"
        gate = _gate_for(stream_id)

        async def _events() -> AsyncIterator[SseEvent]:
            yield SseEvent(data="asgi-first", id="1", event="tick")
            await gate.wait()
            yield SseEvent(data="asgi-second", id="2", event="tick")

        resp = SseResponse(_events())
        await resp(scope, receive, send)


    class _RsgiStreamApp:
        async def __rsgi__(self, scope: RsgiScope, protocol: RsgiHttpProtocol) -> None:
            qs = scope.query_string or ""
            stream_id = qs.removeprefix("id=") or "default-rsgi"
            gate = _gate_for(stream_id)
            stream = protocol.response_stream(
                200,
                [("content-type", "text/event-stream"), ("cache-control", "no-cache")],
            )
            await stream.send_str("data: rsgi-first\\n\\n")
            await gate.wait()
            await stream.send_bytes(b"data: rsgi-second\\n\\n")


    app = Vertebra()


    @app.get("/health")
    def health() -> bytes:
        return b"ok"


    @app.post("/gate/open")
    async def open_gate(id: str = "default") -> bytes:
        _gate_for(id).set()
        return b"opened"


    @app.get("/native/sse")
    async def native_sse(id: str = "default-native") -> tuple[int, dict[str, str], AsyncIterator[bytes]]:
        gate = _gate_for(id)

        async def _chunks() -> AsyncIterator[bytes]:
            yield b"data: native-first\\n\\n"
            await gate.wait()
            yield b"data: native-second\\n\\n"

        return (
            200,
            {"content-type": "text/event-stream", "cache-control": "no-cache"},
            _chunks(),
        )


    app.mount("/asgi", _asgi_sse_app, protocol="asgi")
    app.mount("/rsgi", _RsgiStreamApp(), protocol="rsgi")
    """
)


type HttpExchange = tuple[int, dict[str, str], bytes, list[bytes]]
"""Status code, lower-cased response headers, de-chunked body, and chunk payloads in wire order."""


class LiveServerHandle(msgspec.Struct, frozen=True):
    """Connection metadata for a running vertebra-server subprocess."""

    host: str
    port: int
    topology: str


@contextlib.contextmanager
def launch_vertebra_server(
    module_source: str,
    topology: str,
    tmp_path_factory: pytest.TempPathFactory,
    *,
    extra_env: Mapping[str, str] | None = None,
) -> Generator[LiveServerHandle]:
    """Run ``module_source:app`` on vertebra-server in ``topology`` until the context exits.

    Args:
        module_source: Python source of an application module that defines ``app`` and
            serves ``GET /health`` with ``ok``.
        topology: ``embedded`` or ``shm``.
        tmp_path_factory: Factory for the directory that holds the module.
        extra_env: Variables added to the server environment.

    Yields:
        The address and topology of the healthy server.
    """
    repo_root = Path(__file__).resolve().parents[5]
    try:
        binary_path = find_server_binary()
    except SystemExit:
        pytest.skip("vertebra-server binary not built yet (https://github.com/cofin/vertebra/issues/82)")

    app_dir = tmp_path_factory.mktemp(f"vtb_srv_{topology}")
    module_name = f"vtb_live_app_{app_dir.name}"
    (app_dir / f"{module_name}.py").write_text(module_source, encoding="utf-8")

    port = _reserve_ephemeral_port()
    env = dict(os.environ)
    env["VERTEBRA_SERVER_BINARY"] = str(binary_path)
    EmbeddedPythonRuntime.detect().apply(env)
    env["VERTEBRA_SHM_PROFILE"] = "compact"
    vtb_pkg_root = str(Path(_vtb_cli.__file__).resolve().parents[2])
    py_paths = [str(app_dir), vtb_pkg_root, *(p for p in sys.path if p), str(repo_root / "src" / "py")]
    env["PYTHONPATH"] = os.pathsep.join(py_paths)
    if extra_env:
        env.update(extra_env)

    cmd = [
        sys.executable,
        "-c",
        "from vertebra.cli import cli; cli()",
        "run",
        "--host",
        "127.0.0.1",
        "--port",
        str(port),
        "--workers",
        "1",
        "--topology",
        topology,
        "--no-banner",
        f"{module_name}:app",
    ]
    proc = subprocess.Popen(
        cmd,
        cwd=str(repo_root),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=hasattr(os, "killpg"),
        creationflags=0 if hasattr(os, "killpg") else getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0),
    )
    try:
        _wait_until_healthy("127.0.0.1", port, proc)
        yield LiveServerHandle(host="127.0.0.1", port=port, topology=topology)
    finally:
        if proc.poll() is None:
            kill_process_group(proc, signal.SIGTERM)
            try:
                proc.wait(timeout=5.0)
            except subprocess.TimeoutExpired:
                kill_process_group(proc)
                proc.wait(timeout=2.0)


@pytest.fixture(scope="module", params=["embedded", "shm"])
def live_vertebra_server(
    request: pytest.FixtureRequest,
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[LiveServerHandle]:
    """Start vertebra-server in embedded or SHM mode against the streaming fixture app."""
    with launch_vertebra_server(_STREAMING_FIXTURE_MODULE, str(request.param), tmp_path_factory) as handle:
        yield handle


class VtbRun(msgspec.Struct, frozen=True):
    """A ``vtb run`` process started by :func:`serve_vtb_run`."""

    port: int
    proc: subprocess.Popen[str]
    healthy: bool


def spawn_vtb_run(
    tmp_path: Path,
    topology: str,
    module_name: str,
    module_source: str,
    port: int,
    extra_env: Mapping[str, str],
    workers: int = 1,
) -> subprocess.Popen[str]:
    """Start ``vtb run <module_name>:app`` with ``RUST_LOG`` unset and output captured to files in ``tmp_path``.

    Skips the calling test when the ``vertebra-server`` binary is missing.

    Returns:
        The running ``vtb run`` process; ``stdout.log`` and ``stderr.log`` in ``tmp_path`` receive its output.
    """
    repo_root = Path(__file__).resolve().parents[5]
    try:
        binary_path = find_server_binary()
    except SystemExit:
        pytest.skip("vertebra-server binary not built yet")

    (tmp_path / f"{module_name}.py").write_text(module_source, encoding="utf-8")
    env = dict(os.environ)
    for name in ("RUST_LOG", "VERTEBRA_LOG_LEVEL", "VERTEBRA_LOG_FORMAT"):
        env.pop(name, None)
    env["VERTEBRA_SERVER_BINARY"] = str(binary_path)
    EmbeddedPythonRuntime.detect().apply(env)
    env["VERTEBRA_SHM_PROFILE"] = "compact"
    vtb_pkg_root = str(Path(_vtb_cli.__file__).resolve().parents[2])
    py_paths = [str(tmp_path), vtb_pkg_root, *(p for p in sys.path if p), str(repo_root / "src" / "py")]
    env["PYTHONPATH"] = os.pathsep.join(py_paths)
    env.update(extra_env)

    with (
        (tmp_path / "stdout.log").open("w", encoding="utf-8") as out,
        (tmp_path / "stderr.log").open("w", encoding="utf-8") as err,
    ):
        return subprocess.Popen(
            [
                sys.executable,
                "-c",
                "from vertebra.cli import cli; cli()",
                "run",
                "--host",
                "127.0.0.1",
                "--port",
                str(port),
                "--workers",
                str(workers),
                "--topology",
                topology,
                "--no-banner",
                f"{module_name}:app",
            ],
            cwd=str(repo_root),
            env=env,
            stdout=out,
            stderr=err,
            text=True,
            start_new_session=hasattr(os, "killpg"),
            creationflags=0 if hasattr(os, "killpg") else getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0),
        )


def kill_process_group(proc: subprocess.Popen[str], sig: int | None = None) -> None:
    """Signal the server process group (or process tree on Windows), ignoring one that already exited."""
    with contextlib.suppress(OSError, ProcessLookupError, PermissionError):
        if sys.platform == "win32":
            result = subprocess.run(
                ["taskkill", "/T", "/F", "/PID", str(proc.pid)],
                check=False,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            if result.returncode != 0 and proc.poll() is None:
                proc.kill()
        elif hasattr(os, "killpg"):
            target_sig = signal.SIGKILL if sig is None else sig
            os.killpg(proc.pid, target_sig)
        elif sig is None:
            proc.kill()
        else:
            proc.terminate()


@contextlib.contextmanager
def serve_vtb_run(
    tmp_path: Path,
    topology: str,
    module_name: str,
    module_source: str,
    extra_env: Mapping[str, str] | None = None,
    workers: int = 1,
) -> Generator[VtbRun]:
    """Run ``module_source`` under ``vtb run`` on a free port, then stop its process group on exit.

    The context waits up to 15 seconds for ``GET /health`` to answer and records whether it did, so a
    caller decides when to assert health against the full ``stderr.log``.

    Args:
        tmp_path: Directory that receives the module, ``stdout.log``, and ``stderr.log``.
        topology: ``embedded`` or ``shm``.
        module_name: Module name the server imports ``app`` from.
        module_source: Python source of the module.
        extra_env: Variables added to the server environment.
        workers: Number of worker processes passed to ``--workers``.

    Yields:
        The port, the process, and whether ``/health`` answered; ``proc.returncode`` is set once the context exits.
    """
    port = _reserve_ephemeral_port()
    proc = spawn_vtb_run(tmp_path, topology, module_name, module_source, port, extra_env or {}, workers=workers)
    try:
        yield VtbRun(port=port, proc=proc, healthy=_wait_for_health(port, proc))
    finally:
        kill_process_group(proc, signal.SIGTERM)
        try:
            proc.wait(timeout=10.0)
        except subprocess.TimeoutExpired:
            kill_process_group(proc)
            proc.wait(timeout=2.0)


def http_request(port: int, method: str, target: str, headers: Mapping[str, str] | None = None) -> HttpExchange:
    """Send one HTTP/1.1 request to localhost ``port`` and read the response until the server closes.

    Args:
        port: Localhost port of the server.
        method: Request method.
        target: Request target.
        headers: Request headers; ``Host`` here replaces the default ``127.0.0.1:<port>``.

    Returns:
        The status code, lower-cased response headers, the body with chunked framing removed, and the
        chunk payloads in wire order (empty unless the response is chunked).
    """
    head, body = _exchange(port, method, target, headers)
    status_line, *header_lines = head.decode("latin-1").split("\r\n")
    parsed: dict[str, str] = {}
    for line in header_lines:
        name, _, value = line.partition(":")
        parsed[name.strip().lower()] = value.strip()
    chunked = parsed.get("transfer-encoding") == "chunked"
    chunks = _chunks(body) if chunked else []
    if chunked:
        body = b"".join(chunks)
    return int(status_line.split()[1]), parsed, body, chunks


def http_get(port: int, target: str) -> tuple[bytes, bytes]:
    """Send ``GET target`` to localhost ``port`` and return the lower-cased response head and the raw body."""
    head, body = _exchange(port, "GET", target, None)
    return head.lower(), body


def recv_until_eof(sock: socket.socket) -> bytes:
    """Read remaining bytes from ``sock`` until EOF."""
    buf = bytearray()
    while True:
        chunk = sock.recv(4096)
        if not chunk:
            break
        buf.extend(chunk)
    return bytes(buf)


def _exchange(port: int, method: str, target: str, headers: Mapping[str, str] | None) -> tuple[bytes, bytes]:
    """Send one ``Connection: close`` request to localhost ``port`` and split the response at the blank line.

    Returns:
        The response head and the raw body.
    """
    merged = {"Host": f"127.0.0.1:{port}", "Connection": "close", **(headers or {})}
    lines = [f"{method} {target} HTTP/1.1", *(f"{name}: {value}" for name, value in merged.items())]
    with socket.create_connection(("127.0.0.1", port), timeout=5.0) as sock:
        sock.sendall(("\r\n".join(lines) + "\r\n\r\n").encode("ascii"))
        raw = recv_until_eof(sock)
    head, _, body = raw.partition(b"\r\n\r\n")
    return head, body


def _chunks(body: bytes) -> list[bytes]:
    """Split an HTTP/1.1 chunked body into its non-empty chunk payloads."""
    payloads: list[bytes] = []
    rest = body
    while rest:
        size_line, _, rest = rest.partition(b"\r\n")
        size = int(size_line.split(b";")[0], 16)
        if size == 0:
            break
        payloads.append(rest[:size])
        rest = rest[size + 2 :]
    return payloads


def _wait_for_health(port: int, proc: subprocess.Popen[str]) -> bool:
    """Poll ``GET /health`` on localhost ``port`` for up to 15 seconds while ``proc`` runs.

    Returns:
        Whether ``/health`` answered ``200 ok`` before ``proc`` exited or the deadline passed.
    """
    deadline = time.monotonic() + 15.0
    request_bytes = f"GET /health HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n".encode("ascii")
    with selectors.DefaultSelector() as selector:
        while time.monotonic() < deadline and proc.poll() is None:
            if _probe_health_nonblocking(
                selector, "127.0.0.1", port, request_bytes, min(deadline, time.monotonic() + 0.5)
            ):
                return True
            time.sleep(0.05)
    return False


class _WorkerPortAllocator:
    """Allocate localhost TCP ports from disjoint per-xdist-worker bands outside OS ephemeral ranges."""

    _RANGE_START = 16000
    _PORTS_PER_WORKER = 256
    _WORKER_BAND_COUNT = 40

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._offset = 0

    def reserve(self) -> int:
        """Bind and release the next unused port in this worker's disjoint band."""
        base = self._worker_base()
        with self._lock:
            start_offset = self._offset
            for step in range(self._PORTS_PER_WORKER):
                offset = (start_offset + step) % self._PORTS_PER_WORKER
                candidate = base + offset
                with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                    try:
                        sock.bind(("127.0.0.1", candidate))
                    except OSError:
                        continue
                    self._offset = (offset + 1) % self._PORTS_PER_WORKER
                    return candidate
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind(("127.0.0.1", 0))
            return int(sock.getsockname()[1])

    @classmethod
    def _worker_base(cls) -> int:
        worker = os.environ.get("PYTEST_XDIST_WORKER", "")
        if worker.startswith("gw") and worker[2:].isdigit():
            band = int(worker[2:]) % cls._WORKER_BAND_COUNT
        else:
            band = os.getpid() % cls._WORKER_BAND_COUNT
        return cls._RANGE_START + band * cls._PORTS_PER_WORKER


_PORT_ALLOCATOR = _WorkerPortAllocator()


def _reserve_ephemeral_port() -> int:
    """Reserve and release a free localhost TCP port from this worker's disjoint port band."""
    return _PORT_ALLOCATOR.reserve()


def _probe_health_nonblocking(
    selector: selectors.BaseSelector,
    host: str,
    port: int,
    request_bytes: bytes,
    deadline: float,
) -> bool:
    """Attempt one non-blocking HTTP /health handshake bounded by ``deadline``."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setblocking(False)
    try:
        err = sock.connect_ex((host, port))
        if err not in (0, errno.EINPROGRESS, errno.EALREADY, errno.EWOULDBLOCK):
            return False
        selector.register(sock, selectors.EVENT_WRITE)
        while time.monotonic() < deadline:
            remaining = min(0.05, max(0.0, deadline - time.monotonic()))
            events = selector.select(timeout=remaining)
            for key, _ in events:
                if key.fileobj is sock:
                    so_err = sock.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR)
                    if so_err != 0:
                        return False
                    sock.sendall(request_bytes)
                    selector.modify(sock, selectors.EVENT_READ)
                    break
            else:
                continue
            break
        else:
            return False

        response = bytearray()
        while time.monotonic() < deadline:
            remaining = min(0.05, max(0.0, deadline - time.monotonic()))
            events = selector.select(timeout=remaining)
            for key, _ in events:
                if key.fileobj is sock:
                    chunk = sock.recv(4096)
                    if not chunk:
                        return response.startswith(b"HTTP/1.1 200") and b"ok" in response
                    response.extend(chunk)
                    if response.startswith(b"HTTP/1.1 200") and b"ok" in response:
                        return True
    except OSError:
        return False
    else:
        return False
    finally:
        with contextlib.suppress(KeyError, ValueError):
            selector.unregister(sock)
        sock.close()


def _wait_until_healthy(host: str, port: int, proc: subprocess.Popen[str]) -> None:
    """Wait for HTTP 200 /health readiness via selector events or fail with subprocess output."""
    deadline = time.monotonic() + 15.0
    request_bytes = f"GET /health HTTP/1.1\r\nHost: {host}:{port}\r\nConnection: close\r\n\r\n".encode("ascii")
    captured: dict[str, list[bytes]] = {"stdout": [], "stderr": []}
    with selectors.DefaultSelector() as selector:
        for stream_name, pipe in (("stdout", proc.stdout), ("stderr", proc.stderr)):
            if pipe is not None:
                os.set_blocking(pipe.fileno(), False)
                selector.register(pipe, selectors.EVENT_READ, data=stream_name)

        while time.monotonic() < deadline:
            if proc.poll() is not None:
                stdout_tail, stderr_tail = proc.communicate(timeout=2.0)
                stdout = b"".join(captured["stdout"]).decode("utf-8", errors="replace") + stdout_tail
                stderr = b"".join(captured["stderr"]).decode("utf-8", errors="replace") + stderr_tail
                msg = (
                    f"vertebra-server exited prematurely (code={proc.returncode}):\n"
                    f"STDOUT:\n{stdout}\nSTDERR:\n{stderr}"
                )
                raise RuntimeError(msg)

            if _probe_health_nonblocking(selector, host, port, request_bytes, min(deadline, time.monotonic() + 0.5)):
                return

            remaining = min(0.05, max(0.0, deadline - time.monotonic()))
            for key, _ in selector.select(timeout=remaining):
                if isinstance(key.data, str):
                    fd = key.fd
                    try:
                        chunk = os.read(fd, 4096)
                    except BlockingIOError:
                        continue
                    if not chunk:
                        selector.unregister(key.fileobj)
                    else:
                        captured[key.data].append(chunk)

    proc.kill()
    stdout_tail, stderr_tail = proc.communicate(timeout=2.0)
    stdout = b"".join(captured["stdout"]).decode("utf-8", errors="replace") + stdout_tail
    stderr = b"".join(captured["stderr"]).decode("utf-8", errors="replace") + stderr_tail
    msg = f"Timed out waiting for vertebra-server on {host}:{port}:\nSTDOUT:\n{stdout}\nSTDERR:\n{stderr}"
    raise TimeoutError(msg)
