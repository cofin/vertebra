"""Shared fixtures and helpers for CLI unit tests."""

import importlib
import socket
import sys
import types
from collections.abc import Callable, Sequence
from typing import Any

import pytest
from click.testing import CliRunner

from vertebra.di import Provider
from vertebra.framework import Vertebra
from vertebra.framework.queues import QueueConfig, QueueService
from vertebra.utils.serializers import decode_json


@pytest.fixture
def runner() -> CliRunner:
    """Return a Click CLI test runner."""
    return CliRunner()


@pytest.fixture
def register_stub_app(monkeypatch: pytest.MonkeyPatch) -> Callable[..., Vertebra]:
    """Return a helper that registers a stub ``Vertebra`` module in ``sys.modules``."""

    def _register(module_name: str = "sample_app", *, with_queue: bool = False) -> Vertebra:
        dependencies: dict[Any, Any] = {}
        if with_queue:
            qs = QueueService(QueueConfig(backend_url="memory://"))
            dependencies[QueueService] = Provider.value(qs, key=QueueService, scope="app")
        app = Vertebra(dependencies=dependencies)
        mod = types.ModuleType(module_name)
        mod.__dict__["app"] = app
        monkeypatch.setitem(sys.modules, module_name, mod)
        return app

    return _register


@pytest.fixture
def fake_supervisor(
    monkeypatch: pytest.MonkeyPatch,
) -> Callable[..., dict[str, Any]]:
    """Return a helper that stubs ``build_server_command`` and ``run_supervisor`` on target modules."""

    def _install(
        *modules: Any,
        server_cmd: list[str] | None = None,
        on_call: Callable[[dict[str, Any]], None] | None = None,
        return_code: int = 0,
    ) -> dict[str, Any]:
        captured: dict[str, Any] = {"calls": []}
        resolved_cmd = ["vertebra-server"] if server_cmd is None else list(server_cmd)

        def _stub_run_supervisor(**kwargs: Any) -> int:
            if "server_cmd" in kwargs:
                captured["cmd"] = kwargs["server_cmd"]
            if "env" in kwargs:
                captured["env"] = dict(kwargs["env"])
            if "drain_timeout_ms" in kwargs:
                captured["drain_timeout_ms"] = kwargs["drain_timeout_ms"]
            if "shutdown_timeout_ms" in kwargs:
                captured["shutdown_timeout_ms"] = kwargs["shutdown_timeout_ms"]
            captured["calls"].append(dict(kwargs))
            if on_call is not None:
                on_call(kwargs)
            return return_code

        targets: Sequence[Any] = modules or (importlib.import_module("vertebra.cli.run"),)
        for target in targets:
            mod = importlib.import_module(target) if isinstance(target, str) else target
            monkeypatch.setattr(mod, "build_server_command", lambda: list(resolved_cmd))
            monkeypatch.setattr(mod, "run_supervisor", _stub_run_supervisor)
        return captured

    return _install


@pytest.fixture
def fake_execute_worker_cli(
    monkeypatch: pytest.MonkeyPatch,
) -> Callable[..., dict[str, Any]]:
    """Return a helper that stubs ``vertebra.cli.workers.execute_worker_cli`` and records arguments."""

    def _install(*, return_code: int = 0) -> dict[str, Any]:
        recorded: dict[str, Any] = {}

        def _stub_execute(
            app_path: str,
            *,
            oneshot_job: str | None = None,
            payload: Any = None,
            **options: Any,
        ) -> int:
            recorded.clear()
            recorded["app_path"] = app_path
            recorded["oneshot_job"] = oneshot_job
            recorded["payload"] = payload
            recorded.update(options)
            return return_code

        monkeypatch.setattr("vertebra.cli.workers.execute_worker_cli", _stub_execute)
        return recorded

    return _install


@pytest.fixture
def http_get_json() -> Callable[[int, str], tuple[int, dict[str, Any]]]:
    """Return a helper that sends an HTTP/1.1 GET request to 127.0.0.1 and decodes the JSON response."""

    def _get(port: int, path: str) -> tuple[int, dict[str, Any]]:
        with socket.create_connection(("127.0.0.1", port), timeout=2.0) as client:
            client.sendall(f"GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n".encode("ascii"))
            chunks: list[bytes] = []
            while True:
                chunk = client.recv(4096)
                if not chunk:
                    break
                chunks.append(chunk)
        raw = b"".join(chunks)
        header_bytes, _, body_bytes = raw.partition(b"\r\n\r\n")
        status_line = header_bytes.split(b"\r\n", 1)[0].decode("ascii")
        status_code = int(status_line.split(" ", 2)[1])
        payload = decode_json(body_bytes)
        assert isinstance(payload, dict)
        return status_code, payload

    return _get
