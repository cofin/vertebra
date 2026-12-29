"""Unit tests for lazy import-string mounts, longest-prefix fallback, and CLI --mount composition."""

import contextlib
import importlib
import sys
import threading
from collections.abc import Callable, Iterator
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest
from click.testing import CliRunner

from vertebra import get
from vertebra._vertebra import Request
from vertebra.cli import run as cli_run_mod
from vertebra.cli.launch import ServerLaunchEnv
from vertebra.framework.app import Vertebra
from vertebra.framework.middleware import CORSConfig
from vertebra.server import worker as worker_module
from vertebra.server.dispatch.batch import _MOUNT_HANDLER_MASK, partition_batch
from vertebra.server.mounts import runners as mount_runners_module
from vertebra.server.mounts.runners import MountedAppRunner
from vertebra.server.mounts.spec import (
    MOUNT_ENTRYPOINT_APP_PATH,
    MountSpec,
    _instantiate_mount_runners,
    build_mounted_app_from_env,
    deserialize_mount_specs,
    load_mounts_pyproject_config,
    merge_mount_specs,
    parse_mount_spec,
    resolve_mount_target,
    serialize_mount_specs,
)
from vertebra.server.worker import Worker, WorkerStartupError
from vertebra.supervisor import integration as supervisor_integration
from vertebra.supervisor.integration import ensure_vertebra_integration, enter_app_server_lifespan
from vertebra.utils.module_loader import import_app


def _write_temp_mount_module(tmp_path: Path, name: str, source: str) -> str:
    """Write a temporary Python module and return its importable module name."""
    file_path = tmp_path / f"{name}.py"
    file_path.write_text(source, encoding="utf-8")
    return name


def test_app_mount_string_is_lazy_by_default_and_eager_when_requested(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify Vertebra.mount() defers importing string targets by default and resolves when lazy=False."""
    monkeypatch.syspath_prepend(str(tmp_path))
    mod_name = _write_temp_mount_module(
        tmp_path,
        "lazy_mount_probe_mod",
        (
            "async def asgi_app(scope, receive, send):\n"
            "    await send({'type': 'http.response.start', 'status': 200, 'headers': []})\n"
            "    await send({'type': 'http.response.body', 'body': b'ok'})\n"
            "\n"
            "def wsgi_app(environ, start_response):\n"
            "    start_response('200 OK', [('Content-Type', 'text/plain')])\n"
            "    return [b'wsgi']\n"
            "\n"
            "def create_wsgi():\n"
            "    return wsgi_app\n"
        ),
    )
    sys.modules.pop(mod_name, None)

    app = Vertebra()
    app.mount("/api", f"{mod_name}:asgi_app", protocol="asgi")
    app.mount("/legacy", f"{mod_name}:create_wsgi()", protocol="wsgi")

    assert mod_name not in sys.modules
    assert app.mounts == (
        ("/api", f"{mod_name}:asgi_app", "asgi"),
        ("/legacy", f"{mod_name}:create_wsgi()", "wsgi"),
    )

    ensure_vertebra_integration(app, native=True)
    with enter_app_server_lifespan(app, native=True):
        assert mod_name not in sys.modules

    eager_app = Vertebra()
    eager_app.mount("/legacy", f"{mod_name}:create_wsgi()", protocol="wsgi", lazy=False)
    assert mod_name in sys.modules
    assert callable(eager_app.mounts[0][1])

    sys.modules.pop(mod_name, None)


def test_app_mount_rejects_malformed_string_target_eagerly() -> None:
    """Verify Vertebra.mount() rejects malformed import strings immediately even when lazy=True."""
    app = Vertebra()
    with pytest.raises(ValueError, match="module:attr"):
        app.mount("/api", "not_a_valid_target", protocol="asgi")

    with pytest.raises(ValueError, match="non-empty"):
        app.mount("/api", "pkg:", protocol="asgi")


def test_instantiate_mount_runners_resolves_mixed_lazy_asgi_wsgi_rsgi(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify _instantiate_mount_runners resolves lazy ASGI, WSGI, and RSGI string mounts."""
    monkeypatch.syspath_prepend(str(tmp_path))
    mod_name = _write_temp_mount_module(
        tmp_path,
        "mixed_mount_apps_mod",
        (
            "async def asgi_app(scope, receive, send):\n"
            "    await send({'type': 'http.response.start', 'status': 200, 'headers': []})\n"
            "    await send({'type': 'http.response.body', 'body': b'asgi'})\n"
            "\n"
            "def wsgi_app(environ, start_response):\n"
            "    start_response('200 OK', [('Content-Type', 'text/plain')])\n"
            "    return [b'wsgi']\n"
            "\n"
            "async def rsgi_app(scope, proto):\n"
            "    proto.response_bytes(200, [], b'rsgi')\n"
        ),
    )
    sys.modules.pop(mod_name, None)

    app = Vertebra()
    app.mount("/api", f"{mod_name}:asgi_app", protocol="asgi")
    app.mount("/legacy", f"{mod_name}:wsgi_app", protocol="wsgi")
    app.mount("/stream", f"{mod_name}:rsgi_app", protocol="rsgi")
    assert mod_name not in sys.modules

    runners = _instantiate_mount_runners(app.mounts)
    assert mod_name in sys.modules
    assert [(prefix, proto) for prefix, _runner, proto in runners] == [
        ("/api", "asgi"),
        ("/legacy", "wsgi"),
        ("/stream", "rsgi"),
    ]
    sys.modules.pop(mod_name, None)


def test_worker_startup_raises_worker_startup_error_on_bad_lazy_mount() -> None:
    """Verify Worker.run() raises WorkerStartupError with stage 'import' when a lazy mount fails."""
    worker = Worker(
        handlers={},
        mounts=[("/broken", "nonexistent_vertebra_mount_pkg_xyz:app", "asgi")],
    )
    with pytest.raises(WorkerStartupError) as exc_info:
        worker.run()
    assert exc_info.value.prefix == "/broken"
    assert exc_info.value.phase == "import"


def test_partition_batch_routes_mount_ids_and_leaves_unencoded_ids_unmatched() -> None:
    """Verify partition_batch routes mount-encoded handler IDs directly and sends unencoded IDs to unmatched."""
    mount_runners: list[tuple[str, Any, str]] = [
        ("", object(), "asgi"),
        ("/api", object(), "asgi"),
        ("/api/v2", object(), "wsgi"),
    ]
    batch = [
        Request.from_parts("GET", "/api/v2/users", request_id=1, handler_id=_MOUNT_HANDLER_MASK | 2),
        Request.from_parts("GET", "/api/items", request_id=2, handler_id=_MOUNT_HANDLER_MASK | 1),
        Request.from_parts("GET", "/home", request_id=3, handler_id=_MOUNT_HANDLER_MASK | 0),
        Request.from_parts("GET", "/api/v2/unencoded", request_id=4, handler_id=0),
    ]
    plan = partition_batch(batch, {}, mount_runners)

    assert [req.path for _idx, req in plan.mounts["/api/v2"]] == ["/api/v2/users"]
    assert [req.path for _idx, req in plan.mounts["/api"]] == ["/api/items"]
    assert [req.path for _idx, req in plan.mounts[""]] == ["/home"]
    assert [req.path for _idx, req in plan.unmatched] == ["/api/v2/unencoded"]


def test_parse_serialize_merge_and_pyproject_mounts(tmp_path: Path) -> None:
    """Verify CLI mount parsing, JSON roundtrip, pyproject.toml loading, and override merging."""
    spec_asgi = parse_mount_spec("/api=pkg.asgi:app")
    spec_wsgi = parse_mount_spec("/legacy/=pkg.wsgi:create_app()@wsgi")
    spec_root = parse_mount_spec("/=pkg.root:app@asgi")

    assert spec_asgi == MountSpec(prefix="/api", target="pkg.asgi:app", protocol="auto")
    assert spec_wsgi == MountSpec(prefix="/legacy", target="pkg.wsgi:create_app()", protocol="wsgi")
    assert spec_root == MountSpec(prefix="", target="pkg.root:app", protocol="asgi")

    roundtripped = deserialize_mount_specs(serialize_mount_specs([spec_asgi, spec_wsgi, spec_root]))
    assert roundtripped == (spec_asgi, spec_wsgi, spec_root)

    pyproject = tmp_path / "pyproject.toml"
    pyproject.write_text(
        (
            "[tool.vertebra.mounts]\n"
            '"/api" = "pkg.asgi:app@asgi"\n'
            '"/legacy" = { target = "pkg.wsgi:app", protocol = "wsgi" }\n'
        ),
        encoding="utf-8",
    )
    loaded = load_mounts_pyproject_config(tmp_path)
    assert loaded == (
        MountSpec(prefix="/api", target="pkg.asgi:app", protocol="asgi"),
        MountSpec(prefix="/legacy", target="pkg.wsgi:app", protocol="wsgi"),
    )

    merged = merge_mount_specs(loaded, [MountSpec(prefix="/api", target="override.asgi:app", protocol="asgi")])
    assert merged == (
        MountSpec(prefix="/api", target="override.asgi:app", protocol="asgi"),
        MountSpec(prefix="/legacy", target="pkg.wsgi:app", protocol="wsgi"),
    )

    with pytest.raises(ValueError, match="PREFIX=MODULE:ATTR"):
        parse_mount_spec("missing_equals")
    with pytest.raises(ValueError, match="Invalid mount protocol"):
        parse_mount_spec("/api=pkg.asgi:app@graphql")


def test_build_mounted_app_from_env_and_module_entrypoint(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify vertebra.server.mounts.spec:app constructs a lazy composite Vertebra from VERTEBRA_MOUNTS."""
    monkeypatch.syspath_prepend(str(tmp_path))
    base_mod = _write_temp_mount_module(
        tmp_path,
        "base_native_app_mod",
        (
            "from vertebra.framework.app import Vertebra\n"
            "app = Vertebra()\n"
            "@app.get('/health')\n"
            "def health() -> bytes:\n"
            "    return b'ok'\n"
        ),
    )
    sys.modules.pop(base_mod, None)

    specs = (
        MountSpec(prefix="/api", target="unloaded_api_mod:app", protocol="asgi"),
        MountSpec(prefix="/legacy", target="unloaded_wsgi_mod:app", protocol="wsgi"),
    )
    env = ServerLaunchEnv(
        app_path=MOUNT_ENTRYPOINT_APP_PATH,
        host="127.0.0.1",
        port=8000,
        mounts=specs,
        base_app_path=f"{base_mod}:app",
    ).to_environ(base={})

    assert env["VERTEBRA_APP"] == MOUNT_ENTRYPOINT_APP_PATH
    assert env["VERTEBRA_BASE_APP"] == f"{base_mod}:app"
    assert deserialize_mount_specs(env["VERTEBRA_MOUNTS"]) == specs

    monkeypatch.setenv("VERTEBRA_MOUNTS", env["VERTEBRA_MOUNTS"])
    monkeypatch.setenv("VERTEBRA_BASE_APP", env["VERTEBRA_BASE_APP"])

    composite = import_app(MOUNT_ENTRYPOINT_APP_PATH)
    assert isinstance(composite, Vertebra)
    assert len(composite.routes) == 1
    assert composite.mounts == (
        ("/api", "unloaded_api_mod:app", "asgi"),
        ("/legacy", "unloaded_wsgi_mod:app", "wsgi"),
    )
    assert "unloaded_api_mod" not in sys.modules
    assert "unloaded_wsgi_mod" not in sys.modules

    standalone = build_mounted_app_from_env({"VERTEBRA_MOUNTS": env["VERTEBRA_MOUNTS"]})
    assert isinstance(standalone, Vertebra)
    assert standalone.mounts == (
        ("/api", "unloaded_api_mod:app", "asgi"),
        ("/legacy", "unloaded_wsgi_mod:app", "wsgi"),
    )
    sys.modules.pop(base_mod, None)


_OVERRIDE_BASE_SOURCE = """
from vertebra.framework.app import Vertebra


async def spa(scope, receive, send):
    return None


async def other(scope, receive, send):
    return None


async def api_a(scope, receive, send):
    return None


async def api_b(scope, receive, send):
    return None


async def extra(scope, receive, send):
    return None


app = Vertebra()
app.mount("/", spa, protocol="asgi")
app.mount("/api", api_a, protocol="asgi")
app.mount("/x", extra, protocol="asgi")
"""


def test_mount_overrides_replace_base_app_mounts_at_the_same_prefix(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """CLI and pyproject mounts replace the base app's own mount at the same prefix and keep the others in place."""
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setattr(worker_module.runtime, "get_request_notify_fd", lambda: -1)
    mod = _write_temp_mount_module(tmp_path, "override_base_mod", _OVERRIDE_BASE_SOURCE)
    sys.modules.pop(mod, None)
    overrides = [
        parse_mount_spec(raw) for raw in (f"/={mod}:other@asgi", f"/api/={mod}:api_b@asgi", f"/new={mod}:extra")
    ]

    composite = build_mounted_app_from_env(
        {"VERTEBRA_BASE_APP": f"{mod}:app", "VERTEBRA_MOUNTS": serialize_mount_specs(overrides)}
    )
    base_module = sys.modules[mod]

    assert composite is base_module.app
    assert composite.mounts == (
        ("", f"{mod}:other", "asgi"),
        ("/api", f"{mod}:api_b", "asgi"),
        ("/x", base_module.extra, "asgi"),
        ("/new", f"{mod}:extra", "auto"),
    )
    app_worker = Worker(composite)
    with _started_runtime(app_worker) as runtime:
        assert list(runtime.mount_lookup) == ["", "/api", "/x", "/new"]
        assert app_worker._ws_bridge is not None
        assert app_worker._ws_bridge._root_target is not None
        assert app_worker._ws_bridge._root_target.app is base_module.other
    sys.modules.pop(mod, None)


def test_cli_run_accepts_repeatable_mount_option(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify vtb run --mount configures VERTEBRA_MOUNTS without requiring a positional APP."""
    captured: dict[str, Any] = {}

    def _fake_supervisor(
        *,
        server_cmd: list[str],
        env: dict[str, str],
        drain_timeout_ms: int,
        shutdown_timeout_ms: int,
    ) -> int:
        captured["env"] = dict(env)
        return 0

    monkeypatch.setattr(cli_run_mod, "build_server_command", lambda: ["vertebra-server"])
    monkeypatch.setattr(cli_run_mod, "run_supervisor", _fake_supervisor)

    runner = CliRunner()
    result = runner.invoke(
        cli_run_mod.run,
        [
            "--mount",
            "/api=pkg.asgi:app@asgi",
            "--mount",
            "/legacy=pkg.wsgi:app@wsgi",
            "--no-banner",
        ],
    )
    assert result.exit_code == 0, result.output
    assert captured["env"]["VERTEBRA_APP"] == MOUNT_ENTRYPOINT_APP_PATH
    assert deserialize_mount_specs(captured["env"]["VERTEBRA_MOUNTS"]) == (
        MountSpec(prefix="/api", target="pkg.asgi:app", protocol="asgi"),
        MountSpec(prefix="/legacy", target="pkg.wsgi:app", protocol="wsgi"),
    )


def test_resolve_mount_target_rejects_non_callable_factory(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify resolve_mount_target raises ValueError when a '()' factory target is not callable."""
    monkeypatch.syspath_prepend(str(tmp_path))
    mod_name = _write_temp_mount_module(tmp_path, "non_callable_factory_mod", "NOT_CALLABLE = 123\n")
    sys.modules.pop(mod_name, None)

    with pytest.raises(ValueError, match="not callable"):
        resolve_mount_target(f"{mod_name}:NOT_CALLABLE()", prefix="/bad")
    sys.modules.pop(mod_name, None)


async def _asgi_app(scope: dict[str, Any], receive: Any, send: Any) -> None:
    """Answer lifespan events and reply ``200`` to HTTP requests."""
    if scope["type"] == "lifespan":
        while True:
            message = await receive()
            if message["type"] == "lifespan.startup":
                await send({"type": "lifespan.startup.complete"})
            else:
                await send({"type": "lifespan.shutdown.complete"})
                return
    await send({"type": "http.response.start", "status": 200, "headers": []})
    await send({"type": "http.response.body", "body": b"asgi"})


def _wsgi_app(environ: dict[str, Any], start_response: Any) -> list[bytes]:
    """Reply ``200`` to every request."""
    start_response("200 OK", [("Content-Type", "text/plain")])
    return [b"wsgi"]


_LAZY_TREE_MODULE = """
from vertebra.framework.app import Vertebra

CALLS = []


async def asgi_app(scope, receive, send):
    if scope["type"] == "lifespan":
        while True:
            message = await receive()
            if message["type"] == "lifespan.startup":
                scope["state"]["ready"] = True
                await send({"type": "lifespan.startup.complete"})
            else:
                await send({"type": "lifespan.shutdown.complete"})
                return


def wsgi_app(environ, start_response):
    start_response("200 OK", [])
    return [b"wsgi"]


def create_asgi():
    CALLS.append(asgi_app)
    return asgi_app


def create_vertebra():
    app = Vertebra()
    CALLS.append(app)
    return app


sub = Vertebra()
sub.mount("/w", wsgi_app, protocol="wsgi")
"""


@pytest.fixture
def lazy_tree_module(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[ModuleType]:
    """Provide a freshly imported module of lazy mount targets and drop it afterwards."""
    monkeypatch.syspath_prepend(str(tmp_path))
    mod_name = _write_temp_mount_module(tmp_path, "lazy_tree_targets_mod", _LAZY_TREE_MODULE)
    sys.modules.pop(mod_name, None)
    yield importlib.import_module(mod_name)
    sys.modules.pop(mod_name, None)


@pytest.fixture
def integration_calls(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    """Record every app passed to the Vertebra integration hook while still running it."""
    calls: list[Any] = []
    original = supervisor_integration.ensure_vertebra_integration

    def record(app: Any, *, native: bool = True) -> Any:
        calls.append(app)
        return original(app, native=native)

    monkeypatch.setattr(supervisor_integration, "ensure_vertebra_integration", record)
    return calls


@contextlib.contextmanager
def _started_runtime(worker: Worker) -> Iterator[Any]:
    """Set up ``worker``, enter its mount lifespans, and tear everything down on exit."""
    runtime = worker._setup_runtime()
    try:
        worker._start_runtime_mounts(runtime)
        yield runtime
    finally:
        worker._shutdown_runtime(runtime)


type _TreeCase = tuple[Vertebra, dict[int, list[tuple[str, Any, str]]]]


def _live_vertebra_tree() -> _TreeCase:
    root, sub = Vertebra(), Vertebra()
    root.mount("/sub", sub)
    return root, {id(root): [("/sub", sub, "vertebra")], id(sub): []}


def _mixed_order_tree() -> _TreeCase:
    root, b_app = Vertebra(), Vertebra()
    root.mount("/a", _asgi_app)
    root.mount("/b", b_app)
    root.mount("/c", _wsgi_app, protocol="wsgi")
    return root, {
        id(root): [
            ("/a", _asgi_app, "asgi"),
            ("/b", b_app, "vertebra"),
            ("/c", _wsgi_app, "wsgi"),
        ],
        id(b_app): [],
    }


def _slash_under_prefix_tree() -> _TreeCase:
    root, a_app = Vertebra(), Vertebra()
    root.mount("/a", a_app)
    a_app.mount("/", _asgi_app, protocol="asgi")
    return root, {id(root): [("/a", a_app, "vertebra")], id(a_app): [("", _asgi_app, "asgi")]}


@pytest.mark.parametrize(
    "build",
    [_live_vertebra_tree, _mixed_order_tree, _slash_under_prefix_tree],
    ids=["live-vertebra", "mixed-order", "slash-under-prefix"],
)
def test_worker_mount_tree_lists_children_by_parent_identity(
    monkeypatch: pytest.MonkeyPatch,
    build: Callable[[], _TreeCase],
) -> None:
    """The worker maps each app's identity to its children in order, marking ``Vertebra`` targets as such."""
    monkeypatch.setattr(worker_module.runtime, "get_request_notify_fd", lambda: -1)
    root, expected = build()

    with _started_runtime(Worker(root)) as runtime:
        assert runtime.mount_tree == expected
        assert runtime.resolved_mounts == list(root.mounts)
        assert runtime.resolved_mount_protocols == [protocol for *_, protocol in expected[id(root)]]
        assert runtime.lazy_targets == {}


def test_worker_resolves_lazy_vertebra_mount_once(
    monkeypatch: pytest.MonkeyPatch,
    lazy_tree_module: ModuleType,
    integration_calls: list[Any],
) -> None:
    """A lazy ``Vertebra`` mount resolves once, gets the integration hook, and is marked ``vertebra``."""
    monkeypatch.setattr(worker_module.runtime, "get_request_notify_fd", lambda: -1)
    spec = f"{lazy_tree_module.__name__}:create_vertebra()"
    root = Vertebra()
    root.mount("/lazy", spec)

    with _started_runtime(Worker(root)) as runtime:
        target = runtime.lazy_targets[(id(root), "/lazy", spec)]
        assert [target] == lazy_tree_module.CALLS
        assert integration_calls == [target]
        assert isinstance(target, Vertebra)
        assert runtime.mount_tree == {id(root): [("/lazy", target, "vertebra")], id(target): []}
        assert runtime.resolved_mounts == [("/lazy", target, "auto")]
        assert runtime.resolved_mount_protocols == ["vertebra"]


def test_worker_resolves_lazy_grandchild_once_under_its_parent(
    monkeypatch: pytest.MonkeyPatch,
    lazy_tree_module: ModuleType,
    integration_calls: list[Any],
) -> None:
    """A lazy mount on a mounted app resolves once, is listed under its parent, and keeps its lifespan state."""
    monkeypatch.setattr(worker_module.runtime, "get_request_notify_fd", lambda: -1)
    spec = f"{lazy_tree_module.__name__}:create_asgi()"
    root, sub = Vertebra(), Vertebra()
    sub.mount("/deep", spec)
    root.mount("/sub", sub)

    with _started_runtime(Worker(root)) as runtime:
        target = lazy_tree_module.asgi_app
        assert [target] == lazy_tree_module.CALLS
        assert integration_calls == [target]
        assert runtime.lazy_targets == {(id(sub), "/deep", spec): target}
        assert runtime.mount_tree[id(sub)] == [("/deep", target, "asgi")]
        assert runtime.nested_lifespan_states == {id(target): {"ready": True}}


def test_worker_resolves_lazy_root_mount_and_joins_children_from_empty_prefix(
    monkeypatch: pytest.MonkeyPatch,
    lazy_tree_module: ModuleType,
    integration_calls: list[Any],
) -> None:
    """A lazy ``Vertebra`` mounted at ``/`` resolves once and its children join from ``""``.

    The integration hook walks the resolved app's live children itself, so it also sees the WSGI child.
    """
    monkeypatch.setattr(worker_module.runtime, "get_request_notify_fd", lambda: -1)
    spec = f"{lazy_tree_module.__name__}:sub"
    root = Vertebra()
    root.mount("/", spec)

    with _started_runtime(Worker(root)) as runtime:
        sub = lazy_tree_module.sub
        assert integration_calls == [sub, lazy_tree_module.wsgi_app]
        assert runtime.lazy_targets == {(id(root), "", spec): sub}
        assert runtime.mount_tree == {
            id(root): [("", sub, "vertebra")],
            id(sub): [("/w", lazy_tree_module.wsgi_app, "wsgi")],
        }


def _record_lifecycle(app: Vertebra, label: str, events: list[str], *, fail: bool) -> None:
    """Register startup and shutdown hooks on ``app`` that append ``<label>:<phase>`` to ``events``."""

    def on_start() -> None:
        events.append(f"{label}:startup")
        if fail:
            msg = f"{label} startup failed"
            raise RuntimeError(msg)

    app.on_startup(on_start)
    app.on_shutdown(lambda: events.append(f"{label}:shutdown"))


@pytest.mark.parametrize(
    ("fail_deep", "expected_events"),
    [
        (False, ["sub:startup", "deep:startup", "deep:shutdown", "sub:shutdown"]),
        (True, ["sub:startup", "deep:startup", "sub:shutdown"]),
    ],
    ids=["clean", "deep-fails"],
)
def test_worker_starts_nested_lifespans_parents_first(
    monkeypatch: pytest.MonkeyPatch,
    fail_deep: bool,
    expected_events: list[str],
) -> None:
    """Nested ``Vertebra`` lifespans start parents first, stop in reverse, and name the joined prefix on failure."""
    monkeypatch.setattr(worker_module.runtime, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(worker_module.runner, "get_batch", lambda _timeout: [])
    events: list[str] = []
    root, sub, deep = Vertebra(), Vertebra(), Vertebra()
    _record_lifecycle(sub, "sub", events, fail=False)
    _record_lifecycle(deep, "deep", events, fail=fail_deep)
    sub.mount("/deep", deep)
    root.mount("/sub", sub)
    stop_event = threading.Event()
    stop_event.set()
    worker = Worker(root, stop_event=stop_event)

    if fail_deep:
        with pytest.raises(WorkerStartupError) as exc_info:
            worker.run()
        assert (exc_info.value.prefix, exc_info.value.phase) == ("/sub/deep", "lifespan")
    else:
        worker.run()

    assert events == expected_events


def _handle(runtime: Any, runner: MountedAppRunner, path: str, headers: list[tuple[str, str]] | None = None) -> Any:
    """Serve ``path`` through ``runner`` on the worker's primary loop and return the response."""
    request = Request.from_parts("GET", path, headers=headers)
    return runtime.loop_pool.schedule(runner.handle(request), worker_index=0).result(timeout=5)


@pytest.mark.parametrize(
    ("build", "expected"),
    [
        (_live_vertebra_tree, [("/sub", "vertebra", True)]),
        (_mixed_order_tree, [("/a", "asgi", False), ("/b", "vertebra", True), ("/c", "wsgi", False)]),
        (_slash_under_prefix_tree, [("/a", "vertebra", True)]),
    ],
    ids=["live-vertebra", "mixed-order", "slash-under-prefix"],
)
def test_worker_serves_vertebra_mounts_with_mounted_app_runners_in_declared_order(
    monkeypatch: pytest.MonkeyPatch,
    build: Callable[[], _TreeCase],
    expected: list[tuple[str, str, bool]],
) -> None:
    """Top-level runners keep declared order, and only ``Vertebra`` mounts get a ``MountedAppRunner``."""
    monkeypatch.setattr(worker_module.runtime, "get_request_notify_fd", lambda: -1)
    root, _ = build()

    with _started_runtime(Worker(root)) as runtime:
        shape = [
            (prefix, protocol, isinstance(runner, MountedAppRunner))
            for prefix, runner, protocol in runtime.mount_runners
        ]
        assert shape == expected
        assert list(runtime.mount_lookup) == [prefix for prefix, _, _ in expected]
        assert runtime.single_root_asgi is None


async def _root_path_echo(scope: dict[str, Any], receive: Any, send: Any) -> None:
    """Reply with the scope's ``root_path`` as the body."""
    if scope["type"] != "http":
        return
    await receive()
    await send({"type": "http.response.start", "status": 200, "headers": []})
    await send({"type": "http.response.body", "body": scope["root_path"].encode()})


@pytest.mark.parametrize("twice", ["one-parent", "two-parents"])
def test_worker_joins_prefixes_per_mount_path_for_a_reused_app(
    monkeypatch: pytest.MonkeyPatch,
    twice: str,
) -> None:
    """An app mounted at two paths serves each path's ASGI child under that path's joined prefix."""
    monkeypatch.setattr(worker_module.runtime, "get_request_notify_fd", lambda: -1)
    sub = Vertebra()
    sub.mount("/asgi", _root_path_echo)
    root = Vertebra()
    if twice == "one-parent":
        root.mount("/a", sub)
        root.mount("/b", sub)
    else:
        a_app, b_app = Vertebra(), Vertebra()
        a_app.mount("/", sub)
        b_app.mount("/", sub)
        root.mount("/a", a_app)
        root.mount("/b", b_app)

    with _started_runtime(Worker(root)) as runtime:
        bodies = [
            bytes(_handle(runtime, runner, f"{prefix}/asgi/x").body) for prefix, runner, _ in runtime.mount_runners
        ]

    assert bodies == [b"/a/asgi", b"/b/asgi"]


@pytest.mark.parametrize("offload_active", [True, False], ids=["rust-offload", "python-only"])
def test_worker_runs_mounted_app_cors_in_python(monkeypatch: pytest.MonkeyPatch, offload_active: bool) -> None:
    """A mounted app's CORS policy runs in Python even when Rust offloads the root app's built-ins."""
    monkeypatch.setattr(worker_module.runtime, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(mount_runners_module, "is_rust_offload_active", lambda: offload_active)

    @get("/ping")
    async def ping() -> dict[str, str]:
        return {"ok": "yes"}

    sub = Vertebra(route_handlers=[ping], cors_config=CORSConfig(allow_origins=("https://example.com",)))
    root = Vertebra()
    root.mount("/sub", sub)

    with _started_runtime(Worker(root)) as runtime:
        response = _handle(runtime, runtime.mount_runners[0][1], "/sub/ping", [("origin", "https://example.com")])

    headers = {key.decode("latin-1").lower(): value.decode("latin-1") for key, value in response.headers}
    assert response.status == 200
    assert headers.get("access-control-allow-origin") == "https://example.com"


@pytest.mark.parametrize(
    ("raw_spec", "expected_prefix", "expected_target", "expected_protocol"),
    [
        pytest.param("/=pkg.mod:app", "", "pkg.mod:app", "auto", id="root-slash"),
        pytest.param("///=pkg.mod:app@asgi", "", "pkg.mod:app", "asgi", id="root-multi-slash"),
        pytest.param("api///v1/=pkg.mod:create()@WSGI", "/api/v1", "pkg.mod:create()", "wsgi", id="normalized-subpath"),
    ],
)
def test_parse_mount_spec_normalizes_prefixes_and_protocols(
    raw_spec: str,
    expected_prefix: str,
    expected_target: str,
    expected_protocol: str,
) -> None:
    """Verify parse_mount_spec normalizes root/subpath prefixes and protocol case consistently."""
    spec = parse_mount_spec(raw_spec)
    assert spec.prefix == expected_prefix
    assert spec.target == expected_target
    assert spec.protocol == expected_protocol


@pytest.mark.parametrize(
    ("raw_spec", "match"),
    [
        pytest.param("/api?foo=1=pkg.mod:app", "Query strings and fragments", id="query-in-prefix"),
        pytest.param("/api#frag=pkg.mod:app", "Query strings and fragments", id="fragment-in-prefix"),
        pytest.param("/api\x00v1=pkg.mod:app", "Control characters", id="control-char-prefix"),
        pytest.param("/api=pkg.mod:create(1)", "does not accept arguments", id="factory-with-args"),
        pytest.param("/api=pkg.mod:create(", "malformed parentheses", id="factory-unclosed-paren"),
        pytest.param("/api=pkg.mod:app@grpc", "Invalid mount protocol", id="invalid-protocol"),
        pytest.param("/api=pkg.mod:app@", "Invalid mount protocol", id="empty-protocol"),
    ],
)
def test_parse_mount_spec_rejects_invalid_prefixes_factories_and_protocols(raw_spec: str, match: str) -> None:
    """Verify parse_mount_spec rejects control chars, query/fragment prefixes, factory args, and invalid protocols."""
    with pytest.raises(ValueError, match=match):
        parse_mount_spec(raw_spec)
