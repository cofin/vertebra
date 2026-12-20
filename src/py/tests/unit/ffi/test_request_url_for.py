"""Tests for `Request.app`, `Request.url_for`, `_bind_app`, `RequestBatch` app propagation, and GC cycle collection."""

import gc
import weakref
from typing import Any, cast

import pytest

from vertebra import Vertebra
from vertebra._vertebra import Request, RequestBatch
from vertebra.server import worker as worker_mod
from vertebra.server.dispatch.handlers import compile_handler_table
from vertebra.server.loops import EventLoopPool
from vertebra.server.worker import Worker


class _DummyApp:
    """Minimal application stub implementing `route_reverse` for native request binding tests."""

    def __init__(self, prefix: str = "") -> None:
        self.prefix = prefix
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.last_request: Request | None = None

    def route_reverse(self, name: str, **path_params: Any) -> str:
        """Record the reverse lookup and return a deterministic path."""
        self.calls.append((name, dict(path_params)))
        if name == "missing":
            msg = f"Route {name!r} not found"
            raise KeyError(msg)
        if not path_params:
            return f"{self.prefix}/{name}"
        encoded = "/".join(f"{key}={value}" for key, value in sorted(path_params.items()))
        return f"{self.prefix}/{name}/{encoded}"


def test_request_app_is_none_when_unbound() -> None:
    """`Request.app` is `None` on a request built without an application."""
    assert Request.from_parts("GET", "/items").app is None
    assert Request.from_parts("GET", "/items", app=None).app is None


def test_request_app_returns_the_bound_app() -> None:
    """`Request.app` returns the app given to `from_parts` or the first `_bind_app` call."""
    app = Vertebra()
    other = Vertebra()
    late = Request.from_parts("GET", "/items")
    late._bind_app(app)
    late._bind_app(other)

    assert Request.from_parts("GET", "/items", app=app).app is app
    assert late.app is app


def test_request_app_is_read_only() -> None:
    """Assigning `Request.app` raises `AttributeError`."""
    req = Request.from_parts("GET", "/items")
    with pytest.raises(AttributeError):
        cast("Any", req).app = Vertebra()


def test_request_url_for_raises_when_unbound() -> None:
    """Calling `url_for` on an unbound request raises `RuntimeError`."""
    req = Request.from_parts("GET", "/items")
    with pytest.raises(RuntimeError, match="not bound"):
        req.url_for("items")


def test_request_url_for_raises_when_from_parts_app_is_none() -> None:
    """Passing `app=None` to `Request.from_parts` leaves the request unbound."""
    req = Request.from_parts("GET", "/items", app=None)
    with pytest.raises(RuntimeError, match="not bound"):
        req.url_for("items")


def test_request_from_parts_binds_app_and_forwards_url_for() -> None:
    """`Request.from_parts(..., app=...)` binds the app and forwards `name` and `**path_params`."""
    app = _DummyApp(prefix="/api")
    req = Request.from_parts("GET", "/api/users/42", app=app)

    assert req.url_for("health") == "/api/health"
    assert req.url_for("user_detail", user_id=42, tab="profile") == "/api/user_detail/tab=profile/user_id=42"
    assert app.calls == [
        ("health", {}),
        ("user_detail", {"user_id": 42, "tab": "profile"}),
    ]


def test_request_url_for_propagates_route_reverse_errors() -> None:
    """Exceptions raised by `app.route_reverse` propagate untouched through `Request.url_for`."""
    app = _DummyApp()
    req = Request.from_parts("GET", "/", app=app)

    with pytest.raises(KeyError, match="missing"):
        req.url_for("missing")


def test_request_bind_app_once_and_ignores_rebind() -> None:
    """`_bind_app` binds an unbound request once and ignores any subsequent bind attempt."""
    first = _DummyApp(prefix="/v1")
    second = _DummyApp(prefix="/v2")
    req = Request.from_parts("GET", "/")

    req._bind_app(first)
    req._bind_app(second)

    assert req.url_for("items", item_id=7) == "/v1/items/item_id=7"
    assert first.calls == [("items", {"item_id": 7})]
    assert second.calls == []


def test_request_from_parts_app_reference_cycle_is_collected() -> None:
    """A reference cycle between a freelist-recycled `Request` and its bound app is collected by GC."""
    for _ in range(16):
        Request.from_parts("GET", "/warmup")

    app = _DummyApp()
    req = Request.from_parts("GET", "/cycle", app=app)
    app.last_request = req
    req_ref = weakref.ref(req)
    app_ref = weakref.ref(app)

    del req, app
    gc.collect()

    assert req_ref() is None
    assert app_ref() is None


def test_request_bind_app_and_state_cycle_is_collected() -> None:
    """A reference cycle through `_bind_app` and `request.state` on a freelist-recycled request is collected."""
    for _ in range(16):
        Request.from_parts("GET", "/warmup")

    app = _DummyApp()
    req = Request.from_parts("GET", "/cycle")
    req._bind_app(app)
    req.state["self"] = req
    req.state["app"] = app
    app.last_request = req
    req_ref = weakref.ref(req)
    app_ref = weakref.ref(app)

    del req, app
    gc.collect()

    assert req_ref() is None
    assert app_ref() is None


def test_request_batch_exposes_bind_app() -> None:
    """`RequestBatch` exposes `_bind_app` as a native method."""
    assert callable(getattr(RequestBatch, "_bind_app", None))


def test_worker_process_batch_binds_app_once_per_request_batch(monkeypatch: pytest.MonkeyPatch) -> None:
    """`Worker._process_batch` calls `batch._bind_app(app)` once per `RequestBatch` for native dispatch."""

    class _NativeApp(_DummyApp):
        def __init__(self) -> None:
            super().__init__(prefix="/v1")
            self._handlers = {1: self._handle}
            self.mounts: list[tuple[str, Any, str]] = []
            self.error_handler = None

        def _handle(self, req: Request) -> str:
            return req.url_for("item", id=9)

    class _SpyBatch:
        def __init__(self, requests: list[Request]) -> None:
            self._requests = requests
            self.bound_apps: list[Any] = []

        def _bind_app(self, app_obj: Any) -> None:
            self.bound_apps.append(app_obj)
            for req in self._requests:
                req._bind_app(app_obj)

        def has_reserved(self) -> bool:
            return any(req.handler_id in worker_mod.runner._RESERVED_HANDLER_IDS for req in self._requests)

        def __len__(self) -> int:
            return len(self._requests)

        def __iter__(self) -> Any:
            return iter(self._requests)

        def __getitem__(self, index: int) -> Request:
            return self._requests[index]

    submitted: list[tuple[int, int, bytes]] = []

    def _capture_batch_raw(items: list[tuple[int, int, Any]]) -> None:
        submitted.extend((item[0], item[1], bytes(item[2])) for item in items)

    monkeypatch.setattr(worker_mod.runner, "RequestBatch", _SpyBatch)
    monkeypatch.setattr(worker_mod.runner, "submit_batch_raw", _capture_batch_raw)

    app = _NativeApp()
    worker = Worker(app)
    compiled = compile_handler_table(app._handlers)
    batch = _SpyBatch(
        [
            Request.from_parts("GET", "/a", request_id=10, handler_id=1),
            Request.from_parts("GET", "/b", request_id=11, handler_id=1),
        ]
    )
    loop_pool = EventLoopPool(size=1, inline_single_loop=True)
    try:
        worker._process_batch(
            batch,
            compiled_handlers=compiled,
            mount_runners=[],
            mount_lookup={},
            all_sync_native=True,
            native_only=True,
            can_use_drive_native=False,
            loop_pool=loop_pool,
            contexts_premerged=True,
        )
    finally:
        loop_pool.stop()

    assert batch.bound_apps == [app]
    assert submitted == [
        (10, 200, b"/v1/item/id=9"),
        (11, 200, b"/v1/item/id=9"),
    ]
