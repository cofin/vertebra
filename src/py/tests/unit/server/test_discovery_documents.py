"""Unit tests for discovery document publication from Python to the ingress."""

import contextlib
import functools
import hashlib
import logging
import subprocess
import sys
from collections.abc import Callable, Iterator
from typing import Any

import msgspec
import pytest
from starlette.applications import Starlette

from vertebra._vertebra import (
    DISCOVERY_HANDLER_ID,
    Request,
    Response,
    Router,
    discovery_publish,
    discovery_withdraw,
    reset_transport_mode,
)
from vertebra._vertebra._testing import TestResponseSink as NativeSink
from vertebra.framework import Vertebra
from vertebra.framework.app import FlattenedMountRoute, HandlerInfo, MountAncestor
from vertebra.framework.app import discovery as app_discovery
from vertebra.framework.exceptions import NotFoundException
from vertebra.framework.routing.websocket import WebSocket
from vertebra.server.discovery import DiscoveryDocument
from vertebra.server.dispatch.batch import _MOUNT_HANDLER_MASK
from vertebra.server.offload import StaticMountOffloadSpec
from vertebra.server.worker import Worker, runner
from vertebra.server.worker import runtime as worker_runtime
from vertebra.supervisor._worker import resolve_worker_targets

_PUBLISH_WITHOUT_SERVER = (
    "from vertebra._vertebra import discovery_publish\n"
    "print(discovery_publish('/.well-known/x.json', b'{}', 'application/json', '\"e\"'))\n"
)


def test_discovery_publish_without_server_returns_false(monkeypatch: pytest.MonkeyPatch) -> None:
    """A process with no transport and no shared-memory mode reports that no ingress holds the document.

    The call runs in a fresh interpreter because other tests initialize the process-wide transport.
    """
    monkeypatch.delenv("VERTEBRA_TRANSPORT_MODE", raising=False)
    monkeypatch.delenv("VERTEBRA_BROKER_SHM_FD", raising=False)
    completed = subprocess.run(
        [sys.executable, "-c", _PUBLISH_WITHOUT_SERVER],
        capture_output=True,
        text=True,
        check=True,
        timeout=60,
    )
    assert completed.stdout.strip() == "False"


def test_discovery_publish_shared_memory_without_lease_table_returns_false(monkeypatch: pytest.MonkeyPatch) -> None:
    reset_transport_mode()
    monkeypatch.setenv("VERTEBRA_TRANSPORT_MODE", "shm")
    monkeypatch.delenv("VERTEBRA_BROKER_SHM_FD", raising=False)
    try:
        assert discovery_publish("/.well-known/x.json", b"{}", "application/json", '"e"') is False
    finally:
        reset_transport_mode()


@pytest.mark.parametrize(
    ("path", "etag"),
    [
        pytest.param(".well-known/x.json", '"e"', id="relative-path"),
        pytest.param("", '"e"', id="empty-path"),
        pytest.param("/" + "p" * 180, '"e"', id="path-over-180-bytes"),
    ],
)
def test_discovery_publish_rejects_invalid_path(path: str, etag: str) -> None:
    with pytest.raises(ValueError, match="discovery"):
        discovery_publish(path, b"{}", "application/json", etag)


def test_discovery_publish_allows_long_etag_while_withdraw_rejects_overflow() -> None:
    long_path = "/" + "p" * 179
    long_etag = "e" * 76
    result = discovery_publish(long_path, b"{}", "application/json", long_etag)
    assert isinstance(result, bool)
    with pytest.raises(ValueError, match="discovery"):
        discovery_withdraw(long_path, long_etag)


def _document(**overrides: Any) -> DiscoveryDocument:
    fields: dict[str, Any] = {"path": "/.well-known/mcp.json", "body": b'{"name":"vertebra"}'}
    fields.update(overrides)
    return DiscoveryDocument(**fields)


def test_document_fills_etag_and_serves_conditionals() -> None:
    document = _document(headers=(("Cache-Control", "public, max-age=60"),))
    etag = f'"{hashlib.sha256(document.body).hexdigest()}"'
    assert document.etag == etag
    expected_headers = {"Content-Type": "application/json", "ETag": etag, "Cache-Control": "public, max-age=60"}

    assert document.response("GET") == (200, expected_headers, document.body)
    assert list(document.response("GET")[1]) == ["Content-Type", "ETag", "Cache-Control"]
    assert document.response("HEAD") == (200, expected_headers, b"")
    for if_none_match in (etag, f"W/{etag}", f'"x", {etag}', "*"):
        for method in ("GET", "HEAD"):
            assert document.response(method, if_none_match) == (304, expected_headers, b"")
    assert document.response("GET", '"x"')[0] == 200
    assert _document(etag='W/"v1"').response("GET", '"v1"')[0] == 304


@pytest.mark.parametrize(
    ("headers", "expected_cache_control"),
    [
        pytest.param((), "public, max-age=60, must-revalidate", id="ingress-default"),
        pytest.param((("cache-control", "no-store"),), "no-store", id="lower-case-name-kept"),
        pytest.param((("CACHE-CONTROL", "max-age=5"),), "max-age=5", id="upper-case-name-kept"),
    ],
)
def test_document_cache_control_matches_the_ingress(
    headers: tuple[tuple[str, str], ...], expected_cache_control: str
) -> None:
    """A document without ``Cache-Control`` gets the ingress default; one that sets it in any case keeps its own."""
    response_headers = _document(headers=headers).response("GET")[1]
    assert [value for name, value in response_headers.items() if name.lower() == "cache-control"] == [
        expected_cache_control
    ]


@pytest.mark.parametrize(
    ("preflight", "expected"),
    [
        pytest.param(
            (("Access-Control-Allow-Origin", "*"),), (204, {"Access-Control-Allow-Origin": "*"}, b""), id="preflight"
        ),
        pytest.param((), (405, {"Allow": "GET, HEAD"}, b""), id="no-preflight"),
    ],
)
def test_document_preflight_and_method_rules(
    preflight: tuple[tuple[str, str], ...], expected: tuple[int, dict[str, str], bytes]
) -> None:
    assert _document(preflight_headers=preflight).response("OPTIONS") == expected


@pytest.mark.parametrize(
    "path",
    [
        pytest.param("well-known/x.json", id="relative"),
        pytest.param("/x?y=1", id="query"),
        pytest.param("/x#frag", id="fragment"),
        pytest.param("/" + "é" * 90, id="over-180-utf8-bytes"),
    ],
)
def test_document_rejects_invalid_paths(path: str) -> None:
    with pytest.raises(ValueError, match="discovery document path"):
        _document(path=path)


def test_app_exposes_published_documents_with_ingress_attribute_shapes() -> None:
    app = Vertebra()
    app.publish_discovery_document(
        _document(
            path="/mcp/server-card",
            content_type="application/mcp-server-card+json",
            headers=(("Vary", "Origin"),),
            preflight_headers=(("Allow", "GET, HEAD, OPTIONS"),),
        )
    )
    (document,) = app.discovery_documents
    assert isinstance(document.path, str)
    assert isinstance(document.body, bytes)
    assert isinstance(document.content_type, str)
    assert isinstance(document.etag, str)
    header_groups: tuple[object, ...] = (document.headers, document.preflight_headers)
    for pairs in header_groups:
        assert isinstance(pairs, tuple)
        assert all(isinstance(name, str) and isinstance(value, str) for name, value in pairs)


def test_republishing_replaces_by_path() -> None:
    app = Vertebra()
    app.publish_discovery_document(_document(body=b"{}"))
    app.publish_discovery_document(_document(path="/other.json"))
    app.publish_discovery_document(_document(body=b"[]"))
    assert [(document.path, document.body) for document in app.discovery_documents] == [
        ("/.well-known/mcp.json", b"[]"),
        ("/other.json", b'{"name":"vertebra"}'),
    ]


@pytest.fixture
def published(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, bytes]]:
    """Record every ``(path, body)`` the app hands to the native publisher, which still validates it."""
    calls: list[tuple[str, bytes]] = []

    def record(
        path: str,
        body: bytes,
        content_type: str,
        etag: str,
        headers: tuple[tuple[str, str], ...] = (),
        preflight_headers: tuple[tuple[str, str], ...] = (),
    ) -> bool:
        result = discovery_publish(path, body, content_type, etag, headers, preflight_headers)
        calls.append((path, body))
        return result

    monkeypatch.setattr(app_discovery, "discovery_publish", record)
    monkeypatch.setattr(worker_runtime, "get_request_notify_fd", lambda: -1)
    return calls


@pytest.mark.parametrize(
    ("mount_paths", "expected"),
    [
        pytest.param((), [], id="held-before-activation"),
        pytest.param(("",), ["/.well-known/x", "/.well-known/y"], id="root"),
        pytest.param(("/sub",), ["/sub/.well-known/x", "/sub/.well-known/y"], id="nested"),
        pytest.param(
            ("/a", "/b"),
            ["/a/.well-known/x", "/b/.well-known/x", "/a/.well-known/y", "/b/.well-known/y"],
            id="two-paths",
        ),
        pytest.param(("/sub", "/sub"), ["/sub/.well-known/x", "/sub/.well-known/y"], id="idempotent"),
    ],
)
def test_activation_replays_documents_under_each_mount_path(
    published: list[tuple[str, bytes]], mount_paths: tuple[str, ...], expected: list[str]
) -> None:
    app = Vertebra()
    assert app.publish_discovery_document(_document(path="/.well-known/x")) is False
    for mount_path in mount_paths:
        app._activate_discovery(mount_path)
    app.publish_discovery_document(_document(path="/.well-known/y"))

    assert [path for path, _body in published] == expected
    assert [document.path for document in app.discovery_documents] == ["/.well-known/x", "/.well-known/y"]


def test_activation_skips_documents_over_the_native_path_limit(
    published: list[tuple[str, bytes]], caplog: pytest.LogCaptureFixture
) -> None:
    long_path = "/" + "p" * 177
    sub = Vertebra()
    sub.publish_discovery_document(_document(path=long_path))
    sub.publish_discovery_document(_document(path="/.well-known/x"))

    with caplog.at_level(logging.WARNING, logger=app_discovery.__name__):
        sub._activate_discovery("/sub")

    assert [path for path, _body in published] == ["/sub/.well-known/x"]
    (record,) = caplog.records
    assert f"/sub{long_path}" in record.getMessage()


@contextlib.contextmanager
def _started_runtime(worker: Worker) -> Iterator[Any]:
    """Set up ``worker``, run its startup, and tear everything down on exit."""
    runtime = worker._setup_runtime()
    try:
        worker._start_runtime_mounts(runtime)
        yield runtime
    finally:
        worker._shutdown_runtime(runtime)


def test_worker_activates_each_app_before_its_startup_hook(published: list[tuple[str, bytes]]) -> None:
    root, sub, deep = Vertebra(), Vertebra(), Vertebra()
    seen_at_startup: dict[str, list[str]] = {}
    for label, app in (("root", root), ("sub", sub), ("deep", deep)):
        app.publish_discovery_document(_document(path=f"/.well-known/{label}"))
        app.on_startup(functools.partial(_snapshot_paths, seen_at_startup, label, published))
    sub.mount("/deep", deep)
    root.mount("/sub", sub)

    with _started_runtime(Worker(root)):
        pass

    assert "/.well-known/root" in seen_at_startup["root"]
    assert "/sub/.well-known/sub" in seen_at_startup["sub"]
    assert "/sub/deep/.well-known/deep" in seen_at_startup["deep"]
    assert not {"/.well-known/sub", "/.well-known/deep", "/deep/.well-known/deep"} & {path for path, _ in published}


def _snapshot_paths(seen: dict[str, list[str]], label: str, published: list[tuple[str, bytes]]) -> None:
    """Record the paths published so far when ``label``'s startup hook runs."""
    seen[label] = [path for path, _body in published]


def test_worker_keeps_the_root_document_when_a_mounted_app_shadows_it(published: list[tuple[str, bytes]]) -> None:
    root, sub = Vertebra(), Vertebra()
    root.publish_discovery_document(_document(path="/.well-known/x", body=b'"root"'))
    sub.publish_discovery_document(_document(path="/.well-known/x", body=b'"sub"'))
    sub.publish_discovery_document(_document(path="/.well-known/sub", body=b'"sub"'))
    root.mount("/", sub)

    with _started_runtime(Worker(root)):
        assert sub.publish_discovery_document(_document(path="/.well-known/x", body=b'"sub-2"')) is False

    assert [call for call in published if call[0] in {"/.well-known/x", "/.well-known/sub"}] == [
        ("/.well-known/x", b'"root"'),
        ("/.well-known/sub", b'"sub"'),
    ]


@pytest.mark.parametrize(
    "build_root",
    [
        pytest.param(Vertebra, id="vertebra-root"),
        pytest.param(Starlette, id="starlette-root"),
    ],
)
def test_worker_does_not_activate_unmounted_apps_globally(
    published: list[tuple[str, bytes]], build_root: Callable[[], Any]
) -> None:
    """Unmounted ``Vertebra`` apps are never globally tracked or activated by another worker."""
    for removed in (
        "_INSTANCES",
        "_BUILDING_MOUNT_TARGET",
        "building_mount_target",
        "mark_mount_target",
        "activate_unbound_discovery",
    ):
        assert not hasattr(app_discovery, removed)

    root = build_root()
    other = Vertebra()
    other.publish_discovery_document(_document(path="/.well-known/other"))
    assert published == []

    handlers, mounts = resolve_worker_targets(root, native=True, interface="auto")

    with _started_runtime(Worker(handlers, mounts=mounts, app_obj=root)):
        assert published == []


class _FakeRequestBatch(list[Request]):
    """Stands in for the native batch type so the worker considers its single-root fast path."""

    def _bind_app(self, app: Any) -> None:
        """Accept the root app the worker binds to every native batch."""

    def has_reserved(self) -> bool:
        """Return whether any entry targets a reserved handler ID without invoking subclass iteration."""
        return any(req.handler_id in runner._RESERVED_HANDLER_IDS for req in list.__iter__(self))


class _NoWalkSingleRequestBatch(_FakeRequestBatch):
    """Raises if iterated, verifying single-request fast paths avoid per-request walks."""

    def __iter__(self) -> Iterator[Request]:
        msg = "unexpected per-request walk on single-request mount batch"
        raise AssertionError(msg)


def _wsgi_ok(_environ: dict[str, Any], start_response: Any) -> list[bytes]:
    start_response("200 OK", [])
    return [b"mounted"]


_PREFLIGHT = (("Access-Control-Allow-Origin", "*"),)


def _enter_topology(monkeypatch: pytest.MonkeyPatch, ingress: str) -> None:
    """Make the native publisher behave as ``ingress``: an embedded ingress that holds or rejects, or shm."""
    monkeypatch.setattr(worker_runtime, "get_request_notify_fd", lambda: -1)
    if ingress == "shm":
        monkeypatch.setenv("VERTEBRA_TRANSPORT_MODE", "shm")
        monkeypatch.delenv("VERTEBRA_BROKER_SHM_FD", raising=False)
        monkeypatch.setattr(worker_runtime, "init_transport", lambda **_kwargs: None)
        return
    monkeypatch.delenv("VERTEBRA_TRANSPORT_MODE", raising=False)
    held = ingress == "holds"
    monkeypatch.setattr(app_discovery, "discovery_publish", lambda *_args: held)
    monkeypatch.setattr(app_discovery, "discovery_withdraw", lambda *_args: held)


def _serve_single_root_batch(
    monkeypatch: pytest.MonkeyPatch,
    root: Vertebra,
    requests: list[Request],
    before_batch: Callable[[], object] = lambda: None,
    *,
    batch_cls: type[_FakeRequestBatch] = _FakeRequestBatch,
) -> list[tuple[str, int]]:
    """Run one batch holding ``requests`` through a worker whose root mounts a WSGI app at ``/``.

    Returns:
        ``(outcome, request_id)`` pairs, where the outcome is the worker's status and body, or ``mounted``.
    """
    root.mount("/", _wsgi_ok, protocol="wsgi")

    def next_batch(_timeout_ms: int) -> _FakeRequestBatch:
        before_batch()
        return batch_cls(requests)

    outcomes: list[tuple[str, int]] = []

    def fast_wsgi(_app: Any, batch: Any, **_kw: Any) -> None:
        outcomes.extend(("mounted", batch[index].request_id) for index in range(len(batch)))

    monkeypatch.setattr(runner, "RequestBatch", _FakeRequestBatch)
    monkeypatch.setattr(runner, "get_batch", next_batch)
    monkeypatch.setattr(runner, "drive_wsgi_batch", fast_wsgi)

    with NativeSink() as sink:
        Worker(root, max_batches=1, batch_timeout_ms=10).run()
        outcomes.extend(
            (f"{response.status} {bytes(response.body).decode()}", response.request_id)
            for response in sink.wait_for(len(requests) - len(outcomes))
        )
    return outcomes


@pytest.mark.parametrize(
    ("method", "path", "preflight", "withdraw_mode", "expected"),
    [
        pytest.param("GET", "/.well-known/root", (), None, '200 "root"', id="get-document"),
        pytest.param("HEAD", "/.well-known/root", (), None, "200 ", id="head-document"),
        pytest.param("OPTIONS", "/.well-known/root", _PREFLIGHT, None, "204 ", id="options-with-preflight"),
        pytest.param("OPTIONS", "/.well-known/root", (), None, "404 not found", id="options-without-preflight"),
        pytest.param("GET", "/.well-known/root/", (), None, '200 "root"', id="trailing-slash"),
        pytest.param("GET", "//.well-known//root//", (), None, '200 "root"', id="repeated-and-trailing-slashes"),
        pytest.param("GET", "/.well-known/root", (), "keep", '200 "root"', id="withdrawn-keeps-worker-fallback"),
        pytest.param("GET", "/.well-known/root", (), "drop", "404 not found", id="withdrawn-drops-worker-fallback"),
        pytest.param("GET", "/.well-known/missing", (), None, "404 not found", id="missing-document"),
    ],
)
def test_worker_routes_discovery_handler_id_requests(
    monkeypatch: pytest.MonkeyPatch,
    method: str,
    path: str,
    preflight: tuple[tuple[str, str], ...],
    withdraw_mode: str | None,
    expected: str,
) -> None:
    """``DISCOVERY_HANDLER_ID`` requests resolve against ``self._discovery_documents`` on the worker."""
    _enter_topology(monkeypatch, "holds")
    root = Vertebra()
    root.publish_discovery_document(_document(path="/.well-known/root", body=b'"root"', preflight_headers=preflight))

    def before_batch() -> None:
        if withdraw_mode == "keep":
            root.withdraw_discovery_document("/.well-known/root", keep_worker_fallback=True)
        elif withdraw_mode == "drop":
            root.withdraw_discovery_document("/.well-known/root", keep_worker_fallback=False)

    request = Request.from_parts(method, path, request_id=7, handler_id=DISCOVERY_HANDLER_ID)
    assert _serve_single_root_batch(monkeypatch, root, [request], before_batch) == [(expected, 7)]


def test_worker_mixed_batch_routes_discovery_and_single_root_mount_without_swallowing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Mixed batches containing ``DISCOVERY_HANDLER_ID`` and ``_MOUNT_HANDLER_MASK`` answer both requests."""
    _enter_topology(monkeypatch, "holds")
    root = Vertebra()
    root.publish_discovery_document(_document(path="/.well-known/root", body=b'"root"'))
    requests = [
        Request.from_parts("GET", "/.well-known/root", request_id=11, handler_id=DISCOVERY_HANDLER_ID),
        Request.from_parts("GET", "/app/page", request_id=12, handler_id=_MOUNT_HANDLER_MASK),
    ]
    outcomes = _serve_single_root_batch(monkeypatch, root, requests)
    assert outcomes == [('200 "root"', 11), ("200 mounted", 12)]


def test_single_root_mount_only_batch_skips_per_request_walk(monkeypatch: pytest.MonkeyPatch) -> None:
    """Single-request ``_MOUNT_HANDLER_MASK`` batches hit the single-root fast path with zero per-request walk."""
    _enter_topology(monkeypatch, "holds")
    root = Vertebra()
    root.publish_discovery_document(_document(path="/.well-known/root", body=b'"root"'))
    request = Request.from_parts("GET", "/other", request_id=7, handler_id=_MOUNT_HANDLER_MASK)
    outcomes = _serve_single_root_batch(
        monkeypatch,
        root,
        [request],
        batch_cls=_NoWalkSingleRequestBatch,
    )
    assert outcomes == [("mounted", 7)]


@pytest.mark.parametrize(
    ("keep_worker_fallback", "ingress_result", "expected_return", "expected_remaining"),
    [
        pytest.param(True, True, True, ["/.well-known/mcp.json"], id="keep-fallback-ingress-ok"),
        pytest.param(False, True, True, [], id="drop-fallback-ingress-ok"),
        pytest.param(False, False, True, [], id="drop-fallback-existed-locally"),
    ],
)
def test_withdraw_discovery_document_updates_state_and_calls_native_withdraw(
    monkeypatch: pytest.MonkeyPatch,
    keep_worker_fallback: bool,
    ingress_result: bool,
    expected_return: bool,
    expected_remaining: list[str],
) -> None:
    """``withdraw_discovery_document`` normalizes the path, updates local fallback state, and calls native withdraw."""
    withdrawals: list[tuple[str, str]] = []

    def fake_withdraw(path: str, etag: str) -> bool:
        withdrawals.append((path, etag))
        return ingress_result

    monkeypatch.setattr(app_discovery, "discovery_withdraw", fake_withdraw)
    app = Vertebra()
    app.publish_discovery_document(_document(path="/.well-known/mcp.json"))
    initial_revision = app._discovery_revision

    result = app.withdraw_discovery_document("//.well-known//mcp.json//", keep_worker_fallback=keep_worker_fallback)

    assert result is expected_return
    assert withdrawals == [("/.well-known/mcp.json", "")]
    assert [doc.path for doc in app.discovery_documents] == expected_remaining
    if keep_worker_fallback:
        assert app._discovery_revision == initial_revision
    else:
        assert app._discovery_revision == initial_revision + 1


def test_withdraw_discovery_document_visits_every_mount(monkeypatch: pytest.MonkeyPatch) -> None:
    """A successful first withdrawal must not leave later ingress copies active."""
    withdrawals: list[str] = []

    def withdraw(path: str, etag: str) -> bool:
        withdrawals.append(path)
        return True

    app = Vertebra()
    app._activate_discovery("/one")
    app._activate_discovery("/two")
    monkeypatch.setattr(app_discovery, "discovery_withdraw", withdraw)
    assert app.withdraw_discovery_document("/.well-known/mcp.json")
    assert withdrawals == ["/one/.well-known/mcp.json", "/two/.well-known/mcp.json"]


def test_withdraw_discovery_document_unknown_path_returns_ingress_result(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(app_discovery, "discovery_withdraw", lambda _path, _etag: False)
    app = Vertebra()
    assert app.withdraw_discovery_document("/.well-known/unknown") is False


def test_flattened_mount_structs_are_frozen_gc_tracked_msgspec_structs() -> None:
    assert issubclass(MountAncestor, msgspec.Struct)
    assert issubclass(FlattenedMountRoute, msgspec.Struct)
    assert MountAncestor.__struct_config__.frozen is True
    assert MountAncestor.__struct_config__.gc is True
    assert FlattenedMountRoute.__struct_config__.frozen is True
    assert FlattenedMountRoute.__struct_config__.gc is True


def test_ingress_route_table_flattens_nested_mounts_and_records_ancestor_chains() -> None:
    root, sub, deep = Vertebra(), Vertebra(), Vertebra()

    @root.get("/health")
    def health() -> str:
        return "ok"

    @sub.get("/")
    def sub_root() -> str:
        return "sub"

    @deep.get("/ping")
    def deep_ping() -> str:
        return "pong"

    sub.mount("/deep", deep)
    root.mount("/sub", sub)

    routes, mounts, flattened = root.ingress_route_table()
    assert mounts == []
    route_map = {(method, path): hid for method, path, hid in routes}
    assert ("GET", "/health") in route_map
    assert ("GET", "/sub") in route_map
    assert ("GET", "/sub/deep/ping") in route_map

    sub_flat = flattened[route_map[("GET", "/sub")]]
    assert sub_flat.ancestors == (MountAncestor(app=sub, relative_prefix="/sub"),)
    assert sub_flat.child_callable is sub._handlers[sub_flat.child_handler_id]

    deep_flat = flattened[route_map[("GET", "/sub/deep/ping")]]
    assert deep_flat.ancestors == (
        MountAncestor(app=sub, relative_prefix="/sub"),
        MountAncestor(app=deep, relative_prefix="/deep"),
    )
    assert deep_flat.child_handler.path == "/ping"
    assert deep_flat.child_callable is deep._handlers[deep_flat.child_handler_id]


def test_ingress_route_table_allocates_low_ids_even_with_high_hash_root_ids() -> None:
    root, child = Vertebra(), Vertebra()

    @child.get("/a")
    def route_a() -> str:
        return "a"

    @child.get("/b")
    def route_b() -> str:
        return "b"

    high_ids = (1, 2, 0xFFFE_0000_0000_0000, 0xFFFF_FFFF_FFFF_FFFF)
    for idx, hid in enumerate(high_ids):
        root._handler_index[hid] = HandlerInfo(
            handler_id=hid,
            method="GET",
            path=f"/root-{idx}",
            handler_name=f"root_{idx}",
        )

    root.mount("/child", child)
    routes, mounts, flattened = root.ingress_route_table()
    assert mounts == []
    assert sorted(flattened) == [3, 4]
    assert all(1 <= flat_id < 0xFFFE_0000_0000_0000 for flat_id in flattened)
    flattened_paths = {path for _method, path, hid in routes if hid in flattened}
    assert flattened_paths == {"/child/a", "/child/b"}


@pytest.mark.parametrize(
    ("route_path", "prefix", "websocket"),
    [
        pytest.param("/admin", "/admin", False, id="parent-exact"),
        pytest.param("/{slug}", "/admin", False, id="parent-param"),
        pytest.param("/{rest:path}", "/api", False, id="parent-catch-all"),
        pytest.param("/admin/{item_id}/edit", "/admin", False, id="parent-deeper"),
        pytest.param("/health", "/", False, id="root-mount"),
        pytest.param("/{slug}", "/{tenant}/api", False, id="shared-param-position"),
        pytest.param("/admin/ws", "/admin", True, id="parent-websocket"),
    ],
)
def test_ingress_route_table_keeps_reachable_mounts_on_fallback(route_path: str, prefix: str, websocket: bool) -> None:
    root, child = Vertebra(), Vertebra()

    if websocket:

        @root.websocket(route_path)
        async def parent_ws(socket: WebSocket) -> None:
            await socket.close()
    else:

        @root.get(route_path)
        def parent() -> str:
            return "parent"

    @child.get("/")
    def index() -> str:
        return "child"

    parent_routes = root.ingress_route_table()[0]
    root.mount(prefix, child)
    routes, mounts, flattened = root.ingress_route_table()
    assert routes == parent_routes
    assert mounts == [(prefix.rstrip("/"), 0)]
    assert flattened == {}


@pytest.mark.parametrize(
    ("route_path", "prefix", "full_path"),
    [
        pytest.param("/admin", "/admin/api", "/admin/api/ping", id="shorter-literal-parent"),
        pytest.param("/{slug}", "/admin/api", "/admin/api/ping", id="shorter-param-parent"),
        pytest.param(None, "/", "/ping", id="root-mount-without-parent-routes"),
        pytest.param("/admin/{rest:path}", "/public/api", "/public/api/ping", id="unrelated-catch-all"),
    ],
)
def test_ingress_route_table_flattens_isolated_mounts(route_path: str | None, prefix: str, full_path: str) -> None:
    root, child = Vertebra(), Vertebra()

    if route_path is not None:

        @root.get(route_path)
        def parent() -> str:
            return "parent"

    @child.get("/ping")
    def ping() -> str:
        return "pong"

    root.mount(prefix, child)
    routes, mounts, flattened = root.ingress_route_table()
    assert mounts == []
    (entry,) = flattened.values()
    assert entry.full_path == full_path
    assert ("GET", full_path, entry.handler_id) in routes


@pytest.mark.parametrize(
    ("first", "second"),
    [
        pytest.param("/admin", "/", id="root"),
        pytest.param("/tenants/{tenant:int}", "/tenants/42/settings", id="parameterized"),
    ],
)
def test_ingress_route_table_keeps_overlapping_sibling_mounts_on_fallback(first: str, second: str) -> None:
    root, child = Vertebra(), Vertebra()

    @child.get("/ping")
    def ping() -> str:
        return "pong"

    root.mount(first, child)
    root.mount(second, child)
    routes, mounts, flattened = root.ingress_route_table()
    assert routes == []
    assert mounts == [(first, 0), (second.rstrip("/"), 1)]
    assert flattened == {}


def test_ingress_route_table_keeps_reachable_nested_mount_on_fallback() -> None:
    root, child, nested = Vertebra(), Vertebra(), Vertebra()

    @child.get("/{x}")
    def parent(x: str) -> str:
        return x

    @nested.get("/ping")
    def ping() -> str:
        return "pong"

    child.mount("/v2", nested)
    root.mount("/api", child)
    routes, mounts, flattened = root.ingress_route_table()
    assert mounts == [("/api", 0)]
    (entry,) = flattened.values()
    assert entry.full_path == "/api/{x}"
    assert routes == [("GET", entry.full_path, entry.handler_id)]


@pytest.mark.parametrize(
    "cycle",
    [
        pytest.param("mutual", id="mutual-cycle"),
        pytest.param("self", id="self-cycle"),
        pytest.param("reachable", id="cycle-behind-reachable-mount"),
    ],
)
def test_ingress_route_table_rejects_cyclic_mounts(cycle: str) -> None:
    app_a = Vertebra()
    if cycle == "self":
        app_a.mount("/self", app_a)
    else:
        if cycle == "reachable":

            @app_a.get("/b")
            def parent() -> str:
                return "parent"

        app_b = Vertebra()
        app_a.mount("/b", app_b)
        app_b.mount("/a", app_a)

    with pytest.raises(ValueError, match="cyclic Vertebra mount detected"):
        app_a.ingress_route_table()


@pytest.mark.parametrize(
    ("raw_prefix", "expected_prefix"),
    [
        pytest.param("/tenants/{tenant_id}", "/tenants/{tenant_id}", id="implicit-string"),
        pytest.param("//tenants///{tenant_id:str}//", "/tenants/{tenant_id:str}", id="explicit-string"),
        pytest.param("/orgs/{org_id}/teams/{team:string}", "/orgs/{org_id}/teams/{team:string}", id="multiple"),
    ],
)
def test_mount_flattens_unconstrained_parameterized_prefixes(raw_prefix: str, expected_prefix: str) -> None:
    root, child = Vertebra(), Vertebra()

    @child.get("/orders/{order_id:int}")
    def get_order(order_id: int) -> dict[str, int]:
        return {"order_id": order_id}

    root.mount(raw_prefix, child)
    assert root.mounts[0][0] == expected_prefix
    routes, mounts, flattened = root.ingress_route_table()
    assert mounts == []
    (entry,) = flattened.values()
    assert entry.full_path == expected_prefix + "/orders/{order_id:int}"
    assert entry.ancestors == (MountAncestor(app=child, relative_prefix=expected_prefix),)
    assert routes == [("GET", entry.full_path, entry.handler_id)]


@pytest.mark.parametrize(
    ("prefix", "valid", "invalid", "params"),
    [
        pytest.param("/org/:name", "/org/:name", "/org/jim", [], id="literal-colon"),
        pytest.param("/org/*name", "/org/*name", "/org/jim", [], id="literal-star"),
        pytest.param("/tenants/{tenant_id:int}", "/tenants/42", "/tenants/abc", [("tenant_id", "42")], id="int"),
        pytest.param(
            "/orgs/{org_id}/teams/{team_id:uuid}",
            "/orgs/a/teams/ea7c5c92-2cb0-4869-b590-bf9bda8c0496",
            "/orgs/a/teams/42",
            [("org_id", "a"), ("team_id", "ea7c5c92-2cb0-4869-b590-bf9bda8c0496")],
            id="uuid",
        ),
    ],
)
def test_ingress_route_table_preserves_mount_converters(
    prefix: str, valid: str, invalid: str, params: list[tuple[str, str]]
) -> None:
    """Native mount matching must reject invalid parameters before selecting a child handler."""
    root, child = Vertebra(), Vertebra()

    @child.get("/orders")
    def orders() -> str:
        return "orders"

    root.mount(prefix, child)
    routes, mounts, flattened = root.ingress_route_table()
    router = Router()
    for method, path, handler_id in routes:
        router.add_route(method, path, handler_id)
    for path, mount_index in mounts:
        router.add_mount(path, mount_index)

    assert router.resolve("GET", invalid + "/orders").kind == "not_found"
    match = router.resolve("GET", valid + "/orders")
    assert match.kind == "found"
    assert match.mount_index == 0
    assert match.params == params
    assert flattened == {}


@pytest.mark.parametrize(
    "bad_prefix",
    [
        pytest.param("/tenants/{id", id="unclosed-brace"),
        pytest.param("/tenants/id}", id="unopened-brace"),
        pytest.param("/tenants/{}", id="empty-braces"),
        pytest.param("/tenants/{:int}", id="empty-param-name"),
        pytest.param("/tenants/{id:}", id="empty-param-type"),
        pytest.param("/tenants/{a{b}}", id="nested-braces"),
        pytest.param("/tenants/pre{id}", id="partial-segment-braces"),
    ],
)
def test_mount_rejects_invalid_parameterized_prefixes(bad_prefix: str) -> None:
    root, child = Vertebra(), Vertebra()
    with pytest.raises(ValueError, match="mount prefix"):
        root.mount(bad_prefix, child)


@pytest.mark.parametrize(
    "reason",
    [
        pytest.param("custom-404-status", id="custom-404-status"),
        pytest.param("custom-404-exception", id="custom-404-exception"),
        pytest.param("static-mounts", id="static-mounts"),
        pytest.param("discovery-documents", id="discovery-documents"),
        pytest.param("websocket-route", id="websocket-route"),
        pytest.param("nested-wsgi-mount", id="nested-wsgi-mount"),
        pytest.param("nested-lazy-mount", id="nested-lazy-mount"),
        pytest.param("descendant-discovery", id="descendant-discovery"),
    ],
)
def test_ingress_route_table_retains_fallback_mount_when_needed(reason: str) -> None:
    root = Vertebra()
    if reason == "custom-404-status":
        child = Vertebra(exception_handlers={404: lambda _req, _exc: Response(404, b"custom")})
    elif reason == "custom-404-exception":
        child = Vertebra(exception_handlers={NotFoundException: lambda _req, _exc: Response(404, b"custom")})
    elif reason == "static-mounts":
        static_spec = StaticMountOffloadSpec(
            path_prefix="/assets",
            directories=("/tmp",),
            html_mode=False,
            send_as_attachment=False,
            headers={},
        )
        child = Vertebra(static_mounts=(static_spec,))
    elif reason == "discovery-documents":
        child = Vertebra()
        child.publish_discovery_document(_document(path="/.well-known/child"))
    elif reason == "websocket-route":
        child = Vertebra()

        @child.websocket("/ws")
        async def ws_endpoint(socket: WebSocket) -> None:
            _ = socket
    elif reason == "nested-wsgi-mount":
        child = Vertebra()
        child.mount("/legacy", _wsgi_ok, protocol="wsgi")
    elif reason == "nested-lazy-mount":
        child = Vertebra()
        child.mount("/lazy", "pkg.mod:app", lazy=True)
    else:
        child = Vertebra()
        deep = Vertebra()
        deep.publish_discovery_document(_document(path="/.well-known/deep"))
        child.mount("/deep", deep)

    @child.get("/ping")
    def ping() -> str:
        return "pong"

    root.mount("/sub", child)
    routes, mounts, flattened = root.ingress_route_table()
    assert mounts == [("/sub", 0)]
    assert len(flattened) == 1
    assert any(path == "/sub/ping" for _method, path, _hid in routes)
