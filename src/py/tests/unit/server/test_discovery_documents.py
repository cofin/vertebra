"""Unit tests for discovery document publication from Python to the ingress."""

import contextlib
import functools
import hashlib
import logging
import subprocess
import sys
import threading
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from types import ModuleType
from typing import Any

import pytest
from starlette.applications import Starlette

from vertebra._vertebra import Request, Response, discovery_publish
from vertebra.framework import Vertebra
from vertebra.framework import _app as app_module
from vertebra.framework._app import activate_unbound_discovery
from vertebra.server import worker as worker_module
from vertebra.server._discovery import DiscoveryDocument
from vertebra.server._dispatch import _MOUNT_HANDLER_MASK
from vertebra.server._mounts import resolve_mount_target
from vertebra.server.worker import Worker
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
    monkeypatch.setenv("VERTEBRA_TRANSPORT_MODE", "shm")
    monkeypatch.delenv("VERTEBRA_BROKER_SHM_FD", raising=False)
    assert discovery_publish("/.well-known/x.json", b"{}", "application/json", '"e"') is False


@pytest.mark.parametrize(
    ("path", "etag"),
    [
        pytest.param(".well-known/x.json", '"e"', id="relative-path"),
        pytest.param("", '"e"', id="empty-path"),
        pytest.param("/" + "p" * 180, '"e"', id="path-over-180-bytes"),
        pytest.param("/" + "p" * 179, "e" * 76, id="etag-overflows-frame"),
    ],
)
def test_discovery_publish_rejects_invalid_path(path: str, etag: str) -> None:
    with pytest.raises(ValueError, match="discovery"):
        discovery_publish(path, b"{}", "application/json", etag)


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

    monkeypatch.setattr(app_module, "discovery_publish", record)
    monkeypatch.setattr(worker_module, "get_request_notify_fd", lambda: -1)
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

    with caplog.at_level(logging.WARNING, logger=app_module.__name__):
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
        pytest.param(lambda: Starlette(), id="starlette-root"),
    ],
)
def test_worker_activates_apps_it_never_mounts_at_their_own_paths(
    published: list[tuple[str, bytes]], build_root: Callable[[], Any]
) -> None:
    root = build_root()
    other = Vertebra()
    other.publish_discovery_document(_document(path="/.well-known/other"))
    assert published == []

    handlers, mounts = resolve_worker_targets(root, native=True, interface="auto")

    with _started_runtime(Worker(handlers, mounts=mounts, app_obj=root)):
        assert ("/.well-known/other", _document().body) in published


def _lazy_race_app() -> Vertebra:
    app = Vertebra()
    app.publish_discovery_document(_document(path="/.well-known/lazy-race"))
    return app


@pytest.mark.parametrize("on_thread_pool", [False, True], ids=["factory-thread", "factory-thread-pool"])
def test_unbound_activation_skips_an_app_another_thread_is_resolving_as_a_mount(
    published: list[tuple[str, bytes]], monkeypatch: pytest.MonkeyPatch, on_thread_pool: bool
) -> None:
    """An app a mount factory builds stays off the bare path while another worker activates unbound apps.

    An app built on the factory's own thread is covered while the factory runs. One the factory
    builds on a thread pool is covered once ``resolve_mount_target`` returns it.
    """
    built, swept = threading.Barrier(2, timeout=5), threading.Barrier(2, timeout=5)

    def create_app() -> Vertebra:
        if on_thread_pool:
            with ThreadPoolExecutor(max_workers=1) as pool:
                return pool.submit(_lazy_race_app).result()
        app = _lazy_race_app()
        built.wait()
        swept.wait()
        return app

    module = ModuleType("_vertebra_lazy_race_mount")
    module.__dict__["create_app"] = create_app
    monkeypatch.setitem(sys.modules, module.__name__, module)
    other = Vertebra()
    other.publish_discovery_document(_document(path="/.well-known/unbound-race"))
    resolved: list[Vertebra] = []
    resolver = threading.Thread(
        target=lambda: resolved.append(resolve_mount_target(f"{module.__name__}:create_app()", prefix="/lazy"))
    )
    resolver.start()
    if not on_thread_pool:
        built.wait()
        activate_unbound_discovery()
        swept.wait()
    resolver.join(timeout=5)
    activate_unbound_discovery()
    resolved[0]._activate_discovery("/lazy")

    race_paths = {"/lazy/.well-known/lazy-race", "/.well-known/lazy-race", "/.well-known/unbound-race"}
    assert [path for path, _body in published if path in race_paths] == [
        "/.well-known/unbound-race",
        "/lazy/.well-known/lazy-race",
    ]


class _FakeRequestBatch(list[Request]):
    """Stands in for the native batch type so the worker considers its single-root fast path."""

    def _bind_app(self, app: Any) -> None:
        """Accept the root app the worker binds to every native batch."""


def _wsgi_ok(_environ: dict[str, Any], start_response: Any) -> list[bytes]:
    start_response("200 OK", [])
    return [b"mounted"]


_PREFLIGHT = (("Access-Control-Allow-Origin", "*"),)


def _enter_topology(monkeypatch: pytest.MonkeyPatch, ingress: str) -> None:
    """Make the native publisher behave as ``ingress``: an embedded ingress that holds or rejects, or shm."""
    monkeypatch.setattr(worker_module, "get_request_notify_fd", lambda: -1)
    if ingress == "shm":
        monkeypatch.setenv("VERTEBRA_TRANSPORT_MODE", "shm")
        monkeypatch.delenv("VERTEBRA_BROKER_SHM_FD", raising=False)
        monkeypatch.setattr(worker_module, "init_transport", lambda **_kwargs: None)
        return
    monkeypatch.delenv("VERTEBRA_TRANSPORT_MODE", raising=False)
    held = ingress == "holds"
    monkeypatch.setattr(app_module, "discovery_publish", lambda *_args: held)


def _serve_single_root(
    monkeypatch: pytest.MonkeyPatch, root: Vertebra, request: Request, before_batch: Callable[[], object]
) -> list[tuple[str, int]]:
    """Run one batch holding ``request`` through a worker whose root mounts a WSGI app at ``/``.

    Returns:
        ``(outcome, request_id)`` pairs, where the outcome is the worker's status and body, or ``mounted``.
    """
    root.mount("/", _wsgi_ok, protocol="wsgi")

    def next_batch(_timeout_ms: int) -> _FakeRequestBatch:
        before_batch()
        return _FakeRequestBatch([request])

    outcomes: list[tuple[str, int]] = []

    def answer(response: Response) -> None:
        outcomes.append((f"{response.status} {bytes(response.body).decode()}", response.request_id))

    monkeypatch.setattr(worker_module, "RequestBatch", _FakeRequestBatch)
    monkeypatch.setattr(worker_module, "get_batch", next_batch)
    monkeypatch.setattr(worker_module, "drive_wsgi_batch", lambda _app, batch, **_kw: outcomes.append(("mounted", 7)))
    monkeypatch.setattr(worker_module, "submit_response", answer)

    Worker(root, max_batches=1, batch_timeout_ms=10).run()
    return outcomes


@pytest.mark.parametrize(
    ("ingress", "published_at", "method", "path", "preflight", "expected"),
    [
        pytest.param("rejects", "startup", "GET", "/.well-known/root", (), '200 "root"', id="published-before-startup"),
        pytest.param("rejects", "serving", "GET", "/.well-known/root", (), '200 "root"', id="published-while-serving"),
        pytest.param("rejects", "startup", "GET", "/other", (), "mounted", id="other-path"),
        pytest.param("rejects", "never", "GET", "/.well-known/root", (), "mounted", id="no-documents"),
        pytest.param(
            "rejects", "startup", "OPTIONS", "/.well-known/root", _PREFLIGHT, "204 ", id="options-with-preflight"
        ),
        pytest.param(
            "rejects", "startup", "OPTIONS", "/.well-known/root", (), "mounted", id="options-without-preflight"
        ),
        pytest.param("shm", "serving", "GET", "/.well-known/root", (), '200 "root"', id="shm-published-while-serving"),
        pytest.param("rejects", "startup", "GET", "/.well-known/root//", (), '200 "root"', id="trailing-slashes"),
        pytest.param("shm", "serving", "GET", "/.well-known/root/", (), '200 "root"', id="shm-trailing-slash"),
    ],
)
def test_worker_answers_root_documents_ahead_of_the_single_root_mount(
    monkeypatch: pytest.MonkeyPatch,
    ingress: str,
    published_at: str,
    method: str,
    path: str,
    preflight: tuple[tuple[str, str], ...],
    expected: str,
) -> None:
    """Root documents the ingress does not hold keep precedence over an app mounted alone at ``/``.

    That covers documents the embedded ingress rejects and documents a shm worker publishes after
    startup. ``OPTIONS`` for a document without preflight headers reaches the mount, as it does past
    the ingress.
    """
    _enter_topology(monkeypatch, ingress)
    root = Vertebra()
    document = _document(path="/.well-known/root", body=b'"root"', preflight_headers=preflight)
    if published_at == "startup":
        root.publish_discovery_document(document)

    def before_batch() -> None:
        if published_at == "serving":
            root.publish_discovery_document(document)

    request = Request.from_parts(method, path, request_id=7, handler_id=_MOUNT_HANDLER_MASK)
    assert _serve_single_root(monkeypatch, root, request, before_batch) == [(expected, 7)]


@pytest.mark.parametrize(
    ("ingress", "published_at"),
    [
        pytest.param("holds", "startup", id="embedded-published-before-startup"),
        pytest.param("holds", "serving", id="embedded-published-while-serving"),
        pytest.param("shm", "startup", id="shm-published-before-startup"),
    ],
)
def test_single_root_fast_path_skips_the_document_walk_when_the_ingress_holds_every_document(
    monkeypatch: pytest.MonkeyPatch, ingress: str, published_at: str
) -> None:
    """A root whose documents all reach the ingress sends every batch to the ``/`` mount without a per-request walk."""
    _enter_topology(monkeypatch, ingress)
    walks: list[object] = []
    monkeypatch.setattr(worker_module, "requests_discovery_document", lambda *args: walks.append(args))
    root = Vertebra()
    document = _document(path="/.well-known/root", body=b'"root"')
    if published_at == "startup":
        root.publish_discovery_document(document)

    def before_batch() -> None:
        if published_at == "serving":
            root.publish_discovery_document(document)

    request = Request.from_parts("GET", "/.well-known/root", request_id=7, handler_id=_MOUNT_HANDLER_MASK)
    assert _serve_single_root(monkeypatch, root, request, before_batch) == [("mounted", 7)]
    assert walks == []
