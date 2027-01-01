"""Unit tests for the Rust-backed AsgiScope and ASGI 3.0 wire extensions."""

import gc
import weakref
from pathlib import Path
from typing import Any, cast

import pytest

from vertebra._vertebra import (
    STREAM_FLAG_FINAL,
    STREAM_FLAG_STREAMING,
    STREAM_FLAG_TRAILERS,
    AsgiProtocol,
    AsgiScope,
    Request,
    Response,
    WsgiEnviron,
    drive_asgi_batch,
    init_transport,
)
from vertebra.server.protocols.asgi import runner as runner_module
from vertebra.server.protocols.asgi._wire import (
    PathSendResponse,
    TrailerResponse,
    WebSocketHttpResponse,
    ZeroCopySendResponse,
)
from vertebra.server.protocols.asgi.runner import AsgiRunner
from vertebra.server.responses import coercion as responses_module
from vertebra.server.responses import submit_response, submit_response_raw


def test_asgi_scope_fixed_slots_and_extras() -> None:
    """Verify AsgiScope stores known ASGI keys in fixed slots and supports arbitrary extras."""
    scope = AsgiScope.from_parts(
        method="POST",
        path="/api/items",
        query_string="page=2",
        headers=[(b"content-type", b"application/json"), (b"x-custom", b"abc")],
        root_path="/api",
        http_version="2",
        scheme="https",
    )

    assert scope["type"] == "http"
    assert scope["asgi"] == {"version": "3.0", "spec_version": "2.4"}
    assert scope["http_version"] == "2"
    assert scope["method"] == "POST"
    assert scope["scheme"] == "https"
    assert scope["path"] == "/api/items"
    assert scope["raw_path"] == b"/api/items"
    assert scope["query_string"] == b"page=2"
    assert scope["root_path"] == "/api"
    assert scope["headers"] == [
        (b"content-type", b"application/json"),
        (b"x-custom", b"abc"),
    ]
    assert scope["client"] == ("127.0.0.1", 0)
    assert scope["server"] == ("127.0.0.1", 8000)
    assert scope["state"] == {}

    assert "method" in scope
    assert "nonexistent" not in scope
    assert scope.get("method") == "POST"
    assert scope.get("nonexistent", "fallback") == "fallback"

    scope["path_params"] = {"id": "42"}
    assert scope["path_params"] == {"id": "42"}

    scope["custom_middleware_flag"] = True
    assert "custom_middleware_flag" in scope
    assert scope["custom_middleware_flag"] is True

    popped = scope.pop("custom_middleware_flag")
    assert popped is True
    assert "custom_middleware_flag" not in scope

    copied = scope.copy()
    assert isinstance(copied, dict)
    assert copied["method"] == "POST"
    assert copied["path_params"] == {"id": "42"}


def test_asgi_scope_advertises_extensions() -> None:
    """Verify AsgiScope advertises pathsend, zerocopysend, trailers, and conditional tls."""
    req = Request.from_parts(
        "GET",
        "/v1/users",
        b"",
        request_id=7,
        handler_id=1,
        headers=[("Host", "example.com")],
    )
    scope = req.asgi_scope("/v1")
    assert scope["path"] == "/users"
    assert scope["root_path"] == "/v1"
    extensions = cast("dict[str, Any]", scope["extensions"])
    assert "http.response.pathsend" in extensions
    assert "http.response.zerocopysend" in extensions
    assert "http.response.trailers" in extensions
    assert "tls" not in extensions
    assert "http.response.early_hints" not in extensions
    assert "http.response.debug" not in extensions
    assert "http.response.push" not in extensions

    https_scope = AsgiScope.from_parts(method="GET", path="/secure", scheme="https")
    assert "tls" in cast("dict[str, Any]", https_scope["extensions"])


@pytest.mark.parametrize(("tls", "http_scheme", "ws_scheme"), [(True, "https", "wss"), (False, "http", "ws")])
def test_request_scopes_report_the_transport_scheme(tls: bool, http_scheme: str, ws_scheme: str) -> None:
    """A request received over TLS reports https and wss in its ASGI, RSGI, and WSGI views."""
    request = Request.from_parts("GET", "/secure", tls=tls)
    scope = request.asgi_scope()
    assert scope["scheme"] == http_scheme
    assert ("tls" in cast("dict[str, Any]", scope["extensions"])) is tls
    assert request.rsgi_scope().scheme == http_scheme
    assert request.rsgi_scope(scheme="ws").scheme == ws_scheme
    assert request.wsgi_environ()["wsgi.url_scheme"] == http_scheme


async def test_zero_copy_send_response_extension() -> None:
    """Verify ZeroCopySendResponse emits http.response.zerocopysend when supported."""
    payload = memoryview(b"zero-copy-binary-payload")
    sent: list[dict[str, Any]] = []

    async def receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(msg: dict[str, Any]) -> None:
        sent.append(msg)

    scope = AsgiScope.from_parts(method="GET", path="/blob")
    resp = ZeroCopySendResponse(payload, content_type=b"application/octet-stream")
    await resp(cast("Any", scope), receive, send)

    assert sent[0]["type"] == "http.response.start"
    assert sent[0]["status"] == 200
    assert sent[1]["type"] == "http.response.zerocopysend"
    assert bytes(sent[1]["buffer"]) == b"zero-copy-binary-payload"
    assert sent[1]["more_body"] is False


async def test_path_send_response_extension(tmp_path: Path) -> None:
    """Verify PathSendResponse emits http.response.pathsend when supported."""
    sample = tmp_path / "static.txt"
    sample.write_bytes(b"hello-from-disk")
    sent: list[dict[str, Any]] = []

    async def receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(msg: dict[str, Any]) -> None:
        sent.append(msg)

    scope = AsgiScope.from_parts(method="GET", path="/static.txt")
    resp = PathSendResponse(sample, content_type=b"text/plain")
    await resp(cast("Any", scope), receive, send)

    assert sent[0]["type"] == "http.response.start"
    assert sent[1] == {"type": "http.response.pathsend", "path": str(sample)}


@pytest.mark.parametrize("payload_size", [0, 12, 65536, 150000])
async def test_path_send_response_fallback_streams_chunks(tmp_path: Path, payload_size: int) -> None:
    """PathSendResponse fallback streams files off the event loop in 64 KiB body frames."""
    payload = (b"0123456789abcdef" * ((payload_size // 16) + 1))[:payload_size]
    sample = tmp_path / f"blob-{payload_size}.bin"
    sample.write_bytes(payload)
    sent: list[dict[str, Any]] = []

    async def receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(msg: dict[str, Any]) -> None:
        sent.append(msg)

    scope: dict[str, Any] = {"type": "http", "method": "GET", "path": f"/blob-{payload_size}.bin", "extensions": {}}
    resp = PathSendResponse(sample, content_type=b"application/octet-stream")
    await resp(scope, receive, send)

    assert sent[0]["type"] == "http.response.start"
    body_frames = sent[1:]
    assert len(body_frames) >= 1
    assert all(frame["type"] == "http.response.body" for frame in body_frames)
    assert all(frame["more_body"] is True for frame in body_frames[:-1])
    assert body_frames[-1]["more_body"] is False
    if payload_size > 65536:
        assert len(body_frames) == 3
    assert b"".join(frame["body"] for frame in body_frames) == payload


async def test_trailer_response_extension() -> None:
    """Verify TrailerResponse advertises trailers and sends http.response.trailers."""
    sent: list[dict[str, Any]] = []

    async def receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(msg: dict[str, Any]) -> None:
        sent.append(msg)

    scope = AsgiScope.from_parts(method="GET", path="/digest")
    resp = TrailerResponse(
        b"streamed-body",
        trailers=[(b"grpc-status", b"0"), (b"x-checksum", b"deadbeef")],
    )
    await resp(cast("Any", scope), receive, send)

    assert sent[0]["type"] == "http.response.start"
    assert sent[0]["trailers"] is True
    assert sent[1]["type"] == "http.response.body"
    assert sent[2]["type"] == "http.response.trailers"
    assert sent[2]["headers"] == [(b"grpc-status", b"0"), (b"x-checksum", b"deadbeef")]


async def test_asgi_runner_lifespan_state_and_zerocopysend_integration() -> None:
    """Verify AsgiRunner injects lifespan state copy and collects zerocopysend bodies."""
    lifespan_state = {"db_pool": "active", "counter": 1}

    async def app(scope: Any, receive: Any, send: Any) -> None:
        assert scope["state"]["db_pool"] == "active"
        scope["state"]["counter"] = 99
        resp = ZeroCopySendResponse(b"zero-copy-payload", status=201)
        await resp(scope, receive, send)

    runner = AsgiRunner(app, lifespan_state=lifespan_state)
    try:
        req = Request.from_parts("GET", "/test", b"", request_id=42, handler_id=1)
        result = await runner.run_single(req)

        assert result.status == 201
        assert result.body == b"zero-copy-payload"
        assert lifespan_state["counter"] == 1
    finally:
        runner.close()


async def test_asgi_trailers_forwarded_to_native_response(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify AsgiRunner forwards trailer headers via submit_stream_frame."""
    submitted: list[tuple[int, int, int, list[tuple[bytes, bytes]] | None, bytes]] = []

    def fake_submit_stream_frame(
        request_id: int,
        status: int,
        flags: int,
        headers: list[tuple[bytes, bytes]] | None,
        body: bytes,
    ) -> None:
        submitted.append((request_id, status, flags, headers, body))

    monkeypatch.setattr(runner_module, "submit_stream_frame", fake_submit_stream_frame)

    async def app(scope: Any, receive: Any, send: Any) -> None:
        resp = TrailerResponse(
            b"payload-with-trailers",
            trailers=[(b"grpc-status", b"0"), (b"x-digest", b"sha256:abcd")],
        )
        await resp(scope, receive, send)

    runner = AsgiRunner(app)
    try:
        req = Request.from_parts("POST", "/rpc.Service/Call", b"", request_id=88, handler_id=1)
        result = await runner.run_single(req)

        assert result.status == 200
        assert result.trailers == [(b"grpc-status", b"0"), (b"x-digest", b"sha256:abcd")]
        assert submitted == [
            (
                88,
                200,
                STREAM_FLAG_STREAMING | STREAM_FLAG_TRAILERS | STREAM_FLAG_FINAL,
                [(b"grpc-status", b"0"), (b"x-digest", b"sha256:abcd")],
                b"",
            )
        ]
    finally:
        runner.close()


async def test_asgi_zerocopysend_retains_buffer_without_bytes_copy() -> None:
    """Verify http.response.zerocopysend retains the memoryview buffer and passes it to Response.from_buffer."""
    backing = bytearray(b"zero-copy-shared-memory-view")
    source_view = memoryview(backing)

    async def app(scope: Any, receive: Any, send: Any) -> None:
        resp = ZeroCopySendResponse(source_view, status=200)
        await resp(scope, receive, send)

    runner = AsgiRunner(app)
    try:
        req = Request.from_parts("GET", "/zero-copy", b"", request_id=55, handler_id=1)
        asgi_resp = await runner.run_single(req)

        assert asgi_resp.zero_copy_buffer is not None
        assert isinstance(asgi_resp.body, memoryview)
        assert asgi_resp.zero_copy_buffer.obj is backing

        native_resp = runner._to_native_response(asgi_resp, 55)
        assert native_resp.status == 200
        assert native_resp.body == b"zero-copy-shared-memory-view"
        assert native_resp.request_id == 55
    finally:
        runner.close()


async def test_websocket_http_response_rejection_helper() -> None:
    """Verify WebSocketHttpResponse sends websocket.http.response.start and body."""
    sent: list[dict[str, Any]] = []

    async def receive() -> dict[str, Any]:
        return {"type": "websocket.connect"}

    async def send(msg: dict[str, Any]) -> None:
        sent.append(msg)

    scope: dict[str, Any] = {
        "type": "websocket",
        "path": "/ws",
        "extensions": {"websocket.http.response": {}},
    }
    rejection = WebSocketHttpResponse(b"Forbidden", status=403)
    await rejection(scope, receive, send)

    assert sent[0]["type"] == "websocket.http.response.start"
    assert sent[0]["status"] == 403
    assert sent[1]["type"] == "websocket.http.response.body"
    assert sent[1]["body"] == b"Forbidden"


async def test_asgi_protocol_zerocopysend_pathsend_and_lifespan_batch(tmp_path: Path) -> None:
    """Verify AsgiProtocol handles zerocopysend, pathsend, root_path, and isolated lifespan_state."""
    init_transport()
    asset = tmp_path / "hello.txt"
    asset.write_bytes(b"disk-bytes-payload")

    req_zc = Request.from_parts("POST", "/sub/echo", b"zero-copy-view", request_id=701)
    proto_zc = AsgiProtocol(b"", request_id=701)
    await proto_zc.send({"type": "http.response.start", "status": 200, "headers": []})
    await proto_zc.send(
        {
            "type": "http.response.zerocopysend",
            "buffer": req_zc.body_view,
            "more_body": False,
        }
    )
    resp_zc = proto_zc.take_response()
    assert resp_zc.body == b"zero-copy-view"

    proto_path = AsgiProtocol(b"", request_id=702)
    await proto_path.send({"type": "http.response.start", "status": 200, "headers": []})
    await proto_path.send({"type": "http.response.pathsend", "path": str(asset)})
    resp_path = proto_path.take_response()
    assert resp_path.body == b"disk-bytes-payload"

    seen_paths_and_states: list[tuple[str, str, int]] = []
    shared_state: dict[str, object] = {"count": 10}

    async def mounted_app(scope: Any, receive: Any, send: Any) -> None:
        await receive()
        scope["state"]["count"] += 1
        seen_paths_and_states.append((scope["path"], scope["root_path"], scope["state"]["count"]))
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"done"})

    inline_done = drive_asgi_batch(
        mounted_app,
        [
            Request.from_parts("GET", "/v2/items", b"", request_id=703),
            Request.from_parts("GET", "/v2", b"", request_id=704),
        ],
        root_path="/v2",
        lifespan_state=shared_state,
    )
    assert inline_done == 2
    assert shared_state["count"] == 10
    assert seen_paths_and_states == [("/items", "/v2", 11), ("/", "/v2", 11)]


def test_native_asgi_batch_resolves_each_mount_root() -> None:
    """A shared mount template produces a distinct concrete root for each request."""
    init_transport()
    observed: list[tuple[str, str, bytes, str]] = []

    async def app(scope: Any, receive: Any, send: Any) -> None:
        await receive()
        observed.append((scope["root_path"], scope["path"], scope["raw_path"], scope["path_params"]["id"]))
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"ok"})

    requests = [
        Request.from_parts("GET", "/tenants//42/api//a%20b/", request_id=720, path_params={"id": "42"}),
        Request.from_parts("GET", "/tenants/7//api", request_id=721, path_params={"id": "7"}),
    ]
    assert drive_asgi_batch(app, requests, root_path="/tenants/{id:int}/api") == 2
    assert observed == [
        ("/tenants/42/api", "//a b/", b"//a%20b/", "42"),
        ("/tenants/7/api", "/", b"/", "7"),
    ]


@pytest.mark.parametrize("missing_key", ["app", "route_handler", "custom_extra"])
def test_asgi_scope_missing_key_get_pop_setdefault(missing_key: str) -> None:
    """Verify get, pop, and setdefault handle missing known and extra keys without spurious errors."""
    scope = AsgiScope.from_parts(method="GET", path="/items")

    assert scope.get(missing_key) is None
    assert scope.get(missing_key, "fallback") == "fallback"
    assert scope.pop(missing_key, "fallback") == "fallback"
    with pytest.raises(KeyError, match=missing_key):
        scope.pop(missing_key)

    assert scope.setdefault(missing_key, "inserted") == "inserted"
    assert scope[missing_key] == "inserted"
    assert scope.setdefault(missing_key, "ignored") == "inserted"
    assert scope.pop(missing_key) == "inserted"
    assert missing_key not in scope


def test_asgi_scope_deleted_standard_key_and_materialization_parity() -> None:
    """Verify deleted, re-inserted, and extra keys maintain exact parity across items, values, copy, and dict."""
    scope = AsgiScope.from_parts(method="POST", path="/orig", query_string="a=1")
    del scope["path"]
    assert "path" not in scope
    assert scope.get("path") is None
    assert scope.get("path", "fallback") == "fallback"
    assert scope.pop("path", "fallback") == "fallback"
    with pytest.raises(KeyError, match="path"):
        scope.pop("path")

    assert scope.setdefault("path", "/restored") == "/restored"
    scope["path"] = "/new"
    del scope["query_string"]
    scope["app"] = "my-app"
    scope["custom_a"] = 1
    scope["custom_b"] = "two"

    keys = scope.keys()
    items = scope.items()
    values = scope.values()
    copied = scope.copy()
    as_dict = dict(scope)

    item_keys = [k for k, _ in items]
    item_values = [v for _, v in items]
    assert len(item_keys) == len(set(item_keys))
    assert len(scope) == len(keys) == len(items) == len(values) == len(copied) == len(as_dict)
    assert item_keys == keys
    assert item_values == values
    assert dict(items) == copied == as_dict
    assert "query_string" not in copied
    assert copied["path"] == "/new"
    assert copied["app"] == "my-app"
    assert copied["custom_a"] == 1
    assert copied["custom_b"] == "two"


@pytest.mark.parametrize("materialize", ["copy", "dict"])
def test_asgi_scope_materialization_clones_and_caches_lifespan_state(materialize: str) -> None:
    """Verify copy() and dict(scope) materialize and cache per-request shallow copies of lifespan_state."""
    init_transport()
    shared_state: dict[str, object] = {"count": 10, "token": "test-token-placeholder"}
    observed: list[tuple[bool, bool, object]] = []

    async def inspect_app(scope: Any, receive: Any, send: Any) -> None:
        await receive()
        materialized = scope.copy() if materialize == "copy" else dict(scope)
        state_copy = materialized["state"]
        is_isolated = state_copy is not shared_state
        is_cached = state_copy is scope["state"]
        state_copy["count"] = 99
        observed.append((is_isolated, is_cached, scope["state"]["count"]))
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"ok"})

    done = drive_asgi_batch(
        inspect_app,
        [Request.from_parts("GET", "/state-check", b"", request_id=705)],
        lifespan_state=shared_state,
    )
    assert done == 1
    assert shared_state["count"] == 10
    assert observed == [(True, True, 99)]


@pytest.mark.parametrize(
    ("wire_path", "native_path", "scope_path"),
    [
        pytest.param("/users//42/", "/users/42", "/users//42/", id="collapse-and-trailing"),
        pytest.param("/users/42", "/users/42", "/users/42", id="already-normalized"),
        pytest.param("///", "/", "///", id="root-slashes"),
        pytest.param("/a%2Fb/", "/a%2Fb", "/a/b/", id="encoded-slash"),
    ],
)
def test_asgi_scope_path_is_the_decoded_path_as_sent(wire_path: str, native_path: str, scope_path: str) -> None:
    """ASGI preserves slash boundaries while native dispatch normalizes the path."""
    req = Request.from_parts("GET", wire_path, b"", request_id=710)
    scope = req.asgi_scope()
    assert req.path == native_path
    assert scope["path"] == scope_path
    assert scope["raw_path"] == wire_path.encode()


@pytest.mark.parametrize(
    ("mount_prefix", "wire_path", "path_params", "expected_root_path", "expected_path"),
    [
        pytest.param(
            "/tenants/{tenant_id:int}",
            "/tenants/42/items",
            {"tenant_id": "42"},
            "/tenants/42",
            "/items",
            id="typed-param-nested",
        ),
        pytest.param(
            "/tenants/{tenant_id:int}",
            "/tenants/42/items/",
            {"tenant_id": "42"},
            "/tenants/42",
            "/items/",
            id="trailing-slash-kept",
        ),
        pytest.param(
            "/tenants/{tenant_id:int}",
            "/tenants//42/",
            {"tenant_id": "42"},
            "/tenants/42",
            "/",
            id="typed-param-root-normalized",
        ),
        pytest.param(
            "/orgs/{org_slug}/tenants/{tenant_id:int}",
            "/orgs/acme/tenants/42/members",
            {"org_slug": "acme", "tenant_id": "42"},
            "/orgs/acme/tenants/42",
            "/members",
            id="multi-param-mount",
        ),
    ],
)
async def test_asgi_runner_parameterized_mount_concrete_root_path_and_path_params(
    mount_prefix: str,
    wire_path: str,
    path_params: dict[str, str],
    expected_root_path: str,
    expected_path: str,
) -> None:
    """Verify AsgiRunner derives concrete root_path and preserves wire path_params on parameterized mounts."""
    observed: list[tuple[str, str, dict[str, str]]] = []

    async def mounted_app(scope: Any, receive: Any, send: Any) -> None:
        await receive()
        observed.append((scope["root_path"], scope["path"], dict(scope["path_params"])))
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"ok"})

    runner = AsgiRunner(mounted_app, mount_prefix=mount_prefix)
    try:
        req = Request.from_parts("GET", wire_path, b"", request_id=711, path_params=path_params)
        resp = await runner.run_single(req)
        assert resp.status == 200
        assert observed == [(expected_root_path, expected_path, path_params)]
    finally:
        runner.close()


@pytest.mark.parametrize(
    ("headers_raw", "expected_item"),
    [
        pytest.param(None, (12, 200, b"hello"), id="raw-no-headers"),
        pytest.param(
            b"\x0ccontent-type\x0a\x00text/plain",
            (12, 200, b"hello", b"\x0ccontent-type\x0a\x00text/plain"),
            id="raw-with-headers",
        ),
    ],
)
def test_responses_submit_delegates_forward_to_submit_batch_raw(
    monkeypatch: pytest.MonkeyPatch,
    headers_raw: bytes | None,
    expected_item: tuple[Any, ...],
) -> None:
    """Verify submit_response and submit_response_raw delegate single-item batches to submit_batch_raw."""
    batches: list[Any] = []
    monkeypatch.setattr(responses_module, "submit_batch_raw", batches.append)

    resp = Response(201, b"created", [("x-auth", "test-token-placeholder")], 11)
    submit_response(resp)
    submit_response_raw(12, 200, b"hello", headers_raw)

    assert batches == [(resp,), (expected_item,)]


async def test_asgi_scope_wsgi_environ_and_protocol_cyclic_gc_over_freelist() -> None:
    """Verify cyclic GC reclaims AsgiScope, WsgiEnviron, and AsgiProtocol across > 128 freelist-reused instances."""

    class _CycleNode:
        owner: Any

    warm_scopes = [AsgiScope.from_parts(method="GET", path=f"/warm/{idx}") for idx in range(128)]
    warm_environs = [WsgiEnviron.from_parts(method="GET", path=f"/warm/{idx}") for idx in range(128)]
    warm_protos = [AsgiProtocol(b"", request_id=8000 + idx) for idx in range(128)]
    del warm_scopes, warm_environs, warm_protos

    scope_refs: list[weakref.ReferenceType[_CycleNode]] = []
    environ_refs: list[weakref.ReferenceType[_CycleNode]] = []
    protocol_refs: list[weakref.ReferenceType[_CycleNode]] = []

    for idx in range(140):
        node_s = _CycleNode()
        scope = AsgiScope.from_parts(method="GET", path=f"/s/{idx}")
        cast("dict[str, Any]", scope["state"])["node"] = node_s
        scope["extra_node"] = node_s
        node_s.owner = scope
        scope_refs.append(weakref.ref(node_s))
        del scope, node_s

        node_w = _CycleNode()
        environ = WsgiEnviron.from_parts(method="GET", path=f"/w/{idx}")
        environ["cycle_node"] = node_w
        node_w.owner = environ
        environ_refs.append(weakref.ref(node_w))
        del environ, node_w

        node_p = _CycleNode()
        proto = AsgiProtocol(b"", request_id=9000 + idx)
        await proto.receive()
        disconnect_fut = cast("Any", proto.receive())
        disconnect_fut.add_done_callback(lambda _fut, p=proto, n=node_p: (p, n))
        node_p.owner = proto
        protocol_refs.append(weakref.ref(node_p))
        del disconnect_fut, proto, node_p

    gc.collect()
    assert all(ref() is None for ref in scope_refs)
    assert all(ref() is None for ref in environ_refs)
    assert all(ref() is None for ref in protocol_refs)
