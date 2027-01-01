"""Unit tests for FastAPI fastpath dispatch flags and lazy CORS offload middleware."""

from typing import Any, cast

import msgspec
import pytest
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

import vertebra.extensions.fastapi.fastpath as fastapi_fastpath
import vertebra.extensions.fastapi.plugin as fastapi_plugin_mod
import vertebra.extensions.web.asgi_plugin as asgi_plugin_mod
from vertebra._vertebra import AsgiScope
from vertebra.extensions.fastapi import (
    DirectRouteDispatcher,
    FastAPIOffloadMiddleware,
    VertebraConfig,
    VertebraPlugin,
)
from vertebra.extensions.fastapi.dependencies import CompiledDependantNode, CompiledDependantPlan
from vertebra.extensions.fastapi.fastpath import CompiledRoute
from vertebra.utils.serializers import decode_json


def test_compiled_route_derives_needs_query_and_has_request_params() -> None:
    """Direct construction of CompiledRoute derives needs_query and has_request_params from specs and plan."""

    def _dep(q: str = "a") -> str:
        return q

    def _endpoint() -> dict[str, bool]:
        return {"ok": True}

    dep_plan = CompiledDependantPlan(
        nodes=(
            CompiledDependantNode(
                name="dep",
                call=_dep,
                cache_key=(_dep, ()),
                use_cache=True,
                is_async=False,
                is_generator=False,
                is_async_generator=False,
                sub_param_names=(),
                request_param_name=None,
                path_param_names=(),
                query_param_names=(("q", str, "a"),),
            ),
        ),
        root_dep_params=(("dep", (_dep, ())),),
        has_generator_dependencies=False,
        has_security_requirements=False,
    )
    from_dep = CompiledRoute(
        handler_id=1,
        method="GET",
        path_template="/from-dep",
        route=object(),
        endpoint=_endpoint,
        has_middleware=False,
        has_custom_exception_handlers=False,
        dependant_plan=dep_plan,
        request_param_name=None,
        path_param_names=(),
        query_params=(),
        body_param_name=None,
        body_type=None,
        body_is_msgspec=False,
        body_is_pydantic=False,
        response_serializer=None,
    )
    assert from_dep.needs_query is True
    assert from_dep.has_request_params is False

    direct_query = msgspec.structs.replace(
        from_dep,
        dependant_plan=None,
        query_params=(("limit", int, 10),),
        needs_query=False,
        has_request_params=False,
    )
    assert direct_query.needs_query is True
    assert direct_query.has_request_params is True

    plain = msgspec.structs.replace(
        direct_query,
        query_params=(),
        needs_query=True,
        has_request_params=True,
    )
    assert plain.needs_query is False
    assert plain.has_request_params is False


async def test_fastapi_queryless_route_skips_parse_qsl_and_request_param_resolution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FastAPI fastpath skips ``parse_qsl`` and ``resolve_request_param_values`` on queryless routes."""
    app = FastAPI()

    @app.get("/items/{item_id}")
    async def _get_item(item_id: int) -> dict[str, int]:
        return {"item_id": item_id}

    dispatcher = DirectRouteDispatcher.from_app(app)
    compiled = next(iter(dispatcher.compiled_routes.values()))
    assert compiled.needs_query is False
    assert compiled.has_request_params is False

    def _forbid_parse_qsl(*_args: Any, **_kwargs: Any) -> Any:
        pytest.fail("parse_qsl should not be called for queryless routes")

    def _forbid_resolve_params(*_args: Any, **_kwargs: Any) -> Any:
        pytest.fail("resolve_request_param_values should not be called when has_request_params is False")

    monkeypatch.setattr(fastapi_fastpath, "parse_qsl", _forbid_parse_qsl)
    monkeypatch.setattr(fastapi_fastpath, "resolve_request_param_values", _forbid_resolve_params)

    async def _receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def _send(_msg: dict[str, Any]) -> None:
        return None

    scope = AsgiScope.from_parts(method="GET", path="/items/42", query_string="unused=1&extra=2")
    res = await dispatcher.dispatch(scope, _receive, _send)
    assert res is not None
    assert res[0] == 200
    assert decode_json(bytes(res[2])) == {"item_id": 42}


@pytest.mark.parametrize("rust_active", [False, True])
async def test_fastapi_cors_single_injection_and_gated_when_rust_offload_active(
    monkeypatch: pytest.MonkeyPatch,
    rust_active: bool,
) -> None:
    """FastAPIOffloadMiddleware injects CORS once when Python handles it and skips Python CORS when Rust offload is active."""
    app = FastAPI()
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["https://ui.example.com"],
        allow_methods=["GET"],
    )

    @app.get("/ping")
    async def _ping() -> dict[str, bool]:
        return {"ok": True}

    plugin = VertebraPlugin(app)
    assert plugin.fastpath is not None
    for route in list(plugin.fastpath.compiled_routes.values()):
        plugin.fastpath.compiled_routes[route.handler_id] = msgspec.structs.replace(route, has_middleware=False)
    monkeypatch.setattr(fastapi_plugin_mod, "is_rust_offload_active", lambda: rust_active)

    eval_calls = 0
    orig_eval = cast("Any", fastapi_plugin_mod).evaluate_cors_response_headers

    def _counting_eval(*args: Any, **kwargs: Any) -> Any:
        nonlocal eval_calls
        eval_calls += 1
        return orig_eval(*args, **kwargs)

    monkeypatch.setattr(fastapi_plugin_mod, "evaluate_cors_response_headers", _counting_eval)

    async def _downstream(_scope: Any, _receive_fn: Any, send_fn: Any) -> None:
        await send_fn(
            {"type": "http.response.start", "status": 200, "headers": [(b"content-type", b"application/json")]}
        )
        await send_fn({"type": "http.response.body", "body": b'{"ok":true}', "more_body": False})

    middleware = FastAPIOffloadMiddleware(_downstream, plugin=plugin)
    sent: list[dict[str, Any]] = []

    async def _receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def _send(message: dict[str, Any]) -> None:
        sent.append(message)

    scope = {
        "type": "http",
        "method": "GET",
        "path": "/ping",
        "query_string": b"",
        "headers": [(b"origin", b"https://ui.example.com")],
    }
    await middleware(scope, _receive, _send)

    start_msg = next(m for m in sent if m["type"] == "http.response.start")
    acao_headers = [v for k, v in start_msg["headers"] if k.lower() == b"access-control-allow-origin"]
    if rust_active:
        assert eval_calls == 0
        assert acao_headers == []
    else:
        assert eval_calls == 1
        assert acao_headers == [b"https://ui.example.com"]


async def test_fastapi_offload_middleware_skips_cors_eval_on_fallback_and_injects_on_streaming_hit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FastAPIOffloadMiddleware skips CORS evaluation on fallback and injects CORS lazily on streaming hits."""
    app = FastAPI()
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["https://ui.example.com"],
        allow_methods=["GET"],
    )

    @app.get("/ping")
    async def _ping() -> dict[str, bool]:
        return {"ok": True}

    plugin = VertebraPlugin(app)
    monkeypatch.setattr(fastapi_plugin_mod, "is_rust_offload_active", lambda: False)

    eval_calls = 0
    orig_eval = cast("Any", fastapi_plugin_mod).evaluate_cors_response_headers

    def _counting_eval(*args: Any, **kwargs: Any) -> Any:
        nonlocal eval_calls
        eval_calls += 1
        return orig_eval(*args, **kwargs)

    monkeypatch.setattr(fastapi_plugin_mod, "evaluate_cors_response_headers", _counting_eval)
    monkeypatch.setattr(asgi_plugin_mod, "evaluate_cors_response_headers", _counting_eval)

    mode = "fallback"
    downstream_calls = 0

    class _StubFastpath:
        _mount_prefix = ""

        async def dispatch(self, _scope: Any, _receive: Any, send: Any) -> None:
            if mode == "stream":
                await send(
                    {"type": "http.response.start", "status": 200, "headers": [(b"content-type", b"text/plain")]}
                )
                await send({"type": "http.response.body", "body": b"chunk", "more_body": False})

    plugin._fastpath = cast("Any", _StubFastpath())

    async def _downstream(_scope: Any, _receive_fn: Any, send_fn: Any) -> None:
        nonlocal downstream_calls
        downstream_calls += 1
        await send_fn({"type": "http.response.start", "status": 200, "headers": []})
        await send_fn({"type": "http.response.body", "body": b"fallback", "more_body": False})

    async def _receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    middleware = FastAPIOffloadMiddleware(_downstream, plugin=plugin)
    scope = {
        "type": "http",
        "method": "GET",
        "path": "/ping",
        "query_string": b"",
        "headers": [(b"origin", b"https://ui.example.com")],
    }

    fallback_sent: list[dict[str, Any]] = []

    async def _send_fallback(message: dict[str, Any]) -> None:
        fallback_sent.append(message)

    await middleware(scope, _receive, _send_fallback)
    assert downstream_calls == 1
    assert eval_calls == 0
    assert fallback_sent[1]["body"] == b"fallback"

    mode = "stream"
    stream_sent: list[dict[str, Any]] = []

    async def _send_stream(message: dict[str, Any]) -> None:
        stream_sent.append(message)

    await middleware(scope, _receive, _send_stream)
    assert downstream_calls == 1
    assert eval_calls == 1
    assert dict(stream_sent[0]["headers"])[b"access-control-allow-origin"] == b"https://ui.example.com"


async def test_fastapi_offload_middleware_strips_head_body_and_sets_content_length() -> None:
    """FastAPIOffloadMiddleware strips HEAD bodies while preserving content-length on buffered fastpath responses."""
    app = FastAPI()

    @app.api_route("/status", methods=["GET", "HEAD"])
    async def _status() -> dict[str, str]:
        return {"status": "ok"}

    plugin = VertebraPlugin(app)

    async def _downstream(_scope: Any, _receive_fn: Any, _send_fn: Any) -> None:
        pytest.fail("fastpath should handle HEAD /status directly")

    async def _receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    sent: list[dict[str, Any]] = []

    async def _send(message: dict[str, Any]) -> None:
        sent.append(message)

    middleware = FastAPIOffloadMiddleware(_downstream, plugin=plugin)
    scope = {
        "type": "http",
        "method": "HEAD",
        "path": "/status",
        "query_string": b"",
        "headers": [],
    }
    await middleware(scope, _receive, _send)

    start_msg = next(m for m in sent if m["type"] == "http.response.start")
    body_msg = next(m for m in sent if m["type"] == "http.response.body")
    headers = {k.lower(): v for k, v in start_msg["headers"]}
    assert start_msg["status"] == 200
    assert body_msg["body"] == b""
    assert int(headers[b"content-length"]) == len(b'{"status":"ok"}')


def test_fastapi_plugin_init_app_is_idempotent_for_health_endpoint() -> None:
    """Calling VertebraPlugin.init_app twice registers only one /healthz route."""
    app = FastAPI()
    plugin = VertebraPlugin(config=VertebraConfig(enable_health_endpoint=True))
    plugin.init_app(app)
    plugin.init_app(app)
    health_routes = [route for route in app.routes if getattr(route, "path", None) == "/healthz"]
    assert len(health_routes) == 1
