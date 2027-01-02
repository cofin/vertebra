"""Unit tests for ORDS client auth providers, canonical Duality View CRUD, OpenAPI synthesis, and ORDSError."""

import asyncio
import base64
import copy
import math
from typing import Any

import pytest

from tests.unit._wire import StubRequester
from vertebra._vertebra import HttpResponse
from vertebra.agent.core.context import AgentContext
from vertebra.extensions.ords import http as ords_http_mod
from vertebra.extensions.ords.client import (
    ORDSBearerAuth,
    ORDSCustomHeaderAuth,
    ORDSEndpointSpec,
    ORDSError,
    ORDSMCPSynthesizer,
    ORDSOAuth2ClientCredentialsAuth,
    ORDSOpenAPIGenerator,
)
from vertebra.extensions.ords.duality import DualityViewMCPHandler, DualityViewSpec
from vertebra.telemetry.otel import TraceContext
from vertebra.utils.serializers import decode_json, encode_json_bytes


class _CapturingTransport:
    __slots__ = ("calls", "next_response", "responses")

    def __init__(
        self,
        next_response: tuple[int, dict[str, str], bytes] | None = None,
        *,
        responses: list[tuple[int, dict[str, str], bytes]] | None = None,
    ) -> None:
        self.calls: list[tuple[str, str, dict[str, str], bytes | None]] = []
        self.next_response = next_response or (200, {}, b'{"ok":true}')
        self.responses = list(responses) if responses is not None else []

    async def send_request(
        self,
        method: str,
        url: str,
        headers: dict[str, str],
        body: bytes | None = None,
    ) -> tuple[int, dict[str, str], bytes]:
        self.calls.append((method, url, dict(headers), body))
        if self.responses:
            return self.responses.pop(0)
        return self.next_response


async def test_ords_bearer_and_custom_header_auth_validation() -> None:
    """ORDSBearerAuth and ORDSCustomHeaderAuth emit headers and reject blank or CR/LF values."""
    static_bearer = ORDSBearerAuth("  tok-static  ")
    assert await static_bearer.get_headers() == {"Authorization": "Bearer tok-static"}
    assert await static_bearer.on_unauthorized() is False

    async def _async_tok() -> str:
        return "tok-async"

    dynamic_bearer = ORDSBearerAuth(_async_tok)
    assert await dynamic_bearer.get_headers() == {"Authorization": "Bearer tok-async"}

    custom = ORDSCustomHeaderAuth({"X-API-Key": "k-123", "X-Tenant": "acme"})
    assert await custom.get_headers() == {"X-API-Key": "k-123", "X-Tenant": "acme"}
    assert await custom.on_unauthorized() is False

    for bad_token in ("", "   ", "bad\r\nheader", "bad\nline", "bad\x00nul"):
        with pytest.raises(ValueError):
            ORDSBearerAuth(bad_token)

    with pytest.raises(ValueError):
        ORDSCustomHeaderAuth({})
    for bad_hdr in (
        {"Bad\r\nName": "val"},
        {"Bad Name": "val"},
        {"X-Key": "bad\nval"},
        {"X-Key": "bad\x00nul"},
        {"X-Bad:Colon": "val"},
    ):
        with pytest.raises(ValueError):
            ORDSCustomHeaderAuth(bad_hdr)

    gen = ORDSOpenAPIGenerator("https://ords.example.com/ords/hr")
    for bad_defaults in ({"Bad Header": "1"}, {"X-Key": "a\r\nb"}, {"X-Key": "a\x00b"}):
        with pytest.raises(ValueError):
            ORDSOpenAPIGenerator("https://ords.example.com/ords/hr", default_headers=bad_defaults)
        with pytest.raises(ValueError):
            ORDSMCPSynthesizer(gen, default_headers=bad_defaults)
        with pytest.raises(ValueError):
            DualityViewMCPHandler(
                "https://ords.example.com/ords/hr",
                DualityViewSpec(view_name="ORDERS_DV", root_table="ORDERS"),
                default_headers=bad_defaults,
            )


async def test_oauth2_client_credentials_caching_single_flight_expiry_401_retry_and_error() -> None:
    """ORDSOAuth2ClientCredentialsAuth caches under one lock, refreshes on expiry/401, and raises ORDSError."""
    now = [100.0]
    token_calls: list[tuple[str, str, dict[str, str], bytes]] = []
    barrier = asyncio.Barrier(4)
    first_fetch_started = asyncio.Event()
    allow_first_fetch = asyncio.Event()
    counter = [0]

    async def _token_handler(
        method: str,
        url: str,
        headers: list[tuple[str, str]],
        body: bytes,
    ) -> HttpResponse:
        token_calls.append((method, url, dict(headers), body))
        counter[0] += 1
        if counter[0] == 1:
            first_fetch_started.set()
            await allow_first_fetch.wait()
        return HttpResponse(
            200,
            [("content-type", "application/json")],
            encode_json_bytes({"access_token": f"access-{counter[0]}", "expires_in": 120}),
        )

    class _AsyncTokenStub:
        async def request(
            self,
            method: str,
            url: str,
            *,
            headers: Any = None,
            body: Any = None,
            timeout_s: float | None = None,
        ) -> HttpResponse:
            raw_headers = list(headers.items()) if isinstance(headers, dict) else list(headers or [])
            return await _token_handler(method, url, raw_headers, bytes(body or b""))

    oauth = ORDSOAuth2ClientCredentialsAuth(
        "https://auth.example.com/ords/hr/oauth/token",
        "client:a@1",
        "sec%ret b",
        scope="ords.read",
        http_client=_AsyncTokenStub(),
        expiry_leeway_seconds=30.0,
        clock=lambda: now[0],
    )

    async def _fetch_hdrs() -> dict[str, str]:
        await barrier.wait()
        return await oauth.get_headers()

    fetch_tasks = [asyncio.create_task(_fetch_hdrs()) for _ in range(4)]
    await asyncio.wait_for(first_fetch_started.wait(), 2.0)
    allow_first_fetch.set()
    hdr_results = await asyncio.gather(*fetch_tasks)
    assert all(h == {"Authorization": "Bearer access-1"} for h in hdr_results)
    assert len(token_calls) == 1
    expected_basic = base64.b64encode(b"client%3Aa%401:sec%25ret%20b").decode("ascii")
    assert token_calls[0][2]["Authorization"] == f"Basic {expected_basic}"
    assert b"grant_type=client_credentials" in token_calls[0][3]
    assert b"scope=ords.read" in token_calls[0][3]

    now[0] = 189.0
    assert await oauth.get_headers() == {"Authorization": "Bearer access-1"}
    assert len(token_calls) == 1

    now[0] = 190.0
    assert await oauth.get_headers() == {"Authorization": "Bearer access-2"}
    assert len(token_calls) == 2

    retry_transport = _CapturingTransport(
        responses=[
            (401, {}, encode_json_bytes({"code": "ORDS-401", "message": "expired"})),
            (200, {}, encode_json_bytes({"id": 7})),
        ]
    )
    dv = DualityViewMCPHandler(
        "https://db.example.com",
        DualityViewSpec(view_name="ORDERS_DV", root_table="ORDERS", schema_name="hr"),
        transport=retry_transport,
        auth_provider=oauth,
    )
    assert await dv.get_document(7) == {"id": 7}
    assert len(retry_transport.calls) == 2
    assert retry_transport.calls[0][2]["Authorization"] == "Bearer access-2"
    assert retry_transport.calls[1][2]["Authorization"] == "Bearer access-3"

    always_401 = _CapturingTransport((401, {}, encode_json_bytes({"code": "ORDS-401"})))
    dv_fail = DualityViewMCPHandler(
        "https://db.example.com",
        DualityViewSpec(view_name="ORDERS_DV", root_table="ORDERS", schema_name="hr"),
        transport=always_401,
        auth_provider=oauth,
    )
    with pytest.raises(ORDSError) as exc_info:
        await dv_fail.get_document(7)
    assert exc_info.value.status_code == 401
    assert exc_info.value.error_code == "ORDS-401"
    assert len(always_401.calls) == 2

    bad_token_stub = StubRequester(
        lambda *_args: HttpResponse(
            403,
            [("content-type", "application/json")],
            encode_json_bytes({"o:errorCode": "OAUTH-403", "message": "invalid client"}),
        )
    )
    bad_oauth = ORDSOAuth2ClientCredentialsAuth(
        "https://auth.example.com/oauth/token",
        "bad-client",
        "bad-secret",
        http_client=bad_token_stub,
    )
    with pytest.raises(ORDSError) as tok_exc:
        await bad_oauth.get_headers()
    assert tok_exc.value.status_code == 403
    assert tok_exc.value.error_code == "OAUTH-403"
    await oauth.aclose()
    with pytest.raises(RuntimeError, match="closed"):
        await oauth.get_headers()
    with pytest.raises(RuntimeError, match="closed"):
        await oauth.on_unauthorized()

    for bad_leeway in (math.nan, math.inf, -math.inf, -1.0, True):
        with pytest.raises(ValueError, match="expiry_leeway_seconds"):
            ORDSOAuth2ClientCredentialsAuth(
                "https://auth.example.com/oauth/token",
                "c",
                "s",
                expiry_leeway_seconds=bad_leeway,
            )


async def test_oauth2_concurrent_401_refresh_avoids_stampede_and_overwrites_lowercase_auth() -> None:
    """Concurrent 401s on the same expired token perform exactly one OAuth2 refresh and overwrite lowercase auth."""
    token_counter = [0]

    class _TokenStub:
        async def request(
            self,
            method: str,
            url: str,
            *,
            headers: Any = None,
            body: Any = None,
            timeout_s: float | None = None,
        ) -> HttpResponse:
            del method, url, headers, body, timeout_s
            token_counter[0] += 1
            return HttpResponse(
                200,
                [],
                encode_json_bytes({"access_token": f"tok-{token_counter[0]}", "expires_in": 3600}),
            )

    oauth = ORDSOAuth2ClientCredentialsAuth(
        "https://auth.example.com/oauth/token",
        "cid",
        "csec",
        http_client=_TokenStub(),
    )
    assert await oauth.get_headers() == {"Authorization": "Bearer tok-1"}
    assert token_counter[0] == 1

    first_round_barrier = asyncio.Barrier(4)
    seen_headers: list[dict[str, str]] = []

    class _StampedeTransport:
        async def send_request(
            self,
            method: str,
            url: str,
            headers: dict[str, str],
            body: bytes | None = None,
        ) -> tuple[int, dict[str, str], bytes]:
            del method, url, body
            seen_headers.append(dict(headers))
            if headers.get("Authorization") == "Bearer tok-1":
                await first_round_barrier.wait()
                return (401, {}, b'{"code":"ORDS-401"}')
            return (200, {}, b'{"ok":true}')

    dv = DualityViewMCPHandler(
        "https://db.example.com/ords/hr",
        DualityViewSpec(view_name="ORDERS_DV", root_table="ORDERS"),
        transport=_StampedeTransport(),
        auth_provider=oauth,
        default_headers={"authorization": "Bearer stale-lower"},
    )
    results = await asyncio.gather(*(dv.get_document(idx) for idx in range(4)))
    assert all(res == {"ok": True} for res in results)
    assert token_counter[0] == 2
    assert all("authorization" not in h for h in seen_headers)
    assert all(h["Authorization"] in ("Bearer tok-1", "Bearer tok-2") for h in seen_headers)


async def test_duality_view_canonical_urls_full_crud_and_mcp_tool_operations() -> None:
    """DualityViewMCPHandler builds canonical /ords/<schema>/<view>/ URLs and supports full CRUD + If-Match."""
    transport = _CapturingTransport((200, {}, encode_json_bytes({"items": [{"id": 1}], "hasMore": False})))

    explicit_schema = DualityViewMCPHandler(
        "https://db.example.com",
        DualityViewSpec(view_name="ORDERS_DV", root_table="ORDERS", schema_name="hr", etag_checked=True),
        transport=transport,
        auth_provider=ORDSBearerAuth("tok-dv"),
        default_headers={"X-Client": "vtb"},
    )
    await explicit_schema.list_documents(q={"status": "OPEN"}, limit=10, offset=20, order_by="id:desc")
    method, url, headers, body = transport.calls[-1]
    assert method == "GET"
    assert url.startswith("https://db.example.com/ords/hr/ORDERS_DV/?")
    assert "q=%7B%22status%22%3A%22OPEN%22%7D" in url
    assert "limit=10" in url
    assert "offset=20" in url
    assert "orderBy=id%3Adesc" in url
    assert headers["Authorization"] == "Bearer tok-dv"
    assert headers["X-Client"] == "vtb"
    assert body is None

    no_dup_schema = DualityViewMCPHandler(
        "https://db.example.com/ords/HR",
        DualityViewSpec(view_name="ORDERS_DV", root_table="ORDERS", schema_name="hr"),
        transport=transport,
    )
    await no_dup_schema.get_document(42)
    assert transport.calls[-1][1] == "https://db.example.com/ords/HR/ORDERS_DV/42"

    ords_root = DualityViewMCPHandler(
        "https://db.example.com/ords",
        DualityViewSpec(view_name="ORDERS_DV", root_table="ORDERS", schema_name="hr"),
        transport=transport,
    )
    await ords_root.get_document(42)
    assert transport.calls[-1][1] == "https://db.example.com/ords/hr/ORDERS_DV/42"

    conflict_schema = DualityViewMCPHandler(
        "https://db.example.com/ords/sales",
        DualityViewSpec(view_name="ORDERS_DV", root_table="ORDERS", schema_name="hr"),
        transport=transport,
    )
    with pytest.raises(ValueError, match="Conflicting ORDS schema"):
        await conflict_schema.get_document(42)

    pre_scoped = DualityViewMCPHandler(
        "https://db.example.com/ords/hr",
        DualityViewSpec(view_name="ORDERS_DV", root_table="ORDERS"),
        transport=transport,
    )
    await pre_scoped.create_document({"status": "NEW"})
    assert transport.calls[-1][0] == "POST"
    assert transport.calls[-1][1] == "https://db.example.com/ords/hr/ORDERS_DV/"
    assert decode_json(transport.calls[-1][3] or b"{}") == {"status": "NEW"}

    await pre_scoped.put_document(42, {"status": "CLOSED"}, etag="etag-1")
    assert transport.calls[-1][0] == "PUT"
    assert transport.calls[-1][1] == "https://db.example.com/ords/hr/ORDERS_DV/42"
    assert transport.calls[-1][2]["If-Match"] == "etag-1"

    await pre_scoped.delete_document(42, etag="etag-2")
    assert transport.calls[-1][0] == "DELETE"
    assert transport.calls[-1][1] == "https://db.example.com/ords/hr/ORDERS_DV/42"
    assert transport.calls[-1][2]["If-Match"] == "etag-2"

    for bad_etag in (None, "", "   ", "*", " * "):
        with pytest.raises(ValueError, match="ETag"):
            await pre_scoped.delete_document(42, etag=bad_etag)

    gen = ORDSOpenAPIGenerator("https://db.example.com", auth_provider=ORDSBearerAuth("gen-tok"))
    gen.register_duality_view(
        DualityViewSpec(view_name="ORDERS_DV", root_table="ORDERS", schema_name="hr", etag_checked=True)
    )
    dv_tool = gen.to_mcp_tools(transport=transport)[0]
    await dv_tool.invoke({"operation": "list", "q": {"status": "OPEN"}, "limit": 5})
    assert transport.calls[-1][0] == "GET"
    assert transport.calls[-1][2]["Authorization"] == "Bearer gen-tok"
    await dv_tool.invoke({"operation": "create", "document": {"status": "NEW"}})
    assert transport.calls[-1][0] == "POST"
    await dv_tool.invoke({"operation": "update", "id": 7, "document": {"status": "PAID"}, "etag": "e1"})
    assert transport.calls[-1][0] == "PUT"
    await dv_tool.invoke({"operation": "delete", "id": 7, "etag": "e2"})
    assert transport.calls[-1][0] == "DELETE"


async def test_ords_path_encoding_placeholder_styles_and_zero_segments() -> None:
    """Encode slashes, spaces, Unicode, and percent signs across {name} and :name segments while keeping 0 valid."""
    transport = _CapturingTransport()
    gen = ORDSOpenAPIGenerator("https://ords.example.com/ords/hr")
    gen.register_endpoint(
        ORDSEndpointSpec(
            module_name="hr",
            uri_template="/orgs/{org}/items/:item_id",
            method="GET",
            operation_id="get_item",
        )
    )
    gen.register_endpoint(
        ORDSEndpointSpec(
            module_name="hr",
            uri_template="/items/{id}",
            method="POST",
            operation_id="create_item",
        )
    )
    gen.register_duality_view(DualityViewSpec(view_name="ORDER/VIEW 100%", root_table="ORDERS"))

    synth = ORDSMCPSynthesizer(gen, transport=transport)
    tools = {t.name: t for t in synth.build_tools()}

    assert tools["get_item"].requires_confirmation is False
    assert tools["create_item"].requires_confirmation is True
    assert tools["duality_order/view 100%"].requires_confirmation is True

    await tools["get_item"].invoke({"org": "a/b c", "item_id": "café 100%", "q": "a b"})
    method, url, _, body = transport.calls[-1]
    assert method == "GET"
    assert url == "https://ords.example.com/ords/hr/orgs/a%2Fb%20c/items/caf%C3%A9%20100%25?q=a+b"
    assert body is None

    await tools["create_item"].invoke({"id": 0})
    method, url, _, body = transport.calls[-1]
    assert method == "POST"
    assert url == "https://ords.example.com/ords/hr/items/0"
    assert body == b"{}"

    await tools["duality_order/view 100%"].invoke({"id": 0})
    method, url, _, _ = transport.calls[-1]
    assert method == "GET"
    assert url == "https://ords.example.com/ords/hr/ORDER%2FVIEW%20100%25/0"

    for bad_val in (None, "", ".", ".."):
        with pytest.raises(ValueError):
            await tools["get_item"].invoke({"org": bad_val, "item_id": "1"})
    with pytest.raises(ValueError, match="Missing required ORDS path parameter"):
        await tools["get_item"].invoke({"org": "acme"})


async def test_ords_trace_context_and_openapi_context_param_no_collision() -> None:
    """Propagate traceparent outside payloads without colliding with an OpenAPI parameter literally named context."""
    transport = _CapturingTransport()
    gen = ORDSOpenAPIGenerator("https://ords.example.com/ords/hr")
    gen.load_ords_openapi(
        "hr",
        {
            "paths": {
                "/audit/{id}": {
                    "post": {
                        "operationId": "record_audit",
                        "parameters": [
                            {"name": "id", "in": "path", "required": True, "schema": {"type": "string"}},
                        ],
                        "requestBody": {
                            "content": {
                                "application/json": {
                                    "schema": {
                                        "type": "object",
                                        "properties": {"context": {"type": "string"}},
                                    }
                                }
                            }
                        },
                    }
                }
            }
        },
    )
    gen.register_duality_view(DualityViewSpec(view_name="ORDER_DV", root_table="ORDERS", etag_checked=False))

    synth = ORDSMCPSynthesizer(gen, transport=transport)
    tools = {t.name: t for t in synth.build_tools()}

    trace = TraceContext.generate()
    agent_ctx = AgentContext(trace_context=trace)

    await tools["record_audit"].invoke({"id": "7", "context": "sales-region"}, context=agent_ctx)
    _, _, headers, body = transport.calls[-1]
    assert headers["traceparent"] == trace.format()
    assert body is not None
    assert decode_json(body) == {"context": "sales-region"}

    await tools["duality_order_dv"].invoke({"id": "7", "document": {"status": "OPEN"}}, context=agent_ctx)
    _, _, dv_headers, dv_body = transport.calls[-1]
    assert dv_headers["traceparent"] == trace.format()
    assert dv_body is not None
    assert decode_json(dv_body) == {"status": "OPEN"}


async def test_duality_etag_checked_and_structured_sanitized_ords_error() -> None:
    """Checked PUT rejects invalid ETags with no I/O and raises structured ORDSError with sanitized str()."""
    secret_body = b"INTERNAL_ORA_STACK_SECRET_777"
    transport = _CapturingTransport((412, {"x-ords-trace": "t1"}, secret_body))
    handler = DualityViewMCPHandler(
        "https://ords.example.com/ords/hr",
        DualityViewSpec(view_name="ORDER_DV", root_table="ORDERS", etag_checked=True),
        transport=transport,
    )

    for bad_etag in (None, "", "   ", "*", " * ", "bad\r\netag", "bad\x00etag"):
        with pytest.raises(ValueError, match="ETag"):
            await handler.put_document(1, {"status": "X"}, etag=bad_etag)
    assert transport.calls == []

    with pytest.raises(ORDSError) as exc_info:
        await handler.put_document(1, {"status": "X"}, etag="etag-1")
    err = exc_info.value
    assert len(transport.calls) == 1
    assert transport.calls[0][2]["If-Match"] == "etag-1"
    assert err.status_code == 412
    assert err.method == "PUT"
    assert err.url == "https://ords.example.com/ords/hr/ORDER_DV/1"
    assert err.payload == "INTERNAL_ORA_STACK_SECRET_777"
    assert err.headers == {"x-ords-trace": "t1"}
    msg = str(err)
    assert "PUT" in msg
    assert "412" in msg
    assert "INTERNAL_ORA_STACK_SECRET_777" not in msg
    assert "ords.example.com" not in msg

    redirect_transport = _CapturingTransport((302, {"location": "https://evil.example.com"}, secret_body))
    redirect_handler = DualityViewMCPHandler(
        "https://ords.example.com/ords/hr",
        DualityViewSpec(view_name="ORDER_DV", root_table="ORDERS"),
        transport=redirect_transport,
    )
    with pytest.raises(ORDSError, match="GET returned HTTP 302"):
        await redirect_handler.get_document(1)


def test_openapi_local_ref_resolution_allof_oneof_and_atomic_staging() -> None:
    """Resolve local JSON Pointer refs, allOf merges, oneOf/anyOf branches, and stage atomically."""
    doc: dict[str, Any] = {
        "components": {
            "parameters": {
                "PathId": {"name": "id", "in": "path", "schema": {"type": "integer"}},
                "SharedFilter": {"name": "filter", "in": "query", "schema": {"type": "string"}},
            },
            "requestBodies": {
                "OrderBody": {
                    "content": {
                        "application/json": {
                            "schema": {"$ref": "#/components/schemas/Order~1Create~0V1"},
                        }
                    }
                }
            },
            "schemas": {
                "Tag": {"type": "string"},
                "BaseOrder": {
                    "type": "object",
                    "properties": {
                        "title": {"type": "string"},
                        "primary_tag": {"$ref": "#/components/schemas/Tag"},
                    },
                    "required": ["title"],
                },
                "Order/Create~V1": {
                    "allOf": [
                        {"$ref": "#/components/schemas/BaseOrder"},
                        {
                            "type": "object",
                            "properties": {
                                "tags": {"type": "array", "items": {"$ref": "#/components/schemas/Tag"}},
                                "payment": {
                                    "oneOf": [
                                        {"type": "object", "properties": {"card": {"type": "string"}}},
                                        {"type": "object", "properties": {"wire": {"type": "string"}}},
                                    ]
                                },
                            },
                            "required": ["tags"],
                        },
                    ]
                },
            },
        },
        "paths": {
            "/orders/{id}": {
                "parameters": [
                    {"$ref": "#/components/parameters/PathId"},
                    {"$ref": "#/components/parameters/SharedFilter"},
                ],
                "post": {
                    "operationId": "create_order",
                    "parameters": [
                        {"name": "filter", "in": "query", "required": True, "schema": {"type": "integer"}},
                    ],
                    "requestBody": {"$ref": "#/components/requestBodies/OrderBody"},
                },
            }
        },
    }
    snapshot = copy.deepcopy(doc)
    gen = ORDSOpenAPIGenerator("https://ords.example.com/ords/hr")
    discovered = gen.load_ords_openapi("hr", doc)
    assert doc == snapshot
    assert len(discovered) == 1

    schema = discovered[0].input_schema
    assert schema["properties"]["id"] == {"type": "integer"}
    assert schema["properties"]["filter"] == {"type": "integer"}
    assert schema["properties"]["primary_tag"] == {"type": "string"}
    assert schema["properties"]["tags"] == {"type": "array", "items": {"type": "string"}}
    assert len(schema["properties"]["payment"]["oneOf"]) == 2
    assert schema["required"] == ["id", "filter", "title", "tags"]

    bad_later_doc: dict[str, Any] = {
        "paths": {
            "/good": {"get": {"operationId": "good_ep"}},
            "/bad": {
                "post": {
                    "operationId": "bad_ep",
                    "requestBody": {"$ref": "https://evil.example.com/schema.json"},
                }
            },
        }
    }
    with pytest.raises(ValueError, match="External"):
        gen.load_ords_openapi("hr", bad_later_doc)
    assert len(gen.endpoints) == 1


def test_openapi_rejects_cyclic_deep_incompatible_and_colliding_schemas() -> None:
    """Reject cyclic, >32 depth, incompatible allOf, and parameter/body collisions."""
    gen = ORDSOpenAPIGenerator("https://ords.example.com/ords/hr")
    cyclic_doc = {
        "components": {"schemas": {"A": {"$ref": "#/components/schemas/B"}, "B": {"$ref": "#/components/schemas/A"}}},
        "paths": {
            "/c": {
                "post": {
                    "requestBody": {"content": {"application/json": {"schema": {"$ref": "#/components/schemas/A"}}}}
                }
            }
        },
    }
    with pytest.raises(ValueError, match="Cyclic"):
        gen.load_ords_openapi("hr", cyclic_doc)

    deep_schemas: dict[str, Any] = {f"S{i}": {"$ref": f"#/components/schemas/S{i + 1}"} for i in range(34)}
    deep_schemas["S34"] = {"type": "object", "properties": {"x": {"type": "string"}}}
    deep_doc = {
        "components": {"schemas": deep_schemas},
        "paths": {
            "/d": {
                "post": {
                    "requestBody": {"content": {"application/json": {"schema": {"$ref": "#/components/schemas/S0"}}}}
                }
            }
        },
    }
    with pytest.raises(ValueError, match="depth exceeds 32"):
        gen.load_ords_openapi("hr", deep_doc)

    incompatible_doc = {
        "paths": {
            "/inc": {
                "post": {
                    "requestBody": {
                        "content": {
                            "application/json": {
                                "schema": {
                                    "allOf": [
                                        {"type": "object", "properties": {"x": {"type": "string"}}},
                                        {"type": "object", "properties": {"x": {"type": "integer"}}},
                                    ]
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    with pytest.raises(ValueError, match="Incompatible duplicate property"):
        gen.load_ords_openapi("hr", incompatible_doc)

    collision_doc = {
        "paths": {
            "/col/{id}": {
                "post": {
                    "parameters": [{"name": "id", "in": "path", "required": True, "schema": {"type": "integer"}}],
                    "requestBody": {
                        "content": {
                            "application/json": {
                                "schema": {"type": "object", "properties": {"id": {"type": "integer"}}}
                            }
                        }
                    },
                }
            }
        }
    }
    with pytest.raises(ValueError, match="Ambiguous collision"):
        gen.load_ords_openapi("hr", collision_doc)
    assert gen.endpoints == ()


async def test_ords_client_ownership_shared_lazy_transport_and_idempotent_aclose(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One internal client is shared, uses follow_redirects=False, closes once, and borrowed clients stay usable."""
    created_clients: list[Any] = []

    class _FakeOwnedAsyncHttpClient:
        def __init__(self, *, follow_redirects: bool = True) -> None:
            self.follow_redirects = follow_redirects
            self.closed = False
            self.close_calls = 0
            self.requests: list[tuple[str, str]] = []
            created_clients.append(self)

        async def request(
            self,
            method: str,
            url: str,
            *,
            headers: Any = None,
            body: bytes | None = None,
            timeout_s: float | None = None,
        ) -> HttpResponse:
            assert not self.closed
            self.requests.append((method, url))
            if "fail" in url:
                return HttpResponse(500, [], b"boom")
            return HttpResponse(200, [], encode_json_bytes({"ok": True}))

        def close(self) -> None:
            self.close_calls += 1
            self.closed = True

    monkeypatch.setattr(ords_http_mod, "AsyncHttpClient", _FakeOwnedAsyncHttpClient)

    gen = ORDSOpenAPIGenerator("https://ords.example.com/ords/hr")
    gen.register_endpoint(
        ORDSEndpointSpec(module_name="hr", uri_template="/items/{id}", method="GET", operation_id="get_item")
    )
    gen.register_duality_view(DualityViewSpec(view_name="ORDER_DV", root_table="ORDERS"))

    tools_a = {t.name: t for t in gen.to_mcp_tools()}
    tools_b = {t.name: t for t in gen.to_mcp_tools()}
    assert len(gen.to_mcp_resources()) == 1
    assert created_clients == []

    assert await tools_a["get_item"].invoke({"id": "1"}) == {"ok": True}
    with pytest.raises(ORDSError, match="HTTP 500"):
        await tools_b["get_item"].invoke({"id": "fail"})
    assert await tools_b["duality_order_dv"].invoke({"id": "2"}) == {"ok": True}

    assert len(created_clients) == 1
    owned = created_clients[0]
    assert owned.follow_redirects is False
    assert len(owned.requests) == 3

    await gen.aclose()
    await gen.aclose()
    assert owned.closed is True
    assert owned.close_calls == 1

    with pytest.raises(RuntimeError, match="closed"):
        await tools_a["get_item"].invoke({"id": "3"})
    with pytest.raises(RuntimeError, match="closed"):
        gen.to_mcp_tools()

    external_stub = StubRequester(lambda *_args: HttpResponse(200, [], encode_json_bytes({"external": True})))
    synth = ORDSMCPSynthesizer(gen, http_client=external_stub)
    dv_child = DualityViewMCPHandler(
        "https://ords.example.com/ords/hr",
        DualityViewSpec(view_name="ORDER_DV", root_table="ORDERS"),
        transport=synth.transport,
    )
    await dv_child.aclose()
    await synth.aclose()
    assert await dv_child.get_document(10) == {"external": True}
    assert len(external_stub.calls) == 1


async def test_ords_body_methods_route_declared_query_params_and_percent_encoded_refs() -> None:
    """POST/PATCH route declared OpenAPI query params to query string and resolve percent-encoded $ref tokens."""
    transport = _CapturingTransport()
    gen = ORDSOpenAPIGenerator("https://ords.example.com/ords/hr")
    gen.load_ords_openapi(
        "hr",
        {
            "$defs": {"Foo Bar": {"type": "object", "properties": {"title": {"type": "string"}}}},
            "paths": {
                "/orders/{id}": {
                    "parameters": [{"name": "id", "in": "path", "required": True, "schema": {"type": "integer"}}],
                    "post": {
                        "operationId": "create_order_with_query",
                        "parameters": [{"name": "dry_run", "in": "query", "schema": {"type": "string"}}],
                        "requestBody": {"content": {"application/json": {"schema": {"$ref": "#/$defs/Foo%20Bar"}}}},
                    },
                }
            },
        },
    )
    synth = ORDSMCPSynthesizer(gen, transport=transport)
    tools = {t.name: t for t in synth.build_tools()}
    await tools["create_order_with_query"].invoke({"id": 42, "dry_run": "true", "title": "Widget"})
    method, url, _, body = transport.calls[-1]
    assert method == "POST"
    assert url == "https://ords.example.com/ords/hr/orders/42?dry_run=true"
    assert decode_json(body or b"{}") == {"title": "Widget"}


async def test_ords_openapi_ignores_cyclic_response_schemas_and_resolves_path_item_ref() -> None:
    """load_ords_openapi skips cyclic response schemas under responses while supporting path-item $ref."""
    doc: dict[str, Any] = {
        "components": {
            "schemas": {
                "TreeResp": {
                    "type": "object",
                    "properties": {
                        "name": {"type": "string"},
                        "children": {
                            "type": "array",
                            "items": {"$ref": "#/components/schemas/TreeResp"},
                        },
                    },
                },
                "CreateTreeReq": {
                    "type": "object",
                    "properties": {"name": {"type": "string"}},
                    "required": ["name"],
                },
            },
            "pathItems": {
                "TreePath": {
                    "parameters": [
                        {"name": "root_id", "in": "path", "required": True, "schema": {"type": "string"}},
                    ],
                    "post": {
                        "operationId": "create_tree_ref",
                        "requestBody": {
                            "content": {
                                "application/json": {
                                    "schema": {"$ref": "#/components/schemas/CreateTreeReq"},
                                }
                            }
                        },
                        "responses": {
                            "200": {
                                "description": "Recursive tree response",
                                "content": {
                                    "application/json": {
                                        "schema": {"$ref": "#/components/schemas/TreeResp"},
                                    }
                                },
                            }
                        },
                    },
                }
            },
        },
        "paths": {
            "/trees/{id}": {
                "get": {
                    "operationId": "get_tree",
                    "parameters": [
                        {"name": "id", "in": "path", "required": True, "schema": {"type": "string"}},
                        {"name": "depth", "in": "query", "schema": {"type": "integer"}},
                    ],
                    "responses": {
                        "200": {
                            "description": "Recursive tree response",
                            "content": {
                                "application/json": {
                                    "schema": {"$ref": "#/components/schemas/TreeResp"},
                                }
                            },
                        }
                    },
                }
            },
            "/tree-refs/{root_id}": {
                "$ref": "#/components/pathItems/TreePath",
            },
        },
    }
    snapshot = copy.deepcopy(doc)
    transport = _CapturingTransport()
    gen = ORDSOpenAPIGenerator("https://ords.example.com/ords/hr")
    discovered = gen.load_ords_openapi("hr", doc)
    assert doc == snapshot
    assert {spec.operation_id for spec in discovered} == {"get_tree", "create_tree_ref"}

    synth = ORDSMCPSynthesizer(gen, transport=transport)
    tools = {t.name: t for t in synth.build_tools()}
    await tools["create_tree_ref"].invoke({"root_id": "r1", "name": "Oak"})
    method, url, _, body = transport.calls[-1]
    assert method == "POST"
    assert url == "https://ords.example.com/ords/hr/tree-refs/r1"
    assert body is not None
    assert decode_json(body) == {"name": "Oak"}


async def test_ords_default_transport_concurrent_requests_initialize_single_client(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Concurrent DefaultAsyncHttpORDSTransport calls construct exactly one AsyncHttpClient."""
    created_clients: list[Any] = []
    barrier = asyncio.Barrier(8)

    class _FakeResp:
        status = 200
        headers = {"content-type": "application/json"}
        content = b'{"ok": true}'

    class _FakeAsyncHttpClient:
        def __init__(self, *, follow_redirects: bool = False) -> None:
            assert follow_redirects is False
            self.closed = False
            created_clients.append(self)

        async def request(self, *_args: Any, **_kwargs: Any) -> _FakeResp:
            await asyncio.wait_for(barrier.wait(), timeout=5.0)
            return _FakeResp()

        def close(self) -> None:
            self.closed = True

    monkeypatch.setattr(ords_http_mod, "AsyncHttpClient", _FakeAsyncHttpClient)
    transport = ords_http_mod.DefaultAsyncHttpORDSTransport()

    try:
        results = await asyncio.wait_for(
            asyncio.gather(*(transport.send_request("GET", f"https://ords.example/hr/{idx}", {}) for idx in range(8))),
            timeout=5.0,
        )
        assert len(results) == 8
        assert len(created_clients) == 1
        assert not created_clients[0].closed
    finally:
        transport.close()
    assert created_clients[0].closed


async def test_ords_openapi_generator_duality_schema_isolation_falsy_transport_and_a2a_skills() -> None:
    """Duality-view tools get isolated schemas, honor falsy non-None transports, and publish A2A skills."""

    class _FalsyTransport(_CapturingTransport):
        def __bool__(self) -> bool:
            return False

    shared_schema: dict[str, Any] = {"type": "object", "properties": {"id": {"type": "string"}}}
    gen = ORDSOpenAPIGenerator("https://ords.example.com/ords/hr")
    gen.load_ords_openapi(
        "hr",
        {
            "paths": {
                "/employees/{id}": {
                    "get": {
                        "operationId": "get_employee",
                        "summary": "Get HR employee",
                        "parameters": [
                            {"name": "id", "in": "path", "required": True, "schema": {"type": "integer"}},
                        ],
                    }
                }
            }
        },
    )
    gen.register_duality_view(DualityViewSpec(view_name="ORDERS_DV", root_table="ORDERS"))
    gen.register_duality_view(DualityViewSpec(view_name="ITEMS_DV", root_table="ITEMS"))
    gen.register_duality_view(DualityViewSpec(view_name="CUSTOM_DV", root_table="CUSTOM", json_schema=shared_schema))
    await gen.aclose()

    falsy_transport = _FalsyTransport()
    assert not falsy_transport
    tools = gen.to_mcp_tools(transport=falsy_transport)
    resources = gen.to_mcp_resources(transport=falsy_transport)
    skills = gen.to_a2a_skills()
    assert len(tools) == 4
    assert len(resources) == 3
    assert [s.id for s in skills] == ["get_employee", "duality_orders_dv", "duality_items_dv", "duality_custom_dv"]
    assert gen._default_transport is None

    tools[1].input_schema["properties"]["id"]["description"] = "mutated"
    assert tools[2].input_schema["properties"]["id"]["description"] == "Document identifier"

    tools[3].input_schema["properties"]["id"]["type"] = "integer"
    assert shared_schema["properties"]["id"]["type"] == "string"

    first_default = ORDSMCPSynthesizer._default_duality_schema()
    second_default = ORDSMCPSynthesizer._default_duality_schema()
    assert first_default == second_default
    assert first_default is not second_default
    first_default["properties"]["id"]["description"] = "changed"
    assert second_default["properties"]["id"]["description"] == "Document identifier"
