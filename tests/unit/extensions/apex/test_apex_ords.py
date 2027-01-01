"""Unit tests for ORDS path encoding, trace propagation, schema resolution, and client ownership."""

import asyncio
import copy
from typing import Any

import pytest

from tests.unit._wire import StubRequester
from vertebra._vertebra import HttpResponse
from vertebra.agent.core.context import AgentContext
from vertebra.extensions.apex import openapi as apex_openapi_mod
from vertebra.extensions.apex.openapi import (
    ApexOpenAPIGenerator,
    DualityViewMCPHandler,
    DualityViewSpec,
    ORDSEndpointSpec,
    ORDSMCPSynthesizer,
)
from vertebra.telemetry.otel import TraceContext
from vertebra.utils.serializers import decode_json, encode_json_bytes


class _CapturingTransport:
    __slots__ = ("calls", "next_response")

    def __init__(self, next_response: tuple[int, dict[str, str], bytes] | None = None) -> None:
        self.calls: list[tuple[str, str, dict[str, str], bytes | None]] = []
        self.next_response = next_response or (200, {}, b'{"ok":true}')

    async def send_request(
        self,
        method: str,
        url: str,
        headers: dict[str, str],
        body: bytes | None = None,
    ) -> tuple[int, dict[str, str], bytes]:
        self.calls.append((method, url, dict(headers), body))
        return self.next_response


async def test_ords_path_encoding_placeholder_styles_and_zero_segments() -> None:
    """Encode slashes, spaces, Unicode, and percent signs across {name} and :name segments while keeping 0 valid."""
    transport = _CapturingTransport()
    gen = ApexOpenAPIGenerator("https://ords.example.com/ords/hr")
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
    assert url == "https://ords.example.com/ords/hr/duality/ORDER%2FVIEW%20100%25/0"

    for bad_val in (None, "", ".", ".."):
        with pytest.raises(ValueError):
            await tools["get_item"].invoke({"org": bad_val, "item_id": "1"})
    with pytest.raises(ValueError, match="Missing required ORDS path parameter"):
        await tools["get_item"].invoke({"org": "acme"})


async def test_ords_trace_context_and_openapi_context_param_no_collision() -> None:
    """Propagate traceparent outside payloads without colliding with an OpenAPI parameter literally named context."""
    transport = _CapturingTransport()
    gen = ApexOpenAPIGenerator("https://ords.example.com/ords/hr")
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


async def test_duality_etag_checked_and_sanitized_non_2xx_errors() -> None:
    """Checked PUT rejects missing/blank/wildcard ETags with no I/O, never retries 412, and sanitizes errors."""
    secret_body = b"INTERNAL_ORA_STACK_SECRET_777"
    transport = _CapturingTransport((412, {}, secret_body))
    handler = DualityViewMCPHandler(
        "https://ords.example.com/ords/hr",
        DualityViewSpec(view_name="ORDER_DV", root_table="ORDERS", etag_checked=True),
        transport=transport,
    )

    for bad_etag in (None, "", "   ", "*", " * "):
        with pytest.raises(ValueError, match="ETag"):
            await handler.put_document(1, {"status": "X"}, etag=bad_etag)
    assert transport.calls == []

    with pytest.raises(RuntimeError) as exc_info:
        await handler.put_document(1, {"status": "X"}, etag="etag-1")
    assert len(transport.calls) == 1
    assert transport.calls[0][2]["If-Match"] == "etag-1"
    msg = str(exc_info.value)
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
    with pytest.raises(RuntimeError, match="GET returned HTTP 302"):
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
    gen = ApexOpenAPIGenerator("https://ords.example.com/ords/hr")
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
    bad_snapshot = copy.deepcopy(bad_later_doc)
    with pytest.raises(ValueError, match="External"):
        gen.load_ords_openapi("hr", bad_later_doc)
    assert len(gen.endpoints) == 1
    assert bad_later_doc == bad_snapshot


def test_openapi_rejects_cyclic_deep_missing_incompatible_and_colliding_schemas() -> None:
    """Reject cyclic, >32 depth, missing, incompatible allOf, and parameter/body collisions."""
    gen = ApexOpenAPIGenerator("https://ords.example.com/ords/hr")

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

    monkeypatch.setattr(apex_openapi_mod, "AsyncHttpClient", _FakeOwnedAsyncHttpClient)

    gen = ApexOpenAPIGenerator("https://ords.example.com/ords/hr")
    gen.register_endpoint(
        ORDSEndpointSpec(module_name="hr", uri_template="/items/{id}", method="GET", operation_id="get_item")
    )
    gen.register_duality_view(DualityViewSpec(view_name="ORDER_DV", root_table="ORDERS"))

    tools_a = {t.name: t for t in gen.to_mcp_tools()}
    tools_b = {t.name: t for t in gen.to_mcp_tools()}
    resources = gen.to_mcp_resources()
    assert len(resources) == 1
    assert created_clients == []

    assert await tools_a["get_item"].invoke({"id": "1"}) == {"ok": True}
    with pytest.raises(RuntimeError, match="HTTP 500"):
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
    assert len(created_clients) == 1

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


async def test_ords_body_methods_route_declared_query_params_to_query_string() -> None:
    """POST/PUT/PATCH endpoints route declared OpenAPI query params into the query string and remaining args to body."""
    transport = _CapturingTransport()
    gen = ApexOpenAPIGenerator("https://ords.example.com/ords/hr")
    discovered = gen.load_ords_openapi(
        "hr",
        {
            "paths": {
                "/orders/{id}": {
                    "parameters": [
                        {"name": "id", "in": "path", "required": True, "schema": {"type": "integer"}},
                    ],
                    "post": {
                        "operationId": "create_order_with_query",
                        "parameters": [
                            {"name": "dry_run", "in": "query", "required": False, "schema": {"type": "string"}},
                            {"name": "region", "in": "query", "required": True, "schema": {"type": "string"}},
                        ],
                        "requestBody": {
                            "content": {
                                "application/json": {
                                    "schema": {
                                        "type": "object",
                                        "properties": {
                                            "title": {"type": "string"},
                                            "amount": {"type": "integer"},
                                        },
                                        "required": ["title"],
                                    }
                                }
                            }
                        },
                    },
                    "patch": {
                        "operationId": "patch_order_with_query",
                        "parameters": [
                            {"name": "force", "in": "query", "schema": {"type": "string"}},
                        ],
                        "requestBody": {
                            "content": {
                                "application/json": {
                                    "schema": {
                                        "type": "object",
                                        "properties": {"status": {"type": "string"}},
                                    }
                                }
                            }
                        },
                    },
                }
            }
        },
    )
    by_id = {spec.operation_id: spec for spec in discovered}
    assert by_id["create_order_with_query"].query_params == ("dry_run", "region")
    assert by_id["patch_order_with_query"].query_params == ("force",)

    synth = ORDSMCPSynthesizer(gen, transport=transport)
    tools = {t.name: t for t in synth.build_tools()}

    await tools["create_order_with_query"].invoke(
        {"id": 42, "dry_run": "true", "region": "us-west", "title": "Widget", "amount": 5}
    )
    method, url, _, body = transport.calls[-1]
    assert method == "POST"
    assert url == "https://ords.example.com/ords/hr/orders/42?dry_run=true&region=us-west"
    assert body is not None
    assert decode_json(body) == {"title": "Widget", "amount": 5}

    await tools["patch_order_with_query"].invoke({"id": 42, "force": "1", "status": "CLOSED"})
    method, url, _, body = transport.calls[-1]
    assert method == "PATCH"
    assert url == "https://ords.example.com/ords/hr/orders/42?force=1"
    assert body is not None
    assert decode_json(body) == {"status": "CLOSED"}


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
    gen = ApexOpenAPIGenerator("https://ords.example.com/ords/hr")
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
    """Concurrent _DefaultAsyncHttpORDSTransport calls construct exactly one AsyncHttpClient."""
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

    monkeypatch.setattr(apex_openapi_mod, "AsyncHttpClient", _FakeAsyncHttpClient)
    transport = apex_openapi_mod._DefaultAsyncHttpORDSTransport()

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


async def test_apex_openapi_generator_duality_schema_isolation_and_falsy_transport() -> None:
    """Duality-view tools receive independent nested input_schema dicts and honor falsy non-None transports."""

    class _FalsyTransport(_CapturingTransport):
        def __bool__(self) -> bool:
            return False

    shared_schema: dict[str, Any] = {"type": "object", "properties": {"id": {"type": "string"}}}
    gen = ApexOpenAPIGenerator("https://ords.example.com/ords/hr")
    gen.register_duality_view(DualityViewSpec(view_name="ORDERS_DV", root_table="ORDERS"))
    gen.register_duality_view(DualityViewSpec(view_name="ITEMS_DV", root_table="ITEMS"))
    gen.register_duality_view(DualityViewSpec(view_name="CUSTOM_DV", root_table="CUSTOM", json_schema=shared_schema))
    await gen.aclose()

    falsy_transport = _FalsyTransport()
    assert not falsy_transport
    tools = gen.to_mcp_tools(transport=falsy_transport)
    resources = gen.to_mcp_resources(transport=falsy_transport)
    assert len(tools) == 3
    assert len(resources) == 3
    assert gen._default_transport is None

    tools[0].input_schema["properties"]["id"]["description"] = "mutated"
    assert tools[1].input_schema["properties"]["id"]["description"] == "Document identifier"

    tools[2].input_schema["properties"]["id"]["type"] = "integer"
    assert shared_schema["properties"]["id"]["type"] == "string"

    first_default = ORDSMCPSynthesizer._default_duality_schema()
    second_default = ORDSMCPSynthesizer._default_duality_schema()
    assert first_default == second_default
    assert first_default is not second_default
    first_default["properties"]["id"]["description"] = "changed"
    assert second_default["properties"]["id"]["description"] == "Document identifier"


def test_ords_openapi_resolves_percent_encoded_ref_fragments() -> None:
    """Resolve percent-encoded local JSON Pointer $ref tokens per RFC 6901."""
    doc: dict[str, Any] = {
        "$defs": {
            "Foo Bar": {
                "type": "object",
                "properties": {"label": {"type": "string"}},
            }
        },
        "paths": {
            "/items": {
                "post": {
                    "operationId": "create_item",
                    "requestBody": {
                        "content": {
                            "application/json": {
                                "schema": {"$ref": "#/$defs/Foo%20Bar"},
                            }
                        }
                    },
                }
            }
        },
    }
    gen = ApexOpenAPIGenerator("https://ords.example.com/ords/hr")
    discovered = gen.load_ords_openapi("hr", doc)
    assert len(discovered) == 1
    assert discovered[0].input_schema == {
        "type": "object",
        "properties": {"label": {"type": "string"}},
    }
