"""Tests for OpenAPI 3.1.0 generation, document extras, handler metadata, and constraints."""

import copy
import decimal
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Annotated, Any

import msgspec
import pytest

from vertebra.build.codegen._ir import ObjectType, PrimitiveType
from vertebra.build.codegen.markers import BodyKwarg, ParameterKwarg
from vertebra.build.codegen.metadata import RouteCollector, RouteMetadata
from vertebra.build.codegen.openapi import OpenAPIGenerator
from vertebra.framework.app import Vertebra
from vertebra.utils.serializers import decode_json


class ClosedOrder(msgspec.Struct, forbid_unknown_fields=True):
    total: decimal.Decimal
    tags: set[str]
    active: bool = False
    retries: int = 0


def test_openapi_document_extras_handler_metadata_optional_body_and_constraints() -> None:
    """OpenAPI preserves document extras without mutating input, handler __openapi__, decimals, sets, and streams."""
    app = Vertebra()

    @app.post("/orders/{order_id:int}")
    def create_order(
        order_id: Annotated[int, ParameterKwarg(ge=1)],
        trace: Annotated[str, ParameterKwarg(param_type="header", name="X-Trace")],
        body: Annotated[ClosedOrder | None, BodyKwarg(media_type="application/vnd.order+json")] = None,
    ) -> AsyncGenerator[ClosedOrder, None]:
        _ = (order_id, trace, body)
        raise NotImplementedError

    create_order.__openapi__ = {  # type: ignore[attr-defined]
        "description": "Create an order",
        "deprecated": True,
        "tags": ["orders"],
        "security": [{"bearerAuth": []}],
        "responses": {"409": {"description": "Order already exists"}},
    }

    document_in: dict[str, Any] = {
        "servers": [{"url": "https://api.example.com"}],
        "security": [{"bearerAuth": []}],
        "tags": [{"name": "orders", "description": "Order operations"}],
        "webhooks": {"orderCreated": {"post": {"responses": {"200": {"description": "ok"}}}}},
        "components": {"securitySchemes": {"bearerAuth": {"type": "http", "scheme": "bearer"}}},
    }
    snapshot = copy.deepcopy(document_in)

    raw_json = OpenAPIGenerator().generate_json(
        RouteCollector().collect(app),
        title="Shop API",
        version="2.0.0",
        document=document_in,
    )
    assert document_in == snapshot

    spec = decode_json(raw_json)
    assert spec["servers"] == document_in["servers"]
    assert spec["security"] == document_in["security"]
    assert spec["tags"] == document_in["tags"]
    assert spec["webhooks"] == document_in["webhooks"]
    assert spec["components"]["securitySchemes"] == document_in["components"]["securitySchemes"]

    op = spec["paths"]["/orders/{order_id}"]["post"]
    assert op["description"] == "Create an order"
    assert op["deprecated"] is True
    assert op["tags"] == ["orders"]
    assert op["security"] == [{"bearerAuth": []}]
    assert "409" in op["responses"]
    assert op["requestBody"]["required"] is False
    assert "application/vnd.order+json" in op["requestBody"]["content"]

    params_by_name = {p["name"]: p for p in op["parameters"]}
    assert params_by_name["order_id"]["required"] is True
    assert params_by_name["order_id"]["schema"]["minimum"] == 1
    assert params_by_name["X-Trace"]["in"] == "header"

    resp_schema = op["responses"]["200"]["content"]["application/json"]["schema"]
    assert resp_schema == {"type": "array", "items": {"$ref": "#/components/schemas/ClosedOrder"}}

    order_schema = spec["components"]["schemas"]["ClosedOrder"]
    assert order_schema["additionalProperties"] is False
    assert order_schema["properties"]["total"]["format"] == "decimal"
    assert order_schema["properties"]["total"]["pattern"].startswith("^[+-]?")
    assert order_schema["properties"]["tags"] == {
        "type": "array",
        "items": {"type": "string"},
        "uniqueItems": True,
    }
    assert order_schema["properties"]["active"]["default"] is False
    assert order_schema["properties"]["retries"]["default"] == 0


def test_openapi_rejects_malformed_metadata_and_duplicate_operations() -> None:
    """Malformed __openapi__ mappings, bad document sections, and duplicate operations raise ValueError."""
    app = Vertebra()

    @app.get("/bad")
    def bad_handler() -> str:
        return "x"

    bad_handler.__openapi__ = {"deprecated": "yes"}  # type: ignore[attr-defined]
    with pytest.raises(ValueError, match="deprecated"):
        OpenAPIGenerator().generate(RouteCollector().collect(app))

    with pytest.raises(ValueError, match="servers"):
        OpenAPIGenerator().generate([], document={"servers": "not-a-list"})

    def fn() -> str:
        return "ok"

    dup_routes = [
        RouteMetadata(
            operation_id="op.a",
            handler_fn=fn,
            source_file=Path("a.py"),
            params={},
            return_type=PrimitiveType("string"),
            path="/items/{id:int}",
            method="GET",
            handler_name="fn",
        ),
        RouteMetadata(
            operation_id="op.b",
            handler_fn=fn,
            source_file=Path("b.py"),
            params={},
            return_type=PrimitiveType("string"),
            path="/items/<int:id>",
            method="GET",
            handler_name="fn",
        ),
    ]
    with pytest.raises(ValueError, match="Duplicate OpenAPI operation"):
        OpenAPIGenerator().generate(dup_routes)


def test_openapi_resolves_colliding_component_names() -> None:
    """Colliding component names across routes emit distinct $ref pointers and component schemas."""

    def fn() -> None:
        return None

    r1 = RouteMetadata(
        operation_id="get.a",
        handler_fn=fn,
        source_file=Path("a.py"),
        params={},
        return_type=ObjectType(fields={"x": PrimitiveType("string")}, name="Box", origin="pkg_a.Box"),
        path="/a",
        method="GET",
        handler_name="fn",
    )
    r2 = RouteMetadata(
        operation_id="get.b",
        handler_fn=fn,
        source_file=Path("b.py"),
        params={},
        return_type=ObjectType(fields={"y": PrimitiveType("number")}, name="Box", origin="pkg_b.Box"),
        path="/b",
        method="GET",
        handler_name="fn",
    )

    spec = OpenAPIGenerator().generate([r1, r2])
    schemas = spec["components"]["schemas"]
    assert len(schemas) == 2
    for path_key in ("/a", "/b"):
        ref = spec["paths"][path_key]["get"]["responses"]["200"]["content"]["application/json"]["schema"]["$ref"]
        schema_name = ref.removeprefix("#/components/schemas/")
        assert schema_name in schemas
