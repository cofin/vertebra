"""Tests for merging mounted ``Vertebra`` sub-app routes into root OpenAPI schemas."""

import sys
from pathlib import Path

import msgspec
import pytest

from vertebra import Vertebra, get, post
from vertebra.framework.openapi import OpenAPIConfig, OpenAPIPlugin, OpenAPISpecBuilder
from vertebra.framework.routing.websocket import WebSocket
from vertebra.testing import AsyncTestClient


class _WidgetCreate(msgspec.Struct, frozen=True):
    name: str
    quantity: int


class _WidgetOut(msgspec.Struct, frozen=True):
    id: int
    name: str
    tenant_id: int | None = None


@pytest.mark.anyio
async def test_root_openapi_merges_nested_mounts_and_tags() -> None:
    """Nested ``Vertebra`` sub-apps appear under joined mount prefixes without mutating child apps."""

    @get("/health")
    def health() -> dict[str, bool]:
        return {"ok": True}

    @get("/status", tags=("sub-status",))
    def status() -> dict[str, str]:
        return {"status": "ready"}

    @post("/widgets", tags=("widgets",))
    def create_widget(tenant_id: int, data: _WidgetCreate) -> _WidgetOut:
        return _WidgetOut(id=1, name=data.name, tenant_id=tenant_id)

    @get("/ping")
    def ping() -> dict[str, str]:
        return {"pong": "v2"}

    v2 = Vertebra(route_handlers=[create_widget, ping])

    @v2.websocket("/events")
    async def events(socket: WebSocket) -> None:
        await socket.accept()

    api = Vertebra(route_handlers=[status])
    api.mount("/tenants/{tenant_id:int}/v2", v2, tags=("v2",))

    root = Vertebra(
        route_handlers=[health],
        plugins=[OpenAPIPlugin(OpenAPIConfig(title="Nested API", version="1.0.0"))],
    )
    root.mount("/api", api, tags=("api",))

    async with AsyncTestClient(root) as client:
        first = (await client.get("/openapi.json")).json()
        second = (await client.get("/openapi.json")).json()

    assert first == second
    paths = first["paths"]
    assert "/health" in paths
    assert "/api/status" in paths
    assert "/api/tenants/{tenant_id:int}/v2/widgets" in paths
    assert "/api/tenants/{tenant_id:int}/v2/ping" in paths
    assert "/api/tenants/{tenant_id:int}/v2/events" not in paths

    widget_op = paths["/api/tenants/{tenant_id:int}/v2/widgets"]["post"]
    assert widget_op["tags"] == ["api", "v2", "widgets"]
    param_map = {param["name"]: param for param in widget_op["parameters"]}
    assert param_map["tenant_id"]["in"] == "path"
    assert param_map["tenant_id"]["required"] is True
    assert param_map["tenant_id"]["schema"]["type"] == "integer"

    schemas = first["components"]["schemas"]
    assert "_WidgetCreate" in schemas
    assert "_WidgetOut" in schemas

    child_doc = OpenAPISpecBuilder.from_app(v2).build()
    assert "/widgets" in child_doc["paths"]
    assert "/api/tenants/{tenant_id:int}/v2/widgets" not in child_doc["paths"]


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("include_in_schema", "expected_present"),
    [(True, True), (False, False)],
    ids=["included", "excluded"],
)
async def test_mount_include_in_schema_controls_openapi_visibility(
    include_in_schema: bool,
    expected_present: bool,
) -> None:
    """``include_in_schema=False`` hides the mounted sub-app and its descendants from OpenAPI."""

    @get("/ping")
    def ping() -> dict[str, bool]:
        return {"ok": True}

    @get("/nested")
    def nested() -> dict[str, bool]:
        return {"nested": True}

    leaf = Vertebra(route_handlers=[nested])
    sub = Vertebra(route_handlers=[ping])
    sub.mount("/deep", leaf)

    root = Vertebra()
    root.mount("/internal", sub, include_in_schema=include_in_schema)
    root.enable_docs()

    doc = OpenAPISpecBuilder.from_app(root).build()
    assert ("/internal/ping" in doc["paths"]) is expected_present
    assert ("/internal/deep/nested" in doc["paths"]) is expected_present

    async with AsyncTestClient(root) as client:
        served = (await client.get("/openapi.json")).json()
    assert ("/internal/ping" in served["paths"]) is expected_present
    assert ("/internal/deep/nested" in served["paths"]) is expected_present


def test_openapi_disambiguates_colliding_operation_ids_across_mounts() -> None:
    """Sibling mounts reusing the same handler name get distinct ``operationId`` values."""

    def make_sub(label: str) -> Vertebra:
        @get("/ping")
        def ping() -> dict[str, str]:
            return {"label": label}

        return Vertebra(route_handlers=[ping])

    root = Vertebra()
    root.mount("/v1", make_sub("one"))
    root.mount("/v2", make_sub("two"))

    doc = OpenAPISpecBuilder.from_app(root).build()
    op1 = doc["paths"]["/v1/ping"]["get"]["operationId"]
    op2 = doc["paths"]["/v2/ping"]["get"]["operationId"]
    assert op1 != op2


def test_openapi_resolves_lazy_vertebra_mount(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Lazy string ``Vertebra`` mounts appear in the root OpenAPI schema when ``include_in_schema`` is True."""
    mod_file = tmp_path / "lazy_openapi_sub.py"
    mod_file.write_text(
        "\n".join(
            [
                "from vertebra import Vertebra, get",
                "",
                "@get('/info')",
                "def info() -> dict[str, str]:",
                "    return {'source': 'lazy'}",
                "",
                "app = Vertebra(route_handlers=[info])",
            ]
        ),
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    sys.modules.pop("lazy_openapi_sub", None)

    try:
        root = Vertebra()
        root.mount("/lazy", "lazy_openapi_sub:app")
        doc = OpenAPISpecBuilder.from_app(root).build()
        assert "/lazy/info" in doc["paths"]
        assert doc["paths"]["/lazy/info"]["get"]["operationId"] == "info"
    finally:
        sys.modules.pop("lazy_openapi_sub", None)
