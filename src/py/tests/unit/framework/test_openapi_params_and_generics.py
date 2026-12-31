"""Unit tests for OpenAPI parameter emission, LayerParameters, transitive DI params, and generic schemas."""

import enum
import typing
from typing import Annotated, Any, Literal
from uuid import UUID

import msgspec
import pytest
from advanced_alchemy.filters import LimitOffsetFilter, SearchFilter
from advanced_alchemy.service import CursorPagination, OffsetPagination

from vertebra import AppConfig, Vertebra
from vertebra._vertebra import RawJsonResponse, RawMsgPackResponse, Request, Response
from vertebra.di import DIRegistry, NamedDependency, Provider, TypeDependency
from vertebra.framework import openapi as openapi_module
from vertebra.framework.openapi import OpenAPIConfig, OpenAPIPlugin, OpenAPISpecBuilder
from vertebra.framework.params import (
    Body,
    BodyKwarg,
    CookieParameter,
    FromCookie,
    FromHeader,
    FromPath,
    FromQuery,
    HeaderParameter,
    JSONBody,
    LayerParameters,
    PathParameter,
    QueryParameter,
)
from vertebra.framework.plugins import FieldDefinition, InitPlugin
from vertebra.framework.routing.router import Controller, Route, Router, get, post
from vertebra.server.routing.paths import make_handler_id
from vertebra.utils.serializers import schema_components


class MyItem(msgspec.Struct, frozen=True, gc=False):
    """Domain response and request payload struct."""

    id: int
    name: str


class AlternateItem(msgspec.Struct, frozen=True, gc=False):
    """Second payload struct for union schema tests."""

    code: str
    active: bool = True


class SortOrder(enum.StrEnum):
    """Sort direction enum exposed as a reusable OpenAPI component schema."""

    ASC = "asc"
    DESC = "desc"


class TaggedAlpha(msgspec.Struct, frozen=True, gc=False, tag=True):
    """Tagged union member A."""

    alpha: int


class TaggedBeta(msgspec.Struct, frozen=True, gc=False, tag=True):
    """Tagged union member B."""

    beta: str


class GenericBox[T]:
    """Custom generic wrapper handled by a non-class-aware OpenAPISchemaPlugin."""


class GenericBoxSchemaPlugin:
    """OpenAPISchemaPlugin handling parameterized GenericBox[T] annotations."""

    def is_plugin_supported_field(self, field_definition: Any) -> bool:
        """Return True when field_definition has GenericBox as its generic origin."""
        return isinstance(field_definition, FieldDefinition) and field_definition.origin is GenericBox

    def to_openapi_schema(self, field_definition: Any, schema_creator: Any = None) -> dict[str, Any]:
        """Emit a custom envelope schema referencing the wrapped element type name."""
        _ = schema_creator
        inner = field_definition.args[0] if field_definition.args else Any
        inner_name = getattr(inner, "__name__", "unknown")
        return {"type": "object", "x-boxed-type": inner_name}


type ItemListAlias = list[MyItem]
type PaginatedAlias[ItemT] = OffsetPagination[ItemT]
type UnrepresentableAlias = Any


def _params_by_key(op: dict[str, Any]) -> dict[tuple[str, str], dict[str, Any]]:
    """Index an OpenAPI operation's parameter objects by ``(in, name)``."""
    return {(param["in"], param["name"]): param for param in op.get("parameters", [])}


def test_openapi_emits_path_query_header_cookie_params_with_constraints_and_metadata() -> None:
    """OpenAPISpecBuilder and OpenAPIPlugin emit OpenAPI 3.1 parameter objects with Meta constraints and metadata."""

    @get("/items/{item_id:int}")
    def get_item(
        item_id: Annotated[int, PathParameter(ge=1, description="Primary item identifier")],
        page: Annotated[
            int,
            QueryParameter(
                ge=1,
                le=100,
                multiple_of=5,
                description="Page size",
                examples=(10, 20),
            ),
        ] = 20,
        search: Annotated[
            str | None,
            QueryParameter(
                min_length=2,
                max_length=50,
                pattern="^[a-z]+$",
                description="Filter query",
                examples=("alpha",),
            ),
        ] = None,
        legacy_flag: Annotated[bool, QueryParameter(deprecated=True)] = False,
        order: Annotated[SortOrder, QueryParameter(description="Sort direction")] = SortOrder.ASC,
        x_tenant: Annotated[str, HeaderParameter("X-Tenant-Id", description="Tenant identifier")] = "public",
        x_required_hdr: FromHeader[str] = "unused",
        session_cookie: Annotated[str | None, CookieParameter("sid", required=False, description="Session ID")] = None,
        explicit_req: Annotated[int, QueryParameter(required=True)] = 1,
        simple_cookie: FromCookie[str] = "guest",
        simple_query: FromQuery[float] = 1.5,
    ) -> MyItem:
        """Fetch a single item."""
        _ = (
            page,
            search,
            legacy_flag,
            order,
            x_tenant,
            x_required_hdr,
            session_cookie,
            explicit_req,
            simple_cookie,
            simple_query,
        )
        return MyItem(id=item_id, name="widget")

    app = Vertebra(route_handlers=[get_item], openapi_config=OpenAPIConfig(title="Params API"))
    plugin_spec = app.plugins.get(OpenAPIPlugin).builder.build()
    from_app_spec = OpenAPISpecBuilder.from_app(app).build()

    for spec in (plugin_spec, from_app_spec):
        op = spec["paths"]["/items/{item_id:int}"]["get"]
        params = _params_by_key(op)

        path_param = params[("path", "item_id")]
        assert path_param["required"] is True
        assert path_param["description"] == "Primary item identifier"
        assert path_param["schema"] == {"type": "integer", "minimum": 1}

        page_param = params[("query", "page")]
        assert page_param["required"] is False
        assert page_param["description"] == "Page size"
        assert page_param["examples"] == {"example_0": {"value": 10}, "example_1": {"value": 20}}
        assert page_param["schema"] == {
            "type": "integer",
            "minimum": 1,
            "maximum": 100,
            "multipleOf": 5,
            "default": 20,
        }

        search_param = params[("query", "search")]
        assert search_param["required"] is False
        assert search_param["description"] == "Filter query"
        assert search_param["example"] == "alpha"
        assert search_param["schema"] == {
            "anyOf": [
                {"type": "string", "minLength": 2, "maxLength": 50, "pattern": "^[a-z]+$"},
                {"type": "null"},
            ]
        }

        legacy_param = params[("query", "legacy_flag")]
        assert legacy_param["deprecated"] is True
        assert legacy_param["required"] is False

        order_param = params[("query", "order")]
        assert order_param["required"] is False
        assert order_param["description"] == "Sort direction"
        assert order_param["schema"] == {
            "allOf": [{"$ref": "#/components/schemas/SortOrder"}],
            "default": "asc",
        }
        assert "SortOrder" in spec["components"]["schemas"]
        assert spec["components"]["schemas"]["SortOrder"]["enum"] == ["asc", "desc"]

        tenant_param = params[("header", "x-tenant-id")]
        assert tenant_param["required"] is False
        assert tenant_param["description"] == "Tenant identifier"
        assert tenant_param["schema"] == {"type": "string", "default": "public"}

        req_hdr_param = params[("header", "x-required-hdr")]
        assert req_hdr_param["required"] is False

        cookie_param = params[("cookie", "sid")]
        assert cookie_param["required"] is False
        assert cookie_param["description"] == "Session ID"

        explicit_req_param = params[("query", "explicit_req")]
        assert explicit_req_param["required"] is True

        assert params[("cookie", "simple_cookie")]["schema"] == {"type": "string", "default": "guest"}
        assert params[("query", "simple_query")]["schema"] == {"type": "number", "default": 1.5}


def test_openapi_synthesizes_untyped_and_implicit_path_parameters() -> None:
    """Path template parameters emit required OpenAPI path entries even when untyped or read via Request."""

    @get("/orgs/{org_id:uuid}/members/{member_id:int}")
    def read_member(request: Request) -> MyItem:
        _ = request
        return MyItem(id=1, name="member")

    @get("/tags/{tag_id:int}")
    def read_tag(tag_id: Any = 1) -> MyItem:
        return MyItem(id=int(tag_id), name="tag")

    @get("/pinned/{slug}")
    def read_pinned(slug: FromPath[str] = "home") -> MyItem:
        return MyItem(id=1, name=slug)

    app = Vertebra(
        route_handlers=[read_member, read_tag, read_pinned],
        openapi_config=OpenAPIConfig(title="Path API"),
    )
    spec = OpenAPISpecBuilder.from_app(app).build()

    member_params = _params_by_key(spec["paths"]["/orgs/{org_id:uuid}/members/{member_id:int}"]["get"])
    assert member_params[("path", "org_id")] == {
        "name": "org_id",
        "in": "path",
        "required": True,
        "schema": {"type": "string", "format": "uuid"},
    }
    assert member_params[("path", "member_id")] == {
        "name": "member_id",
        "in": "path",
        "required": True,
        "schema": {"type": "integer"},
    }

    tag_params = _params_by_key(spec["paths"]["/tags/{tag_id:int}"]["get"])
    assert tag_params[("path", "tag_id")]["required"] is True
    assert tag_params[("path", "tag_id")]["schema"] == {"type": "integer"}

    pinned_params = _params_by_key(spec["paths"]["/pinned/{slug}"]["get"])
    assert pinned_params[("path", "slug")]["required"] is True
    assert pinned_params[("path", "slug")]["schema"] == {"type": "string"}


def test_openapi_layer_parameters_documentation_only_and_include_in_schema_false() -> None:
    """LayerParameters overlays, documentation_only=True params, and include_in_schema=False exclusions work across layers."""
    app_layer = LayerParameters(
        [
            HeaderParameter(
                "X-Correlation-Id",
                description="Distributed trace correlation ID",
                documentation_only=True,
                required=False,
            ),
            QueryParameter(
                "api_version",
                annotation=int,
                ge=1,
                le=5,
                description="Explicit API version",
                documentation_only=True,
            ),
            QueryParameter("hidden_app_param", annotation=str, include_in_schema=False),
            HeaderParameter("X-Hidden-Doc", documentation_only=True, include_in_schema=False),
        ]
    )

    class ItemController(Controller):
        path = "/catalog"
        parameters = [
            QueryParameter("limit", ge=1, le=50, description="Controller-scoped page limit"),
            QueryParameter("debug", include_in_schema=False),
        ]

        @get(
            "/entries",
            parameters=[
                QueryParameter("region", annotation=Literal["us", "eu"], default="us", description="Region filter"),
            ],
        )
        def list_entries(
            self,
            limit: FromQuery[int] = 10,
            debug: FromQuery[bool] = False,
            internal_token: Annotated[str, HeaderParameter("X-Internal-Token", include_in_schema=False)] = "",
        ) -> list[MyItem]:
            _ = (limit, debug, internal_token)
            return []

    app = Vertebra(
        route_handlers=[ItemController],
        parameters=app_layer,
        openapi_config=OpenAPIConfig(title="Layered Params API"),
    )
    plugin_spec = app.plugins.get(OpenAPIPlugin).builder.build()
    from_app_spec = OpenAPISpecBuilder.from_app(app).build()

    for spec in (plugin_spec, from_app_spec):
        op = spec["paths"]["/catalog/entries"]["get"]
        params = _params_by_key(op)

        assert ("query", "debug") not in params
        assert ("header", "x-internal-token") not in params
        assert ("query", "hidden_app_param") not in params
        assert ("header", "x-hidden-doc") not in params

        limit_param = params[("query", "limit")]
        assert limit_param["description"] == "Controller-scoped page limit"
        assert limit_param["required"] is False
        assert limit_param["schema"] == {"type": "integer", "minimum": 1, "maximum": 50, "default": 10}

        corr_param = params[("header", "x-correlation-id")]
        assert corr_param["description"] == "Distributed trace correlation ID"
        assert corr_param["required"] is False
        assert corr_param["schema"] == {"type": "string"}

        version_param = params[("query", "api_version")]
        assert version_param["description"] == "Explicit API version"
        assert version_param["required"] is True
        assert version_param["schema"] == {"type": "integer", "minimum": 1, "maximum": 5}

        region_param = params[("query", "region")]
        assert region_param["description"] == "Region filter"
        assert region_param["required"] is False
        assert region_param["schema"]["default"] == "us"
        assert set(region_param["schema"]["enum"]) == {"us", "eu"}


def test_openapi_emits_transitive_nested_di_provider_parameters_including_alchemy_filters() -> None:
    """Transitive nested DI providers (including advanced_alchemy filter providers) emit OpenAPI parameters."""

    def provide_limit_offset(
        current_page: Annotated[int, QueryParameter(ge=1, description="1-based page index")] = 1,
        page_size: Annotated[int, QueryParameter(ge=1, le=100, description="Items per page")] = 20,
    ) -> LimitOffsetFilter:
        return LimitOffsetFilter(limit=page_size, offset=(current_page - 1) * page_size)

    def provide_search(
        search_string: Annotated[str | None, QueryParameter(min_length=2, max_length=80)] = None,
        internal_shard: Annotated[str, HeaderParameter("X-Shard-Internal", include_in_schema=False)] = "s0",
    ) -> SearchFilter | None:
        _ = internal_shard
        if search_string is None:
            return None
        return SearchFilter(field_name="name", value=search_string)

    def provide_tenant_header(
        tenant_id: Annotated[str, HeaderParameter("X-Tenant-Id", description="Tenant scope")],
    ) -> str:
        return tenant_id

    def provide_filters(
        limit_offset: TypeDependency[LimitOffsetFilter],
        search: NamedDependency[SearchFilter | None],
        tenant_id: NamedDependency[str],
    ) -> list[Any]:
        _ = tenant_id
        filters: list[Any] = [limit_offset]
        if search is not None:
            filters.append(search)
        return filters

    def provide_audit_context(
        tenant_id: NamedDependency[str],
        trace_cookie: Annotated[str | None, CookieParameter("trace_id")] = None,
    ) -> dict[str, str | None]:
        return {"tenant": tenant_id, "trace": trace_cookie}

    @get("/authors")
    def list_authors(
        filters: NamedDependency[list[Any]],
        audit: NamedDependency[dict[str, str | None]],
    ) -> OffsetPagination[MyItem]:
        _ = (filters, audit)
        return OffsetPagination(items=[], limit=20, offset=0, total=0)

    app = Vertebra(
        route_handlers=[list_authors],
        dependencies={
            LimitOffsetFilter: Provider(
                provide_limit_offset, key=LimitOffsetFilter, scope="request", sync_to_thread=False
            ),
            "search": Provider(provide_search, key="search", scope="request", sync_to_thread=False),
            "tenant_id": Provider(provide_tenant_header, key="tenant_id", scope="request", sync_to_thread=False),
            "filters": Provider(provide_filters, key="filters", scope="request", sync_to_thread=False),
            "audit": Provider(provide_audit_context, key="audit", scope="request", sync_to_thread=False),
        },
        openapi_config=OpenAPIConfig(title="Alchemy Filters API"),
    )

    plugin_spec = app.plugins.get(OpenAPIPlugin).builder.build()
    from_app_spec = OpenAPISpecBuilder.from_app(app).build()
    served_spec = app._handlers[make_handler_id("GET", "/openapi.json")]()

    for spec in (plugin_spec, from_app_spec, served_spec):
        op = spec["paths"]["/authors"]["get"]
        raw_params = op["parameters"]
        keys = [(p["in"], p["name"]) for p in raw_params]
        assert len(keys) == len(set(keys))
        params = _params_by_key(op)

        assert ("header", "x-shard-internal") not in params
        assert params[("query", "current_page")]["schema"] == {"type": "integer", "minimum": 1, "default": 1}
        assert params[("query", "current_page")]["description"] == "1-based page index"
        assert params[("query", "current_page")]["required"] is False

        assert params[("query", "page_size")]["schema"] == {
            "type": "integer",
            "minimum": 1,
            "maximum": 100,
            "default": 20,
        }
        assert params[("query", "page_size")]["description"] == "Items per page"

        assert params[("query", "search_string")]["schema"] == {
            "anyOf": [{"type": "string", "minLength": 2, "maxLength": 80}, {"type": "null"}]
        }
        assert params[("query", "search_string")]["required"] is False

        assert params[("header", "x-tenant-id")]["required"] is True
        assert params[("header", "x-tenant-id")]["description"] == "Tenant scope"

        assert params[("cookie", "trace_id")]["required"] is False

        resp_schema = op["responses"]["200"]["content"]["application/json"]["schema"]
        assert resp_schema == {"$ref": "#/components/schemas/OffsetPagination_MyItem_"}
        assert "OffsetPagination_MyItem_" in spec["components"]["schemas"]
        assert "MyItem" in spec["components"]["schemas"]


def test_openapi_plugin_captures_route_level_late_plugin_and_extended_di_params() -> None:
    """OpenAPIPlugin resolves transitive DI params from route deps, late InitPlugins, and app.extend_dependencies."""

    def provide_plugin_filter(
        plugin_tag: Annotated[str, QueryParameter(min_length=1, description="Tag from late init plugin")] = "all",
    ) -> str:
        return plugin_tag

    def provide_route_scope(
        route_cursor: Annotated[str | None, QueryParameter(description="Route-scoped cursor")] = None,
    ) -> str | None:
        return route_cursor

    def provide_extended_dep(
        ext_limit: Annotated[int, QueryParameter(ge=1, le=25, description="Extended dep limit")] = 5,
    ) -> int:
        return ext_limit

    class LateFilterInitPlugin(InitPlugin):
        """Registers a DI provider after OpenAPIPlugin.on_app_init executes."""

        def on_app_init(self, app_config: AppConfig) -> AppConfig:
            """Add a late request-scoped provider to app_config.dependencies."""
            app_config.dependencies["plugin_filter"] = Provider(
                provide_plugin_filter,
                key="plugin_filter",
                scope="request",
                sync_to_thread=False,
            )
            return app_config

    @get(
        "/feed",
        dependencies={
            "route_scope": Provider(provide_route_scope, key="route_scope", scope="request", sync_to_thread=False),
        },
    )
    def feed(
        plugin_filter: NamedDependency[str],
        route_scope: NamedDependency[str | None],
    ) -> CursorPagination[MyItem]:
        _ = (plugin_filter, route_scope)
        return CursorPagination(
            items=[], limit=10, next_cursor=None, previous_cursor=None, has_next=False, has_previous=False
        )

    app = Vertebra(
        route_handlers=[feed],
        plugins=[OpenAPIPlugin(OpenAPIConfig(title="Dynamic DI API")), LateFilterInitPlugin()],
    )
    app.extend_dependencies(
        {"ext_dep": Provider(provide_extended_dep, key="ext_dep", scope="request", sync_to_thread=False)}
    )

    @app.get("/late-feed")
    def late_feed(ext_dep: NamedDependency[int]) -> list[MyItem]:
        _ = ext_dep
        return []

    plugin_spec = app.plugins.get(OpenAPIPlugin).builder.build()
    from_app_spec = OpenAPISpecBuilder.from_app(app).build()

    for spec in (plugin_spec, from_app_spec):
        feed_params = _params_by_key(spec["paths"]["/feed"]["get"])
        assert feed_params[("query", "plugin_tag")]["description"] == "Tag from late init plugin"
        assert feed_params[("query", "route_cursor")]["description"] == "Route-scoped cursor"

        late_params = _params_by_key(spec["paths"]["/late-feed"]["get"])
        assert late_params[("query", "ext_limit")]["description"] == "Extended dep limit"
        assert late_params[("query", "ext_limit")]["schema"] == {
            "type": "integer",
            "minimum": 1,
            "maximum": 25,
            "default": 5,
        }


def test_openapi_add_route_direct_with_explicit_di_registry() -> None:
    """OpenAPISpecBuilder.add_route accepts an explicit DIRegistry for transitive DI parameters."""

    def provide_window(
        window_days: Annotated[int, QueryParameter(ge=1, le=365, description="Lookback window")] = 7,
    ) -> int:
        return window_days

    @get("/stats")
    def stats(window: NamedDependency[int]) -> dict[str, int]:
        return {"days": window}

    registry = DIRegistry("direct-route", ())
    registry.register(Provider(provide_window, key="window", scope="request", sync_to_thread=False))
    registry.freeze()

    builder = OpenAPISpecBuilder(OpenAPIConfig(title="Direct Route API"))
    route = Route(method="GET", path="/stats", handler=stats)
    builder.add_route(route, di_registry=registry)

    spec = builder.build()
    params = _params_by_key(spec["paths"]["/stats"]["get"])
    assert params[("query", "window_days")]["description"] == "Lookback window"
    assert params[("query", "window_days")]["schema"] == {
        "type": "integer",
        "minimum": 1,
        "maximum": 365,
        "default": 7,
    }


def test_openapi_generic_pagination_collections_unions_literals_and_type_aliases() -> None:
    """_resolve_schema_object emits valid schemas and components for generics, unions, literals, and TypeAliasType."""

    @get("/offset")
    def list_offset() -> OffsetPagination[MyItem]:
        return OffsetPagination(items=[], limit=10, offset=0, total=0)

    @get("/cursor")
    def list_cursor() -> CursorPagination[MyItem]:
        return CursorPagination(
            items=[],
            limit=10,
            next_cursor=None,
            previous_cursor=None,
            has_next=False,
            has_previous=False,
        )

    @post("/batch")
    def batch_items(payload: JSONBody[list[MyItem]]) -> list[MyItem]:
        return payload

    @post("/bare-batch")
    def bare_batch(payload: list[MyItem]) -> dict[str, MyItem]:
        return {item.name: item for item in payload}

    @post("/optional")
    def optional_item(payload: MyItem | None = None) -> MyItem | None:
        return payload

    @get("/union")
    def union_item() -> MyItem | AlternateItem:
        return MyItem(id=1, name="a")

    @get("/tagged-union")
    def tagged_union_item() -> TaggedAlpha | TaggedBeta:
        return TaggedAlpha(alpha=1)

    @get("/direction")
    def sort_direction(direction: Literal["asc", "desc"] = "asc") -> Literal["asc", "desc"]:
        return direction

    @get("/alias-list")
    def alias_list() -> ItemListAlias:
        return []

    @get("/alias-page")
    def alias_page() -> PaginatedAlias[MyItem]:
        return OffsetPagination(items=[], limit=10, offset=0, total=0)

    @post("/annotated-body")
    def annotated_body(payload: Annotated[OffsetPagination[MyItem], Body()]) -> CursorPagination[MyItem]:
        _ = payload
        return CursorPagination(
            items=[],
            limit=10,
            next_cursor=None,
            previous_cursor=None,
            has_next=False,
            has_previous=False,
        )

    app = Vertebra(
        route_handlers=[
            list_offset,
            list_cursor,
            batch_items,
            bare_batch,
            optional_item,
            union_item,
            tagged_union_item,
            sort_direction,
            alias_list,
            alias_page,
            annotated_body,
        ],
        openapi_config=OpenAPIConfig(title="Generics API"),
    )
    plugin_spec = app.plugins.get(OpenAPIPlugin).builder.build()
    from_app_spec = OpenAPISpecBuilder.from_app(app).build()

    for spec in (plugin_spec, from_app_spec):
        schemas = spec["components"]["schemas"]
        assert "MyItem" in schemas
        assert "AlternateItem" in schemas
        assert "OffsetPagination_MyItem_" in schemas
        assert "CursorPagination_MyItem_" in schemas

        offset_props = schemas["OffsetPagination_MyItem_"]["properties"]
        assert offset_props["items"] == {"type": "array", "items": {"$ref": "#/components/schemas/MyItem"}}
        assert offset_props["total"] == {"type": "integer"}

        cursor_props = schemas["CursorPagination_MyItem_"]["properties"]
        assert cursor_props["items"] == {"type": "array", "items": {"$ref": "#/components/schemas/MyItem"}}
        assert cursor_props["has_next"] == {"type": "boolean"}

        assert spec["paths"]["/offset"]["get"]["responses"]["200"]["content"]["application/json"]["schema"] == {
            "$ref": "#/components/schemas/OffsetPagination_MyItem_"
        }
        assert spec["paths"]["/cursor"]["get"]["responses"]["200"]["content"]["application/json"]["schema"] == {
            "$ref": "#/components/schemas/CursorPagination_MyItem_"
        }

        batch_op = spec["paths"]["/batch"]["post"]
        expected_list_schema = {"type": "array", "items": {"$ref": "#/components/schemas/MyItem"}}
        assert batch_op["requestBody"]["content"]["application/json"]["schema"] == expected_list_schema
        assert batch_op["responses"]["200"]["content"]["application/json"]["schema"] == expected_list_schema

        bare_batch_op = spec["paths"]["/bare-batch"]["post"]
        assert bare_batch_op["requestBody"]["content"]["application/json"]["schema"] == expected_list_schema
        assert bare_batch_op["responses"]["200"]["content"]["application/json"]["schema"] == {
            "type": "object",
            "additionalProperties": {"$ref": "#/components/schemas/MyItem"},
        }

        optional_op = spec["paths"]["/optional"]["post"]
        expected_optional_schema = {"anyOf": [{"$ref": "#/components/schemas/MyItem"}, {"type": "null"}]}
        assert optional_op["requestBody"]["content"]["application/json"]["schema"] == expected_optional_schema
        assert optional_op["responses"]["200"]["content"]["application/json"]["schema"] == expected_optional_schema

        assert spec["paths"]["/union"]["get"]["responses"]["200"]["content"]["application/json"]["schema"] == {
            "anyOf": [
                {"$ref": "#/components/schemas/MyItem"},
                {"$ref": "#/components/schemas/AlternateItem"},
            ]
        }

        tagged_schema = spec["paths"]["/tagged-union"]["get"]["responses"]["200"]["content"]["application/json"][
            "schema"
        ]
        assert tagged_schema["anyOf"] == [
            {"$ref": "#/components/schemas/TaggedAlpha"},
            {"$ref": "#/components/schemas/TaggedBeta"},
        ]
        assert tagged_schema["discriminator"]["propertyName"] == "type"
        assert "TaggedAlpha" in schemas
        assert "TaggedBeta" in schemas

        typing_optional_builder = OpenAPISpecBuilder()
        optional_origin: Any = typing.Optional
        typing_optional_type: Any = optional_origin[MyItem]
        typing_optional_builder.add_operation(
            "/typing-optional",
            "POST",
            request_body_schema=typing_optional_type,
            response_schema=typing_optional_type,
        )
        typing_optional_spec = typing_optional_builder.build()
        assert (
            typing_optional_spec["paths"]["/typing-optional"]["post"]["requestBody"]["content"]["application/json"][
                "schema"
            ]
            == expected_optional_schema
        )

        dir_op = spec["paths"]["/direction"]["get"]
        assert dir_op["responses"]["200"]["content"]["application/json"]["schema"] == {"enum": ["asc", "desc"]}
        dir_params = _params_by_key(dir_op)
        assert dir_params[("query", "direction")]["schema"] == {"enum": ["asc", "desc"], "default": "asc"}

        assert spec["paths"]["/alias-list"]["get"]["responses"]["200"]["content"]["application/json"]["schema"] == (
            expected_list_schema
        )
        assert spec["paths"]["/alias-page"]["get"]["responses"]["200"]["content"]["application/json"]["schema"] == {
            "$ref": "#/components/schemas/OffsetPagination_MyItem_"
        }

        ann_body_op = spec["paths"]["/annotated-body"]["post"]
        assert ann_body_op["requestBody"]["content"]["application/json"]["schema"] == {
            "$ref": "#/components/schemas/OffsetPagination_MyItem_"
        }
        assert ann_body_op["responses"]["200"]["content"]["application/json"]["schema"] == {
            "$ref": "#/components/schemas/CursorPagination_MyItem_"
        }


@pytest.mark.parametrize(
    "unrepresentable_type",
    [Any, object, Response, bytes, None, type(None), UnrepresentableAlias],
)
def test_openapi_unrepresentable_types_return_no_json_content(unrepresentable_type: Any) -> None:
    """Unrepresentable types gracefully resolve to None without emitting JSON request/response content."""
    builder = OpenAPISpecBuilder(OpenAPIConfig(title="Unrepresentable API"))
    builder.add_operation(
        "/raw",
        "POST",
        request_body_schema=unrepresentable_type,
        response_schema=unrepresentable_type,
    )
    spec = builder.build()
    op = spec["paths"]["/raw"]["post"]
    assert "requestBody" not in op
    assert "content" not in op["responses"]["200"]
    assert "components" not in spec


def test_openapi_schema_plugin_takes_precedence_for_non_class_generic_types() -> None:
    """Custom OpenAPISchemaPlugin hooks are evaluated before schema_components for parameterized generic types."""

    @get("/boxed")
    def get_boxed() -> GenericBox[MyItem]:
        return GenericBox()

    @post("/boxed")
    def post_boxed(payload: GenericBox[MyItem]) -> GenericBox[AlternateItem]:
        _ = payload
        return GenericBox()

    app = Vertebra(
        route_handlers=[get_boxed, post_boxed],
        plugins=[GenericBoxSchemaPlugin()],
        openapi_config=OpenAPIConfig(title="Generic Plugin API"),
    )
    plugin_spec = app.plugins.get(OpenAPIPlugin).builder.build()
    from_app_spec = OpenAPISpecBuilder.from_app(app).build()

    for spec in (plugin_spec, from_app_spec):
        assert spec["paths"]["/boxed"]["get"]["responses"]["200"]["content"]["application/json"]["schema"] == {
            "type": "object",
            "x-boxed-type": "MyItem",
        }
        post_op = spec["paths"]["/boxed"]["post"]
        assert post_op["requestBody"]["content"]["application/json"]["schema"] == {
            "type": "object",
            "x-boxed-type": "MyItem",
        }
        assert post_op["responses"]["200"]["content"]["application/json"]["schema"] == {
            "type": "object",
            "x-boxed-type": "AlternateItem",
        }


def test_openapi_add_operation_parameters_argument_and_router_layer_inheritance() -> None:
    """OpenAPISpecBuilder.add_operation emits non-empty parameters and omits empty ones, and Router layers propagate."""
    builder = OpenAPISpecBuilder()
    builder.add_operation("/empty", "GET", parameters=[])
    builder.add_operation(
        "/explicit",
        "GET",
        parameters=[{"name": "q", "in": "query", "required": False, "schema": {"type": "string"}}],
    )
    direct_spec = builder.build()
    assert "parameters" not in direct_spec["paths"]["/empty"]["get"]
    assert direct_spec["paths"]["/explicit"]["get"]["parameters"] == [
        {"name": "q", "in": "query", "required": False, "schema": {"type": "string"}}
    ]

    router = Router(
        "/v1",
        parameters=[HeaderParameter("X-API-Key", description="Router API key", documentation_only=True)],
    )

    @get("/records/{record_id:uuid}")
    def get_record(record_id: UUID) -> MyItem:
        _ = record_id
        return MyItem(id=1, name="rec")

    router.register(get_record)
    app = Vertebra(route_handlers=[router], openapi_config=OpenAPIConfig(title="Router Layer API"))
    spec = app.plugins.get(OpenAPIPlugin).builder.build()
    params = _params_by_key(spec["paths"]["/v1/records/{record_id:uuid}"]["get"])
    assert params[("path", "record_id")]["schema"] == {"type": "string", "format": "uuid"}
    assert params[("header", "x-api-key")]["description"] == "Router API key"
    assert params[("header", "x-api-key")]["required"] is True


class _BatchMeta(msgspec.Struct, frozen=True, gc=False):
    """Nested metadata struct shared across multi-route batching tests."""

    source: str
    version: int = 1


class _BatchCreateInput(msgspec.Struct, frozen=True, gc=False):
    """Request struct referencing nested metadata and item structs."""

    item: MyItem
    meta: _BatchMeta


class _BatchRecord(msgspec.Struct, frozen=True, gc=False):
    """Response struct referencing nested metadata and item structs."""

    item: MyItem
    meta: _BatchMeta
    order: SortOrder = SortOrder.ASC


class _OpaqueUnregisteredType:
    """Custom class without a schema plugin that fails msgspec schema_components with TypeError."""


def test_openapi_from_app_batches_six_routes_in_single_schema_components_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """OpenAPISpecBuilder.from_app resolves six routes with nested structs and query params in one batch call."""

    @get("/v1/items")
    def list_items(
        limit: Annotated[int, QueryParameter(ge=1, le=100)] = 20,
        order: Annotated[SortOrder, QueryParameter(description="Sort order")] = SortOrder.ASC,
    ) -> list[_BatchRecord]:
        _ = (limit, order)
        return []

    @post("/v1/items")
    def create_item(payload: _BatchCreateInput) -> _BatchRecord:
        return _BatchRecord(item=payload.item, meta=payload.meta)

    @get("/v1/items/{item_id:int}")
    def get_item(
        item_id: Annotated[int, PathParameter(ge=1)],
        include_meta: Annotated[bool, QueryParameter()] = True,
    ) -> _BatchRecord:
        _ = include_meta
        return _BatchRecord(item=MyItem(id=item_id, name="x"), meta=_BatchMeta(source="db"))

    @post("/v1/items/bulk")
    def bulk_create(payload: list[_BatchCreateInput]) -> OffsetPagination[_BatchRecord]:
        _ = payload
        return OffsetPagination(items=[], limit=20, offset=0, total=0)

    @get("/v1/items/search")
    def search_items(
        q: Annotated[str | None, QueryParameter(min_length=2, max_length=64)] = None,
        order: Annotated[SortOrder, QueryParameter()] = SortOrder.DESC,
    ) -> CursorPagination[MyItem]:
        _ = (q, order)
        return CursorPagination(
            items=[],
            limit=20,
            next_cursor=None,
            previous_cursor=None,
            has_next=False,
            has_previous=False,
        )

    @post("/v1/items/validate")
    def validate_item(payload: _BatchCreateInput) -> MyItem | None:
        return payload.item

    cfg = OpenAPIConfig(title="Batched Six Routes API")
    app = Vertebra(
        route_handlers=[list_items, create_item, get_item, bulk_create, search_items, validate_item],
        openapi_config=cfg,
    )
    plugin_spec = app.plugins.get(OpenAPIPlugin).builder.build()

    recorded_batches: list[tuple[Any, ...]] = []

    def spy_schema_components(
        types: Any,
        *,
        schema_hook: Any = None,
        ref_template: str = "#/$defs/{name}",
    ) -> tuple[tuple[dict[str, Any], ...], dict[str, Any]]:
        batch = tuple(types)
        recorded_batches.append(batch)
        return schema_components(batch, schema_hook=schema_hook, ref_template=ref_template)

    monkeypatch.setattr(openapi_module, "schema_components", spy_schema_components)

    from_app_spec = OpenAPISpecBuilder.from_app(app, config=cfg).build()

    assert len(recorded_batches) == 1
    assert len(recorded_batches[0]) >= 6
    assert from_app_spec == plugin_spec
    schemas = from_app_spec["components"]["schemas"]
    assert {"MyItem", "_BatchMeta", "_BatchCreateInput", "_BatchRecord", "SortOrder"} <= set(schemas)
    assert from_app_spec["paths"]["/v1/items"]["post"]["requestBody"]["content"]["application/json"]["schema"] == {
        "$ref": "#/components/schemas/_BatchCreateInput"
    }
    assert from_app_spec["paths"]["/v1/items"]["post"]["responses"]["200"]["content"]["application/json"]["schema"] == {
        "$ref": "#/components/schemas/_BatchRecord"
    }


@pytest.mark.parametrize("include_opaque_type", [False, True])
def test_openapi_from_app_partitions_untagged_union_without_penalizing_valid_batch(
    monkeypatch: pytest.MonkeyPatch,
    include_opaque_type: bool,
) -> None:
    """Mixed apps with an untagged Struct union still batch valid schemas cleanly and resolve via anyOf fallback."""

    @get("/std/one")
    def std_one() -> MyItem:
        return MyItem(id=1, name="one")

    @get("/std/two")
    def std_two() -> AlternateItem:
        return AlternateItem(code="two")

    @post("/std/three")
    def std_three(payload: _BatchCreateInput) -> _BatchRecord:
        return _BatchRecord(item=payload.item, meta=payload.meta)

    @get("/std/four")
    def std_four(order: Annotated[SortOrder, QueryParameter()] = SortOrder.ASC) -> list[MyItem]:
        _ = order
        return []

    @get("/untagged-union")
    def untagged_union() -> MyItem | AlternateItem:
        return MyItem(id=1, name="union")

    @get("/opaque")
    def opaque_route() -> _OpaqueUnregisteredType:
        return _OpaqueUnregisteredType()

    handlers: list[Any] = [std_one, std_two, std_three, std_four, untagged_union]
    if include_opaque_type:
        handlers.append(opaque_route)

    cfg = OpenAPIConfig(title="Mixed Union Batch API")
    app = Vertebra(
        route_handlers=handlers,
        openapi_config=cfg,
    )
    plugin_spec = app.plugins.get(OpenAPIPlugin).builder.build()

    successful_batches: list[tuple[Any, ...]] = []
    total_calls = 0

    def spy_schema_components(
        types: Any,
        *,
        schema_hook: Any = None,
        ref_template: str = "#/$defs/{name}",
    ) -> tuple[tuple[dict[str, Any], ...], dict[str, Any]]:
        nonlocal total_calls
        total_calls += 1
        batch = tuple(types)
        result = schema_components(batch, schema_hook=schema_hook, ref_template=ref_template)
        successful_batches.append(batch)
        return result

    monkeypatch.setattr(openapi_module, "schema_components", spy_schema_components)

    from_app_spec = OpenAPISpecBuilder.from_app(app, config=cfg).build()

    assert from_app_spec == plugin_spec
    assert from_app_spec["paths"]["/untagged-union"]["get"]["responses"]["200"]["content"]["application/json"][
        "schema"
    ] == {
        "anyOf": [
            {"$ref": "#/components/schemas/MyItem"},
            {"$ref": "#/components/schemas/AlternateItem"},
        ]
    }
    if not include_opaque_type:
        assert len(successful_batches) == 1
        assert len(successful_batches[0]) == 6
        assert total_calls == 3
    else:
        assert any(len(batch) >= 2 for batch in successful_batches)
        assert "content" not in from_app_spec["paths"]["/opaque"]["get"]["responses"]["200"]


def test_preencoded_response_media_and_status() -> None:
    @post("/rows", status_code=201)
    async def created() -> RawJsonResponse:
        return RawJsonResponse("[]")

    @get("/packed")
    async def packed() -> RawMsgPackResponse:
        return RawMsgPackResponse(b"\x90")

    app = Vertebra(route_handlers=[created, packed], openapi_config=OpenAPIConfig(title="Reports"))
    for builder in (app.plugins.get(OpenAPIPlugin).builder, OpenAPISpecBuilder.from_app(app)):
        paths = builder.build()["paths"]
        assert paths["/rows"]["post"]["responses"]["201"]["content"] == {"application/json": {}}
        assert paths["/packed"]["get"]["responses"]["200"]["content"] == {"application/x-msgpack": {}}


def test_openapi_bare_ref_stays_unwrapped_and_metadata_wraps_in_allof() -> None:
    """Bare $ref schemas stay unwrapped while use-site metadata wraps $ref in allOf."""

    @get("/bare")
    def bare_ref_route(
        order: Annotated[SortOrder, QueryParameter()],
        count: Annotated[int, msgspec.Meta(ge=1), QueryParameter(le=10)],
    ) -> MyItem:
        _ = (order, count)
        return MyItem(id=1, name="bare")

    @get("/wrapped")
    def wrapped_ref_route(
        titled: Annotated[SortOrder, QueryParameter(title="Sort Order")],
        ro: Annotated[SortOrder, QueryParameter(read_only=True)],
        const_order: Annotated[SortOrder, QueryParameter(const=True)],
        defaulted: Annotated[SortOrder, QueryParameter()] = SortOrder.DESC,
    ) -> MyItem:
        _ = (titled, ro, const_order, defaulted)
        return MyItem(id=2, name="wrapped")

    app = Vertebra(route_handlers=[bare_ref_route, wrapped_ref_route], openapi_config=OpenAPIConfig(title="AllOf API"))
    for spec in (
        app.plugins.get(OpenAPIPlugin).builder.build(),
        OpenAPISpecBuilder.from_app(app).build(),
    ):
        bare_params = _params_by_key(spec["paths"]["/bare"]["get"])
        assert bare_params[("query", "order")]["schema"] == {"$ref": "#/components/schemas/SortOrder"}
        assert bare_params[("query", "count")]["schema"] == {"type": "integer", "minimum": 1, "maximum": 10}
        assert spec["paths"]["/bare"]["get"]["responses"]["200"]["content"]["application/json"]["schema"] == {
            "$ref": "#/components/schemas/MyItem"
        }

        wrapped_params = _params_by_key(spec["paths"]["/wrapped"]["get"])
        assert wrapped_params[("query", "titled")]["schema"] == {
            "allOf": [{"$ref": "#/components/schemas/SortOrder"}],
            "title": "Sort Order",
        }
        assert wrapped_params[("query", "ro")]["schema"] == {
            "allOf": [{"$ref": "#/components/schemas/SortOrder"}],
            "readOnly": True,
        }
        assert wrapped_params[("query", "const_order")]["schema"] == {
            "allOf": [{"$ref": "#/components/schemas/SortOrder"}],
            "const": True,
        }
        assert wrapped_params[("query", "defaulted")]["schema"] == {
            "allOf": [{"$ref": "#/components/schemas/SortOrder"}],
            "default": "desc",
        }


def test_openapi_body_kwarg_metadata_and_route_media_type() -> None:
    """BodyKwarg metadata, schema omission, optionality, constraints, and route.media_type flow into OpenAPI."""

    @post("/items-full", media_type="application/vnd.vertebra+json", status_code=201)
    def create_full(
        payload: Annotated[
            MyItem,
            BodyKwarg(
                title="Custom Item Body",
                description="Item payload to create",
                examples=({"id": 1, "name": "widget"},),
                deprecated=True,
                read_only=True,
                const=True,
                media_type="application/vnd.custom+json",
            ),
        ],
    ) -> MyItem:
        return payload

    @post("/items-optional-text", media_type="text/plain")
    def create_text(
        payload: Annotated[
            str,
            BodyKwarg(min_length=2, max_length=32, media_type="text/plain", description="Plain text body"),
        ] = "hi",
    ) -> str:
        return payload

    @post("/items-hidden-body")
    def hidden_body(
        payload: Annotated[MyItem, Body(include_in_schema=False)],
    ) -> MyItem:
        return payload

    app = Vertebra(
        route_handlers=[create_full, create_text, hidden_body],
        openapi_config=OpenAPIConfig(title="Body Meta API"),
    )
    for spec in (
        app.plugins.get(OpenAPIPlugin).builder.build(),
        OpenAPISpecBuilder.from_app(app).build(),
    ):
        full_op = spec["paths"]["/items-full"]["post"]
        full_body = full_op["requestBody"]
        assert full_body["required"] is True
        assert full_body["description"] == "Item payload to create"
        full_media = full_body["content"]["application/vnd.custom+json"]
        assert full_media["example"] == {"id": 1, "name": "widget"}
        assert full_media["schema"] == {
            "allOf": [{"$ref": "#/components/schemas/MyItem"}],
            "title": "Custom Item Body",
            "readOnly": True,
            "const": True,
            "deprecated": True,
            "description": "Item payload to create",
        }
        assert full_op["responses"]["201"]["content"]["application/vnd.vertebra+json"]["schema"] == {
            "$ref": "#/components/schemas/MyItem"
        }

        text_op = spec["paths"]["/items-optional-text"]["post"]
        assert text_op["requestBody"]["required"] is False
        assert text_op["requestBody"]["description"] == "Plain text body"
        assert text_op["requestBody"]["content"]["text/plain"]["schema"] == {
            "type": "string",
            "minLength": 2,
            "maxLength": 32,
            "description": "Plain text body",
        }
        assert text_op["responses"]["200"]["content"]["text/plain"]["schema"] == {"type": "string"}

        hidden_op = spec["paths"]["/items-hidden-body"]["post"]
        assert "requestBody" not in hidden_op


@pytest.mark.parametrize(
    ("converter_name", "regex", "openapi_schema", "expected_schema"),
    [
        pytest.param(
            "slug",
            r"[a-z0-9]+(?:-[a-z0-9]+)*",
            None,
            {"type": "string", "pattern": r"[a-z0-9]+(?:-[a-z0-9]+)*"},
            id="regex_only",
        ),
        pytest.param(
            "ulid",
            r"[0-9A-HJKMNP-TV-Z]{26}",
            {"type": "string", "format": "ulid"},
            {"type": "string", "format": "ulid", "pattern": r"[0-9A-HJKMNP-TV-Z]{26}"},
            id="schema_with_regex",
        ),
        pytest.param(
            "hexint",
            r"[0-9a-fA-F]+",
            {"type": "integer", "format": "hex"},
            {"type": "integer", "format": "hex"},
            id="explicit_integer_schema",
        ),
    ],
)
def test_openapi_emits_custom_path_converter_schemas(
    converter_name: str,
    regex: str,
    openapi_schema: dict[str, Any] | None,
    expected_schema: dict[str, Any],
) -> None:
    """OpenAPI parameter schemas include pattern and custom openapi_schema for registered custom path converters."""

    @get(f"/resources/{{item_id:{converter_name}}}")
    def read_resource(
        item_id: Annotated[Any, PathParameter(description="Custom path identifier")],
    ) -> MyItem:
        _ = item_id
        return MyItem(id=1, name="ok")

    app = Vertebra(openapi_config=OpenAPIConfig(title="Custom Converter API"))
    app.register_param_type(
        converter_name,
        lambda raw: raw,
        regex=regex,
        openapi_schema=openapi_schema,
    )
    app.register(read_resource)

    for spec in (
        app.plugins.get(OpenAPIPlugin).builder.build(),
        OpenAPISpecBuilder.from_app(app).build(),
    ):
        op = spec["paths"][f"/resources/{{item_id:{converter_name}}}"]["get"]
        params = _params_by_key(op)
        param_obj = params[("path", "item_id")]
        assert param_obj["required"] is True
        assert param_obj["description"] == "Custom path identifier"
        assert param_obj["schema"] == expected_schema


def test_openapi_mounted_prefix_resolves_custom_path_converter_schema() -> None:
    """Mounted sub-apps inherit custom path converter OpenAPI schemas for parameterized mount prefixes."""

    @get("/items")
    def list_items() -> list[MyItem]:
        return []

    child = Vertebra(route_handlers=[list_items])
    root = Vertebra(openapi_config=OpenAPIConfig(title="Mounted Custom Converter API"))
    root.register_param_type(
        "ulid",
        str,
        regex=r"[0-9A-HJKMNP-TV-Z]{26}",
        openapi_schema={"type": "string", "format": "ulid"},
    )
    root.mount("/tenants/{tenant_id:ulid}", child)

    for spec in (
        root.plugins.get(OpenAPIPlugin).builder.build(),
        OpenAPISpecBuilder.from_app(root).build(),
    ):
        op = spec["paths"]["/tenants/{tenant_id:ulid}/items"]["get"]
        params = _params_by_key(op)
        assert params[("path", "tenant_id")]["schema"] == {
            "type": "string",
            "format": "ulid",
            "pattern": r"[0-9A-HJKMNP-TV-Z]{26}",
        }


class _BareAuditContext:
    """Custom service resolved through bare type-keyed DI."""

    def __init__(self, tenant: str, page: int, session_id: str | None) -> None:
        self.tenant = tenant
        self.page = page
        self.session_id = session_id


class _BareFilterHandle:
    """Custom service resolved through a uniquely typed named DI provider."""

    def __init__(self, tag: str) -> None:
        self.tag = tag


def test_openapi_bare_di_emits_transitive_params_without_bogus_request_body() -> None:
    """Bare DI parameters contribute transitive query/header/cookie params without generating bogus requestBody."""

    def provide_audit(
        x_tenant: Annotated[str, HeaderParameter("X-Tenant-Id", description="Tenant header")],
        page: Annotated[int, QueryParameter(ge=1, description="Audit page")] = 1,
        sid: Annotated[str | None, CookieParameter("audit_sid", description="Audit session cookie")] = None,
    ) -> _BareAuditContext:
        return _BareAuditContext(tenant=x_tenant, page=page, session_id=sid)

    def provide_filter(
        tag: Annotated[str, QueryParameter(min_length=1, description="Filter tag")] = "all",
    ) -> _BareFilterHandle:
        return _BareFilterHandle(tag=tag)

    @get("/bare-audit")
    def read_audit(audit: _BareAuditContext, filt: _BareFilterHandle) -> MyItem:
        _ = (audit, filt)
        return MyItem(id=1, name="audit")

    @post("/bare-audit")
    def write_audit(audit: _BareAuditContext, filt: _BareFilterHandle, payload: MyItem) -> MyItem:
        _ = (audit, filt)
        return payload

    app = Vertebra(
        route_handlers=[read_audit, write_audit],
        dependencies={
            _BareAuditContext: Provider(provide_audit, key=_BareAuditContext, scope="request", sync_to_thread=False),
            "named_filter": Provider(provide_filter, key="named_filter", scope="request", sync_to_thread=False),
        },
        openapi_config=OpenAPIConfig(title="Bare DI OpenAPI"),
    )

    for spec in (
        app.plugins.get(OpenAPIPlugin).builder.build(),
        OpenAPISpecBuilder.from_app(app).build(),
    ):
        get_op = spec["paths"]["/bare-audit"]["get"]
        assert "requestBody" not in get_op
        get_params = _params_by_key(get_op)
        assert get_params[("header", "x-tenant-id")]["required"] is True
        assert get_params[("header", "x-tenant-id")]["description"] == "Tenant header"
        assert get_params[("query", "page")]["schema"] == {"type": "integer", "minimum": 1, "default": 1}
        assert get_params[("cookie", "audit_sid")]["description"] == "Audit session cookie"
        assert get_params[("query", "tag")]["description"] == "Filter tag"

        post_op = spec["paths"]["/bare-audit"]["post"]
        assert post_op["requestBody"]["content"]["application/json"]["schema"] == {
            "$ref": "#/components/schemas/MyItem"
        }
        post_params = _params_by_key(post_op)
        assert ("header", "x-tenant-id") in post_params
        assert ("query", "page") in post_params
        assert ("cookie", "audit_sid") in post_params
        assert ("query", "tag") in post_params

        schemas = spec.get("components", {}).get("schemas", {})
        assert "_BareAuditContext" not in schemas
        assert "_BareFilterHandle" not in schemas
