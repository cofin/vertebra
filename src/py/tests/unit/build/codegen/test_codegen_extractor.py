"""Tests for route-driven type extraction and metadata collection."""

import datetime
import decimal
import enum
import uuid
from dataclasses import dataclass, field
from typing import Annotated, Any

import msgspec

from vertebra import Vertebra, get
from vertebra.build.codegen._extractor import TypeExtractor
from vertebra.build.codegen._ir import AnnotatedType, ArrayType, LiteralType, ObjectType, PrimitiveType, UnionType
from vertebra.build.codegen._json_schema import resolve_parameter_node
from vertebra.build.codegen.metadata import RouteCollector


class Color(enum.Enum):
    """String-valued enum for format extraction tests."""

    RED = "red"
    BLUE = "blue"


class Priority(enum.IntEnum):
    """Integer-valued enum for format extraction tests."""

    LOW = 1
    HIGH = 2


class Address(msgspec.Struct):
    street: str


class User(msgspec.Struct):
    id: int
    address: Address
    name: str = "anon"


class SimpleUser(msgspec.Struct):
    id: int
    name: str


@dataclass
class Product:
    sku: str
    price: float
    tags: list[str] = field(default_factory=list)


def test_from_hint_primitives_and_collections() -> None:
    extractor = TypeExtractor()

    assert extractor.from_hint(int) == PrimitiveType("number", format="integer")
    assert extractor.from_hint(str) == PrimitiveType("string")
    assert extractor.from_hint(bool) == PrimitiveType("boolean")
    assert extractor.from_hint(list[int]) == ArrayType(PrimitiveType("number", format="integer"))
    assert extractor.from_hint(float) == PrimitiveType("number")

    maybe = extractor.from_hint(int | None)
    assert isinstance(maybe, UnionType)


def test_from_hint_carries_msgspec_string_formats_and_enum_values() -> None:
    """Types msgspec encodes as strings carry their format, and enums become literal unions of their values."""
    extractor = TypeExtractor()

    assert extractor.from_hint(uuid.UUID) == PrimitiveType("string", format="uuid")
    assert extractor.from_hint(datetime.datetime) == PrimitiveType("string", format="date-time")
    assert extractor.from_hint(datetime.date) == PrimitiveType("string", format="date")
    assert extractor.from_hint(datetime.time) == PrimitiveType("string", format="time")
    assert extractor.from_hint(datetime.timedelta) == PrimitiveType("string", format="duration")
    assert extractor.from_hint(decimal.Decimal) == PrimitiveType("string", format="decimal")
    assert extractor.from_hint(Color) == UnionType((LiteralType("red"), LiteralType("blue")))
    assert extractor.from_hint(Priority) == UnionType((LiteralType(1), LiteralType(2)))


def test_extract_marks_parameters_with_defaults_optional() -> None:
    """A handler parameter with a default resolves as not required; one without stays required."""

    def handler(user_id: int, verbose: bool = False) -> None:
        raise NotImplementedError

    params, _ = TypeExtractor().extract(handler)

    assert resolve_parameter_node("user_id", params["user_id"]).required
    verbose = resolve_parameter_node("verbose", params["verbose"])
    assert not verbose.required
    assert verbose.base_type == PrimitiveType("boolean")


def test_from_hint_preserves_annotated_metadata() -> None:
    extractor = TypeExtractor()

    annotated = extractor.from_hint(Annotated[int, "min=1"])
    assert isinstance(annotated, AnnotatedType)


def test_extract_msgspec_struct_runtime_model() -> None:
    user = TypeExtractor().from_hint(User)

    assert isinstance(user, ObjectType)
    assert user.name == "User"
    assert user.fields["id"] == PrimitiveType("number", format="integer")
    assert isinstance(user.fields["address"], ObjectType)
    assert "name" in user.optional_fields


def test_extract_dataclass_runtime_model() -> None:
    product = TypeExtractor().from_hint(Product)

    assert isinstance(product, ObjectType)
    assert product.name == "Product"
    assert product.fields["sku"] == PrimitiveType("string")
    assert product.fields["price"] == PrimitiveType("number")
    assert "tags" in product.optional_fields


def test_collect_routes_from_app() -> None:
    app = Vertebra()

    @app.get("/users/{user_id}")
    def get_user(user_id: int) -> SimpleUser:
        return SimpleUser(id=user_id, name="Ada")

    metadata = RouteCollector().collect(app)

    assert len(metadata) == 1
    route = metadata[0]
    assert route.operation_id == "get.users.by_user_id"
    assert route.params["user_id"] == PrimitiveType("number", format="integer")
    assert route.path == "/users/{user_id}"
    assert route.method == "GET"
    assert isinstance(route.return_type, ObjectType)


def test_collect_routes_from_vertebra_route_handlers() -> None:
    """Verify RouteCollector extracts identical metadata from Vertebra(route_handlers=[...])."""

    @get("/users/{user_id}")
    def get_user(user_id: int) -> SimpleUser:
        return SimpleUser(id=user_id, name="Ada")

    app = Vertebra(route_handlers=[get_user])
    metadata = RouteCollector().collect(app)

    assert len(metadata) == 1
    route = metadata[0]
    assert route.operation_id == "get.users.by_user_id"
    assert route.params["user_id"] == PrimitiveType("number", format="integer")
    assert route.path == "/users/{user_id}"
    assert route.method == "GET"
    assert isinstance(route.return_type, ObjectType)


def test_collect_routes_uses_unknown_for_unannotated_values() -> None:
    app = Vertebra()

    def submit(payload: Any, count: int) -> str:
        return f"{payload}:{count}"

    submit.__annotations__.pop("payload", None)
    app.post("/submit")(submit)

    route = RouteCollector().collect(app)[0]

    assert route.params["count"] == PrimitiveType("number", format="integer")
    assert route.params["payload"].to_typescript() == "unknown"


_FACTORY_RUNS: list[int] = []


def _boom_factory() -> list[str]:
    _FACTORY_RUNS.append(1)
    return ["ran"]


class _RenamedRecursive(msgspec.Struct, rename="camel", forbid_unknown_fields=True):
    item_id: int = msgspec.field(name="itemID")
    enabled: bool = False
    retries: int = 0
    note: str | None = None
    items: list[str] = msgspec.field(default_factory=_boom_factory)
    child: "_RenamedRecursive | None" = None


def test_extractor_preserves_origin_wire_aliases_literal_defaults_and_skips_factories() -> None:
    """TypeExtractor records origin, wire aliases, literal defaults (null/false/0), and never runs factories."""
    from collections.abc import Mapping, Sequence
    from typing import ClassVar, NotRequired, Required, TypedDict, TypeVar

    from vertebra.build.codegen._ir import ArrayType, GenericType, NamedTypeRef

    class _WithClassVar(msgspec.Struct):
        tag: ClassVar[str] = "skip"
        value: int = 0

    class ConfigTD(TypedDict):
        req_key: Required[str]
        opt_key: NotRequired[int]

    BoundedT = TypeVar("BoundedT", bound=int)

    _FACTORY_RUNS.clear()
    extractor = TypeExtractor()
    node = extractor.from_hint(_RenamedRecursive)
    assert _FACTORY_RUNS == []
    assert isinstance(node, ObjectType)
    assert node.closed is True
    assert node.origin is not None and node.origin.endswith("_RenamedRecursive")
    assert "itemID" in node.fields
    assert node.defaults == {"enabled": False, "retries": 0, "note": None, "child": None}
    assert node.optional_fields == {"enabled", "retries", "note", "items", "child"}
    assert "items" not in node.defaults

    child_union = node.fields["child"]
    assert any(isinstance(v, NamedTypeRef) and v.origin == node.origin for v in child_union.iter_children())

    cv_node = extractor.from_hint(_WithClassVar)
    assert isinstance(cv_node, ObjectType)
    assert "tag" not in cv_node.fields
    assert cv_node.defaults == {"value": 0}

    td_node = extractor.from_hint(ConfigTD)
    assert isinstance(td_node, ObjectType)
    assert td_node.optional_fields == {"opt_key"}
    assert "req_key" not in td_node.optional_fields

    assert isinstance(extractor.from_hint(Sequence[str]), ArrayType)
    assert isinstance(extractor.from_hint(frozenset[int]), GenericType)
    assert extractor.from_hint(frozenset[int]).to_typescript() == "Set<number>"
    assert extractor.from_hint(Mapping[str, bool]).to_typescript() == "Record<string, boolean>"
    assert extractor.from_hint(BoundedT) == PrimitiveType("number", format="integer")
