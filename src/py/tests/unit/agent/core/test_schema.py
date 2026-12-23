"""Unit tests for agent core schema builder, digest cache, and tool descriptors."""

import dataclasses
import inspect
from typing import Annotated, Any, Literal, TypedDict

import msgspec
import pytest

import vertebra.agent.core.schema as schema_mod
from vertebra.agent.core.context import (
    AgentContext,
    CallerIdentity,
)
from vertebra.agent.core.schema import (
    SchemaBuilder,
    Tool,
    ToolAnnotations,
    ToolArgumentError,
    ToolCall,
    ToolSpec,
    execute_tool_calls,
    tool,
    validate_tool_descriptions,
)
from vertebra.utils.module_loader import import_optional

_vertebra = import_optional("vertebra._vertebra")


class UserRecord(msgspec.Struct, frozen=True, gc=False):
    name: str
    age: int


@dataclasses.dataclass
class Location:
    city: str
    zip_code: str


class MetadataDict(TypedDict):
    tag: str
    active: bool


async def test_schema_builder_and_tool_descriptor_validation() -> None:
    """Test SchemaBuilder, @tool decorator, DI stripping, and execution."""
    builder = SchemaBuilder()

    def sample_func(
        query: str,
        user: UserRecord,
        location: Location,
        meta: MetadataDict,
        count: Annotated[int, msgspec.Meta(ge=1)],
        status: Literal["open", "closed"],
        context: AgentContext,
    ) -> str:
        return f"{query}:{user.name}:{location.city}:{count}:{context.identity.tenant_id}"

    schema = builder.build_callable_schema(sample_func)
    assert schema["type"] == "object"
    assert "query" in schema["properties"]
    assert "user" in schema["properties"]
    assert "location" in schema["properties"]
    assert "meta" in schema["properties"]
    assert "count" in schema["properties"]
    assert "status" in schema["properties"]
    assert "context" not in schema["properties"]
    assert "$defs" in schema
    assert "UserRecord" in schema["$defs"]
    assert "Location" in schema["$defs"]

    decorated = tool(name="sample")(sample_func)
    ctx = AgentContext(identity=CallerIdentity(tenant_id="corp-test"))

    result = await decorated.invoke(
        {
            "query": "find",
            "user": {"name": "Alice", "age": 30},
            "location": {"city": "Zurich", "zip_code": "8001"},
            "meta": {"tag": "prod", "active": True},
            "count": 5,
            "status": "open",
        },
        context=ctx,
    )
    assert result == "find:Alice:Zurich:5:corp-test"

    with pytest.raises(ToolArgumentError):
        await decorated.invoke(
            {
                "query": "find",
                "user": {"name": "Alice", "age": 30},
                "location": {"city": "Zurich", "zip_code": "8001"},
                "meta": {"tag": "prod", "active": True},
                "count": "not-an-int",
                "status": "open",
            },
            context=ctx,
        )

    class CalculatorController:
        @tool(name="add")
        def add(self, a: int, b: int) -> int:
            return a + b

    calc = CalculatorController()
    calc_tool = calc.add
    bound_res = await calc_tool.invoke({"a": 10, "b": 25})
    assert bound_res == 35

    calls = [
        ToolCall(
            id="c1",
            name="sample",
            arguments={
                "query": "find",
                "user": {"name": "Bob", "age": 25},
                "location": {"city": "Bern", "zip_code": "3000"},
                "meta": {"tag": "test", "active": False},
                "count": 2,
                "status": "closed",
            },
        ),
        ToolCall(id="c2", name="unknown", arguments={}),
    ]
    tool_results = await execute_tool_calls({"sample": decorated}, calls, context=ctx)
    assert len(tool_results) == 2
    assert not tool_results[0].is_error
    assert tool_results[0].output == "find:Bob:Bern:2:corp-test"
    assert tool_results[1].is_error


_DIGEST_CACHE_TYPES = [
    pytest.param(schema_mod._FallbackSchemaDigestCache, id="python"),
    pytest.param(
        getattr(_vertebra, "SchemaDigestCache", None),
        id="native",
        marks=pytest.mark.skipif(_vertebra is None, reason="native extension is not built"),
    ),
]

_DIGEST_ENTRIES: tuple[tuple[str, bytes], ...] = (
    ("tool:search", b'{"properties":{"q":{"type":"string"}}}'),
    ("tool:calc", b'{"type":"object"}'),
    ("skill:résumé", b"[]"),
)


@pytest.mark.parametrize("cache_type", _DIGEST_CACHE_TYPES)
def test_schema_digest_cache_combined_etag_tracks_entries(cache_type: Any) -> None:
    """The combined ETag depends on the current entries and not on the order they arrived in."""
    assert cache_type().combined_etag() == '"W/0000000000000000"'

    forward = cache_type()
    for key, payload in _DIGEST_ENTRIES:
        forward.put(key, payload)
    backward = cache_type()
    for key, payload in reversed(_DIGEST_ENTRIES):
        backward.put(key, payload)
    baseline = forward.combined_etag()
    assert baseline == backward.combined_etag()
    assert baseline != '"W/0000000000000000"'

    key, payload = _DIGEST_ENTRIES[1]
    forward.put(key, payload)
    assert forward.combined_etag() == baseline
    forward.put(key, b'{"type":"array"}')
    assert forward.combined_etag() != baseline
    assert forward.get_bytes(key) == b'{"type":"array"}'
    forward.put(key, payload)
    assert forward.combined_etag() == baseline


@pytest.mark.skipif(_vertebra is None, reason="native extension is not built")
def test_schema_digest_cache_native_and_python_digests_match() -> None:
    """The native cache and the Python cache return the same entry and combined digests."""
    assert _vertebra is not None
    native = _vertebra.SchemaDigestCache()
    python = schema_mod._FallbackSchemaDigestCache()
    for key, payload in _DIGEST_ENTRIES:
        assert native.put(key, payload) == python.put(key, payload)
        assert native.combined_etag() == python.combined_etag()
    assert native.put("tool:calc", b"{}") == python.put("tool:calc", b"{}")
    assert native.combined_etag() == python.combined_etag()


async def test_toolspec_and_msgspec_schema_components() -> None:
    """Verify ToolSpec, ToolAnnotations, and msgspec.defstruct/schema_components derivation."""

    def search_catalog(
        query: Annotated[str, msgspec.Meta(min_length=2, max_length=64, description="Search query")],
        limit: Annotated[int, msgspec.Meta(ge=1, le=50)] = 10,
        ctx: AgentContext | None = None,
    ) -> UserRecord:
        """Search user catalog by query."""
        _ = ctx
        return UserRecord(name=query, age=limit)

    search_catalog.__annotations__ = {
        "query": 'Annotated[str, msgspec.Meta(min_length=2, max_length=64, description="Search query")]',
        "limit": "Annotated[int, msgspec.Meta(ge=1, le=50)]",
        "ctx": "AgentContext | None",
        "return": "UserRecord",
    }

    default_tool = Tool(search_catalog, title="Catalog Search")
    spec = default_tool.spec
    assert isinstance(spec, ToolSpec)
    assert spec.name == "search_catalog"
    assert spec.title == "Catalog Search"
    assert spec.description == "Search user catalog by query."
    assert spec.exposure == frozenset({"mcp", "a2a"})
    assert "webmcp" not in spec.exposure
    assert spec.requires_confirmation is False
    assert isinstance(spec.annotations, ToolAnnotations)
    assert spec.annotations.consequential is False
    assert "ctx" not in spec.input_schema["properties"]
    assert spec.input_schema["properties"]["query"]["minLength"] == 2
    assert spec.input_schema["properties"]["query"]["maxLength"] == 64
    assert spec.input_schema["properties"]["query"]["description"] == "Search query"
    assert spec.input_schema["properties"]["limit"]["minimum"] == 1
    assert spec.input_schema["properties"]["limit"]["maximum"] == 50
    assert spec.input_schema["properties"]["limit"]["default"] == 10
    assert spec.output_schema is not None
    assert spec.output_schema["type"] == "object"
    assert "name" in spec.output_schema["properties"]
    assert "age" in spec.output_schema["properties"]

    web_tool = Tool(
        search_catalog,
        name="web_search_catalog",
        webmcp=True,
        requires_confirmation=True,
        annotations={"read_only": True, "open_world": True},
    )
    assert web_tool.spec.exposure == frozenset({"mcp", "a2a", "webmcp"})
    assert web_tool.spec.annotations.read_only is True
    assert web_tool.spec.annotations.open_world is True
    assert web_tool.spec.annotations.consequential is True

    invoked = await default_tool.invoke({"query": "Ada", "limit": 36})
    assert invoked == UserRecord(name="Ada", age=36)

    with pytest.raises(ToolArgumentError) as err_short:
        await default_tool.invoke({"query": "A", "limit": 10})
    assert err_short.value.pointer == "/query"

    with pytest.raises(ToolArgumentError) as err_range:
        await default_tool.invoke({"query": "Ada", "limit": 99})
    assert err_range.value.pointer == "/limit"


class NestedTeam(msgspec.Struct, frozen=True, gc=False):
    lead: UserRecord
    members: tuple[UserRecord, ...] = ()


class NestedEnvelope(msgspec.Struct, frozen=True, gc=False):
    team: NestedTeam
    label: str = "primary"


def test_schema_builder_nested_structs_preserves_defs_via_serializer() -> None:
    """Verify SchemaBuilder delegates to serializers.schema_components and preserves nested #/$defs."""

    def dispatch_team(envelope: NestedEnvelope) -> NestedTeam:
        return envelope.team

    builder = SchemaBuilder()
    input_schema = builder.build_callable_schema(dispatch_team)
    assert input_schema["properties"]["envelope"]["$ref"] == "#/$defs/NestedEnvelope"
    assert "NestedEnvelope" in input_schema["$defs"]
    assert "NestedTeam" in input_schema["$defs"]
    assert "UserRecord" in input_schema["$defs"]
    assert input_schema["$defs"]["NestedTeam"]["properties"]["lead"]["$ref"] == "#/$defs/UserRecord"

    output_schema = builder.build_output_schema(dispatch_team)
    assert output_schema is not None
    assert output_schema["properties"]["lead"]["$ref"] == "#/$defs/UserRecord"
    assert "UserRecord" in output_schema["$defs"]


def test_tool_annotations_preserve_explicit_false_and_omit_unset_none() -> None:
    """ToolAnnotations defaults hints to None (omitted) and serializes explicit False values."""
    default = ToolAnnotations()
    assert default.read_only is None
    assert default.destructive is None
    assert default.idempotent is None
    assert default.open_world is None
    assert default.to_mcp_dict() == {}

    explicit = ToolAnnotations(read_only=True, destructive=False, idempotent=True, open_world=False)
    assert explicit.to_mcp_dict() == {
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": False,
    }

    parsed = ToolAnnotations.from_value({"destructiveHint": False, "openWorldHint": False})
    assert parsed.destructive is False
    assert parsed.open_world is False
    assert parsed.read_only is None
    assert parsed.to_mcp_dict() == {"destructiveHint": False, "openWorldHint": False}


def test_validate_tool_descriptions_walks_keywords_unescapes_pointers_and_dedups_cycles() -> None:
    """validate_tool_descriptions checks nested JSON Schema keywords with RFC 6901 unescaping and cycle dedup."""
    shared_leaf: dict[str, Any] = {"type": "string", "description": "x" * 301}
    cyclic_schema: dict[str, Any] = {
        "type": "object",
        "description": "s" * 751,
        "$defs": {
            "a/b~c": {
                "type": "object",
                "description": "d" * 751,
                "properties": {"loop": {"$ref": "#/$defs/a~1b~0c"}},
            }
        },
        "definitions": {"legacy": {"type": "string", "description": "l" * 751}},
        "properties": {
            "first": shared_leaf,
            "second": shared_leaf,
            "via_ref": {"$ref": "#/$defs/a~1b~0c"},
        },
        "patternProperties": {"^x-": {"type": "string", "description": "p" * 301}},
        "dependentSchemas": {"first": {"type": "object", "description": "e" * 751}},
        "items": {"type": "string", "description": "i" * 301},
        "prefixItems": [{"type": "string", "description": "r" * 301}],
        "additionalProperties": {"type": "string", "description": "a" * 301},
        "unevaluatedProperties": {"type": "string", "description": "u" * 301},
        "unevaluatedItems": {"type": "string", "description": "v" * 301},
        "contains": {"type": "string", "description": "c" * 301},
        "propertyNames": {"type": "string", "description": "n" * 301},
        "not": {"description": "o" * 751},
        "if": {"description": "f" * 751},
        "then": {"description": "t" * 751},
        "else": {"description": "z" * 751},
        "anyOf": [{"description": "y" * 751}],
        "oneOf": [{"description": "w" * 751}],
        "allOf": [{"description": "q" * 751}],
    }
    cyclic_schema["properties"]["self"] = cyclic_schema
    tool_dict = {
        "name": "oversized",
        "description": "t" * 1001,
        "inputSchema": cyclic_schema,
    }
    violations = validate_tool_descriptions([tool_dict])
    assert any("Tool 'oversized': description length 1001 exceeds limit 1000" in v for v in violations)
    assert any("inputSchema/patternProperties" in v for v in violations)
    assert any("inputSchema/dependentSchemas" in v for v in violations)
    assert any("inputSchema/prefixItems/0" in v for v in violations)
    assert any("inputSchema/unevaluatedItems" in v for v in violations)
    assert any("inputSchema/propertyNames" in v for v in violations)
    assert any("inputSchema/not" in v for v in violations)
    assert any("inputSchema/allOf/0" in v for v in violations)
    assert sum("inputSchema/properties/first" in v or "inputSchema/properties/second" in v for v in violations) == 1

    with pytest.raises(ValueError, match="exceeds limit"):
        validate_tool_descriptions([tool_dict], strict=True)

    assert validate_tool_descriptions([{"name": "ok", "description": "short", "inputSchema": {"type": "object"}}]) == []


async def test_tool_resolved_dependencies_separation_and_collision_rejection() -> None:
    """Trusted resolved_dependencies bind cleanly while colliding caller arguments fail fast."""

    def greet(name: str, db: Any, context: AgentContext) -> str:
        return f"{name}:{db}:{context.identity.user_id}"

    tool_obj = schema_mod.Tool(greet, name="greet", description="Greet with DI")
    ctx = AgentContext(CallerIdentity(user_id="alice"))
    result = await tool_obj.invoke({"name": "world"}, context=ctx, resolved_dependencies={"db": "pg"})
    assert result == "world:pg:alice"

    with pytest.raises(schema_mod.ToolArgumentError):
        await tool_obj.invoke({"name": "world", "db": "spoofed"}, context=ctx, resolved_dependencies={"db": "pg"})

    with pytest.raises(schema_mod.ToolArgumentError):
        await tool_obj.invoke({"name": "world", "context": ctx}, context=ctx, resolved_dependencies={"db": "pg"})


async def test_execute_tool_calls_sanitizes_unexpected_exceptions() -> None:
    """Unexpected exceptions from tools return generic text while preserving ToolArgumentError."""

    def boom(x: str) -> str:
        raise RuntimeError(f"secret internal path /etc/shadow {x}")

    tool_obj = schema_mod.Tool(boom, name="boom", description="Raises RuntimeError")
    call = schema_mod.ToolCall(id="c1", name="boom", arguments={"x": "tok"})
    results = await schema_mod.execute_tool_calls({"boom": tool_obj}, [call])
    assert len(results) == 1
    assert results[0].is_error is True
    assert results[0].error == "Tool execution failed"
    assert "/etc/shadow" not in (results[0].error or "")


async def test_tool_call_and_should_confirm_avoid_per_call_reflection(monkeypatch: pytest.MonkeyPatch) -> None:
    """Hot Tool.call and Tool.should_confirm invocations do not call inspect.signature per request."""

    def confirm_large(arguments: dict[str, Any], context: Any) -> bool:
        return int(arguments.get("count", 0)) > 5

    @tool(requires_confirmation=confirm_large)
    async def repeat(text: str, count: int = 1, ctx: AgentContext | None = None) -> str:
        return text * count

    sig_calls = 0
    real_signature = inspect.signature

    def counting_signature(obj: Any, *args: Any, **kwargs: Any) -> inspect.Signature:
        nonlocal sig_calls
        sig_calls += 1
        return real_signature(obj, *args, **kwargs)

    monkeypatch.setattr(inspect, "signature", counting_signature)

    agent_ctx = AgentContext()
    for _ in range(5):
        assert await repeat.should_confirm({"text": "a", "count": 2}, agent_ctx) is False
        assert await repeat.should_confirm({"text": "a", "count": 10}, agent_ctx) is True
        assert await repeat.call({"text": "x", "count": 3}, context=agent_ctx) == "xxx"
    assert sig_calls == 0


@pytest.mark.parametrize("task_support", ["forbidden", "optional", "required", None])
def test_tool_task_support_valid_and_descriptor_bound(task_support: Any) -> None:
    """ToolSpec, Tool, @tool, and bound Tool descriptors preserve valid task_support values."""
    spec = ToolSpec(name="compute", task_support=task_support)
    assert spec.task_support == task_support

    def compute(value: int) -> int:
        return value

    direct = Tool(compute, name="compute", task_support=task_support)
    assert direct.task_support == task_support
    assert direct.spec.task_support == task_support

    from_spec = Tool(compute, spec=ToolSpec(name="compute", task_support="forbidden"), task_support=task_support)
    expected_from_spec = "forbidden" if task_support is None else task_support
    assert from_spec.task_support == expected_from_spec
    assert from_spec.spec.task_support == expected_from_spec

    def meta_compute(value: int) -> int:
        return value

    meta_target: Any = meta_compute
    meta_target._mcp_tool_meta = {"task_support": task_support}
    from_meta = Tool(meta_compute, name="meta_compute")
    assert from_meta.task_support == task_support
    assert from_meta.spec.task_support == task_support

    class Worker:
        @tool(name="run", task_support=task_support)
        def run(self, value: int) -> int:
            return value

    assert Worker.run.task_support == task_support
    bound = Worker().run
    assert bound.task_support == task_support
    assert bound.spec.task_support == task_support


@pytest.mark.parametrize("invalid_value", ["always", "", "OPTIONAL"])
def test_tool_task_support_rejects_invalid_values(invalid_value: Any) -> None:
    """ToolSpec and Tool reject unsupported task_support strings with ValueError."""
    with pytest.raises(ValueError, match="task_support"):
        ToolSpec(name="compute", task_support=invalid_value)

    def compute(value: int) -> int:
        return value

    with pytest.raises(ValueError, match="task_support"):
        Tool(compute, name="compute", task_support=invalid_value)

    with pytest.raises(ValueError, match="task_support"):
        Tool(compute, spec=ToolSpec(name="compute"), task_support=invalid_value)
