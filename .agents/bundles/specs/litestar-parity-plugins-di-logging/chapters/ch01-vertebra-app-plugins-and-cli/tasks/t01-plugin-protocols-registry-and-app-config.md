---
type: Task
id: "ch01-vertebra-app-plugins-and-cli:t01"
chapter_id: ch01-vertebra-app-plugins-and-cli
title: "Core Plugin Protocols, PluginRegistry, MsgspecDIPlugin, and AppConfig"
description: "Create src/py/vertebra/framework/_plugins.py and _config.py implementing all six Litestar-parity plugin protocols, PluginRegistry, MsgspecDIPlugin, and mutable AppConfig."
worksheet_format: full
status: draft
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/framework/_app.py:38-96"
  - "src/py/vertebra/cli/plugin_registry.py:61-85"
  - "src/py/vertebra/typing.py:1-60"
  - "src/py/vertebra/utils/serializers/_schema.py:72-89"
files:
  - src/py/vertebra/framework/_plugins.py
  - src/py/vertebra/framework/_config.py
tests:
  - src/py/tests/unit/framework/test_plugins.py
estimated_loc: 230
plan_revision: 2
plan_commit: a62dae6
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-11-30T17:02:00Z"
updated_at: "2026-11-30T17:35:00Z"
sources:
  - id: research-dossier
    resource: .agents/bundles/research/litestar_parity_plugins_di_logging_20261130.md
    title: "Litestar Parity Research Dossier"
  - id: vtb-app
    resource: src/py/vertebra/framework/_app.py::CrossOriginIsolationPolicy
    title: "CrossOriginIsolationPolicy definition"
tags:
  - plugins
  - config
  - framework
commit: 713518f2
---

# t01: Core Plugin Protocols, PluginRegistry, MsgspecDIPlugin, and AppConfig

## Objective & Scope Boundary

Create the foundational plugin and pre-freeze configuration modules (`_plugins.py` and `_config.py`). Every downstream container, built-in plugin, and CLI command shares one set of runtime-checkable plugin protocols, `PluginRegistry`, `MsgspecDIPlugin`, and mutable `AppConfig`.

Out of scope: modifying `_app.py`, `__init__.py`, or `cli/plugin_registry.py` (handled in `t02` and `t11`).

## Bounded Read Manifest

- `src/py/vertebra/framework/_app.py:38-96` (`CrossOriginIsolationMode`, `CrossOriginIsolationPolicy`, `_isolation_path`, `_path_in_scope`)
- `src/py/vertebra/cli/plugin_registry.py:61-85` (existing `CLIPluginProtocol` and `CLIPlugin` signatures)
- `src/py/vertebra/typing.py:1-60` (`Empty`, `LifecycleHook`)
- `src/py/vertebra/utils/serializers/_schema.py:72-89` (`schema_components` helper)

## Symbol & Signature Contracts

### `src/py/vertebra/framework/_config.py`

- Move `CrossOriginIsolationMode`, `CrossOriginIsolationPolicy`, `_isolation_path`, and `_path_in_scope` here. Keep exact validation logic so `_app.py` re-exports them in `t02` without circular imports.
- `class AppConfig(msgspec.Struct, kw_only=True)` (mutable, non-frozen) with consumed fields only:
  - `route_handlers: list[Any] = msgspec.field(default_factory=list)`
  - `dependencies: dict[Any, Any] = msgspec.field(default_factory=dict)`
  - `dependency_scopes: tuple[str, ...] = ("app", "request", "handler")`
  - `guards: list[Callable[..., Any]] = msgspec.field(default_factory=list)`
  - `exception_handlers: dict[int | type[Exception], Callable[..., Any]] = msgspec.field(default_factory=dict)`
  - `after_exception: list[Callable[..., Any]] = msgspec.field(default_factory=list)`
  - `before_send: list[Callable[..., Any]] = msgspec.field(default_factory=list)`
  - `on_startup: list[LifecycleHook] = msgspec.field(default_factory=list)`
  - `on_shutdown: list[LifecycleHook] = msgspec.field(default_factory=list)`
  - `plugins: list[Any] = msgspec.field(default_factory=list)`
  - `state: dict[str, Any] = msgspec.field(default_factory=dict)`
  - `stores: dict[str, Any] = msgspec.field(default_factory=dict)`
  - `openapi_config: Any = None`
  - `type_encoders: dict[Any, Callable[[Any], Any]] = msgspec.field(default_factory=dict)`
  - `debug: bool = False`
  - `cross_origin_isolation: CrossOriginIsolationMode | CrossOriginIsolationPolicy = "off"`
  - `tags: list[str] = msgspec.field(default_factory=list)`
  - `on_app_init: list[Callable[[AppConfig], AppConfig]] = msgspec.field(default_factory=list)`
  - `discovery_documents: list[Any] = msgspec.field(default_factory=list)` (declarative `DiscoveryDocument` instances published by `Vertebra.__init__`)
  - `on_app_ready: list[Callable[[Any], None]] = msgspec.field(default_factory=list)` (post-freeze hooks called with the live `Vertebra` instance after route registration)

### `src/py/vertebra/framework/_plugins.py`

- `class FieldDefinition(msgspec.Struct, frozen=True, gc=False, kw_only=True)`: `annotation: Any`, `name: str = ""`, `default: Any = Empty`, `metadata: tuple[Any, ...] = ()`, `origin: Any = None`, `args: tuple[Any, ...] = ()`. Provide `@classmethod def from_annotation(cls, annotation: Any, *, name: str = "", default: Any = Empty) -> FieldDefinition` resolving `typing.Annotated` origin and metadata.
- Six `@runtime_checkable` protocols and base classes:
  - `InitPluginProtocol(Protocol)`: `on_app_init(self, app_config: AppConfig) -> AppConfig`
  - `InitPlugin(InitPluginProtocol)`: `__slots__ = ()`, default `on_app_init` returns `app_config`
  - `CLIPluginProtocol(Protocol)`: `on_cli_init(self, cli: click.Group) -> None`
  - `CLIPlugin(CLIPluginProtocol)`: `__slots__ = ()`, default `on_cli_init` no-op and `@contextlib.contextmanager def server_lifespan(self, app: Any) -> Iterator[None]: yield`
  - `ReceiveRoutePlugin(Protocol)`: `receive_route(self, route: Route) -> None`
  - `SerializationPlugin(Protocol)`: `supports_type(self, field_definition: Any) -> bool` and `create_dto_for_type(self, field_definition: Any) -> Any`
  - `DIPlugin(Protocol)`: `has_typed_init(self, type_: Any) -> bool` and `get_typed_init(self, type_: Any) -> tuple[inspect.Signature, dict[str, Any]]`
  - `OpenAPISchemaPlugin(Protocol)`: `is_plugin_supported_field(self, field_definition: Any) -> bool` and `to_openapi_schema(self, field_definition: Any, schema_creator: Any = None) -> dict[str, Any]`
  - `type PluginProtocol = InitPluginProtocol | CLIPluginProtocol | ReceiveRoutePlugin | SerializationPlugin | DIPlugin | OpenAPISchemaPlugin`
- `class PluginRegistry`:
  - `__init__(self, plugins: Sequence[Any] = ()) -> None`
  - Properties returning immutable tuples: `.plugins`, `.init`, `.cli`, `.receive_route`, `.serialization`, `.di`, `.openapi`
  - `get[P](self, plugin: type[P] | str) -> P` (matches exact class, subclass `isinstance`, class `__name__`, or `f"{module}.{qualname}"`; raises `KeyError` when missing)
  - `__contains__(self, item: Any) -> bool`, `__iter__(self) -> Iterator[Any]`, `__len__(self) -> int`, `__bool__(self) -> bool`, `__getitem__(self, index: int) -> Any`
- `class MsgspecDIPlugin(DIPlugin, OpenAPISchemaPlugin, SerializationPlugin)`:
  - `has_typed_init(type_)` returns `True` for `msgspec.Struct` subclasses.
  - `get_typed_init(type_)` inspects `msgspec.structs.fields(type_)` and `typing.get_type_hints(type_, include_extras=True)`. It maps `msgspec.NODEFAULT` to `inspect.Parameter.empty` and marks keyword-only struct fields accurately.
  - `is_plugin_supported_field(field_definition)` and `supports_type(field_definition)` unwrap `FieldDefinition.annotation` or accept a raw type directly.
  - `to_openapi_schema(field_definition, schema_creator=None)` builds the JSON schema via `vertebra.utils.serializers.schema_components` and returns the schema dictionary for the struct.
  - `create_dto_for_type(field_definition)` returns the unwrapped `msgspec.Struct` class.
- Keep both modules free of function-scoped `import` statements outside `__getattr__` to satisfy `src/py/tests/unit/framework/test_typing.py::test_chapter_modules_have_no_disallowed_function_scoped_imports`.

## Edge Cases & Error Semantics

- Duplicate plugin instances passed to `PluginRegistry` (same object `id`) are deduplicated while preserving first-seen registration order.
- A single plugin implementing multiple protocols (for example `InitPlugin`, `ReceiveRoutePlugin`, and `CLIPlugin`) appears in every matching protocol bucket.
- `PluginRegistry.get(UnknownPlugin)` and `PluginRegistry.get("MissingPlugin")` raise `KeyError` with a descriptive message.
- `MsgspecDIPlugin.has_typed_init(non_type_instance)` returns `False` without raising `TypeError`.
- `MsgspecDIPlugin.get_typed_init(non_struct)` raises `TypeError`.
- `MsgspecDIPlugin.get_typed_init` sets `default_factory` fields to `msgspec.UNSET` or `Empty` (not `inspect.Parameter.empty`) and marks `kw_only=True` fields as `KEYWORD_ONLY`.
- `AppConfig` mutable collections (`route_handlers`, `dependencies`, `plugins`, `state`, `stores`, `discovery_documents`, `on_app_ready`) use `default_factory` so separate `AppConfig()` instances never share state.

## Public-Seam Test Blueprint

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Protocol runtime checks | Custom classes implementing each of the 6 protocols (via inheritance or duck-typing) | `isinstance` matches exact protocol(s) |
| Multi-protocol bucketing | Plugin implementing `InitPlugin`, `ReceiveRoutePlugin`, `CLIPlugin` | Appears in `.init`, `.receive_route`, `.cli` and `.plugins` once |
| Registry lookup by type, subclass, short name, qualname | `registry.get(MyPlugin)`, `registry.get(BasePlugin)`, `registry.get("MyPlugin")` | Returns registered instance; missing raises `KeyError` |
| Duplicate instance dedup | `PluginRegistry([p, p])` | `len(registry) == 1` |
| `MsgspecDIPlugin` signature inspection | `msgspec.Struct` with required, default, `default_factory`, and `kw_only` fields | Exact `inspect.Signature` parameters and resolved type hints dict |
| `MsgspecDIPlugin` OpenAPI & serialization | `FieldDefinition.from_annotation(MyStruct)` and raw `MyStruct` | Valid schema dict from `to_openapi_schema`; `create_dto_for_type` returns `MyStruct` |
| `AppConfig` isolation | Two `AppConfig()` instances mutating `.plugins`, `.dependencies`, `.state`, `.on_app_ready` | Zero shared mutable state |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_plugins.py -q
uv run --no-sync ruff check src/py/vertebra/framework/_plugins.py src/py/vertebra/framework/_config.py src/py/tests/unit/framework/test_plugins.py
uv run --no-sync mypy src/py/vertebra/framework/_plugins.py src/py/vertebra/framework/_config.py
uv run --no-sync pyright src/py/vertebra/framework/_plugins.py src/py/vertebra/framework/_config.py
```

## Acceptance Criteria

- All six plugin protocols, `PluginRegistry`, `MsgspecDIPlugin`, `FieldDefinition`, and `AppConfig` pass unit tests, Ruff, Mypy, and Pyright with zero warnings.
- Zero inline `#` comments and zero function-scoped runtime `import` statements; PEP 585/604/695 typing and Google-style docstrings used throughout.

## Notes & Discoveries

- `click` is imported under `TYPE_CHECKING` only inside `_plugins.py` so importing `vertebra.framework._plugins` never incurs Click import overhead at runtime.
- `msgspec.structs.FieldInfo` and `StructConfig` do not expose a `kw_only` attribute; `MsgspecDIPlugin.get_typed_init` resolves per-parameter `POSITIONAL_OR_KEYWORD` vs `KEYWORD_ONLY` kinds directly from `inspect.signature(type_).parameters` so mixed positional base + `kw_only=True` subclass structs work accurately.
- Full repo-wide `make lint` was not run because it invokes auto-fixing across unrelated TS/Rust/Python files outside owned scope and `uv` requires `UV_CACHE_DIR=/tmp/uv-cache` under the read-only sandbox cache; targeted `ruff check`, `ruff format --check`, `mypy`, `pyright`, and `pytest` all passed on all owned files and tests.
