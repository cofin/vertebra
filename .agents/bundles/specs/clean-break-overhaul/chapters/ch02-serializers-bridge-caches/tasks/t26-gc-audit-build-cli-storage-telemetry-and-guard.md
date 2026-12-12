---
type: Task
id: "ch02:t26"
chapter_id: ch02-serializers-bridge-caches
title: "Audit remaining build/cli/storage/telemetry/testing gc=False structs & add AST GC guard"
description: "Remove gc=False from the final 14 cyclic-capable class headers (including TypeNode, TelemetryConfig, and _CapturedDirectResult) and protobuf defstruct across build, cli, storage, telemetry, and testing, adopt is_struct_type in build/codegen/_extractor.py, and add a module-qualified allowlist AST regression test enforcing acyclic-only gc=False."
worksheet_format: compact
status: stable
state: completed
priority: medium
verification_strategy: static_validation
depends_on:
  - "ch02:t05"
  - "ch02:t06"
  - "ch02:t07"
  - "ch02:t11"
  - "ch02:t12"
  - "ch02:t13"
  - "ch02:t16"
  - "ch02:t18"
  - "ch02:t21"
  - "ch02:t22"
  - "ch02:t23"
  - "ch02:t24"
  - "ch02:t25"
read_set:
  - "src/py/vertebra/build/_assets.py:155-170"
  - "src/py/vertebra/build/codegen/_extractor.py:213-217"
  - "src/py/vertebra/build/codegen/_ir.py:28-120"
  - "src/py/vertebra/build/codegen/_json_schema.py:36-50"
  - "src/py/vertebra/build/codegen/_metadata.py:88-105"
  - "src/py/vertebra/build/codegen/procedures.py:86-112"
  - "src/py/vertebra/build/codegen/protobuf.py:145-162"
  - "src/py/vertebra/build/codegen/protobuf.py:458-502"
  - "src/py/vertebra/cli/_launch.py:226-242"
  - "src/py/vertebra/cli/plugin_registry.py:64-80"
  - "src/py/vertebra/storage/_config.py:494-510"
  - "src/py/vertebra/storage/_streaming.py:80-96"
  - "src/py/vertebra/telemetry/otel.py:108-126"
  - "src/py/vertebra/telemetry/plugin.py:53-79"
  - "src/py/vertebra/testing/_client.py:2412-2425"
files:
  - src/py/vertebra/build/_assets.py
  - src/py/vertebra/build/codegen/_extractor.py
  - src/py/vertebra/build/codegen/_ir.py
  - src/py/vertebra/build/codegen/_json_schema.py
  - src/py/vertebra/build/codegen/_metadata.py
  - src/py/vertebra/build/codegen/procedures.py
  - src/py/vertebra/build/codegen/protobuf.py
  - src/py/vertebra/cli/_launch.py
  - src/py/vertebra/cli/plugin_registry.py
  - src/py/vertebra/storage/_config.py
  - src/py/vertebra/storage/_streaming.py
  - src/py/vertebra/telemetry/otel.py
  - src/py/vertebra/telemetry/plugin.py
  - src/py/vertebra/testing/_client.py
tests:
  - src/py/tests/unit/test_typing.py
  - src/py/tests/unit/telemetry/test_otel.py
estimated_loc: 115
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 8a0d5302
sources:
  - id: build-protobuf
    resource: "repo:src/py/vertebra/build/codegen/protobuf.py::ProtoSpec"
    title: "Protobuf schema codegen and dynamic defstruct builder"
  - id: telemetry-otel
    resource: "repo:src/py/vertebra/telemetry/otel.py::SpanData"
    title: "OpenTelemetry span data struct"
tags:
  - gc-safety
  - msgspec
  - static-validation
  - telemetry
completed_at: 2026-12-12T21:53:18Z
blocked_reason: null
---

## Objective & Scope Boundary

Complete the repo-wide `#344` `gc=False` audit across `build/`, `cli/`, `storage/`, `telemetry/`, and `testing/` (14 explicit cyclic-capable class headers including `TypeNode`, `TelemetryConfig`, and `_CapturedDirectResult`, plus dynamic `protobuf.py` codegen) and adopt `msgspec.inspect.is_struct_type` in `src/py/vertebra/build/codegen/_extractor.py` (`#345`)[^build-protobuf][^telemetry-otel]. Add a module-qualified allowlist AST regression test in `src/py/tests/unit/test_typing.py` enforcing that every remaining explicit or inherited `gc=False` `msgspec.Struct` in `src/py/vertebra/` is non-generic, frozen, and transitively composed only of verified acyclic types.

Out of scope: documentation updates (`ch08-annotations-docs-verification`).

## Bounded Read Manifest

Read only the targeted class headers, `defstruct`/codegen lines, and `issubclass` lines listed in `read_set`.

## Contracts & Edge Cases

1. **Remove `gc=False` from the final 14 explicit cyclic-capable class headers & protobuf codegen (`#344`)**:
   - `src/py/vertebra/build/_assets.py:158` (`AssetManifest`), `src/py/vertebra/build/codegen/_ir.py:29` (`TypeNode` base class — removing `gc=False` flips all 6 cyclic subclasses `ObjectType`, `UnionType`, `LiteralType`, `GenericType`, `TupleType`, and `AnnotatedType` to `gc=True`), `src/py/vertebra/build/codegen/_json_schema.py:39` (`ParameterResolution`), `src/py/vertebra/build/codegen/_metadata.py:92` (`RouteMetadata`), `src/py/vertebra/build/codegen/procedures.py:90` (`ProcedureParam`), `src/py/vertebra/build/codegen/procedures.py:99` (`ProcedureInfo`), `src/py/vertebra/build/codegen/protobuf.py:149` (`ProtoSpec`).
   - `src/py/vertebra/build/codegen/protobuf.py:464` and `src/py/vertebra/build/codegen/protobuf.py:492`: inspect whether the generated message's fields are all scalar primitives (`str`, `int`, `float`, `bool`, `bytes`, `None`); omit `gc=False` when any field is repeated (`list[...]`), `dict[...]`, or references another message type so generated protobuf structs never leak cycles, keeping `gc=False` only for flat primitive messages.
   - `src/py/vertebra/cli/_launch.py:230` (`ServerLaunchEnv`), `src/py/vertebra/cli/plugin_registry.py:67` (`VertebraEnv`).
   - `src/py/vertebra/storage/_config.py:497` (`HTTPConfig`), `src/py/vertebra/storage/_streaming.py:83` (`StreamingStorageResponse`).
   - `src/py/vertebra/telemetry/otel.py:112` (`SpanData` — holds `attributes: dict[str, Any]`; keep `TraceContext`, `GenAiUsage`, `ModelPricing`, `HistogramBucket`, `HistogramSnapshot`, `GenAiMetricSample`, `DbPoolMetricSample`, `EventLoopMetricSample` `gc=False` since they are strictly primitive/flat-tuple) and `src/py/vertebra/telemetry/plugin.py:55` (`TelemetryConfig` — holds `request_logging_config: RequestLoggingConfig | None`, which holds `sink: Callable`).
   - `src/py/vertebra/testing/_client.py:2414` (`_CapturedDirectResult` — holds mutable `_ResponseCapture`).
2. **Adopt `is_struct_type` (`#345`)**:
   - `src/py/vertebra/build/codegen/_extractor.py:217`: replace `issubclass(annotation, msgspec.Struct)` with `is_struct_type(annotation)`.
3. **Module-qualified allowlist AST GC-safety regression test (`src/py/tests/unit/test_typing.py`)**:
   - Add `test_all_explicit_gc_false_structs_in_vertebra_are_strictly_acyclic()` parsing every `src/py/vertebra/**/*.py` file with `ast.parse` into a module-qualified symbol table (classes, imports, `Enum`/`IntEnum`/`StrEnum`/`Flag`/`IntFlag` subclasses, PEP 695 `type` aliases, `TypeAlias` assignments, and type-expression aliases):
     - Track **both** explicit `gc=False` structs **and** subclasses inheriting `gc=False` from a `gc=False` base class (including `if TYPE_CHECKING:` class definitions) unless explicitly overriding `gc=True`.
     - Reject any non-frozen class (explicit or inherited) or generic class (PEP 695 `type_params` or `Generic[...]` base) with effective `gc=False`.
     - Compute the least fixed point of strictly acyclic frozen structs seeded only with `("vertebra.framework.security._principal", "CredentialRestrictions")` (whose `__post_init__` freezes `tenant_roles` into `FrozenDict[str, frozenset[str]]`, a read-only `dict` subclass in `src/py/vertebra/utils/validation.py:20`).
     - Resolve local and imported type aliases (such as `Metadata`, `BodyEncoder`, `DependencyKey`), stringified annotations, and inherited base-class fields.
     - Validate every field transitively against a **strict allowlist** of acyclic primitives (`None`, `bool`, `int`, `float`, `str`, `bytes`, `complex`, `Decimal`, `UUID`, `datetime`, `date`, `time`, `timedelta`, `timezone`, `ZoneInfo`, `Path` variants, `IPv4`/`IPv6` types, `HTTPStatus`, `RegexFlag`, `Pattern`, `UnsetType`, `msgspec.Raw`). Also allow `Literal[...]`, `Enum` subclasses, `Annotated[T, ...]` where `T` is acyclic, unions/`Optional` of acyclic types, `tuple[...]`/`frozenset[...]` of acyclic types, and verified acyclic structs. Reject `Any`, `object`, mutable containers, `Callable`, `Protocol`, `type[...]`, arbitrary mutable classes, self-referential types, and transitive non-acyclic structs.
     - Reject any `msgspec.defstruct(..., gc=False)` call outside flat-scalar protobuf generation (`src/py/vertebra/build/codegen/protobuf.py`).

## Test Matrix

- `test_typing.py`: `test_all_explicit_gc_false_structs_in_vertebra_are_strictly_acyclic` passes with zero violations and zero path exclusions across all of `src/py/vertebra/`. It also rejects four seeded negative cases: a subclass inheriting `gc=False` with a `dict` field, a local `type Metadata = dict[str, Any]` alias, a transitive non-acyclic struct, and an arbitrary mutable class.
- `test_otel.py`: `SpanData.__struct_config__.gc is True`, `TelemetryConfig.__struct_config__.gc is True`, `ObjectType.__struct_config__.gc is True`, `_CapturedDirectResult.__struct_config__.gc is True`, and cyclic `SpanData(attributes=...)` collects under `gc.collect()`, while `TraceContext.__struct_config__.gc is False`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/build/_assets.py src/py/vertebra/build/codegen/_extractor.py src/py/vertebra/build/codegen/_ir.py src/py/vertebra/build/codegen/protobuf.py src/py/vertebra/cli/_launch.py src/py/vertebra/cli/plugin_registry.py src/py/vertebra/storage/_config.py src/py/vertebra/storage/_streaming.py src/py/vertebra/telemetry/otel.py src/py/vertebra/telemetry/plugin.py src/py/vertebra/testing/_client.py src/py/tests/unit/test_typing.py src/py/tests/unit/telemetry/test_otel.py
uv run --no-sync mypy src/py/vertebra/build/codegen/_ir.py src/py/vertebra/build/codegen/protobuf.py src/py/vertebra/telemetry/otel.py src/py/vertebra/telemetry/plugin.py src/py/vertebra/storage/_streaming.py src/py/vertebra/testing/_client.py
uv run --no-sync pytest src/py/tests/unit/test_typing.py src/py/tests/unit/telemetry/test_otel.py src/py/tests/unit/build/test_assets.py src/py/tests/unit/build/codegen/test_codegen_extractor.py -q --tb=short
```

## Acceptance Criteria

- All 14 remaining explicit cyclic-capable class headers (including `TypeNode` and its 6 cyclic subclasses, `TelemetryConfig`, and `_CapturedDirectResult`) across `build/`, `cli/`, `storage/`, `telemetry/`, and `testing/` run with `gc=True`, and `protobuf.py` omits `gc=False` on non-primitive generated structs.
- `test_all_explicit_gc_false_structs_in_vertebra_are_strictly_acyclic` validates both explicit and inherited `gc=False` structs transitively against the strict acyclic allowlist and passes with zero violations across `src/py/vertebra/`.
- All ruff, mypy, and pytest checks exit `0`.

## Notes & Discoveries

- Fixed `_PendingRouteSpec` in `src/py/vertebra/framework/openapi.py:467` (introduced by `ch02:t14`) to remove `gc=False` so `test_all_explicit_gc_false_structs_in_vertebra_are_strictly_acyclic` passes with zero violations across all of `src/py/vertebra/`.

