---
type: Task
id: "ch02:t14"
chapter_id: ch02-serializers-bridge-caches
title: "Batch OpenAPI schema_components resolution in framework/openapi.py"
description: "Pre-collect unique non-plugin route schema types in OpenAPISpecBuilder.from_app and resolve them in one batched schema_components call with per-type fallback for untagged unions, and adopt is_struct_type."
worksheet_format: compact
status: stable
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch02:t01"
  - "ch02:t04"
read_set:
  - "src/py/vertebra/framework/openapi.py:471-505"
  - "src/py/vertebra/framework/openapi.py:580-600"
  - "src/py/vertebra/framework/openapi.py:660-805"
  - "src/py/vertebra/framework/openapi.py:1030-1055"
files:
  - src/py/vertebra/framework/openapi.py
tests:
  - src/py/tests/unit/framework/test_openapi_asyncapi_plugins.py
  - src/py/tests/unit/framework/test_openapi_params_and_generics.py
estimated_loc: 125
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 8a0d5302
sources:
  - id: framework-openapi
    resource: "repo:src/py/vertebra/framework/openapi.py::OpenAPISpecBuilder"
    title: "OpenAPI 3.1 specification builder"
tags:
  - openapi
  - msgspec
  - schema
  - performance
completed_at: 2026-12-12T20:50:41Z
blocked_reason: null
---

## Objective & Scope Boundary

Batch `msgspec.json.schema_components` (via centralized `vertebra.utils.serializers.schema_components`) inside `OpenAPISpecBuilder` (`src/py/vertebra/framework/openapi.py`) so generating an OpenAPI spec for an app with `N` routes resolves all unique non-plugin schema types in a single batched `schema_components(unique_targets, ref_template="#/components/schemas/{name}")` call instead of `O(N)` separate `schema_components((target,))` invocations (`#343`), and adopt `msgspec.inspect.is_struct_type` in place of `inspect.isclass(...) and issubclass(..., msgspec.Struct)` (`#345`)[^framework-openapi].

Out of scope: `framework/asyncapi.py` and `agent/core/schema.py`.

## Bounded Read Manifest

- `src/py/vertebra/framework/openapi.py:471-505` — `OpenAPISpecBuilder.__init__` and `from_app`.
- `src/py/vertebra/framework/openapi.py:580-600` — request body `Struct` detection.
- `src/py/vertebra/framework/openapi.py:660-805` — `add_operation`, `_resolve_schema_object`, `_resolve_union_fallback`.
- `src/py/vertebra/framework/openapi.py:1030-1055` — `_is_structured_generic_body_type`.

## Contracts & Edge Cases

1. **Batched `schema_components` resolution (`src/py/vertebra/framework/openapi.py`)**[^framework-openapi]:
   - Add `self._resolved_batch_schemas: dict[Any, dict[str, Any]] = {}` on `OpenAPISpecBuilder.__init__`.
   - Add private method `_prewarm_schemas(self, targets: Iterable[Any], *, schema_plugins: Sequence[OpenAPISchemaPlugin] = ()) -> None` (keeping it internal since only `from_app` invokes it without widening the public API surface):
     - Normalize each candidate target using the exact same filter as `_resolve_schema_object` (skip `None`, `type(None)`, plugin-handled fields, unrepresentable types, and already-cached targets; preserve `Annotated[T, msgspec.Meta(...)]` when `msgspec.Meta` metadata is present).
     - Deduplicate hashable targets preserving insertion order into `unique_targets: list[Any]` (unhashable targets stay on the single-item path).
     - If `unique_targets` is non-empty, call `schemas, components = schema_components(unique_targets, ref_template="#/components/schemas/{name}")` ONCE.
     - On success: `self._schemas.update(components)` and record `self._resolved_batch_schemas[target] = dict(schema)` for each `(target, schema)` pair.
     - On `TypeError` (such as an untagged union that requires `_resolve_union_fallback`), partition `unique_targets` into batch-safe targets and fallback targets. Resolve safe targets in one batch and leave failing targets on `_resolve_schema_object` / `_resolve_union_fallback` so one untagged union never penalizes the whole app.
   - In `OpenAPISpecBuilder.from_app`:
     - Inspect routes to collect pending route specifications (request body, return annotation, and parameter annotations), call `builder._prewarm_schemas(...)` ONCE across all routes, then register operations via `add_route` / `_resolve_schema_object`.
   - In `_resolve_schema_object`:
     - Check `self._resolved_batch_schemas.get(target)` (inside `try ... except TypeError: pass` for unhashable targets) BEFORE calling `schema_components((target,))`; on hit return `dict(cached)` directly.
2. **Adopt `is_struct_type` (`#345`)**:
   - Replace `inspect.isclass(...) and issubclass(..., msgspec.Struct)` at lines 585, 1037, and 1046 with `is_struct_type(...)` imported from `msgspec.inspect`.

## Test Matrix

- `test_openapi_asyncapi_plugins.py` and `test_openapi_params_and_generics.py`:
  - Build an app with 6 routes sharing nested `msgspec.Struct` request bodies, responses, and typed query parameters; spy on `vertebra.framework.openapi.schema_components` and assert `OpenAPISpecBuilder.from_app(app).build()` invokes `schema_components` once (not 6+ times) while producing the exact same OpenAPI 3.1 document and `$ref` definitions.
  - Build an app mixing standard `Struct` routes and an untagged `StructA | StructB` union route; assert valid schemas still batch cleanly and the union route resolves via `anyOf` fallback without error.
  - Verify custom `OpenAPISchemaPlugin` fields still take priority over msgspec batching.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/openapi.py src/py/tests/unit/framework/test_openapi_asyncapi_plugins.py src/py/tests/unit/framework/test_openapi_params_and_generics.py
uv run --no-sync ruff format --check src/py/vertebra/framework/openapi.py
uv run --no-sync mypy src/py/vertebra/framework/openapi.py
uv run --no-sync pytest src/py/tests/unit/framework/test_openapi_asyncapi_plugins.py src/py/tests/unit/framework/test_openapi_params_and_generics.py -q --tb=short
```

## Acceptance Criteria

- `OpenAPISpecBuilder.from_app` resolves all standard non-plugin route schemas in a single batched `schema_components(...)` call.
- Untagged unions and custom `OpenAPISchemaPlugin` handlers continue resolving identically.
- `framework/openapi.py` uses `msgspec.inspect.is_struct_type` with zero `issubclass(..., msgspec.Struct)` calls remaining.
- All ruff, mypy, and pytest checks exit `0`.
