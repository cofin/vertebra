---
type: Task
id: "ch01:t22"
chapter_id: ch01-wire-routing-discovery
title: "Resolve PEP 695 return-type aliases without failing on names that exist only for type checkers"
description: "Add one unwrap_type_alias helper that returns the alias itself when its value cannot be evaluated, and use it at the three TypeAliasType loops in _handler_spec.py and in OpenAPISpecBuilder, so a handler whose return alias names a TYPE_CHECKING-only symbol compiles and serves."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch01:t19"
read_set:
  - "src/py/vertebra/server/_handler_spec.py:1024-1099"
  - "src/py/vertebra/framework/openapi.py:1190-1201"
  - "src/py/vertebra/framework/openapi.py:805-815"
  - "src/py/vertebra/utils/type_guards.py:1-60"
  - "src/py/vertebra/agent/mcp/routes.py:48-54"
  - "src/py/vertebra/agent/mcp/routes.py:944-948"
  - "src/py/tests/unit/framework/test_response_content_type.py:640-690"
  - "src/py/tests/unit/utils/test_utils_core.py:1-60"
files:
  - src/py/vertebra/utils/type_guards.py
  - src/py/vertebra/server/_handler_spec.py
  - src/py/vertebra/framework/openapi.py
tests:
  - src/py/tests/unit/utils/test_utils_core.py
  - src/py/tests/unit/framework/test_response_content_type.py
estimated_loc: 110
plan_revision: 4
plan_commit: ea74084
state_revision: 1
claimed_by: null
claimed_at: null
commit: 5c5899d3
sources:
  - id: handler-spec
    resource: "repo:src/py/vertebra/server/_handler_spec.py::_attach_route_content_type"
    title: "Route content type selection from media_type or the return annotation"
  - id: type-guards
    resource: "repo:src/py/vertebra/utils/type_guards.py"
    title: "Shared runtime type guards"
  - id: mcp-routes
    resource: "repo:src/py/vertebra/agent/mcp/routes.py"
    title: "Native MCP HTTP routes"
tags:
  - handler-spec
  - typing
  - python
---

## Objective & Scope Boundary

`_attach_route_content_type`, `_annotation_admits_type`, and `_annotation_is_subclass` unwrap PEP 695 aliases with `annotation = annotation.__value__`[^handler-spec]. A `type` alias evaluates its value lazily, so an alias that names a symbol imported only under `TYPE_CHECKING` raises `NameError` there. `src/py/vertebra/agent/mcp/routes.py:946` declares `type _HttpResponse = tuple[int, dict[str, str], bytes | StreamBody]` with `StreamBody` imported under `TYPE_CHECKING`[^mcp-routes], so `compile_handler_spec` raises for the native MCP route and 24 unit tests under `src/py/tests/unit/agent/` and `src/py/tests/unit/docs/` fail with `NameError: name 'StreamBody' is not defined`.

This task adds one helper that treats an alias with an unresolvable value as opaque, and uses it at every alias unwrap. Out of scope: changing which imports `agent/mcp/routes.py` holds at runtime.

## Bounded Read Manifest

- `src/py/vertebra/server/_handler_spec.py:1024-1099` — the three `while isinstance(annotation, TypeAliasType)` loops at `:1039`, `:1075`, and `:1088`.
- `src/py/vertebra/framework/openapi.py:1190-1201` and `:805-815` — `OpenAPISpecBuilder._unwrap_type_alias` and its caller.
- `src/py/vertebra/utils/type_guards.py:1-60` — imports and `__all__`.
- `src/py/vertebra/agent/mcp/routes.py:48-54` and `:944-948` — the `TYPE_CHECKING` import and the alias.

## Contracts & Edge Cases

1. **`src/py/vertebra/utils/type_guards.py`**[^type-guards]: add `unwrap_type_alias(annotation: Any) -> Any` and list it in `__all__`.
   - While `annotation` is a `typing.TypeAliasType`, read `annotation.__value__` and continue with the result.
   - When reading `__value__` raises `NameError`, return the alias reached so far.
   - Track `id()` of each alias visited and return the current alias when one repeats, so a self-referential alias ends.
   - Any other object is returned unchanged.
2. **`src/py/vertebra/server/_handler_spec.py`**: import `unwrap_type_alias` at module level and replace each of the three loops with `annotation = unwrap_type_alias(annotation)`. Remove the `TypeAliasType` import when nothing else in the module uses it. Behavior for an alias left unresolved:
   - `_annotation_admits_type` returns `True` (an unresolvable annotation counts as able to return the type).
   - `_annotation_is_subclass` returns `False`.
   - `_attach_route_content_type` attaches the JSON content type, the same result as any annotation that is neither a `Response`, `str`, `bytes`, `AnyStr`, nor an all-`str`/`bytes` `Literal`.
3. **`src/py/vertebra/framework/openapi.py`**: delete `OpenAPISpecBuilder._unwrap_type_alias` and call `unwrap_type_alias` at `:810`. Remove the `TypeAliasType` import when unused.

## Test Matrix

- `src/py/tests/unit/utils/test_utils_core.py`: parametrized `test_unwrap_type_alias` with cases `plain-type` (`int` returns `int`), `single-alias` (`type A = int` returns `int`), `nested-alias` (`type B = A` returns `int`), `unresolved-name` (an alias whose value names an undefined symbol returns that alias), and `direct-self-reference` (`type R = R` returns `R`).
- `src/py/tests/unit/framework/test_response_content_type.py`: extend `test_literal_and_type_alias_content_type` (or add a sibling case) with a handler annotated `-> Unresolved` where `type Unresolved = tuple[int, MissingName]`; `compile_handler_spec` returns without raising and `spec.content_type` equals the JSON `ResponseContentType`.
- The 24 tests that fail with `NameError: name 'StreamBody' is not defined` pass: `src/py/tests/unit/agent/acp/test_mount_ws.py`, `src/py/tests/unit/agent/mcp/test_auth.py`, `src/py/tests/unit/agent/mcp/test_native_mount.py`, `src/py/tests/unit/agent/test_plugin.py`, and `src/py/tests/unit/docs/test_examples.py`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/utils/type_guards.py src/py/vertebra/server/_handler_spec.py src/py/vertebra/framework/openapi.py src/py/tests/unit/utils/test_utils_core.py src/py/tests/unit/framework/test_response_content_type.py
uv run --no-sync ruff format --check src/py/vertebra/utils/type_guards.py src/py/vertebra/server/_handler_spec.py src/py/vertebra/framework/openapi.py
uv run --no-sync mypy src/py/vertebra/utils/type_guards.py src/py/vertebra/server/_handler_spec.py src/py/vertebra/framework/openapi.py
uv run --no-sync pytest src/py/tests/unit/utils/test_utils_core.py src/py/tests/unit/framework/test_response_content_type.py src/py/tests/unit/agent/acp/test_mount_ws.py src/py/tests/unit/agent/mcp/test_auth.py src/py/tests/unit/agent/mcp/test_native_mount.py src/py/tests/unit/agent/test_plugin.py src/py/tests/unit/docs/test_examples.py src/py/tests/unit/framework/test_vite_and_docs_portal.py -q --tb=short
```

## Acceptance Criteria

- `src/py/vertebra/` reads `TypeAliasType.__value__` only inside `unwrap_type_alias`.
- A handler whose return alias cannot be evaluated compiles and serves with the JSON content type.
- All commands above exit `0`.
