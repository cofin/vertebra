---
type: Task
id: "ch09:t10"
chapter_id: ch09-sqlspec-sqlalchemy-host-extensions
title: "Support custom core-schema returns and generic Controllers in Litestar direct plan (#507)"
description: "Resolve TypeVar bindings on generic Litestar Controller subclasses during direct-plan compilation and precompile custom Pydantic __get_pydantic_core_schema__ response serializers in _direct_plan.py."
worksheet_format: full
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/extensions/litestar/_direct_plan.py:59-188"
  - "src/py/vertebra/extensions/litestar/_direct_plan.py:290-371"
  - "src/py/vertebra/extensions/litestar/router.py:37-101"
  - "src/py/vertebra/framework/routing/router.py:1888-1960"
  - "src/py/vertebra/utils/serializers/pydantic.py:62-170"
  - "src/py/tests/unit/extensions/litestar/test_fastpath.py:1547-1685"
  - "src/py/tests/unit/extensions/litestar/test_router.py:1-213"
files:
  - src/py/vertebra/extensions/litestar/_direct_plan.py
  - src/py/vertebra/extensions/litestar/router.py
tests:
  - src/py/tests/unit/extensions/litestar/test_fastpath.py
  - src/py/tests/unit/extensions/litestar/test_router.py
estimated_loc: 165
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: e6d18d3b0
sources:
  - id: litestar-plan
    resource: "repo:src/py/vertebra/extensions/litestar/_direct_plan.py::compile_direct_signature_plan"
    title: "Litestar direct signature plan compilation and execution"
tags:
  - litestar
  - fastpath
  - generics
  - pydantic
completed_at: 2026-12-17T00:16:42Z
blocked_reason: null
---

# Task ch09:t10 — Support custom core-schema returns and generic Controllers in Litestar direct plan (#507)

## Objective & Scope Boundary

Fix `src/py/vertebra/extensions/litestar/_direct_plan.py` and `src/py/vertebra/extensions/litestar/router.py`[^litestar-plan] so `compile_direct_signature_plan` resolves `TypeVar` parameters on generic `litestar.Controller` subclasses (including bound controller method invocation) and precompiles custom Pydantic `__get_pydantic_core_schema__` / `TypeAdapter` response serializers on `CompiledHandlerPlan` / `execute_direct_signature_plan`. Covers GitHub issue `#507` only.

## Bounded Read Manifest

- `src/py/vertebra/extensions/litestar/_direct_plan.py:59-188,290-371` (`compile_direct_signature_plan`, `execute_direct_signature_plan`, `_build_body_decoder`)
- `src/py/vertebra/extensions/litestar/router.py:37-101` (`ExtractedRoute`, `extract_routes`)
- `src/py/vertebra/framework/routing/router.py:1888-1960` (reference `_resolve_controller_typevar_map` / `_substitute_controller_type_params`)
- `src/py/vertebra/utils/serializers/pydantic.py:62-170` (`get_pydantic_type_adapter`, `get_pydantic_serializer`, `is_pydantic_schema_type`)
- `src/py/tests/unit/extensions/litestar/test_fastpath.py:1547-1685`
- `src/py/tests/unit/extensions/litestar/test_router.py:1-213`

## Symbol & Signature Contracts

1. **Generic `Controller` Resolution (`router.py`, `_direct_plan.py`)**:
   - Inspect `handler.owner` (when the owner is a `Controller` subclass or instance) to build a `TypeVar -> concrete type` map from `__orig_bases__` covering multi-level `typing.Generic` and PEP 695 `[T]` inheritance. Substitute bound `TypeVar`s across body, query, path, and return annotations before building `body_decoder` and response serializers.
   - Ensure `plan.fn` binds cleanly to the controller instance (reusing Litestar's bound handler callable or binding `handler.owner` instance) and handle `self` parameter omission in `compile_direct_signature_plan` when `fn` is an unbound method on a `Controller`.
2. **Custom Core-Schema Return Encoders (`_direct_plan.py`)**:
   - Define a private frozen `msgspec.Struct` subclass `_LitestarCompiledHandlerPlan(CompiledHandlerPlan, frozen=True)` in `src/py/vertebra/extensions/litestar/_direct_plan.py` adding `response_encoder: Callable[[Any], bytes] | None = None`, keeping `server/routing/compiled.py` and `extensions/litestar/fastpath.py` untouched.
   - Add `_build_response_encoder(ret_hint: Any) -> Callable[[Any], bytes] | None`: when `is_pydantic_schema_type(ret_hint)` and no direct `__pydantic_serializer__` exists on instances (or uniformly via `get_pydantic_serializer` / `get_pydantic_type_adapter(ret_hint).dump_json`), return the compiled encoder and attach it on `_LitestarCompiledHandlerPlan` returned by `compile_direct_signature_plan`.
   - In `execute_direct_signature_plan`, read `response_encoder = plan.response_encoder if isinstance(plan, _LitestarCompiledHandlerPlan) else None` and serialize JSON outputs via `response_encoder(out)` when present before falling back to `encode_json_bytes(out)`.

## Edge Cases & Error Semantics

- If a generic `Controller` leaves an unresolved `TypeVar` in a body or return annotation (e.g., an unspecialized generic base), `compile_direct_signature_plan` must safely fall back (`return None`) rather than crashing with `TypeError` in `msgspec.json.Decoder(T)` or `TypeAdapter(T)`.
- Handlers with custom `type_encoders`, `return_dto`, or Litestar `Response` return annotations continue to behave identically to existing direct-plan rules.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/litestar/test_fastpath.py` and `src/py/tests/unit/extensions/litestar/test_router.py` with tests covering:
  - A generic `Controller[ModelT]` subclassed as `ConcreteController(BaseGenericController[_LitestarCustomSchemaBody])` with `POST` body + return schema executing through `DirectRouteDispatcher` and full `Litestar` app.
  - A direct-plan route returning `_LitestarCustomSchemaBody` (custom `__get_pydantic_core_schema__` without `__pydantic_serializer__`) and `list[_LitestarCustomSchemaBody]` serialized via `TypeAdapter.dump_json`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/litestar/_direct_plan.py src/py/vertebra/extensions/litestar/router.py src/py/tests/unit/extensions/litestar/test_fastpath.py src/py/tests/unit/extensions/litestar/test_router.py && uv run --no-sync mypy src/py/vertebra/extensions/litestar/_direct_plan.py src/py/vertebra/extensions/litestar/router.py && uv run --no-sync pytest src/py/tests/unit/extensions/litestar/test_fastpath.py src/py/tests/unit/extensions/litestar/test_router.py -q --tb=short
```

## Acceptance Criteria

- Issue `#507` criteria pass: generic Litestar controllers and custom `__get_pydantic_core_schema__` return types compile and execute cleanly on the direct plan.
- `ruff`, `mypy`, `test_fastpath.py`, and `test_router.py` pass with zero errors without modifying `server/`.

## Notes & Discoveries

- Note for `ch12` (`#529`): Update `.agents/bundles/knowledge/domains/framework/framework-extension-limitations.md` once generic `Controller` and custom core-schema direct-plan support lands.
