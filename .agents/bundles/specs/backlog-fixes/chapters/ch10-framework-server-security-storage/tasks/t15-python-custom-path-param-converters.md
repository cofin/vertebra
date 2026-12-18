---
type: Task
id: "ch10:t15"
chapter_id: ch10-framework-server-security-storage
title: "Register custom path parameter converters on Router/Vertebra, dispatch, and OpenAPI (#523)"
description: "Add a converter registration API on Router and Vertebra mapping custom path parameter type names to regex/validation, Python parsers, and OpenAPI schemas."
worksheet_format: full
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch10:t05"
  - "ch10:t14"
read_set:
  - "src/py/vertebra/framework/routing/router.py:255-275"
  - "src/py/vertebra/framework/routing/router.py:759-835"
  - "src/py/vertebra/framework/routing/router.py:1669-1865"
  - "src/py/vertebra/framework/app/core.py:280-345"
  - "src/py/vertebra/server/routing/paths.py:25-40"
  - "src/py/vertebra/server/routing/compiled.py:324-334"
  - "src/py/vertebra/framework/openapi.py:685-730"
  - "src/py/vertebra/framework/openapi.py:765-775"
  - "src/py/vertebra/framework/openapi.py:1065-1075"
  - "src/py/vertebra/framework/openapi.py:1575-1590"
  - "src/py/vertebra/framework/openapi.py:2005-2025"
  - "src/py/tests/unit/framework/test_params.py:1-140"
files:
  - src/py/vertebra/framework/routing/router.py
  - src/py/vertebra/framework/app/core.py
  - src/py/vertebra/server/routing/paths.py
  - src/py/vertebra/server/routing/compiled.py
  - src/py/vertebra/framework/openapi.py
tests:
  - src/py/tests/unit/framework/test_params.py
  - src/py/tests/unit/framework/test_openapi_params_and_generics.py
estimated_loc: 210
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: ca739c62e
sources:
  - id: py-router
    resource: "repo:src/py/vertebra/framework/routing/router.py::_compile_path_template"
    title: "Python Router path compilation, extraction, and parameter formatting"
  - id: compiled-routing
    resource: "repo:src/py/vertebra/server/routing/compiled.py::coerce_path_param"
    title: "Compiled route path parameter coercion"
  - id: openapi-builder
    resource: "repo:src/py/vertebra/framework/openapi.py::OpenAPISpecBuilder"
    title: "OpenAPI path parameter schema generation"
tags:
  - routing
  - framework
  - openapi
  - issue-523
completed_at: 2026-12-17T01:07:07Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve the Python framework, dispatch, and OpenAPI portions of GitHub issue `#523` so callers can register custom path parameter converters beyond `int`, `str`, `uuid`, `float`, `bool`, and `path`, with regex/validation, Python parsing, `404`/`422` semantics, and accurate OpenAPI schemas[^py-router][^compiled-routing][^openapi-builder].

Scope boundaries:
- Do not modify Rust router files (owned by `ch10:t14`).
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/framework/routing/router.py:255-275`, `759-835`, `1669-1865` — `Route.__post_init__`, `Router`, `_compile_path_template`, `_param_converter`, `_compile_path_extractor`, `_coerce_param`[^py-router]
- `src/py/vertebra/framework/app/core.py:280-345` — `Vertebra` router setup and registration methods
- `src/py/vertebra/server/routing/paths.py:25-40` — `_SEGMENT_PARAM_RE` and `_INLINE_PARAM_RE`
- `src/py/vertebra/server/routing/compiled.py:324-334` — `coerce_path_param`[^compiled-routing]
- `src/py/vertebra/framework/openapi.py:685-730`, `765-775`, `1065-1075`, `1575-1590`, `2005-2025` — path parameter schema generation, `_PATH_PARAM_TYPES`, and mount prefix template compilation[^openapi-builder]
- `src/py/tests/unit/framework/test_params.py:1-140` — parameter extraction tests

## Symbol & Signature Contracts

1. **`PathParamConverter` & registration API (`src/py/vertebra/framework/routing/router.py`, `src/py/vertebra/framework/app/core.py`)**:
   - Define `PathParamConverter(msgspec.Struct, frozen=True, kw_only=True)` with `name: str`, `parser: Callable[[str], Any]`, `regex: str | re.Pattern[str] | None = None`, `formatter: Callable[[Any], str] | None = None`, `openapi_schema: Mapping[str, Any] | None = None`, and `on_error: Literal["not_found", "validation_error"] = "not_found"`.
   - Expose `register_path_converter(...)`, `Router.register_param_type(...)`, and `Vertebra.register_param_type(...)` (in `src/py/vertebra/framework/app/core.py`, forwarding to the app's router registry), normalizing names to lowercase and validating regex patterns eagerly.
   - Defer unknown-converter validation past decorator construction: `Route.__post_init__` (`src/py/vertebra/framework/routing/router.py:264`) and mount prefix parsing (`src/py/vertebra/framework/openapi.py:1068`) call `_compile_path_template` accepting any syntactically valid converter identifier (`[a-zA-Z0-9_-]+`, rejecting malformed syntax like `{id:}` or `{id:bad type}` eagerly) so `@get("/items/{id:ulid}")` succeeds before `router.register_param_type("ulid", ...)` / `app.register_param_type("ulid", ...)` runs. Validate every custom converter name against the merged global + router/app converter registry during `Router.add_route` / `Router.register` / extractor compilation (`_compile_path_extractor`), raising `ValueError("unsupported param type: <name>")` when unregistered.
   - Update `_compile_path_template`, `_extract_params_from_segments`, `_param_converter`, `_compile_path_extractor`, and `Route.reverse` (`_format_param`) to resolve both built-in types and registered custom converters (with route-bound or registry-bound converters so custom regex mismatch or `ValueError` raises `NotFoundException` (`404`) or `ValidationException` (`422`) per converter/policy).
2. **`src/py/vertebra/server/routing/paths.py` & `src/py/vertebra/server/routing/compiled.py`**:
   - Update `_SEGMENT_PARAM_RE` and `_INLINE_PARAM_RE` in `src/py/vertebra/server/routing/paths.py:32-33` to accept `[a-zA-Z0-9_-]+` (matching `ch10:t14`'s Rust converter identifier syntax).
   - Update `coerce_path_param(raw: str, converter: str, *, converters: Mapping[str, PathParamConverter] | None = None) -> Any` in `compiled.py` to invoke custom converters when registered.
3. **`src/py/vertebra/framework/openapi.py`**:
   - Update `_PATH_PARAM_TYPES` fallback sites (`src/py/vertebra/framework/openapi.py:771`, `1582`, `2005`) and OpenAPI parameter schema generation to resolve registered custom converters and emit their `schema` (`type`, `pattern`, `format`, or explicit `openapi_schema` copy) when `seg.param_type` matches a registered custom converter.

## Edge Cases & Error Semantics

- **Unknown converter tag**: Referencing an unregistered `{id:unknown}` path type raises `ValueError("unsupported param type: unknown")` when the route is registered or compiled on a `Router` / `Vertebra` instance that has not registered `"unknown"`.
- **Decorator-before-registration order**: `@get("/items/{id:ulid}")` constructed before `app.register_param_type("ulid", ...)` and `app.register(handler)` compiles and resolves cleanly without failing in `Route.__post_init__`.
- **Regex pre-check**: When `regex` is supplied on a custom converter, validate `fullmatch` before calling `parser(raw)` so non-matching URL segments fail with `404` (`NotFoundException`) cleanly without calling user `parser` on garbage input.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/framework/test_params.py`**:
  - Register custom converters (such as `slug`, `ulid`, and `hexint`), verify matching and parsed value injection in handler arguments, `Route.reverse`, `404` on regex mismatch, and `422` when configured with `on_error="validation_error"`.
- **`src/py/tests/unit/framework/test_openapi_params_and_generics.py`**:
  - Verify OpenAPI parameter schema output includes `pattern` / custom `openapi_schema` for routes using registered custom path parameter converters.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/framework/routing/router.py src/py/vertebra/framework/app/core.py src/py/vertebra/server/routing/paths.py src/py/vertebra/server/routing/compiled.py src/py/vertebra/framework/openapi.py src/py/tests/unit/framework/test_params.py src/py/tests/unit/framework/test_openapi_params_and_generics.py`
- `uv run --no-sync mypy src/py/vertebra/framework/routing/router.py src/py/vertebra/framework/app/core.py src/py/vertebra/server/routing/paths.py src/py/vertebra/server/routing/compiled.py src/py/vertebra/framework/openapi.py`
- `uv run --no-sync pytest src/py/tests/unit/framework/test_params.py src/py/tests/unit/framework/test_openapi_params_and_generics.py -q --tb=short`

## Acceptance Criteria

- Custom path parameter converters register cleanly on `Router` / `Vertebra`, match/parse segments, raise `404`/`422` on invalid values, and emit accurate OpenAPI parameter schemas.
- Ruff, Mypy, and both framework test suites pass.

## Notes & Discoveries

- Note for `ch12` (`#529`): Update `.agents/bundles/knowledge/domains/framework/` and `routing` limitation notes once custom path parameter converters land.
