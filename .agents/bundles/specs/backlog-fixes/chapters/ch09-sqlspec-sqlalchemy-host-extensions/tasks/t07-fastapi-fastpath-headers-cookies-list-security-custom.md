---
type: Task
id: "ch09:t07"
chapter_id: ch09-sqlspec-sqlalchemy-host-extensions
title: "Expand FastAPI fast path for headers, cookies, list queries, security deps, and custom handlers (#504)"
description: "Compile Header, Cookie, and repeated/list Query extractors, FastAPI security dependencies (including SecurityScopes), and custom route handler wrappers on DirectRouteDispatcher and CompiledDependantPlan."
worksheet_format: full
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/extensions/fastapi/dependencies.py:25-175"
  - "src/py/vertebra/extensions/fastapi/dependencies.py:239-525"
  - "src/py/vertebra/extensions/fastapi/fastpath.py:81-166"
  - "src/py/vertebra/extensions/fastapi/fastpath.py:292-412"
  - "src/py/vertebra/extensions/fastapi/fastpath.py:732-930"
  - "src/py/vertebra/extensions/fastapi/router.py:48-90"
  - "src/py/tests/unit/extensions/fastapi/test_plugin.py:1290-1400"
files:
  - src/py/vertebra/extensions/fastapi/dependencies.py
  - src/py/vertebra/extensions/fastapi/fastpath.py
  - src/py/vertebra/extensions/fastapi/router.py
tests:
  - src/py/tests/unit/extensions/fastapi/test_plugin.py
estimated_loc: 240
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: e6d18d3b0
sources:
  - id: fastapi-fastpath
    resource: "repo:src/py/vertebra/extensions/fastapi/fastpath.py::DirectRouteDispatcher"
    title: "FastAPI direct route dispatcher and Dependant solver"
tags:
  - fastapi
  - fastpath
  - dependencies
  - security
completed_at: 2026-12-17T00:18:27Z
blocked_reason: null
---

# Task ch09:t07 — Expand FastAPI fast path for headers, cookies, list queries, security deps, and custom handlers (#504)

## Objective & Scope Boundary

Expand `vertebra.extensions.fastapi` (`dependencies.py`, `fastpath.py`, `router.py`) so `DirectRouteDispatcher` compiles and executes `Header`, `Cookie`, and repeated/list `Query` parameters, FastAPI security dependencies (`Security(...)`, `SecurityScopes`, `HTTPBearer`/`APIKeyHeader`/`OAuth2PasswordBearer`), and custom `APIRoute` / callable handler wrappers without falling back off the fast path[^fastapi-fastpath]. Covers GitHub issue `#504` only.

## Bounded Read Manifest

- `src/py/vertebra/extensions/fastapi/dependencies.py:25-175,239-525` (`_DISALLOWED_PARAM_DESCRIPTOR_NAMES`, `is_collection_annotation`, `CompiledDependantPlan`, `compile_dependant_plan`, `execute_dependant_plan`, `_dependant_has_unsupported_params`, `_dependant_has_security`)
- `src/py/vertebra/extensions/fastapi/fastpath.py:81-166,292-412,732-930` (`CompiledRoute`, `dispatch_handler_direct`, `_compile_routes_from_table`)
- `src/py/vertebra/extensions/fastapi/router.py:48-90` (`ExtractedRoute`, route wrapper extraction)
- `src/py/tests/unit/extensions/fastapi/test_plugin.py:1290-1400`

## Symbol & Signature Contracts

1. **Header, Cookie, and List Query Param Compilation (`dependencies.py`, `fastpath.py`)**:
   - Remove `"Header"` and `"Cookie"` from `_DISALLOWED_PARAM_DESCRIPTOR_NAMES` (keeping `"Form"` and `"File"` unsupported).
   - Add compiled `HeaderParamSpec` (supporting `convert_underscores`, `alias`, case-insensitive ASGI `scope["headers"]` lookup, scalar conversion, and `list[T]` multi-header values) and `CookieParamSpec` (parsing `Cookie` header via `http.cookies.SimpleCookie`, supporting `alias` and scalar conversion) on `CompiledRoute` and `CompiledDependantNode`.
   - Support list/sequence query parameters (`list[T]`, `Sequence[T]`, `list[T] | None`) using grouped multi-value `parse_qsl` (`query_multi_map: dict[str, list[str]]`) and element-wise scalar conversion (`unwrap_optional_scalar_converter`).
2. **Security Dependencies (`dependencies.py`, `fastpath.py`)**:
   - Remove the unconditional `has_security_requirements` fast-path rejection in `CompiledRoute.is_bypass_eligible`; instead record `security_scopes: tuple[str, ...]` and `security_scopes_param_name: str | None` on `CompiledDependantNode` and pass a `fastapi.security.SecurityScopes(scopes=...)` instance in `execute_dependant_plan`.
   - Ensure `HTTPException` raised by security callables (e.g., 401/403 with `WWW-Authenticate` headers) routes through `_serialize_fastapi_http_exception`.
3. **Custom Route Handlers (`router.py`, `fastpath.py`)**:
   - Support custom `APIRoute` subclasses (detecting custom `get_route_handler` wrappers vs standard `APIRoute.get_route_handler`) and callable handler objects / `__wrapped__` custom wrappers safely during `extract_routes` and `dispatch_handler_direct` (invoking custom `APIRoute` handler wrappers or dispatching directly when no custom ASGI wrapper alters request/response behavior).

## Edge Cases & Error Semantics

- Invalid scalar/element conversion or missing required `Header`, `Cookie`, or `list[T]` `Query` parameters must return a 422 JSON payload with exact FastAPI `loc` prefixes (`["header", wire_name]`, `["cookie", wire_name]`, `["query", param_name]`).
- `Header` `convert_underscores=True` (FastAPI default) maps `x_token` to `x-token`, while `convert_underscores=False` preserves `x_token`; explicit `alias=` takes precedence.
- `Form(...)`, `File(...)`, `UploadFile`, embedded/multi-body, and unsupported field constraints remain `is_bypass_eligible == False` and fall back to FastAPI.

## Public-Seam Test Blueprint

- Update `src/py/tests/unit/extensions/fastapi/test_plugin.py` (`test_fastapi_fastpath_rejects_unsupported_parameter_shapes` for `Form`/`File`/`UploadFile`/constraints/multi-body, removing `header_param`, `cookie_param`, and `list_query` from the rejected list) and add `@pytest.mark.parametrize` fast-path tests covering:
  - `Header(...)` (with `convert_underscores=True/False`, `alias`, missing 422, optional default) and `Cookie(...)`.
  - Repeated `Query` parameters (`tags: list[str] = Query(...)`, `ids: list[int] | None = Query(None)`).
  - `Security(scheme, scopes=[...])` with `SecurityScopes` injection and 401/403 `HTTPException` headers.
  - Custom `APIRoute` subclass / custom callable handler wrapper executing through `DirectRouteDispatcher`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/fastapi/dependencies.py src/py/vertebra/extensions/fastapi/fastpath.py src/py/vertebra/extensions/fastapi/router.py src/py/tests/unit/extensions/fastapi/test_plugin.py && uv run --no-sync mypy src/py/vertebra/extensions/fastapi/dependencies.py src/py/vertebra/extensions/fastapi/fastpath.py src/py/vertebra/extensions/fastapi/router.py && uv run --no-sync pytest src/py/tests/unit/extensions/fastapi/test_plugin.py -q --tb=short
```

## Acceptance Criteria

- Issue `#504` criteria pass: FastAPI fast path handles headers, cookies, list queries, security dependencies, and custom handlers while keeping `Form`/`File`/`UploadFile` fallback intact.
- `ruff`, `mypy`, and `test_plugin.py` pass with zero errors.

## Notes & Discoveries

- Verified against `.agents/bundles/knowledge/domains/framework/framework-extension-limitations.md` and `src/py/tests/unit/extensions/fastapi/test_plugin.py:1297-1372` (`ch12` updates limitation docs afterward).
- FastAPI 0.168.0 `get_request_handler` asserts `fastapi_middleware_astack`, `fastapi_inner_astack`, and `fastapi_function_astack` exist in `request.scope` and uses `Dependant.http_connection_param_name` (rather than `request_param_name`) for `HTTPBearer`/`APIKeyHeader`/`OAuth2PasswordBearer`; `Dependant` also omits `cache_key`, so dependency cache keys include sorted deduplicated OAuth scopes.
- Custom `APIRoute` handler wrappers (`compiled.custom_route_handler`) inject missing `fastapi_*_astack` contexts around `handler(request)` and resolve `dependency_overrides` through the route's `dependency_overrides_provider` (`app`), not an external `dependency_overrides` dict passed solely to `dispatch_handler_direct`.
- Scoped `ruff check`, `ruff format --check`, `mypy`, `pyright`, and `pytest src/py/tests/unit/extensions/fastapi/test_plugin.py` (116 passed) ran cleanly after final code edits; repo-wide `make lint` was skipped to avoid touching concurrent `ch09` worker edits in the shared workspace.
