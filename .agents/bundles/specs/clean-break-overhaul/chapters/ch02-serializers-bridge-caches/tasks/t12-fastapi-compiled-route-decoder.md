---
type: Task
id: "ch02:t12"
chapter_id: ch02-serializers-bridge-caches
title: "Cache compiled body_decoder on FastAPI CompiledRoute via request.decode_with"
description: "Pre-compile and cache body_decoder on FastAPI CompiledRoute at route compile time, decode msgspec bodies via native_req.decode_with(compiled.body_decoder), and remove gc=False on CompiledRoute."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch02:t04"
  - "ch02:t10"
read_set:
  - "src/py/vertebra/extensions/fastapi/fastpath.py:76-160"
  - "src/py/vertebra/extensions/fastapi/fastpath.py:421-450"
  - "src/py/vertebra/extensions/fastapi/fastpath.py:795-826"
  - "src/py/tests/unit/extensions/fastapi/test_plugin.py:204-280"
files:
  - src/py/vertebra/extensions/fastapi/fastpath.py
tests:
  - src/py/tests/unit/extensions/fastapi/test_plugin.py
estimated_loc: 95
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 8a0d5302
sources:
  - id: fastapi-fastpath
    resource: "repo:src/py/vertebra/extensions/fastapi/fastpath.py::CompiledRoute"
    title: "FastAPI compiled route descriptor and body decoder"
tags:
  - fastapi
  - serializers
  - zero-copy
  - gc-safety
completed_at: 2026-12-12T21:19:31Z
blocked_reason: null
---

## Objective & Scope Boundary

Cache a pre-compiled `body_decoder` callable directly on `CompiledRoute` in `src/py/vertebra/extensions/fastapi/fastpath.py` (`#343`), invoke `native_req.decode_with(compiled.body_decoder)` on `msgspec` routes to skip per-request decoder cache lookups (`#341`), and remove `gc=False` from `CompiledRoute` (`#344`)[^fastapi-fastpath].

Out of scope: other framework extensions (`litestar`, `starlette`, `flask`, `django` `gc=False` audits live in `ch02:t24`).

## Bounded Read Manifest

- `src/py/vertebra/extensions/fastapi/fastpath.py:76-160` — `CompiledRoute` fields and properties.
- `src/py/vertebra/extensions/fastapi/fastpath.py:421-450` — `_decode_body_payload`.
- `src/py/vertebra/extensions/fastapi/fastpath.py:795-826` — `_compile_routes_from_table` `CompiledRoute(...)` instantiation.
- `src/py/tests/unit/extensions/fastapi/test_plugin.py:204-280` — FastAPI compiled fastpath DTO decode tests.

## Contracts & Edge Cases

1. **`CompiledRoute` (`src/py/vertebra/extensions/fastapi/fastpath.py`)**[^fastapi-fastpath]:
   - Remove `gc=False` from `class CompiledRoute(CompiledRouteBase, frozen=True, kw_only=True)` (holds `route: Any`, `endpoint: Any`, `response_serializer: Callable`, and `body_decoder: Callable`).
   - Add field `body_decoder: Callable[[Any], Any] | None = None` ("Optional pre-compiled JSON body decoder callable bound to `body_type`.").
   - In `_compile_routes_from_table`:
     - Compute `body_is_msgspec = is_msgspec_struct_type(body_type)` and `body_is_pydantic = is_pydantic_model_type(body_type)`.
     - Build `body_decoder`:
       - When `body_param_name is not None` and `body_is_msgspec`: `body_decoder = get_default_json_serializer().get_decoder(body_type)` (keeps `msgspec.json.Decoder` creation centralized inside `vertebra.utils.serializers`).
       - When `body_param_name is not None` and `body_is_pydantic`: `validator = getattr(body_type, "__pydantic_validator__", None)`; `body_decoder = validator.validate_json if validator is not None else None`.
       - When `body_param_name is not None` and `body_type is not Any` (for example `list[MyStruct]`, `dict[str, int]`, `@dataclass`): try `get_default_json_serializer().get_decoder(body_type)`, catching `TypeError` -> `None`.
2. **`_decode_body_payload`**:
   - When `compiled.body_is_msgspec`:
     - If `compiled.body_decoder is not None`:
       - If `native_req is not None and len(body) > 0`: try `return native_req.decode_with(compiled.body_decoder)` (catching `(TypeError, RuntimeError, AttributeError)` only for non-native request objects, letting `msgspec.DecodeError` / `msgspec.ValidationError` propagate directly to `_serialize_body_validation_error` -> HTTP 422 without re-decoding a second time).
       - Return `compiled.body_decoder(body)`.
     - Fallback: `decode_json(body, type=body_type)`.
   - When `compiled.body_is_pydantic`:
     - If `native_req is not None and len(body) > 0`: try `return native_req.decode_pydantic_json(body_type)` (catching `(TypeError, RuntimeError, AttributeError)`, letting `ValidationError` propagate directly to HTTP 422).
     - If `compiled.body_decoder is not None`: return `compiled.body_decoder(body)`.
   - When `compiled.body_decoder is not None` (typed generic/dataclass body):
     - If `native_req is not None and len(body) > 0`: try `return native_req.decode_with(compiled.body_decoder)` (falling back only on non-native request errors), else `return compiled.body_decoder(body)`.
   - Fallback: `return decode_json(body)`.

## Test Matrix

- `test_plugin.py`:
  - Compiled FastAPI route with a `msgspec.Struct` body populates `compiled.body_decoder is not None`, decodes via `Request.decode_with` on native `AsgiScope` requests without re-constructing a `Decoder`, and returns HTTP 422 on invalid JSON or schema validation errors without double-decoding.
  - Compiled FastAPI route with a `pydantic.BaseModel` body populates `compiled.body_decoder` with `__pydantic_validator__.validate_json` and returns HTTP 422 on validation errors.
  - `CompiledRoute.__struct_config__.gc is True`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/fastapi/fastpath.py src/py/tests/unit/extensions/fastapi/test_plugin.py
uv run --no-sync ruff format --check src/py/vertebra/extensions/fastapi/fastpath.py
uv run --no-sync mypy src/py/vertebra/extensions/fastapi/fastpath.py
uv run --no-sync pytest src/py/tests/unit/extensions/fastapi/test_plugin.py -q --tb=short
```

## Acceptance Criteria

- `CompiledRoute` caches `body_decoder` at compile time via `get_default_json_serializer().get_decoder` or `__pydantic_validator__.validate_json`.
- `_decode_body_payload` invokes `native_req.decode_with(compiled.body_decoder)` for `msgspec` bodies and propagates decode/validation errors directly to 422 without double-decoding.
- `CompiledRoute` runs with `gc=True`.
- All ruff, mypy, and pytest checks exit `0`.
