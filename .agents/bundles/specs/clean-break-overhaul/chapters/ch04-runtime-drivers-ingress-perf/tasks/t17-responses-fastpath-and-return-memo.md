---
type: Task
id: "ch04:t17"
chapter_id: ch04-runtime-drivers-ingress-perf
title: "Exact dict/list skip, bound default JSON encoder, and capped return-type memo in _responses.py"
description: "Short-circuit exact dict and list values in _submit_coerced and _await_async_item, bind JSONSerializer.default().encode_bytes once through vertebra.utils.serializers, and add a bounded 512-entry _classify_return_type memo."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/server/_responses.py:1-90"
  - "src/py/vertebra/server/_responses.py:880-1075"
  - "src/py/vertebra/utils/serializers/_json.py:42-85"
  - "src/py/vertebra/utils/serializers/_schema.py:65-100"
files:
  - src/py/vertebra/server/_responses.py
tests:
  - src/py/tests/unit/server/test_responses_fastpaths.py
estimated_loc: 140
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: py-responses
    resource: "repo:src/py/vertebra/server/_responses.py::_submit_coerced"
    title: "Worker response coercion and async submission"
  - id: serializers-json
    resource: "repo:src/py/vertebra/utils/serializers/_json.py::JSONSerializer"
    title: "Unified JSON serializer and thread-local encoder pool"
tags:
  - dispatch
  - serialization
  - performance
---

# ch04:t17 — Exact `dict`/`list` Skip, Bound Default JSON Encoder, and Capped Return-Type Memo in `_responses.py`

## Objective & Scope Boundary

Trim per-response type-checking and encoder-lookup overhead in `src/py/vertebra/server/_responses.py` by adding an exact `type(raw) is dict or type(raw) is list` fast skip in `_submit_coerced` and `_await_async_item`, binding `_DEFAULT_JSON_ENCODE` through `vertebra.utils.serializers` (`JSONSerializer.default().encode_bytes`, preserving `_normalize_supported_value`, `ch02`'s thread-local encoder pool, and `PY-05`), and adding a bounded (`512`-entry) `_classify_return_type` memo consumed by `ch04:t19`[^py-responses][^serializers-json]. Do not edit `_dispatch.py` in this task (`ch04:t19` wires `_classify_return_type` into `_dispatch.py`).

## Bounded Read Manifest

- `src/py/vertebra/server/_responses.py:1-90` — module imports, `_DIRECT_SUBMIT_TYPES`, and encoder helpers.
- `src/py/vertebra/server/_responses.py:880-1075` — `_submit_coerced`, `_await_async_item`, `_is_potential_special_return`, `_runs_before_send`, and response coercion branches.
- `src/py/vertebra/utils/serializers/_json.py:42-85` — `JSONSerializer.default().encode_bytes` backed by `ch02`'s thread-local pool and `_normalize_supported_value`.
- `src/py/vertebra/utils/serializers/_schema.py:65-100` — fallback normalization for `UUID`, `Decimal`, `Enum`, `Path`, `set`, `pydantic.BaseModel`, `attrs`, `numpy.ndarray`, and naive `datetime` UTC `Z` formatting.

## Contracts & Edge Cases

- **Bound default JSON encoder (`PY-05` compliant)**:
  - Import `JSONSerializer` from `vertebra.utils.serializers` and bind `_DEFAULT_JSON_ENCODE: Callable[[Any], bytes] = JSONSerializer.default().encode_bytes` once at module level.
  - Never instantiate `msgspec.json.Encoder()` directly inside `server/_responses.py` (prohibited by `PY-05` and `ch02`). Binding `JSONSerializer.default().encode_bytes` removes the per-call `get_default_json_serializer()` wrapper while keeping `_normalize_supported_value` (`enc_hook`) and `ch02`'s free-threaded thread-local encoder pool intact.
- **Exact `dict`/`list` fast skip**:
  - In `_submit_coerced` (`src/py/vertebra/server/_responses.py:888-953`), check `raw_type = type(raw)` first. When `raw_type is dict or raw_type is list` (exact built-in types only, never subclasses), bypass `isinstance(..., Response)`, `_is_background_response`, and `_dispatch_special_return`:
    - When `submit_raw is not None`: call `submit_raw(request_id, status_code, _DEFAULT_JSON_ENCODE(raw), _JSON_CONTENT_TYPE_COMPACT)`, invoke `_invoke_on_complete(on_complete, scheduler=scheduler)`, and return.
    - When `submit_raw is None`: fall back to `submit(_coerce_response(raw, request_id, status_code=status_code))`, invoke `_invoke_on_complete(on_complete, scheduler=scheduler)`, and return.
  - In `_await_async_item` (`src/py/vertebra/server/_responses.py:956-1046`, carrying `ch01:t05`'s `content_type: ResponseContentType | None = None` parameter), guard the exact `dict`/`list` fast path behind two checks. Run it only after default-JSON `content_type` resolution (`content_type is None or content_type.raw is None`, keeping `_apply_content_type` first for custom media types) and only when `not ctx.before_send` (since `_runs_before_send` returns `True` for `dict` and `list`).
    - When `(content_type is None or content_type.raw is None) and not ctx.before_send` and `(raw_type is dict or raw_type is list)`: encode via `_DEFAULT_JSON_ENCODE(raw)` when `not ctx.type_encoders` (or `encode_json_bytes_with_encoders(raw, ctx.type_encoders)` when `ctx.type_encoders` is present), submit via `active_submit_raw(request_id, status_code, payload, _JSON_CONTENT_TYPE_COMPACT)` when `active_submit_raw is not None` (or `active_submit(_coerce_response(raw, request_id, status_code=status_code))` when `active_submit_raw is None`), and return.
- **Capped return-type classification memo (`_classify_return_type`)**:
  - Define integer kind constants (`_RETURN_KIND_RESPONSE`, `_RETURN_KIND_DIRECT_SUBMIT`, `_RETURN_KIND_PLAIN_JSON`, `_RETURN_KIND_BYTES`, `_RETURN_KIND_STR`, `_RETURN_KIND_NONE`, `_RETURN_KIND_AWAITABLE`, `_RETURN_KIND_STREAM`, `_RETURN_KIND_OTHER`) and `_RETURN_KIND_CACHE_MAX = 512`.
  - Pre-seed exact primitive types (`Response`, `dict`, `list`, `bytes`, `str`, `int`, `float`, `bool`, `type(None)`).
  - Expose `def _classify_return_type(raw_type: type[Any]) -> int`: check `_RETURN_KIND_CACHE.get(raw_type)`; on miss, classify via `issubclass` / protocol checks, and before inserting check `if len(_RETURN_KIND_CACHE) >= _RETURN_KIND_CACHE_MAX: _RETURN_KIND_CACHE.clear()` (re-seeding `_BASE_RETURN_KINDS`) so dynamically generated types can never leak unbounded memory.
- **Edge cases**:
  - Plain `dict`/`list` containing nested `Decimal`, `Enum`, `Path`, `set`, `uuid_utils.UUID`/`uuid.UUID`, `pydantic.BaseModel`, `attrs`, or naive `datetime` (formatted with UTC `Z`) encodes identically to `encode_json_bytes` because `_DEFAULT_JSON_ENCODE` runs through `JSONSerializer.default().encode_bytes`.
  - Subclasses of `dict` or `list` (for example custom response mappings or `UserDict`-like classes with custom hooks) do NOT match `raw_type is dict or raw_type is list` and still go through full classification.
  - Non-JSON route `media_type` (for example `application/msgpack` or custom `type_encoders`) continues using the route's configured encoder rather than `_DEFAULT_JSON_ENCODE`.
  - Zero inline `#` comments in Python; use PEP 585/604 types and Google docstrings.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Exact `dict`/`list` fast path with fallback values & subclasses | `test_responses_fastpaths.py` | Plain `dict`/`list` containing `Decimal`, `Enum`, `Path`, `set`, `UUID`, and naive `datetime` (UTC `Z`) encode identically to `encode_json_bytes`; `dict`/`list` subclasses preserve custom coercion/hook behavior. |
| Async `before_send` hooks and `_submit_coerced` fallback/completion | `test_responses_fastpaths.py` | `before_send` hooks still run on async `dict` and `list` responses in `_await_async_item`; custom non-JSON `content_type` still runs `_apply_content_type`; `_submit_coerced` with `submit_raw=None` falls back to `submit(_coerce_response(...))` and invokes `on_complete` for both `submit_raw` and fallback paths. |
| `_classify_return_type` cap enforcement | `test_responses_fastpaths.py` | Inserting > `512` synthetic classes clears and bounds `_RETURN_KIND_CACHE` to `<= 512` while keeping pre-seeded primitive kinds accurate. |
| `PY-05` centralization & custom `type_encoders` | `test_responses_fastpaths.py` | `_responses.py` contains zero direct `msgspec.json.` calls; default route encodes via `JSONSerializer.default().encode_bytes`; custom `type_encoders` still invokes the custom hook. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/server/test_responses_fastpaths.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/server/_responses.py src/py/tests/unit/server/test_responses_fastpaths.py
uv run --no-sync mypy src/py/vertebra/server/_responses.py
```

## Acceptance Criteria

- [ ] `_submit_coerced` and `_await_async_item` short-circuit exact `dict` and `list` without probing direct-submit or streaming types while preserving `submit_raw is None` fallback and `_invoke_on_complete` in `_submit_coerced`, default-JSON `content_type` resolution, and `ctx.before_send` hooks in `_await_async_item`.
- [ ] Default JSON encoding binds `JSONSerializer.default().encode_bytes` from `vertebra.utils.serializers` with zero direct `msgspec.json.*` calls (`PY-05`), preserving `_normalize_supported_value` and `ch02`'s thread-local encoder pool.
- [ ] `_classify_return_type` caches return kinds up to `512` entries without unbounded growth.
- [ ] Pytest, Ruff, and Mypy checks pass with zero errors.
