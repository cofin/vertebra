---
type: Task
id: "ch01:t05"
chapter_id: ch01-wire-routing-discovery
title: "Wire MsgPack type_encoders via ch02 pool, verify ResponseContentType gc=True, label media_type 500 errors, and update _DIRECT_SUBMIT_TYPES"
description: "Add encode_msgpack_bytes_with_encoders in utils/serializers/_msgpack.py backed by ch02's unified thread-local pool (#350), verify ResponseContentType retains gc=True landed by ch02:t21, label unrenderable 500 errors with the route resolved media_type (#351), register TopicSubscription and GrpcResponseStream in _DIRECT_SUBMIT_TYPES, and thread ResponseContentType through _await_async_item."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/utils/serializers/_msgpack.py:1-127"
  - "src/py/vertebra/utils/serializers/__init__.py:1-96"
  - "src/py/vertebra/server/_responses.py:18-120"
  - "src/py/vertebra/server/_responses.py:130-235"
  - "src/py/vertebra/server/_responses.py:950-1059"
  - "src/py/vertebra/framework/_exceptions.py:260-330"
  - "src/py/tests/unit/framework/test_response_content_type.py:1-140"
  - "src/py/tests/unit/testing/test_background_response_and_direct_submit.py:1-120"
files:
  - src/py/vertebra/utils/serializers/_msgpack.py
  - src/py/vertebra/utils/serializers/__init__.py
  - src/py/vertebra/server/_responses.py
  - src/py/vertebra/framework/_exceptions.py
tests:
  - src/py/tests/unit/framework/test_response_content_type.py
  - src/py/tests/unit/testing/test_background_response_and_direct_submit.py
estimated_loc: 165
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: ea60b4a6
sources:
  - id: serializers-msgpack
    resource: "repo:src/py/vertebra/utils/serializers/_msgpack.py::MsgPackSerializer"
    title: "Unified thread-local MessagePack serializer"
  - id: py-responses
    resource: "repo:src/py/vertebra/server/_responses.py::_encode_msgpack_body"
    title: "Response encoding and direct-submit types"
  - id: framework-exceptions
    resource: "repo:src/py/vertebra/framework/_exceptions.py::create_exception_response"
    title: "HTTP exception classes and error response formatting"
tags:
  - responses
  - msgpack
  - media-type
  - direct-submit
  - gc-safety
  - python
completed_at: 2026-12-12T22:06:48Z
blocked_reason: null
---

# Task ch01:t05 — Wire MsgPack type_encoders via ch02 pool, verify ResponseContentType gc=True, label media_type 500 errors, and update _DIRECT_SUBMIT_TYPES

## Objective & Scope Boundary

Close issues `#350` and `#351`, verify `ResponseContentType` cyclic GC safety (landed by `ch02:t21`), and register missing direct-submit types across `src/py/vertebra/utils/serializers/_msgpack.py`, `src/py/vertebra/utils/serializers/__init__.py`, `src/py/vertebra/server/_responses.py`, and `src/py/vertebra/framework/_exceptions.py`:

1. Route MsgPack `type_encoders` through `ch02`'s unified thread-local encoder pool in `src/py/vertebra/utils/serializers/_msgpack.py` via `encode_msgpack_bytes_with_encoders` (never create a separate lock-guarded encoder cache or direct `msgspec.msgpack.Encoder` inside `_responses.py`) (`#350`)[^serializers-msgpack][^py-responses].
2. Verify `ResponseContentType` at `src/py/vertebra/server/_responses.py:90` retains `gc=True` (already flipped from `gc=False` by `ch02:t21` because it holds `encode: BodyEncoder | None`), keeping the regression assertion in `test_response_content_type.py`.
3. Label `500` responses caused by unrenderable return values on `text/plain` and JSON (`application/json` / `+json`) routes with the route's resolved `media_type` header, while keeping `application/json` on `text/html`, `application/xml`, and other non-text/JSON routes (aligning `#351` with Litestar v3 `#5210` so JSON error bodies are never served as `text/html`)[^framework-exceptions].
4. Register `TopicSubscription` and `GrpcResponseStream` (using the existing imports from `vertebra._vertebra` at `src/py/vertebra/server/_responses.py:24,27`) in `_DIRECT_SUBMIT_TYPES`.
5. Add optional `content_type: ResponseContentType | None = None` to `_await_async_item` so `ch01:t17` can delete the `_with_route_content_type` async wrapper (`#354`).

Write zero inline `#` comments in Python; use PEP 585/604 types and Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/utils/serializers/_msgpack.py:1-127` — `MsgPackSerializer`, `encode_msgpack_bytes`, `_normalize_msgpack_enc_value`, and `ch02`'s `get_thread_msgpack_encoder` import.
- `src/py/vertebra/utils/serializers/__init__.py:1-96` — public serializer exports in `__all__`.
- `src/py/vertebra/server/_responses.py:18-120` — existing `GrpcResponseStream` (line 24) and `TopicSubscription` (line 27) imports, `_DIRECT_SUBMIT_TYPES` (line 78), `ResponseContentType` (lines 90–100, already flipped to `gc=True` by `ch02:t21`), `_encode_content_type_header` (lines 106–109).
- `src/py/vertebra/server/_responses.py:130-235` — `_media_type_content_type`, `_encode_msgpack_body` (lines 158–161), `_encode_text_body` (lines 164–172), `_reject_body` (lines 175–183), `_apply_content_type` (lines 186–232).
- `src/py/vertebra/server/_responses.py:950-1059` — `_await_async_item` (lines 956–1046) and `_is_potential_special_return`.
- `src/py/vertebra/framework/_exceptions.py:260-330` — `ImproperConfigurationError`, `create_exception_response` (lines 291–325).
- `src/py/tests/unit/framework/test_response_content_type.py:1-140` — existing content-type tests.
- `src/py/tests/unit/testing/test_background_response_and_direct_submit.py:1-120` — existing direct-submit tests.

## Contracts & Edge Cases

- **MsgPack `type_encoders` via `ch02`'s unified thread-local pool (`#350`)**:
  - In `src/py/vertebra/utils/serializers/_msgpack.py`, define a hashable callable `_MsgPackTypeEncodersHook` (`__slots__ = ("_key", "_map")`) storing `key = tuple(type_encoders.items())` and `map = dict(key)`:
    - `__hash__` hashes `self._key`; `__eq__` compares `self._key` (so equal `type_encoders` mappings reuse the same per-thread entry in `ch02`'s `_ThreadEncoderPool.msgpack_encoders`, capped at 64 per thread with zero global locks).
    - `__call__(self, value: Any) -> Any`: checks `self._map.get(type(value))`, then walks `type(value).__mro__[1:]`, falling back to `_normalize_msgpack_enc_value(value)` (raising `TypeError` when unmatched).
  - Export `encode_msgpack_bytes_with_encoders(data: Any, type_encoders: Mapping[Any, Callable[[Any], Any]] | None = None) -> bytes` in `_msgpack.py` and re-export it in `src/py/vertebra/utils/serializers/__init__.py`:
    - When `not type_encoders`: return `encode_msgpack_bytes(data)`.
    - Otherwise construct `hook = _MsgPackTypeEncodersHook(type_encoders)` and call `get_thread_msgpack_encoder(enc_hook=hook).encode(data)` (if `type_encoders` contains unhashable keys/values, `get_thread_msgpack_encoder` catches `TypeError` and constructs a one-shot `Encoder(enc_hook=hook)` cleanly).
  - In `src/py/vertebra/server/_responses.py`: import `encode_msgpack_bytes_with_encoders` from `vertebra.utils.serializers` and update `_encode_msgpack_body(raw: Any, type_encoders: TypeEncoders) -> bytes` to return `encode_msgpack_bytes_with_encoders(raw, type_encoders)`.
- **`ResponseContentType` GC safety (`#344`)**:
  - `ch02:t21` already removes `gc=False` from `ResponseContentType` (`class ResponseContentType(msgspec.Struct, frozen=True):`) at `src/py/vertebra/server/_responses.py:90` before Chapter 01 starts. Verify that `gc=False` is not reintroduced and keep the `assert ResponseContentType.__struct_config__.gc is True` test assertion.
- **Unrenderable 500 error `media_type` (`#351`, aligned with Litestar v3 `#5210`)**:
  - In `src/py/vertebra/framework/_exceptions.py`, add `_UnrenderableMediaTypeError(ImproperConfigurationError)` with `response_content_type: str` attribute (`def __init__(self, detail: str, *, response_content_type: str) -> None`).
  - In `create_exception_response`, when `not debug` and `isinstance(exc, _UnrenderableMediaTypeError)`, keep the standard JSON error payload `encode_json_bytes({"status_code": 500, "detail": "Internal Server Error"})` and set `headers=[("content-type", exc.response_content_type)]` ONLY when the base media type (`exc.response_content_type.split(";", 1)[0].strip().lower()`) is `"text/plain"`, `"application/json"`, or ends with `"+json"`; otherwise keep `"application/json"` so JSON error payloads are never served as `text/html` or `application/xml` (Litestar v3 `#5210`).
  - In `src/py/vertebra/server/_responses.py`, pass the resolved content-type string (`f"{media_type}; charset=utf-8"` for `text/*`, `media_type` otherwise) into `_encode_text_body` and `_reject_body` so `_reject_body` raises `_UnrenderableMediaTypeError(msg, response_content_type=resolved_content_type)` (a subclass of `ImproperConfigurationError`).
- **`_DIRECT_SUBMIT_TYPES`**:
  - Keep existing imports `GrpcResponseStream` and `TopicSubscription` from `vertebra._vertebra` at `_responses.py:24,27` (do NOT import `GrpcResponseStream` from `vertebra.extensions.grpc`).
  - Update `_DIRECT_SUBMIT_TYPES: Final = (ArrowCursor, RustArrowCursor, StreamingStorageResponse, TopicSubscription, GrpcResponseStream)`.
- **`_await_async_item`**:
  - Add optional keyword parameter `content_type: ResponseContentType | None = None` to `_await_async_item` (`src/py/vertebra/server/_responses.py:956`):
    - When `content_type is not None and content_type.raw is not None`: apply `_apply_content_type(raw, request_id, status_code, content_type, ctx.type_encoders)` after awaiting `coro` (before `ctx.before_send` / `active_submit_raw` / `Response` submission) so custom `media_type` headers, `type_encoders`, falsy `text/*` empty bodies, and `_UnrenderableMediaTypeError` all run identically to sync routes.
    - When `content_type is None` or `content_type.raw is None`: preserve existing fast path, encoding non-raw results with `encode_json_bytes_with_encoders(raw, ctx.type_encoders)` when `ctx.type_encoders` is present.

## Test Matrix

- Extend `src/py/tests/unit/framework/test_response_content_type.py`:
  - Assert `ResponseContentType.__struct_config__.gc is True`.
  - Custom class encoded via route `type_encoders={CustomId: lambda v: str(v)}` on a `media_type=MediaType.MESSAGEPACK` route succeeds via `encode_msgpack_bytes_with_encoders` and decodes via `decode_msgpack`.
  - Unmatched type on a MsgPack route with `type_encoders` raises `TypeError` (not silent fallback).
  - Returning a `dict` from a `text/plain` route returns HTTP `500` with JSON body `{"status_code": 500, "detail": "Internal Server Error"}` and `content-type: text/plain; charset=utf-8`; returning a `dict` from a `text/html` or `application/xml` route returns HTTP `500` with JSON body and `content-type: application/json` (never labeling JSON errors as `text/html`).
  - `_await_async_item` with explicit `ResponseContentType` sets the route header on `str`/`bytes`, encodes MsgPack with `ctx.type_encoders`, returns empty body for `None` on `text/plain`, and raises `_UnrenderableMediaTypeError` -> `500` with `text/plain; charset=utf-8` on `dict` for `text/plain`.
- Extend `src/py/tests/unit/testing/test_background_response_and_direct_submit.py`:
  - Assert `TopicSubscription in _DIRECT_SUBMIT_TYPES` and `GrpcResponseStream in _DIRECT_SUBMIT_TYPES`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/utils/serializers/_msgpack.py src/py/vertebra/utils/serializers/__init__.py src/py/vertebra/server/_responses.py src/py/vertebra/framework/_exceptions.py src/py/tests/unit/framework/test_response_content_type.py src/py/tests/unit/testing/test_background_response_and_direct_submit.py
uv run --no-sync mypy src/py/vertebra/utils/serializers/_msgpack.py src/py/vertebra/utils/serializers/__init__.py src/py/vertebra/server/_responses.py src/py/vertebra/framework/_exceptions.py
uv run --no-sync pytest src/py/tests/unit/framework/test_response_content_type.py src/py/tests/unit/testing/test_background_response_and_direct_submit.py src/py/tests/unit/utils/test_serializers.py -q --tb=short
```

## Acceptance Criteria

- MsgPack routes honor route-level and app-level `type_encoders` via `encode_msgpack_bytes_with_encoders` in `utils/serializers/_msgpack.py` backed by `ch02`'s thread-local pool (zero `msgspec.msgpack.Encoder` construction or lock cache inside `_responses.py`).
- `ResponseContentType` is verified to remain `gc=True` (landed by `ch02:t21`).
- Unrenderable handler results on non-JSON routes produce HTTP `500` carrying the route's resolved `media_type` header.
- `TopicSubscription` and `GrpcResponseStream` are members of `_DIRECT_SUBMIT_TYPES`.
- `_await_async_item` accepts optional `content_type: ResponseContentType | None = None` cleanly.
- All targeted pytest, Ruff, and Mypy checks pass with zero errors.
