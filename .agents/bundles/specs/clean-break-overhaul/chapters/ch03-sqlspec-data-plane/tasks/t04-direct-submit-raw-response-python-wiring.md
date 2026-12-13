---
type: Task
id: "ch03:t04"
chapter_id: ch03-sqlspec-data-plane
title: "Register RawJsonResponse and RawMsgPackResponse in _vertebra.pyi, _DIRECT_SUBMIT_TYPES, and _fastpath_core.py"
description: "Add full type stubs for RawJsonResponse and RawMsgPackResponse in _vertebra.pyi, register both types in _DIRECT_SUBMIT_TYPES and _responses.py special-return paths, and recognize both in _fastpath_core.py."
worksheet_format: full
status: stable
state: completed
priority: P0
verification_strategy: behavior_tdd
depends_on:
  - "ch03:t01"
  - "ch03:t03"
  - "ch03:t17"
  - "ch03:t18"
  - "ch03:t36"
read_set:
  - "src/py/vertebra/_vertebra.pyi:1-136"
  - "src/py/vertebra/_vertebra.pyi:375-420"
  - "src/py/vertebra/server/_responses.py:76-150"
  - "src/py/vertebra/server/_responses.py:476-547"
  - "src/py/vertebra/server/_responses.py:930-1118"
  - "src/py/vertebra/server/_responses.py:1413-1583"
  - "src/py/vertebra/server/_fastpath_core.py:106-161"
  - "src/py/tests/unit/server/test_zero_copy_buffer.py:1-152"
  - "src/py/tests/unit/server/test_dispatch.py:1-148"
files:
  - src/py/vertebra/framework/openapi.py
  - src/py/vertebra/__init__.py
  - src/py/vertebra/_vertebra.pyi
  - src/py/vertebra/server/_responses.py
  - src/py/vertebra/server/_fastpath_core.py
tests:
  - src/py/tests/unit/framework/test_openapi_params_and_generics.py
  - src/py/tests/unit/server/test_zero_copy_buffer.py
  - src/py/tests/unit/server/test_dispatch.py
estimated_loc: 120
plan_revision: 4
plan_commit: adc70241
state_revision: 1
claimed_by: null
claimed_at: null
commit: 2132447a
sources:
  - id: server-responses
    resource: "repo:src/py/vertebra/server/_responses.py::_DIRECT_SUBMIT_TYPES"
    title: "Direct-submit response registry and response coercion"
  - id: fastpath-core
    resource: "repo:src/py/vertebra/server/_fastpath_core.py::serialize_fastpath_special_result"
    title: "Fast-path response tuple coercion"
  - id: vertebra-pyi
    resource: "repo:src/py/vertebra/_vertebra.pyi::Response"
    title: "Stub declarations for vertebra._vertebra extension"
tags:
  - server
  - responses
  - stubs
  - zero-copy
---

# Task ch03:t04: Register `RawJsonResponse` and `RawMsgPackResponse` in `_vertebra.pyi`, `_DIRECT_SUBMIT_TYPES`, and `_fastpath_core.py`

## Objective & Scope Boundary

Wire the new Rust `RawJsonResponse` and `RawMsgPackResponse` types into Python typing stubs, the server direct-submit response registry, and the fast-path dispatcher so handlers returning either type submit directly without re-encoding or copying into Python `bytes`[^server-responses][^fastpath-core][^vertebra-pyi].

In scope:
- Complete stub declarations for `RawJsonResponse` and `RawMsgPackResponse` in `src/py/vertebra/_vertebra.pyi` (passing `mypy.stubtest vertebra._vertebra` after rebuilding `make dev-ext EXT=core`).
- Adding `RawJsonResponse` and `RawMsgPackResponse` to `_DIRECT_SUBMIT_TYPES` and wiring zero-copy submission through `_coerce_response`, `_submit_coerced`, `_await_async_item`, `_dispatch_special_return`, and `_submit_fastpath_tuple` in `src/py/vertebra/server/_responses.py` (never depending on pass-through `submit_response_raw` shims).
- Recognizing `RawJsonResponse` and `RawMsgPackResponse` in `src/py/vertebra/server/_fastpath_core.py::serialize_fastpath_special_result` via `to_fastpath_tuple(...)`, preserving the `tuple[int, list[tuple[bytes, bytes]], bytes | memoryview] | None` return type.
- Python unit tests verifying PEP 3118 `memoryview`, read-only rejection, `"application/x-msgpack"` parity, `_DIRECT_SUBMIT_TYPES` dispatch, and `to_fastpath_tuple` zero-copy `Response.from_buffer` integration.

Out of scope:
- Rust implementation of `RawJsonResponse` / `RawMsgPackResponse` (completed in `ch03:t03`).
- `ArrowCursor` stub additions (owned by `ch03:t15`) and `duckdb_bootstrap_statements` stub default flips (owned by `ch03:t12`).

## Bounded Read Manifest

- `src/py/vertebra/_vertebra.pyi:1-136` and `:375-420` cover module exports, typing imports and the `Response` stub.
- `src/py/vertebra/server/_responses.py:76-150`: `_DIRECT_SUBMIT_TYPES`, `_MSGPACK_MEDIA_TYPE`, and imports from `vertebra._vertebra`.
- `src/py/vertebra/server/_responses.py:476-547`: `_coerce_response` (`Response.from_buffer` at lines 493 and 525) and `_direct_submit_status`.
- `src/py/vertebra/server/_responses.py:930-1118`: `_submit_coerced`, `_await_async_item`, and `_is_potential_special_return`.
- `src/py/vertebra/server/_responses.py:1413-1583`: `_submit_fastpath_tuple` and `_dispatch_special_return`.
- `src/py/vertebra/server/_fastpath_core.py:106-161`: `serialize_fastpath_special_result`.
- `src/py/tests/unit/server/test_zero_copy_buffer.py:1-152`: PEP 3118 zero-copy response buffer tests.
- `src/py/tests/unit/server/test_dispatch.py:1-148`: route dispatch and direct-submit tests.

## Symbol & Signature Contracts

### `src/py/vertebra/_vertebra.pyi`

Declare both classes with `collections.abc.Buffer` inheritance so static type checkers recognize PEP 3118 compatibility:
```python
class RawJsonResponse(Buffer):
    def __init__(
        self,
        payload: bytes | bytearray | memoryview | str | Buffer,
        status: int = 200,
        headers: Sequence[tuple[str | bytes, str | bytes]] | Mapping[str, str] | None = None,
    ) -> None: ...
    @classmethod
    def _from_bytes_capsule(
        cls,
        capsule: object,
        status: int = 200,
        headers: Sequence[tuple[str | bytes, str | bytes]] | Mapping[str, str] | None = None,
    ) -> RawJsonResponse: ...
    @property
    def body(self) -> bytes: ...
    @property
    def status(self) -> int: ...
    @property
    def status_code(self) -> int: ...
    @property
    def media_type(self) -> str: ...
    @property
    def headers(self) -> list[tuple[str, str]]: ...
    def __len__(self) -> int: ...
    def __bytes__(self) -> bytes: ...
    def __buffer__(self, flags: int, /) -> memoryview: ...
    def __release_buffer__(self, buffer: memoryview, /) -> None: ...
    def buffer_view(self) -> memoryview: ...
    def to_fastpath_tuple(
        self,
        status: int | None = None,
        headers: Sequence[tuple[str | bytes, str | bytes]] | Mapping[str, str] | None = None,
    ) -> tuple[int, list[tuple[bytes, bytes]], memoryview]: ...
```
Declare `RawMsgPackResponse(Buffer)` identically except `payload` omits `str`.

### `src/py/vertebra/server/_responses.py`

1. Import `RawJsonResponse` and `RawMsgPackResponse` from `vertebra._vertebra`.
2. Add both to `_DIRECT_SUBMIT_TYPES: Final[tuple[type[Any], ...]]` so `_is_potential_special_return` and `_apply_content_type` recognize them immediately without encoding them as JSON.
3. In `_dispatch_special_return` (invoked by both `_submit_coerced` and `_await_async_item`) and `_coerce_response`:
   - Route `RawJsonResponse` and `RawMsgPackResponse` via `serialize_fastpath_special_result(raw, default_status=status_code)` into `_submit_fastpath_tuple` (`Response.from_buffer` at line 1424), submitting the returned `memoryview` zero-copy with zero `msgspec.json.encode` or `.body` copy.
   - Align `_direct_submit_status` with dispatch. Honor explicit `Response` status, valid response tuples and direct response types, including background wrappers. For raw JSON and MessagePack responses, apply the same route-default rule as `serialize_fastpath_special_result`.
   - Ordinary result data, including dataclasses or structs with integer `status` or `status_code` fields, uses the route default. Do not encode the body to determine the status.

### `src/py/vertebra/server/_fastpath_core.py`

1. Import `RawJsonResponse` and `RawMsgPackResponse` from `vertebra._vertebra`.
2. In `serialize_fastpath_special_result(result, *, default_status=200)` (before `isinstance(result, msgspec.Struct)`):
   - Check `if isinstance(result, (RawJsonResponse, RawMsgPackResponse)):`
   - Resolve status matching `Response` precedence (preserve explicit non-200 status set on `result`, or pass `default_status` when `result.status == 200 and default_status != 200`), and return `result.to_fastpath_tuple(status=resolved_status)` (whose third element is `memoryview`, satisfying `tuple[int, list[tuple[bytes, bytes]], bytes | memoryview]`).

## Edge Cases & Error Semantics

- **Explicit response status vs. route default status**: Returning `RawJsonResponse(b'{"id":1}', status=201)` from a default-200 route emits HTTP 201; returning `RawJsonResponse(b'{"id":1}')` from a `@post(..., status_code=201)` route emits HTTP 201 matching `Response` rules in `_responses.py`.
- **Response headers merge**: Route-level default headers merge with `RawJsonResponse.headers` without duplicating `content-type`.
- **Media type consistency**: `RawMsgPackResponse.media_type` and default `content-type` header match `_MSGPACK_MEDIA_TYPE` (`"application/x-msgpack"`).
- **Stubtest parity**: Every method, signature default, and property in `_vertebra.pyi` matches the compiled `vertebra._vertebra` extension so `python -m mypy.stubtest vertebra._vertebra` exits 0.

## Public-Seam Test Blueprint

- `src/py/tests/unit/server/test_zero_copy_buffer.py`:
  - `test_raw_json_response_pep3118_readonly_and_fastpath_tuple`: verify `memoryview(resp)` matches payload bytes, `mv.readonly is True`, writing raises `TypeError`, `len(resp)` and `bytes(resp)` match, and `to_fastpath_tuple()` returns `(200, [(b"content-type", b"application/json")], mv)` where `isinstance(mv, memoryview)` and `bytes(mv) == payload`.
  - `test_raw_msgpack_response_rejects_str_and_exports_buffer`: verify `RawMsgPackResponse("abc")` raises `TypeError`, valid bytes export read-only `memoryview`, `media_type == "application/x-msgpack"`, and `to_fastpath_tuple()` carries `(b"content-type", b"application/x-msgpack")` with a `memoryview` body.
- `src/py/tests/unit/server/test_dispatch.py`:
  - `test_dispatch_raw_json_and_msgpack_responses_direct_submit`: dispatch sync and async handlers returning `RawJsonResponse` and `RawMsgPackResponse` (including custom status and headers) and verify exact HTTP status, `content-type` (`application/json` / `application/x-msgpack`), and untouched payload bytes with zero re-encoding.

Expose the response classes from the lazy package root. Use the declared route status and the correct wire media type in both OpenAPI builders.

## Verification

```bash
make dev-ext EXT=core
uv run --no-sync ruff check src/py/vertebra/_vertebra.pyi src/py/vertebra/server/_responses.py src/py/vertebra/server/_fastpath_core.py src/py/tests/unit/server/test_zero_copy_buffer.py src/py/tests/unit/server/test_dispatch.py
uv run --no-sync mypy src/py/vertebra/server/_responses.py src/py/vertebra/server/_fastpath_core.py
uv run --no-sync python -m mypy.stubtest vertebra._vertebra
uv run --no-sync pytest src/py/tests/unit/server/test_zero_copy_buffer.py src/py/tests/unit/server/test_dispatch.py -q --tb=short
```

## Acceptance Criteria

- [ ] `_vertebra.pyi` declares `RawJsonResponse` and `RawMsgPackResponse` with `to_fastpath_tuple(...) -> tuple[int, list[tuple[bytes, bytes]], memoryview]` and passes `python -m mypy.stubtest vertebra._vertebra`.
- [ ] `_DIRECT_SUBMIT_TYPES`, `_dispatch_special_return`, `_coerce_response`, and `serialize_fastpath_special_result` route both types straight to zero-copy `Response.from_buffer` submission without re-encoding.
- [ ] Unit tests in `test_zero_copy_buffer.py` and `test_dispatch.py`, `ruff check`, and `mypy` pass.

## Notes & Discoveries

- `Makefile` invokes `uv run --no-sync python -m mypy.stubtest vertebra._vertebra` directly without an external allowlist file.
