---
type: Task
id: "ch02:t07"
chapter_id: ch02-serializers-bridge-caches
title: "Cut envelope buffer copies in cache/_keys.py, broker/dbrpc.py & wasm/__init__.py"
description: "Encode cache and DBRPC framed envelopes in a single pre-prefixed buffer with encode_msgpack_into, decode cache envelopes over memoryview subviews, route WASM calls through thread-local arenas, and remove gc=False on cyclic DBRPC and WASM structs."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch02:t05"
  - "ch02:t10"
read_set:
  - "src/py/vertebra/cache/_keys.py:1-15"
  - "src/py/vertebra/cache/_keys.py:254-268"
  - "src/py/vertebra/extensions/broker/dbrpc.py:85-147"
  - "src/py/vertebra/wasm/__init__.py:42-125"
  - "src/py/vertebra/wasm/__init__.py:453-549"
files:
  - src/py/vertebra/cache/_keys.py
  - src/py/vertebra/extensions/broker/dbrpc.py
  - src/py/vertebra/wasm/__init__.py
tests:
  - src/py/tests/unit/cache/test_cache.py
  - src/py/tests/unit/extensions/broker/test_transport.py
  - src/py/tests/unit/wasm/test_wasm.py
estimated_loc: 135
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 8a0d5302
sources:
  - id: cache-keys
    resource: "repo:src/py/vertebra/cache/_keys.py::_encode_envelope"
    title: "Object-storage cache envelope framing"
  - id: broker-dbrpc
    resource: "repo:src/py/vertebra/extensions/broker/dbrpc.py::encode_dbrpc_request"
    title: "Binary DBRPC request and response framing"
  - id: wasm-host
    resource: "repo:src/py/vertebra/wasm/__init__.py::WASMPluginHost"
    title: "WASM JSON and MessagePack host dispatch"
tags:
  - zero-copy
  - buffers
  - cache
  - dbrpc
  - wasm
  - gc-safety
completed_at: 2026-12-12T21:18:59Z
blocked_reason: null
---

## Objective & Scope Boundary

Eliminate intermediate envelope buffer copies across `src/py/vertebra/cache/_keys.py`, `src/py/vertebra/extensions/broker/dbrpc.py`, and `src/py/vertebra/wasm/__init__.py` (`#342`), and remove `gc=False` on the cyclic-capable `DBRPCRequest`, `DBRPCResponse`, `WASMHttpEnvelope`, `WASMHttpResponse`, `WASMSandboxPolicy`, and `WASMModuleConfig` structs (`#344`)[^cache-keys][^broker-dbrpc][^wasm-host].

Out of scope: cache backend storage engines (`ch04`) and Rust DBRPC broker framing (`ch03`).

## Bounded Read Manifest

- `src/py/vertebra/cache/_keys.py:1-15, 254-268` — `_ENVELOPE_MAGIC`, `_encode_envelope`, `_decode_envelope`.
- `src/py/vertebra/extensions/broker/dbrpc.py:85-147` — `DBRPCRequest`, `DBRPCResponse`, `encode_dbrpc_request`, `decode_dbrpc_request`.
- `src/py/vertebra/wasm/__init__.py:42-125, 453-549` — WASM envelope, policy, and module-config structs (`WASMHttpEnvelope` through `WASMModuleConfig`), `call_json`, `call_msgpack`, `dispatch_http`.

## Contracts & Edge Cases

1. **`src/py/vertebra/cache/_keys.py`**[^cache-keys]:
   - `_encode_envelope(value: bytes, deadline: float | None) -> bytes`: allocate `buf = bytearray(_ENVELOPE_MAGIC)`, call `encode_msgpack_into((deadline, value), buf, len(_ENVELOPE_MAGIC))`, and return `bytes(buf)` (eliminating the `encode_msgpack_bytes` allocation + `_ENVELOPE_MAGIC + ...` concatenation copy).
   - `_decode_envelope(raw: bytes | bytearray | memoryview) -> tuple[float | None, bytes]`: wrap via `view = memoryview(raw)`, verify `len(view) >= len(_ENVELOPE_MAGIC)` and `view[:len(_ENVELOPE_MAGIC)] == _ENVELOPE_MAGIC`, then decode `decode_msgpack(view[len(_ENVELOPE_MAGIC):], type=tuple[float | None, bytes])` (eliminating the `raw[len(_ENVELOPE_MAGIC):]` bytes copy).
2. **`src/py/vertebra/extensions/broker/dbrpc.py`**[^broker-dbrpc]:
   - Remove `gc=False` from `DBRPCRequest` (`params: tuple[Any, ...] | None`) and `DBRPCResponse` (`rows: tuple[tuple[Any, ...], ...] | None`). Keep `DBRPCHeader` `gc=False` (five `int` fields only).
   - `encode_dbrpc_request(request: DBRPCRequest) -> bytes`: validate `request.version == DBRPC_VERSION` and `op_code = DBRPCOp(request.op)`, allocate `buf = bytearray(DBRPC_HEADER_SIZE)`, call `DBRPC_HEADER_STRUCT.pack_into(buf, 0, request.version, int(op_code), request.request_id, request.lease_slot, request.lease_generation)`, call `encode_msgpack_into(request, buf, DBRPC_HEADER_SIZE)`, and return `bytes(buf)` (eliminating both `DBRPCHeader` instantiation, `header().encode()`, and `+ encode_msgpack_bytes(...)` copy).
3. **`src/py/vertebra/wasm/__init__.py`**[^wasm-host]:
   - Remove `gc=False` from `WASMHttpEnvelope` (`headers: list[tuple[str, str]]`), `WASMHttpResponse` (`headers: list[tuple[str, str]]`), `WASMSandboxPolicy` (`env_vars: dict[str, str]`), and `WASMModuleConfig` (`policy: WASMSandboxPolicy | None`) so the entire WASM configuration and envelope graph is GC-safe.
   - In `WASMPluginHost.call_json` and `WASMPluginHost.call_msgpack`:
     - Replace per-call `buf = bytearray(256); encode_*_into(payload, buf, 0); mv = memoryview(buf)` with `mv = encode_json_into_arena(payload)` / `mv = encode_msgpack_into_arena(payload)` (reusing the O(1)-probed thread-local arena and default `enc_hook=None` from `ch02:t05`, without importing private `_normalize_*` hooks).
     - Wrap the `max_memory_bytes` check, `_invoke_host_export` / `call_export`, and `raw_out` / `raw_res` decoding inside `try: ... finally: mv.release()`. Keeping decoding inside the `try` block prevents `ValueError` if a host export returns `mv` or a subview directly, while `finally` releases the arena buffer immediately.
     - Before leaving the `try` block, check whether the returned result is a `memoryview` backed by `mv.obj` (`isinstance(result, memoryview) and result.obj is mv.obj`, such as `return_type is Any` or `memoryview`). Copy it to `bytes(result)` (or `memoryview(bytes(result))` when `return_type is memoryview`) so `mv.release()` never invalidates the caller's value or leaves the arena pinned.
     - For `call_json` host exports returning `bytes | bytearray | memoryview | str`, pass `raw_out` straight to `decode_json(raw_out, type=return_type)` or `TypeCodecRegistry.compile(return_type).decode_buffer(raw_out, format="json")` without extra `str()` / `bytes()` conversions.

## Test Matrix

- `test_cache.py`: `_encode_envelope` + `_decode_envelope` round-trip payloads with `deadline=None` and `deadline=123.45`, accept `memoryview` input to `_decode_envelope`, and reject truncated or bad-magic frames with `ValueError`.
- `test_transport.py`: `encode_dbrpc_request` produces byte-identical wire output to the 23-byte little-endian header + msgpack body, rejects invalid version/op with `ValueError`, and `DBRPCRequest`/`DBRPCResponse` report `__struct_config__.gc is True` while `DBRPCHeader.__struct_config__.gc is False`.
- `test_wasm.py`: repeated `call_json` / `call_msgpack` calls reuse the thread-local arena without corrupting returned values, an echo host export returning `mv` or `mv[:]` directly decodes cleanly before `mv.release()` (and detaches aliased `memoryview` results when `return_type is Any` or `memoryview`), `max_memory_bytes` and `epoch_timeout_ms` enforcement release `mv` on error, and `WASMHttpEnvelope`, `WASMHttpResponse`, `WASMSandboxPolicy`, and `WASMModuleConfig` report `__struct_config__.gc is True`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/cache/_keys.py src/py/vertebra/extensions/broker/dbrpc.py src/py/vertebra/wasm/__init__.py src/py/tests/unit/cache/test_cache.py src/py/tests/unit/extensions/broker/test_transport.py src/py/tests/unit/wasm/test_wasm.py
uv run --no-sync ruff format --check src/py/vertebra/cache/_keys.py src/py/vertebra/extensions/broker/dbrpc.py src/py/vertebra/wasm/__init__.py
uv run --no-sync mypy src/py/vertebra/cache/_keys.py src/py/vertebra/extensions/broker/dbrpc.py src/py/vertebra/wasm/__init__.py
uv run --no-sync pytest src/py/tests/unit/cache/test_cache.py src/py/tests/unit/extensions/broker/test_transport.py src/py/tests/unit/wasm/test_wasm.py -q --tb=short
```

## Acceptance Criteria

- `_encode_envelope` and `encode_dbrpc_request` write prefix + msgpack body into a single `bytearray` via `encode_msgpack_into`, and `_decode_envelope` reads payload bytes via `memoryview`.
- `WASMPluginHost.call_json` and `call_msgpack` call `encode_json_into_arena(payload)` / `encode_msgpack_into_arena(payload)` with default hooks, wrap both host invocation and `raw_out` decoding inside `try ... finally: mv.release()`, and detach any returned `memoryview` aliasing `mv`.
- Cyclic DBRPC and WASM structs run with `gc=True` while `DBRPCHeader` keeps `gc=False`.
- All ruff, mypy, and pytest checks exit `0`.
