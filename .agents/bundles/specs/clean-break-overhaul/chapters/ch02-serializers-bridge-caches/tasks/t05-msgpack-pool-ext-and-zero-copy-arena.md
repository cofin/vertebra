---
type: Task
id: "ch02:t05"
chapter_id: ch02-serializers-bridge-caches
title: "Wire MsgPackSerializer ext_hook/pool & _zero_copy.py O(1) probes and bounded registry"
description: "Connect MsgPackSerializer to the unified thread-local pool with ext_hook and TypeForm support, replace _zero_copy.py stale encoders with the unified pool, add O(1) writable buffer export probes before encode_into, bound TypeCodecRegistry._cache, and fix _pyd_json_dec memoryview handling."
worksheet_format: full
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch02:t04"
read_set:
  - "src/py/vertebra/utils/serializers/_msgpack.py:1-127"
  - "src/py/vertebra/utils/serializers/_zero_copy.py:53-149"
  - "src/py/vertebra/utils/serializers/_zero_copy.py:202-370"
  - "src/py/vertebra/utils/serializers/_zero_copy.py:472-534"
  - "src/py/tests/unit/utils/test_serializers.py:250-325"
  - "src/py/tests/unit/utils/test_serializers.py:486-565"
files:
  - src/py/vertebra/utils/serializers/_msgpack.py
  - src/py/vertebra/utils/serializers/_zero_copy.py
tests:
  - src/py/tests/unit/utils/test_serializers.py
estimated_loc: 195
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 8a0d5302
sources:
  - id: serializers-msgpack
    resource: "repo:src/py/vertebra/utils/serializers/_msgpack.py::MsgPackSerializer"
    title: "MessagePack serializer engine and typed decoder cache"
  - id: serializers-zero-copy
    resource: "repo:src/py/vertebra/utils/serializers/_zero_copy.py::TypeCodecRegistry"
    title: "Thread-local bytearray arena and TypeCodecRegistry"
tags:
  - serializers
  - msgpack
  - zero-copy
  - gc-safety
  - free-threaded
completed_at: 2026-12-12T20:49:31Z
blocked_reason: null
---

## Objective & Scope Boundary

Wire `MsgPackSerializer` to the unified thread-local encoder pool from `ch02:t04` with `decimal_format`, `uuid_format`, `TypeForm`, and `ext_hook` support (`#339`, `#342`, `#343`, `#345`)[^serializers-msgpack]. Harden `_zero_copy.py` by adopting the unified pool, adding O(1) writable buffer export probes before `encode_into`, bounding `TypeCodecRegistry._cache` with lock-protected snapshot swaps, removing `gc=False` from `TypeCodecPlan`, adopting `is_struct_type`, and fixing `_pyd_json_dec` for `memoryview` inputs (`#339`, `#341`, `#344`, `#345`)[^serializers-zero-copy]. Update `test_serializers.py` to cover both `ch02:t02` (`BaseStruct` `gc=True`) and all serializer invariants.

Out of scope: downstream `alchemy/cache.py` `Ext` migration (`ch02:t13`) and envelope callers (`ch02:t07`).

## Bounded Read Manifest

- `src/py/vertebra/utils/serializers/_msgpack.py:1-127` — `MsgPackSerializer`, `decode_msgpack`, hooks.
- `src/py/vertebra/utils/serializers/_zero_copy.py:53-149` — `encode_json_into_arena`, `encode_msgpack_into_arena`, `encode_grpc_frame_into`.
- `src/py/vertebra/utils/serializers/_zero_copy.py:202-370` — `TypeCodecPlan`, `TypeCodecRegistry`, Pydantic JSON decoder closure.
- `src/py/vertebra/utils/serializers/_zero_copy.py:472-534` — `_ThreadLocalArena`, `_get_thread_*_encoder`, `_acquire_writable_grpc_buf`.
- `src/py/tests/unit/utils/test_serializers.py:250-325, 486-565` — `BaseStruct` GC assertions and typed-decoder cache tests.

## Symbol & Signature Contracts

1. **`src/py/vertebra/utils/serializers/_msgpack.py`**[^serializers-msgpack]:
   - `MsgPackSerializer.__init__(self, *, decimal_format: DecimalFormat = "string", uuid_format: MsgPackUuidFormat = "canonical") -> None`: drop dead `_encoder` from `__slots__` and `__init__` (zero external callers reference `MsgPackSerializer._encoder`), store `_decimal_format`, `_uuid_format`, `_decoder`, `_decoder_lock`, `_typed_decoders: dict[Any, Decoder[Any]]`, and `_ext_decoders: dict[tuple[Any, Any], Decoder[Any]]` (capped at `_MAX_TYPED_DECODERS = 1024`).
   - `encode_bytes` and `encode_into` obtain the calling thread's encoder from `get_thread_msgpack_encoder(enc_hook=_normalize_msgpack_enc_value, decimal_format=self._decimal_format, uuid_format=self._uuid_format)`.
   - `decode(self, raw: Buffer, *, type: Any = Any, ext_hook: Callable[[int, memoryview], Any] | None = None) -> Any` and top-level `decode_msgpack(raw: Buffer, *, type: Any = Any, ext_hook: Callable[[int, memoryview], Any] | None = None) -> Any` with `"TypeForm[T]"` overloads:
     - When `ext_hook is None`: preserve existing fast path using `_decoder` (for `Any`/`object`) and `_typed_decoders[type]` (immutable snapshot swap under `_decoder_lock`, cap 1024, unhashable fallback).
     - When `ext_hook is not None`: look up `(type, ext_hook)` in `_ext_decoders` (immutable snapshot swap under `_decoder_lock`, cap 1024, unhashable fallback) building `Decoder(type=type, dec_hook=_normalize_msgpack_dec_value, ext_hook=ext_hook)`.
2. **`src/py/vertebra/utils/serializers/_zero_copy.py`**[^serializers-zero-copy]:
   - Delete `_ThreadLocalArena.json_encoder`, `_ThreadLocalArena.msgpack_encoder`, `_get_thread_json_encoder`, and `_get_thread_msgpack_encoder`. Delegate `encode_json_into_arena`, `encode_msgpack_into_arena`, and `encode_grpc_frame_into` to `get_thread_json_encoder` / `get_thread_msgpack_encoder` from `_schema.py` (fixing the bug where the first `enc_hook` on a thread stuck forever).
   - Give `encode_json_into_arena(value: Any, *, enc_hook: Callable[[Any], Any] | None = None, offset: int = 0) -> memoryview` and `encode_msgpack_into_arena(value: Any, *, enc_hook: Callable[[Any], Any] | None = None, offset: int = 0) -> memoryview` an optional `enc_hook` parameter defaulting to `_normalize_supported_value` (imported from `_json.py`) and `_normalize_msgpack_enc_value` (imported from `_msgpack.py`) respectively when `enc_hook is None`.
   - In `TypeCodecRegistry._build_plan`: NEVER cache a thread-local `Encoder`'s bound `.encode` method inside process-global `TypeCodecRegistry._cache` (which is shared across threads under Python `3.14t`/`3.15t`). Instead, store module-level dispatch callables on `TypeCodecPlan.json_encoder` and `TypeCodecPlan.msgpack_encoder` that resolve the calling thread's encoder per call:
     - `_encode_zero_copy_json(value: Any) -> bytes`: `return get_thread_json_encoder(enc_hook=_default_zero_copy_enc_hook).encode(value)`
     - `_encode_zero_copy_msgpack(value: Any) -> bytes`: `return get_thread_msgpack_encoder(enc_hook=_default_zero_copy_enc_hook).encode(value)`
     - For Pydantic `msgpack_encoder` (`_pyd_mp_enc`): invoke `get_thread_msgpack_encoder(enc_hook=_default_zero_copy_enc_hook).encode(_ps.to_python(v, mode="json"))` on the calling thread.
     - Lift `_attrs_enc_hook` to module scope (it captures no per-plan state) and bind `_encode_attrs_json(value)` / `_encode_attrs_msgpack(value)` to invoke `get_thread_json_encoder(enc_hook=_attrs_enc_hook).encode(value)` and `get_thread_msgpack_encoder(enc_hook=_attrs_enc_hook).encode(value)` on the calling thread per call.
   - Add O(1) writable buffer export probe `_acquire_writable_arena_buf(attr_name: Literal["json_buf", "msgpack_buf", "grpc_buf"], offset: int) -> bytearray`:
     - Fetch `buf = getattr(_ARENA, attr_name)`.
     - Probe `ob_exports > 0` in O(1) before `encode_into`:
       - Inside `try:`: if `len(buf) > offset`: `buf.pop()`; else: `buf.append(0); buf.pop()`.
       - On `except BufferError:`: allocate `buf = bytearray(max(4096, offset))`, `setattr(_ARENA, attr_name, buf)`.
     - If `offset > 0 and len(buf) < offset`: `buf.extend(b"\x00" * (offset - len(buf)))`.
     - Return `buf`.
   - Use `_acquire_writable_arena_buf` in `encode_json_into_arena`, `encode_msgpack_into_arena`, and `_acquire_writable_grpc_buf` (removing post-encode `BufferError` retry loops that previously encoded payloads twice on view collision).
   - `TypeCodecPlan`: remove `gc=False` (holds `target_type: Any` and `Callable` fields, `#344`).
   - `TypeCodecRegistry`:
     - Add `_MAX_CACHE_SIZE: Final[int] = 1024`.
     - Replace unsynchronized in-place mutation `cls._cache[key] = plan` with lock-protected immutable dict snapshot swap under `cls._lock` with FIFO eviction when `len(updated) >= _MAX_CACHE_SIZE`, and unhashable `TypeError` fallback (returning the uncached `plan` without crashing).
     - Adopt `is_struct_type(target_type)` from `msgspec.inspect` instead of `is_cls and issubclass(target_type, msgspec.Struct)`.
     - Fix `_pyd_json_dec(buf, _vj=val_json)`: check `if isinstance(buf, bytes | bytearray | str): return _vj(buf)` else `return _vj(bytes(buf))` (fixes `pydantic_core.ValidationError` when decoding from `memoryview`).

## Edge Cases & Error Semantics

- **Pinned `memoryview` rotation**: Holding `mv1 = encode_json_into_arena(a, enc_hook=h1)` and calling `mv2 = encode_json_into_arena(b, enc_hook=h2)` on the same thread must detect `mv1` in O(1) BEFORE running `encode_into`, rotate `_ARENA.json_buf`, invoke `h2` (not stale `h1`), and leave `bytes(mv1)` intact and uncorrupted.
- **Empty exported `bytearray`**: Even when `len(buf) == 0` and a `memoryview(buf)` is held, `buf.append(0)` raises `BufferError` (unlike `buf.clear()`, which silently succeeds on empty buffers).
- **Caller-supplied `target_buf` in `encode_grpc_frame_into`**: If a caller supplies a locked `target_buf`, `BufferError` propagates directly rather than silently ignoring `target_buf`.
- **`BaseStruct` GC tests in `test_serializers.py`**: Update `test_base_struct_hierarchy_shared_struct_config` (line 286) and `test_base_struct_hierarchy_configs_immutability_and_wire_encoding` (lines 303–306) to assert `cfg.gc is True` and `gc.is_tracked(...) is True`.

## Public-Seam Test Blueprint

In `src/py/tests/unit/utils/test_serializers.py`:
- Update `BaseStruct`/`FrozenBaseStruct` GC assertions (`cfg.gc is True`, `gc.is_tracked(...) is True`).
- Verify `encode_json_into_arena` and `encode_msgpack_into_arena` work with `enc_hook` omitted (defaulting to `_normalize_supported_value` / `_normalize_msgpack_enc_value`) and honor distinct explicit `enc_hook` callables on the same thread (regression test for stale hook pinning). Verify a spy `enc_hook` runs once (not twice) when a prior `memoryview` stays held across a second encode call.
- Verify `decode_msgpack(..., ext_hook=...)` decodes custom `msgspec.msgpack.Ext` payloads cleanly, caches decoders per `(type, ext_hook)` up to 1,024 entries, and `MsgPackSerializer` drops dead `_encoder`.
- Verify `TypeCodecRegistry.compile` caps `_cache` at 1,024 entries, survives unhashable `Annotated` types, and decodes a Pydantic model from a `memoryview` without raising `ValidationError`. Verify 8 concurrent `threading.Barrier` threads invoke calling-thread pooled encoders per call rather than sharing Thread A's bound `Encoder.encode` method.
- Verify `TypeCodecPlan.__struct_config__.gc is True`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/utils/serializers/_msgpack.py src/py/vertebra/utils/serializers/_zero_copy.py src/py/tests/unit/utils/test_serializers.py
uv run --no-sync ruff format --check src/py/vertebra/utils/serializers/_msgpack.py src/py/vertebra/utils/serializers/_zero_copy.py src/py/tests/unit/utils/test_serializers.py
uv run --no-sync mypy src/py/vertebra/utils/serializers/_msgpack.py src/py/vertebra/utils/serializers/_zero_copy.py src/py/tests/unit/utils/test_serializers.py
uv run --no-sync pyright src/py/vertebra/utils/serializers/_msgpack.py src/py/vertebra/utils/serializers/_zero_copy.py
uv run --no-sync pytest src/py/tests/unit/utils/test_serializers.py -q --tb=short
```

## Acceptance Criteria

- `MsgPackSerializer` uses the unified thread-local pool (with dead `_encoder` removed), exposes `decimal_format`/`uuid_format`, and supports cached `ext_hook` decoding.
- `_zero_copy.py` defaults `enc_hook=None` on `encode_json_into_arena`/`encode_msgpack_into_arena` and resolves calling-thread pooled encoders per call in `TypeCodecPlan` without capturing bound methods in `_cache`. It also probes `bytearray` export locks in O(1) before `encode_into`, caps `TypeCodecRegistry._cache` at 1,024 with snapshot swaps, removes `gc=False` from `TypeCodecPlan`, and decodes Pydantic models from `memoryview`.
- All ruff, mypy, pyright, and pytest checks exit `0`.

## Notes & Discoveries

- Verified in live CPython 3.12: `bytearray.clear()` fails to raise `BufferError` on an exported empty `bytearray` and shrinks allocated capacity from 4,153 bytes to 57 bytes. Calling `buf.pop()` (for `len(buf) > max(offset, 0)`) or `buf.append(0); buf.pop()` detects exported views in O(1) for both empty and non-empty buffers without dropping arena capacity.
- Verified in live CPython 3.12 with `msgspec`: even when `cls.__struct_config__.gc is True`, `msgspec.Struct` instances holding only atomic values (`str`, `None`) remain lazily untracked (`gc.is_tracked(inst) is False`), and become tracked (`gc.is_tracked(inst) is True`) as soon as a container/GC-tracked field (such as `list[str]`) is held. `test_base_struct_hierarchy_configs_immutability_and_wire_encoding` verifies `gc.is_tracked(...) is True` on container-holding subclasses of all four `BaseStruct` hierarchy bases while `test_base_struct_hierarchy_shared_struct_config` asserts `cfg.gc is True`.
- Adding `TypeForm[T]` overloads to `MsgPackSerializer.decode` and `decode_msgpack` caused mypy to narrow dynamic `msgspec.defstruct(...)` returns to `msgspec.Struct`; typed test locals (`decoded: Any` and `local_struct: Any`) in `test_serializers.py` preserve strict mypy cleanliness.
