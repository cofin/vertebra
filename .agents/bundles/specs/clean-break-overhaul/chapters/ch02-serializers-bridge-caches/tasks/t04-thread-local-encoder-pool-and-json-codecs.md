---
type: Task
id: "ch02:t04"
chapter_id: ch02-serializers-bridge-caches
title: "Unify thread-local encoder pool & upgrade JSONSerializer codecs"
description: "Add the unified thread-local encoder pool in _schema.py keyed by (enc_hook, decimal_format, uuid_format, order), wire JSONSerializer to it with zero-copy Buffer|str decode, TypeForm, encode_lines/decode_lines, get_decoder, and to_json_builtins."
worksheet_format: full
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch02:t01"
  - "ch02:t02"
read_set:
  - "src/py/vertebra/utils/serializers/_schema.py:1-131"
  - "src/py/vertebra/utils/serializers/_json.py:1-250"
  - "src/py/vertebra/utils/serializers/__init__.py:1-96"
  - "src/py/tests/unit/utils/test_utils_core.py:345-405"
files:
  - src/py/vertebra/utils/serializers/_schema.py
  - src/py/vertebra/utils/serializers/_json.py
  - src/py/vertebra/utils/serializers/__init__.py
tests:
  - src/py/tests/unit/utils/test_utils_core.py
estimated_loc: 210
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 8a0d5302
sources:
  - id: serializers-schema
    resource: "repo:src/py/vertebra/utils/serializers/_schema.py::normalize_fallback_value"
    title: "Shared serializer fallback normalization and schema components"
  - id: serializers-json
    resource: "repo:src/py/vertebra/utils/serializers/_json.py::JSONSerializer"
    title: "JSON serializer engine and typed decoder cache"
  - id: serializers-init
    resource: "repo:src/py/vertebra/utils/serializers/__init__.py"
    title: "Public serializer re-exports"
tags:
  - serializers
  - msgspec
  - json
  - zero-copy
completed_at: 2026-12-12T20:40:28Z
blocked_reason: null
---

## Objective & Scope Boundary

Introduce a unified thread-local `msgspec` encoder pool in `src/py/vertebra/utils/serializers/_schema.py` keyed by `(enc_hook, decimal_format, uuid_format, order)` (`#339`, `#345`), and upgrade `src/py/vertebra/utils/serializers/_json.py` and `__init__.py` with `decimal_format`/`uuid_format` configuration, zero-copy `Buffer | str` decoding, `"TypeForm[T]"` overloads, `encode_lines`/`decode_lines` (`#342`), compiled `get_decoder`, and centralized `to_json_builtins` (`#343`)[^serializers-schema][^serializers-json][^serializers-init].

Out of scope: `_msgpack.py` and `_zero_copy.py` consumer wiring (`ch02:t05`, which depends directly on this task) and downstream caller migrations (`ch02:t06`, `ch02:t12`–`ch02:t19`).

## Bounded Read Manifest

- `src/py/vertebra/utils/serializers/_schema.py:1-131` — `normalize_fallback_value`, `schema_components`, `_UUIDTypeCache`.
- `src/py/vertebra/utils/serializers/_json.py:1-250` — `JSONSerializer`, `_CUSTOM_ENCODERS`, `encode_jsonl`, `decode_json`, `_normalize_supported_value`.
- `src/py/vertebra/utils/serializers/__init__.py:1-96` — eager and lazy exports in `__all__`.
- `src/py/tests/unit/utils/test_utils_core.py:345-405` — singleton and bounded typed-decoder tests.

## Symbol & Signature Contracts

1. **Unified Thread-Local Encoder Pool in `src/py/vertebra/utils/serializers/_schema.py`**[^serializers-schema]:
   - Define type aliases:
     - `type DecimalFormat = Literal["string", "number"] | Callable[[Decimal], Any]`
     - `type JsonUuidFormat = Literal["canonical", "hex"]`
     - `type MsgPackUuidFormat = Literal["canonical", "hex", "bytes"]`
     - `type EncoderOrder = Literal["deterministic", "sorted"] | None`
   - Define `_MAX_THREAD_ENCODERS: Final[int] = 64` and `_ThreadEncoderPool(threading.local)` holding `json_encoders: dict[tuple[Any, Any, str, EncoderOrder], msgspec.json.Encoder]` and `msgpack_encoders: dict[tuple[Any, Any, str], msgspec.msgpack.Encoder]`.
   - Export `get_thread_json_encoder(*, enc_hook: Callable[[Any], Any] | None = None, decimal_format: DecimalFormat = "string", uuid_format: JsonUuidFormat = "canonical", order: EncoderOrder = None) -> msgspec.json.Encoder`.
   - Export `get_thread_msgpack_encoder(*, enc_hook: Callable[[Any], Any] | None = None, decimal_format: DecimalFormat = "string", uuid_format: MsgPackUuidFormat = "canonical") -> msgspec.msgpack.Encoder`.
   - Lookups construct the tuple key, check the per-thread dict without locking, evict the oldest key (`del pool[next(iter(pool))]`) when `len(pool) >= _MAX_THREAD_ENCODERS`, and fall back to returning a fresh uncached `Encoder(...)` when `TypeError` occurs for unhashable `enc_hook` or `decimal_format` callables.
   - Update `normalize_fallback_value` to check `msgspec.inspect.is_struct(value)` before `_dump_msgspec_fields(value)`. Keep `isinstance(value, Decimal)` fallback only if reached via custom hooks when `decimal_format` is not invoked natively.
2. **Upgraded `JSONSerializer` and helpers in `src/py/vertebra/utils/serializers/_json.py`**[^serializers-json]:
   - `JSONSerializer.__init__(self, *, decimal_format: DecimalFormat = "string", uuid_format: JsonUuidFormat = "canonical") -> None`: store `_decimal_format`, `_uuid_format`, allocate a dedicated eager `_encoder: Final[Encoder] = Encoder(enc_hook=_normalize_supported_value, decimal_format=decimal_format, uuid_format=uuid_format)` separate from `_ThreadEncoderPool` (never pointing to a thread-local encoder, because `src/rs/vertebra-py/src/asgi/finalize.rs:363` caches `JSONSerializer.default()._encoder.encode` process-wide and `src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py:870` reads it directly), drop dead `_sorted_encoder` from `__slots__` and `__init__`, and initialize `_decoder`, `_decoder_lock`, `_typed_decoders`.
   - `encode_bytes`, `encode_sorted`, `encode_into`, and `encode_lines` pull calling-thread encoders via `get_thread_json_encoder(enc_hook=_normalize_supported_value, decimal_format=self._decimal_format, uuid_format=self._uuid_format, order=...)` (with `order="sorted"` for `encode_sorted`).
   - `encode_lines(self, items: Iterable[Any]) -> bytes`: delegates directly to `encoder.encode_lines(items)` (emits standard NDJSON with trailing `\n` on non-empty iterables, `b""` on empty).
   - `encode_jsonl(self, items: Iterable[Any], *, as_bytes: bool = False) -> str | bytes`: calls `encoded = self.encode_lines(items).removesuffix(b"\n")` and returns `encoded if as_bytes else encoded.decode("utf-8")` (preserving the exact non-trailing-newline contract asserted by `test_serializers.py`).
   - `get_decoder[T](self, target_type: "TypeForm[T]") -> Callable[[Buffer | str], T]` (plus untyped overload): returns `self._decoder.decode` when `target_type is Any or target_type is object`, else caches and returns `Decoder(type=target_type).decode` using the lock-free snapshot-swap `_typed_decoders` cache (capped at `1024`).
   - `decode(self, data: Buffer | str, *, decode_bytes: bool = True, type: Any = Any) -> Any`:
     - If `not decode_bytes and isinstance(data, bytes)`: return `data`.
     - Pass `data` directly (zero-copy `memoryview`, `bytearray`, `bytes`, or `str` without `.encode("utf-8")` copying) into `self._decoder.decode(data)` or cached `decoder.decode(data)`.
   - `decode_lines(self, data: Buffer | str, *, type: Any = Any) -> list[Any]`: uses cached `Decoder(type=type).decode_lines(data)` (or `self._decoder.decode_lines(data)` when `type is Any or type is object`).
   - Provide `"TypeForm[T]"` overloads (importing `TypeForm` under `if TYPE_CHECKING: from typing_extensions import TypeForm`, and `Buffer` from `collections.abc`) on `JSONSerializer.decode`, `JSONSerializer.decode_lines`, `decode_json`, and `decode_json_lines`.
   - Add top-level functions:
     - `encode_json_lines(items: Iterable[Any]) -> bytes`
     - `decode_json_lines(data: Buffer | str, *, type: Any = Any) -> list[Any]` (with `"TypeForm[T]"` overload)
     - `to_json_builtins(data: Any) -> Any`: delegates to `msgspec.to_builtins(data, str_keys=True, enc_hook=_normalize_supported_value)`.
   - Preserve `_CUSTOM_ENCODERS` and `_CUSTOM_ENCODER_LOCK` contract in `encode_json_bytes_with_encoders` (tested directly by `test_serializers.py`).
3. **Public exports in `src/py/vertebra/utils/serializers/__init__.py`**[^serializers-init]:
   - Export `decode_json_lines`, `encode_json_lines`, and `to_json_builtins` alongside existing symbols in `__all__`.

## Edge Cases & Error Semantics

- **Rust `finalize.rs` compatibility and free-threaded safety**: `src/rs/vertebra-py/src/asgi/finalize.rs:363` resolves `JSONSerializer.default()._encoder.encode` once at startup. Keep `self._encoder` as a dedicated eager `Encoder` instance distinct from `_ThreadEncoderPool` so worker threads never alias the initializing thread's pooled encoder, and remove dead `_sorted_encoder`.
- **Zero-copy `str` and `memoryview` decode**: `JSONSerializer.decode(memoryview(b'{"a":1}'))` and `JSONSerializer.decode('{"a":1}')` must both succeed without intermediate `bytes` allocation; `decode_json(b'raw', decode_bytes=False)` still returns `b'raw'`.
- **Empty and blank-line NDJSON**: `encode_json_lines([]) == b""`, `encode_json_lines([{"a": 1}]) == b'{"a":1}\n'`, `encode_jsonl([{"a": 1}], as_bytes=True) == b'{"a":1}'`, `decode_json_lines("\n{\"a\":1}\n   \n{\"a\":2}\n") == [{"a": 1}, {"a": 2}]`.
- **Decimal & UUID format variants**: `JSONSerializer(decimal_format="number").encode_bytes(Decimal("1.5")) == b"1.5"`, `JSONSerializer(decimal_format="string").encode_bytes(Decimal("1.5")) == b'"1.5"'`, `JSONSerializer(uuid_format="hex").encode_bytes(u)` emits 32-char hex string without hyphens.
- **Unhashable hooks / types**: Unhashable `enc_hook` or `Annotated[int, {"x": 1}]` target bypasses the cache without raising `TypeError`.

## Public-Seam Test Blueprint

In `src/py/tests/unit/utils/test_utils_core.py`:
- Verify `get_thread_json_encoder` returns distinct encoders when `(enc_hook, decimal_format, uuid_format, order)` differs, reuses identical keys on the same thread, isolates across threads, caps per-thread entries at 64, and handles unhashable callables without error.
- Verify `JSONSerializer(decimal_format="number", uuid_format="hex")` encodes `Decimal` as JSON number and `UUID` as hex string, while default `JSONSerializer.default()` keeps `"string"` / `"canonical"`.
- Verify `decode_json` accepts `memoryview`, `bytearray`, `bytes`, and `str` zero-copy, and `encode_json_lines` / `decode_json_lines` round-trip typed `msgspec.Struct` sequences including blank lines and empty inputs.
- Verify `to_json_builtins` matches `decode_json(encode_json_bytes(...))` on `CamelizedBaseStruct`, `datetime`, `date`, `UUID`, `Decimal`, `Enum`, and raises `TypeError` on unsupported objects.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/utils/serializers/_schema.py src/py/vertebra/utils/serializers/_json.py src/py/vertebra/utils/serializers/__init__.py src/py/tests/unit/utils/test_utils_core.py
uv run --no-sync ruff format --check src/py/vertebra/utils/serializers/_schema.py src/py/vertebra/utils/serializers/_json.py src/py/vertebra/utils/serializers/__init__.py src/py/tests/unit/utils/test_utils_core.py
uv run --no-sync mypy src/py/vertebra/utils/serializers/_schema.py src/py/vertebra/utils/serializers/_json.py src/py/vertebra/utils/serializers/__init__.py src/py/tests/unit/utils/test_utils_core.py
uv run --no-sync pyright src/py/vertebra/utils/serializers/_schema.py src/py/vertebra/utils/serializers/_json.py src/py/vertebra/utils/serializers/__init__.py
uv run --no-sync pytest src/py/tests/unit/utils/test_utils_core.py -q --tb=short
```

## Acceptance Criteria

- Unified thread-local pool in `_schema.py` keys JSON encoders by `(enc_hook, decimal_format, uuid_format, order)` and MsgPack encoders by `(enc_hook, decimal_format, uuid_format)`.
- `JSONSerializer.decode` accepts `Buffer | str` without UTF-8 encoding `str` or copying `memoryview`.
- `encode_json_lines`, `decode_json_lines`, `to_json_builtins`, and `JSONSerializer.get_decoder` are implemented, typed with `TypeForm`, and exported from `vertebra.utils.serializers`.
- `JSONSerializer.default()._encoder` remains a dedicated eager `Encoder` separate from `_ThreadEncoderPool` for Rust `finalize.rs`, and dead `_sorted_encoder` is removed from `JSONSerializer`.
- All ruff, mypy, pyright, and pytest checks exit `0`.

## Notes & Discoveries

- Verified against live `msgspec 0.23.0`: `Encoder.encode_lines` always terminates non-empty outputs with `\n`, whereas existing `encode_jsonl` tests assert no trailing `\n`; `.removesuffix(b"\n")` keeps `encode_jsonl` backward-clean while exposing canonical NDJSON via `encode_lines` / `encode_json_lines`.
