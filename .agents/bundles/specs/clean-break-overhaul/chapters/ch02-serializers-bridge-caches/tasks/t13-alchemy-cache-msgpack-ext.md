---
type: Task
id: "ch02:t13"
chapter_id: ch02-serializers-bridge-caches
title: "Adopt msgspec.msgpack.Ext in extensions/alchemy/cache.py"
description: "Replace single-key sentinel marker dicts on MessagePack model cache serialization with compact msgspec.msgpack.Ext type codes decoded in C via decode_msgpack(..., ext_hook=...)."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch02:t05"
  - "ch02:t10"
read_set:
  - "src/py/vertebra/extensions/alchemy/cache.py:180-240"
  - "src/py/vertebra/extensions/alchemy/cache.py:559-605"
  - "src/py/tests/unit/extensions/alchemy/test_cache.py:230-255"
files:
  - src/py/vertebra/extensions/alchemy/cache.py
tests:
  - src/py/tests/unit/extensions/alchemy/test_cache.py
estimated_loc: 115
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 8a0d5302
sources:
  - id: alchemy-cache
    resource: "repo:src/py/vertebra/extensions/alchemy/cache.py::msgspec_model_serializer"
    title: "Advanced Alchemy model serializer and cache region"
tags:
  - alchemy
  - msgpack
  - serializers
  - cache
completed_at: 2026-12-12T21:15:27Z
blocked_reason: null
---

## Objective & Scope Boundary

Replace the MessagePack sentinel marker dictionaries (`{"__vtb_uuid__": ...}`, `{"__vtb_dt__": ...}`, `{"__vtb_date__": ...}`, `{"__vtb_time__": ...}`, `{"__vtb_dec__": ...}`) in `src/py/vertebra/extensions/alchemy/cache.py` with compact `msgspec.msgpack.Ext` codes decoded directly in C via `decode_msgpack(data, ext_hook=_decode_msgpack_ext)` (`#343`)[^alchemy-cache]. This removes per-column marker dict allocations and post-decode scanning on the default MessagePack format while preserving JSON marker round-tripping for `format="json"`.

Out of scope: `SyncCacheRegion` / `AsyncCacheRegion` protocol methods and `SchemaServiceMixin`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/alchemy/cache.py:180-240` — `msgspec_model_serializer` and `msgspec_model_deserializer`.
- `src/py/vertebra/extensions/alchemy/cache.py:559-605` — `_MODEL_KEY`, `_TABLE_KEY`, `_encode_column_value`, `_decode_column_value`.
- `src/py/tests/unit/extensions/alchemy/test_cache.py:230-255` — serializer and deserializer round-trip tests.

## Contracts & Edge Cases

1. **Compact MessagePack `Ext` type codes (`src/py/vertebra/extensions/alchemy/cache.py`)**[^alchemy-cache]:
   - Define module constants:
     - `_EXT_UUID: Final[int] = 1` (payload: 16 raw bytes via `value.bytes`; decoded via `uuid.UUID(bytes=bytes(data))`)
     - `_EXT_DATETIME: Final[int] = 2` (payload: `value.isoformat().encode("ascii")`; decoded via `dt.datetime.fromisoformat(bytes(data).decode("ascii"))`, preserving both naive and tz-aware datetimes with exact offset)
     - `_EXT_DATE: Final[int] = 3` (payload: `value.isoformat().encode("ascii")`; decoded via `dt.date.fromisoformat(bytes(data).decode("ascii"))`)
     - `_EXT_TIME: Final[int] = 4` (payload: `value.isoformat().encode("ascii")`; decoded via `dt.time.fromisoformat(bytes(data).decode("ascii"))`)
     - `_EXT_DECIMAL: Final[int] = 5` (payload: `str(value).encode("ascii")`; decoded via `decimal.Decimal(bytes(data).decode("ascii"))`)
   - Note: check `isinstance(value, dt.datetime)` BEFORE `isinstance(value, dt.date)` because `datetime` subclasses `date`.
   - Add `_encode_msgpack_column_value(value: object) -> object` returning `msgspec.msgpack.Ext(...)` for those five domain types and `value` unchanged otherwise.
   - Add `_decode_msgpack_ext(code: int, data: memoryview) -> object` restoring each `Ext` code (raising `NotImplementedError` for unknown extension codes).
2. **`msgspec_model_serializer` and `msgspec_model_deserializer`**:
   - In `msgspec_model_serializer(value, *, format="msgpack")`:
     - When `mapper is not None`: encode columns with `_encode_msgpack_column_value` when `format == "msgpack"` and `_encode_column_value` when `format == "json"`.
     - Return `encode_json_bytes(payload)` or `encode_msgpack_bytes(payload)` directly (dropping redundant `bytes(...)` wrapper since both already return `bytes`).
   - In `msgspec_model_deserializer(data, schema_type=None, *, format="msgpack")`:
     - When `format == "msgpack"`: decode via `raw_obj = decode_msgpack(data, ext_hook=_decode_msgpack_ext)` (using `ch02:t05`'s centralized cached `ext_hook` decoder; never calling `msgspec.msgpack.decode` directly outside `utils/serializers/`). Because `Ext` values are already restored in C during decode, skip `_decode_column_value` on every key in the MessagePack path.
     - When `format == "json"`: decode via `decode_json(data)` and run `_decode_column_value` on dict values as before.
     - Preserve `_MODEL_KEY` / `_TABLE_KEY` stripping, model class mismatch `ValueError`, SQLAlchemy detached instantiation, and `TypeCodecRegistry` DTO hydration identically.

## Test Matrix

- `test_cache.py`:
  - Add a SQLAlchemy model with `UUID`, naive `datetime`, UTC `datetime`, `date`, `time`, and `Decimal` columns; verify `msgspec_model_serializer` + `msgspec_model_deserializer` round-trip exact Python types and values in both `format="msgpack"` and `format="json"`.
  - Verify raw MessagePack bytes do NOT contain `b"__vtb_uuid__"`, `b"__vtb_dt__"`, `b"__vtb_date__"`, `b"__vtb_time__"`, or `b"__vtb_dec__"` marker strings, and decoding with `schema_type=None` returns native `UUID`/`datetime`/`date`/`time`/`Decimal` instances directly.
  - Verify unknown `Ext` code raises `NotImplementedError` or `msgspec.DecodeError` cleanly.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/alchemy/cache.py src/py/tests/unit/extensions/alchemy/test_cache.py
uv run --no-sync ruff format --check src/py/vertebra/extensions/alchemy/cache.py
uv run --no-sync mypy src/py/vertebra/extensions/alchemy/cache.py
uv run --no-sync pytest src/py/tests/unit/extensions/alchemy/test_cache.py -q --tb=short
```

## Acceptance Criteria

- `format="msgpack"` encodes `UUID`, `datetime`, `date`, `time`, and `Decimal` columns as `msgspec.msgpack.Ext` codes 1–5 and decodes them in a single C pass via `decode_msgpack(..., ext_hook=_decode_msgpack_ext)`.
- Zero dict marker scanning runs on the MessagePack decode path, while `format="json"` keeps exact marker parity.
- All ruff, mypy, and pytest checks exit `0`.
