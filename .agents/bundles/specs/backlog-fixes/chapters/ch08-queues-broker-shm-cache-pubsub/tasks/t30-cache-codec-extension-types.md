---
type: Task
id: "ch08:t30"
chapter_id: ch08-queues-broker-shm-cache-pubsub
title: "Extend the extension cache MessagePack codec with set, frozenset, Path, and Enum types (#511)"
description: "Add tagged MessagePack Ext encoders and decoders for set, frozenset, pathlib.Path, and enum.Enum in extensions/alchemy/cache.py."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/extensions/alchemy/cache.py:562-685"
  - "src/py/tests/unit/extensions/alchemy/test_cache.py:720-830"
files:
  - src/py/vertebra/extensions/alchemy/cache.py
tests:
  - src/py/tests/unit/extensions/alchemy/test_cache.py
estimated_loc: 85
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 6b7e9f984
sources:
  - id: alchemy-cache
    resource: "repo:src/py/vertebra/extensions/alchemy/cache.py::_encode_msgpack_column_value"
    title: "Advanced Alchemy cache MessagePack Ext codec"
tags:
  - cache
  - msgpack
  - alchemy
  - serialization
  - issue-511
completed_at: 2026-12-16T21:18:39Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve GitHub issue `#511` by extending the extension cache MessagePack codec in `src/py/vertebra/extensions/alchemy/cache.py` (`_encode_msgpack_column_value`, `_decode_msgpack_ext`, and JSON marker fallback helpers if applicable) to losslessly round-trip `set`, `frozenset`, `pathlib.Path` (`PurePath`), and `enum.Enum` values[^alchemy-cache].

Scope boundaries:
- Do not change SQLAlchemy/SQLSpec store files (`ch09` / `ch12`).
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/extensions/alchemy/cache.py:562-685` — `_EXT_*` constants, `_encode_msgpack_column_value`, `_decode_msgpack_ext`, `_encode_column_value`[^alchemy-cache]
- `src/py/tests/unit/extensions/alchemy/test_cache.py:720-830` — existing MessagePack column codec tests

## Contracts & Edge Cases

1. **`src/py/vertebra/extensions/alchemy/cache.py`**:
   - Define distinct ext codes (`_EXT_SET = 6`, `_EXT_FROZENSET = 7`, `_EXT_PATH = 8`, `_EXT_ENUM = 9`, plus `_EXT_TIMEDELTA = 10` if `dt.timedelta` is not yet handled).
   - Encode `set` / `frozenset` using recursive `msgspec.msgpack.encode(..., enc_hook=_encode_msgpack_column_value)` of `list(value)` so nested UUIDs/datetimes/Enums inside sets also round-trip cleanly.
   - Encode `pathlib.PurePath` (`Path`) as UTF-8 POSIX/native path string (`os.fspath(value).encode("utf-8")`) and restore `pathlib.Path(bytes(data).decode("utf-8"))`.
   - Encode `enum.Enum` with `(f"{cls.__module__}:{cls.__qualname__}", value.value)` encoded via recursive `msgspec.msgpack.encode` and restore via `vertebra.utils.module_loader.import_string` (or `import_module` from `vertebra.utils.module_loader` + `__qualname__` walk — never `importlib.import_module`, which Ruff `TID251` bans across `src/py/vertebra/`) followed by `isinstance(target, type) and issubclass(target, enum.Enum)` validation, raising `ValueError` on non-importable or non-Enum targets.
   - Ensure `_encode_column_value` / `_decode_column_value` JSON fallback markers stay aligned when non-msgpack paths encounter these types.

## Test Matrix

- `src/py/tests/unit/extensions/alchemy/test_cache.py`: Add `@pytest.mark.parametrize` round-trip tests covering `set`, `frozenset`, `Path`, `IntEnum`/`StrEnum`/`Enum`, `timedelta`, and nested combinations through `msgspec_model_serializer`/`msgspec_model_deserializer` and `_encode_msgpack_column_value`/`_decode_msgpack_ext`.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/extensions/alchemy/cache.py src/py/tests/unit/extensions/alchemy/test_cache.py`
- `uv run --no-sync mypy src/py/vertebra/extensions/alchemy/cache.py`
- `uv run --no-sync pytest src/py/tests/unit/extensions/alchemy/test_cache.py -q --tb=short`

## Acceptance Criteria

- `set`, `frozenset`, `Path`, `Enum`, and `timedelta` round-trip losslessly with exact Python types preserved.
- Ruff, Mypy, and `test_cache.py` pass.
