---
type: Task
id: "ch05:t08"
chapter_id: ch05-dead-code-and-dedup
title: "Remove dead _vertebra DB codec bindings, update _vertebra.pyi, rebuild, and verify stubtest"
description: "Delete uncalled PyO3 wrappers decode_alloydb_metadata_response and strip_pg_jsonb_header from vertebra-py, remove all 7 dead function declarations from _vertebra.pyi, rebuild vertebra._vertebra, and verify mypy.stubtest."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch05:t03"
  - "ch05:t07"
  - "ch05:t10"
  - "ch05:t11"
  - "ch05:t12"
  - "ch05:t13"
  - "ch05:t15"
  - "ch05:t16"
  - "ch05:t18"
  - "ch05:t20"
  - "ch05:t23"
  - "ch05:t24"
  - "ch05:t25"
  - "ch05:t26"
  - "ch05:t27"
  - "ch05:t28"
  - "ch05:t29"
  - "ch05:t30"
  - "ch05:t31"
  - "ch05:t32"
  - "ch05:t33"
read_set:
  - "src/rs/vertebra-py/src/db/codecs.rs:1-85"
  - "src/rs/vertebra-py/src/db/mod.rs:20-65"
  - "src/py/vertebra/_vertebra.pyi:135-255"
  - "src/py/vertebra/_vertebra.pyi:785-895"
  - "src/py/vertebra/_vertebra.pyi:1615-1630"
  - "src/py/vertebra/_vertebra.pyi:1870-1888"
  - "src/py/tests/unit/ffi/test_ffi.py:1-80"
files:
  - src/rs/vertebra-py/src/db/codecs.rs
  - src/rs/vertebra-py/src/db/mod.rs
  - src/py/vertebra/_vertebra.pyi
tests:
  - src/py/tests/unit/ffi/test_ffi.py
estimated_loc: 80
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: d97f15e5
sources:
  - id: py-db-codecs
    resource: "repo:src/rs/vertebra-py/src/db/codecs.rs::decode_alloydb_metadata_response"
    title: "Unused AlloyDB and JSONB PyO3 wrappers"
  - id: py-db-mod
    resource: "repo:src/rs/vertebra-py/src/db/mod.rs::register_db_bindings"
    title: "Database PyO3 binding registrations"
  - id: py-stubs
    resource: "repo:src/py/vertebra/_vertebra.pyi"
    title: "Native _vertebra extension type stubs"
tags:
  - pyo3
  - stubs
  - dead-code
---

# ch05:t08 — Remove Dead `_vertebra` DB Codec Bindings, Update `_vertebra.pyi`, Rebuild, and Verify Stubtest

## Objective & Scope Boundary

Delete the remaining two uncalled `_vertebra` PyO3 wrappers (`decode_alloydb_metadata_response` and `strip_pg_jsonb_header`) from `vertebra-py/src/db/`, remove all 7 dead `_vertebra` declarations (`submit_results`, `stream_file_chunks`, `decode_alloydb_metadata_response`, `strip_pg_jsonb_header`, `uuid4_hex`, `uuid4_str`, `uuid7_str`) from `src/py/vertebra/_vertebra.pyi`, rebuild `_vertebra`, and verify exact stub parity via `mypy.stubtest vertebra._vertebra`[^py-db-codecs][^py-db-mod][^py-stubs].

Do not modify `vertebra-db/src/dialer.rs` or `vertebra-db/src/postgres/mod.rs` (`vertebra-postgres/src/codecs/json.rs` calls `vertebra_db::postgres::strip_pg_jsonb_header` directly in Rust). Because `make dev-ext EXT=core` overwrites `vertebra._vertebra` in `.venv`, this task is serialized via `depends_on` as the final Step 8 checkpoint after every Rust and Python task in `ch05` finishes so no concurrent `pytest` worker can race with extension rebuilding.

## Bounded Read Manifest

- `src/rs/vertebra-py/src/db/codecs.rs:1-85` — Imports and `#[pyfunction]` definitions of `decode_alloydb_metadata_response` and `strip_pg_jsonb_header`.
- `src/rs/vertebra-py/src/db/mod.rs:20-65` — Re-exports and `register_db_bindings` registrations.
- `src/py/vertebra/_vertebra.pyi:135-255`, `785-895`, `1615-1630`, and `1870-1888` — `__all__` entries and `def` declarations for all 7 removed functions.
- `src/py/tests/unit/ffi/test_ffi.py:1-80` — FFI module export checks.

## Contracts & Edge Cases

- **`src/rs/vertebra-py/src/db/codecs.rs` & `mod.rs`**:
  - Delete `decode_alloydb_metadata_response` and `strip_pg_jsonb_header` functions, imports, re-exports, and `m.add_function(...)` calls.
  - Keep `encode_alloydb_metadata_exchange`, `encode_pg_jsonb`, and all active vector/pgcopy/TNS/OSON codecs untouched.
- **`src/py/vertebra/_vertebra.pyi`**:
  - Delete `__all__` entries and `def` signatures for `decode_alloydb_metadata_response`, `stream_file_chunks`, `strip_pg_jsonb_header`, `submit_results`, `uuid4_hex`, `uuid4_str`, and `uuid7_str` (if `submit_results` was already deleted in `ch01:t19`, confirm it stays absent).
- **`src/py/tests/unit/ffi/test_ffi.py`**:
  - Add a test verifying none of the 7 removed names exist on `vertebra._vertebra` while active functions (`encode_pg_jsonb`, `uuid4_u128`, `uuid7_u128`, `submit_batch_raw`) remain exported.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Dead binding absence | `src/py/tests/unit/ffi/test_ffi.py` | `hasattr(vertebra._vertebra, name)` is `False` for all 7 deleted functions. |
| Stub parity | `src/py/vertebra/_vertebra.pyi` | `uv run --no-sync python -m mypy.stubtest vertebra._vertebra` exits 0 after `make dev-ext EXT=core`. |
| Rust workspace check | `vertebra-py`, `vertebra-postgres` | `cargo test -p vertebra-py -p vertebra-postgres` passes cleanly. |

## Verification

```bash
make dev-ext EXT=core
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py -q
uv run --no-sync python -m mypy.stubtest vertebra._vertebra
uv run --no-sync ruff check src/py/vertebra/_vertebra.pyi src/py/tests/unit/ffi/test_ffi.py
uv run --no-sync pytest src/py/tests/unit/ffi/test_ffi.py -q --tb=short
```

## Acceptance Criteria

- [x] All 7 dead `_vertebra` functions are absent from both `vertebra._vertebra` and `src/py/vertebra/_vertebra.pyi`.
- [x] `make dev-ext EXT=core` and `mypy.stubtest vertebra._vertebra` exit 0.
- [x] `vertebra-py` Cargo tests and `test_ffi.py` pass cleanly.
