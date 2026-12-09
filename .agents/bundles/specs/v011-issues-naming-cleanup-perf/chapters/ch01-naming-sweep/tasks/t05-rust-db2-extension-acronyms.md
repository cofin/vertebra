---
type: Task
id: "ch01-naming-sweep:t05"
chapter_id: ch01-naming-sweep
title: "Rename all 10 DB2 PyO3 classes to SyncDB2*/AsyncDB2* in vertebra-db2 and _db2.pyi"
description: "Rename all 10 SyncDb2* and AsyncDb2* extension classes to SyncDB2* and AsyncDB2* across vertebra-db2 Rust sources, _db2.pyi, wheel verification, release workflow, and free-threaded GIL tests."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/rs/vertebra-db2/src/lib.rs:25-70"
  - "src/rs/vertebra-db2/src/sync_client.rs:25-45"
  - "src/rs/vertebra-db2/src/sync_client.rs:270-290"
  - "src/rs/vertebra-db2/src/sync_client.rs:408-510"
  - "src/rs/vertebra-db2/src/async_client.rs:28-45"
  - "src/rs/vertebra-db2/src/async_client.rs:320-340"
  - "src/rs/vertebra-db2/src/async_client.rs:485-585"
  - "src/rs/vertebra-db2/src/sync_pool.rs:18-45"
  - "src/rs/vertebra-db2/src/async_pool.rs:18-45"
  - "src/rs/vertebra-db2/src/cursor.rs:320-345"
  - "src/rs/vertebra-db2/src/cursor.rs:490-515"
  - "src/rs/vertebra-db2/src/py_common.rs:1210-1234"
  - "src/py/vertebra/_db2.pyi:10-40"
  - "tools/scripts/verify_wheels.py:200-250"
  - ".github/workflows/release.yaml:159-165"
  - ".github/workflows/release.yaml:410-416"
  - ".github/workflows/release.yaml:498-505"
  - "src/py/tests/unit/test_freethreaded_gil.py:98-120"
files:
  - src/rs/vertebra-db2/src/lib.rs
  - src/rs/vertebra-db2/src/sync_client.rs
  - src/rs/vertebra-db2/src/async_client.rs
  - src/rs/vertebra-db2/src/sync_pool.rs
  - src/rs/vertebra-db2/src/async_pool.rs
  - src/rs/vertebra-db2/src/cursor.rs
  - src/rs/vertebra-db2/src/py_common.rs
  - src/py/vertebra/_db2.pyi
  - tools/scripts/verify_wheels.py
  - .github/workflows/release.yaml
tests:
  - src/py/tests/unit/test_freethreaded_gil.py
estimated_loc: 201
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-db2-lib
    resource: src/rs/vertebra-db2/src/lib.rs
    title: "DB2 PyO3 module registration"
  - id: src-db2-pyi
    resource: src/py/vertebra/_db2.pyi
    title: "DB2 extension type stub"
tags:
  - naming
  - rust
  - db2
  - pyo3
---

# Task t05 — Rename all 10 DB2 PyO3 classes to SyncDB2*/AsyncDB2* in vertebra-db2 and _db2.pyi

## Objective & Scope Boundary

Rename all 10 `vertebra._db2` PyO3 classes from `SyncDb2*`/`AsyncDb2*` to `SyncDB2*`/`AsyncDB2*` across `src/rs/vertebra-db2/src/` [^src-db2-lib] and `src/py/vertebra/_db2.pyi` [^src-db2-pyi]. Update `_db2` export assertions in `tools/scripts/verify_wheels.py`, `.github/workflows/release.yaml`, and `src/py/tests/unit/test_freethreaded_gil.py`. Leave Python `db/adapters/db2/` adapter classes for `t09`.

## Bounded Read Manifest

- `src/rs/vertebra-db2/src/lib.rs:25-70` — PyO3 class registration in `_db2`.
- `src/rs/vertebra-db2/src/sync_client.rs:25-45`, `270-290`, `408-510` — `SyncDb2LobReader`, `SyncDb2ArrowStream`, `SyncDb2Client`, and `redacted_repr`.
- `src/rs/vertebra-db2/src/async_client.rs:28-45`, `320-340`, `485-585` — `AsyncDb2LobReader`, `AsyncDb2ArrowStream`, `AsyncDb2Client`, and `redacted_repr`.
- `src/rs/vertebra-db2/src/sync_pool.rs:18-45` and `src/rs/vertebra-db2/src/async_pool.rs:18-45` — `SyncDb2Pool` and `AsyncDb2Pool`.
- `src/rs/vertebra-db2/src/cursor.rs:320-345` and `490-515` — `SyncDb2Cursor` and `AsyncDb2Cursor`.
- `src/rs/vertebra-db2/src/py_common.rs:1210-1234` — `redacted_repr` unit tests.
- `src/py/vertebra/_db2.pyi:10-40` — `__all__` and stub class declarations.
- `tools/scripts/verify_wheels.py:200-250` — `_db2` wheel export list (leave `Db2Config`/`SyncDb2Driver`/`AsyncDb2Driver` lines for `t09`).
- `.github/workflows/release.yaml:159-165`, `410-416`, and `498-505` — release wheel export checks for `vertebra._db2`.
- `src/py/tests/unit/test_freethreaded_gil.py:98-120` — immutable type and free-threaded checks for `_db2`.

## Contracts & Edge Cases

- Rename all 10 PyO3 structs and stub classes with zero aliases:
  - `SyncDb2LobReader` -> `SyncDB2LobReader`
  - `AsyncDb2LobReader` -> `AsyncDB2LobReader`
  - `SyncDb2ArrowStream` -> `SyncDB2ArrowStream`
  - `AsyncDb2ArrowStream` -> `AsyncDB2ArrowStream`
  - `SyncDb2Cursor` -> `SyncDB2Cursor`
  - `AsyncDb2Cursor` -> `AsyncDB2Cursor`
  - `SyncDb2Client` -> `SyncDB2Client`
  - `AsyncDb2Client` -> `AsyncDB2Client`
  - `SyncDb2Pool` -> `SyncDB2Pool`
  - `AsyncDb2Pool` -> `AsyncDB2Pool`
- Update `redacted_repr("SyncDb2Client", ...)` -> `"SyncDB2Client"` (`sync_client.rs:498`, `py_common.rs:1217,1229`) and `redacted_repr("AsyncDb2Client", ...)` -> `"AsyncDB2Client"` (`async_client.rs:576`).
- Update `.github/workflows/release.yaml` lines `162`, `413`, and `501` to assert `SyncDB2Client`, `AsyncDB2Client`, `SyncDB2Pool`, and `AsyncDB2Pool` instead of `SyncDb2*`/`AsyncDb2*`.
- `DB2` uses two uppercase letters followed by a digit, so Clippy does not warn on uppercase acronyms.
- Keep `_db2.pyi` `__all__` sorted alphabetically.

## Test Matrix

- Rust tests in `vertebra-db2` (`cargo test -p vertebra-db2 -q`).
- `mypy.stubtest vertebra._db2` after rebuilding `EXT=db2`.
- Free-threaded extension metadata test `test_freethreaded_gil.py`.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 -q
make dev-ext EXT=db2
uv run --no-sync python -m mypy.stubtest vertebra._db2
uv run --no-sync pytest src/py/tests/unit/test_freethreaded_gil.py -q --tb=short
```

## Acceptance Criteria

- All 10 `vertebra._db2` classes export as `SyncDB2*`/`AsyncDB2*` matching `_db2.pyi`, `verify_wheels.py`, and `.github/workflows/release.yaml` with zero legacy names.
- `redacted_repr` emits `SyncDB2Client` and `AsyncDB2Client`.
- All verification commands exit `0`.

## Notes & Discoveries

- `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 -q` requires `LD_LIBRARY_PATH` and `PYTHONHOME` from `.venv/bin/python` (matching `Makefile`'s `rs-test`) so the test binary resolves `libpython3.12.so.1.0`; with those set, all 98 Rust tests (95 unit, 3 integration) pass.
- Unfiltered `pytest src/py/tests/unit/test_freethreaded_gil.py` passes all 11 `vertebra._db2` checks (`-k db2`: 11 passed) and 127 total checks, with 1 unrelated pre-existing failure (`vertebra._mysql-MySQLWireTestServer`) because the pre-installed `vertebra._mysql` extension in `.venv` was built without `--features test-server`.
- Scoped Python checks (`ruff check`, `ruff format --check`, `mypy`, `pyright`) pass with zero issues on all touched Python files; full-repo `make lint` was deferred because parallel workers are editing other files and `t09` has not yet updated `src/py/vertebra/db/adapters/db2/` imports.

[^src-db2-lib]: `src/rs/vertebra-db2/src/lib.rs` — DB2 PyO3 module registration.
[^src-db2-pyi]: `src/py/vertebra/_db2.pyi` — DB2 extension type stub.
