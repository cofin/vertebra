---
type: Task
id: "ch01:t04"
chapter_id: ch01-baseline-and-p0-safety
title: "Replace sync completion-queue bridge and add EPERM SHM fallbacks"
description: "Replace run_sync_with_completion_queue with block_on_db, add ShmRegion::create_in_process and LeaseBroker EPERM fallback (freezing LeaseBroker), and standardize in-process EPERM Arrow fallback across vertebra-db and all 12 DB crates."
status: stable
state: completed
priority: P0
verification_strategy: regression_tdd
worksheet_format: compact
depends_on:
  - "ch01:t01"
read_set:
  - src/rs/vertebra-core/src/shm.rs
  - src/rs/vertebra-core/src/shm/windows.rs
  - src/rs/vertebra-py/src/broker/lease.rs
  - src/rs/vertebra-db/src/py_async.rs
  - src/rs/vertebra-db/src/arrow_shm.rs
  - src/rs/vertebra-mssql/src/py_client.rs
  - src/rs/vertebra-mssql/src/arrow_export.rs
  - src/rs/vertebra-duckdb/src/exec.rs
  - src/rs/vertebra-duckdb/src/broker.rs
  - src/rs/vertebra-sqlite/src/arrow_bridge.rs
  - src/rs/vertebra-postgres/src/arrow/ipc_writer.rs
  - src/rs/vertebra-mysql/src/arrow_ipc.rs
  - src/rs/vertebra-bigquery/src/arrow_ipc.rs
  - src/rs/vertebra-spanner/src/arrow_ipc.rs
  - src/rs/vertebra-databricks/src/arrow_ipc.rs
  - src/rs/vertebra-databricks/src/arrow_rows.rs
  - src/rs/vertebra-mongodb/src/arrow_export.rs
  - src/rs/vertebra-db2/src/arrow_export.rs
  - src/rs/vertebra-sybase/src/arrow_export.rs
  - src/rs/vertebra-oracle/src/client/py.rs
files:
  - src/rs/vertebra-core/src/shm.rs
  - src/rs/vertebra-py/src/broker/lease.rs
  - src/rs/vertebra-db/src/py_async.rs
  - src/rs/vertebra-db/src/arrow_shm.rs
  - src/rs/vertebra-mssql/src/py_client.rs
  - src/rs/vertebra-mssql/src/arrow_export.rs
  - src/rs/vertebra-duckdb/src/exec.rs
  - src/rs/vertebra-duckdb/src/broker.rs
  - src/rs/vertebra-sqlite/src/arrow_bridge.rs
  - src/rs/vertebra-postgres/src/arrow/ipc_writer.rs
  - src/rs/vertebra-mysql/src/arrow_ipc.rs
  - src/rs/vertebra-bigquery/src/arrow_ipc.rs
  - src/rs/vertebra-spanner/src/arrow_ipc.rs
  - src/rs/vertebra-databricks/src/arrow_ipc.rs
  - src/rs/vertebra-databricks/src/arrow_rows.rs
  - src/rs/vertebra-mongodb/src/arrow_export.rs
  - src/rs/vertebra-db2/src/arrow_export.rs
  - src/rs/vertebra-sybase/src/arrow_export.rs
  - src/rs/vertebra-oracle/src/client/py.rs
tests:
  - src/rs/vertebra-db/tests/arrow_shm_stream_tests.rs
  - src/py/tests/unit/db/test_arrow.py
estimated_loc: 420
plan_revision: 3
plan_commit: f9db7db3
commit: 960d35db
last_verified_at: "2026-12-20T01:18:30Z"
last_verified_commit: 960d35db
verification_evidence: "clippy 6 crates clean, rustfmt clean, cargo test core/db/mssql/py passed, duckdb EPERM Arrow pytest passed"
claimed_by: null
claimed_at: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch01-spec
    resource: ../spec.md
    title: "Chapter 01 specification"
  - id: rs-shm
    resource: repo:src/rs/vertebra-core/src/shm.rs::ShmRegion
    title: "ShmRegion creation and drop lifecycle"
  - id: rs-py-lease
    resource: repo:src/rs/vertebra-py/src/broker/lease.rs::LeaseBroker
    title: "LeaseBroker ShmRegion creation and non-frozen class"
  - id: rs-db-async
    resource: repo:src/rs/vertebra-db/src/py_async.rs::run_sync_with_completion_queue
    title: "Sync completion-queue future bridge panic deadlock"
  - id: rs-mssql-py
    resource: repo:src/rs/vertebra-mssql/src/py_client.rs::run_sync_with_completion_queue
    title: "Duplicated sync completion-queue bridge in vertebra-mssql"
  - id: rs-db-arrow
    resource: repo:src/rs/vertebra-db/src/arrow_shm.rs::ShmArrowStreamWriter
    title: "Shared Arrow SHM writer without EPERM fallback"
  - id: rs-duckdb-exec
    resource: repo:src/rs/vertebra-duckdb/src/exec.rs
    title: "DuckDB Arrow IPC SHM writer without EPERM in-process fallback"
tags:
  - rust
  - database
  - shm
  - arrow
  - safety
  - freethreaded
---

# Replace sync completion-queue bridge and add EPERM SHM fallbacks

## Objective & Scope Boundary

Eliminate the panic deadlock in `run_sync_with_completion_queue`, freeze `LeaseBroker`, and provide a coherent in-process `ShmRegion::create_in_process` fallback when `/dev/shm` or POSIX `shm_open` returns `EPERM`/`EACCES` across `LeaseBroker`, `vertebra-db`, and all 12 Arrow-producing DB crates[^ch01-spec]. Do not edit `db/registry.py` (owned by `ch01:t06`) or apply R1–R4 DB consolidations (reserved for `ch03`).

## Bounded Read Manifest

- `src/rs/vertebra-core/src/shm.rs`, `src/rs/vertebra-core/src/shm/windows.rs` — `ShmRegion` struct layout, `create()`, `create_windows_region`, and `Drop` invariants[^rs-shm].
- `src/rs/vertebra-py/src/broker/lease.rs` — `LeaseBroker::new` `ShmRegion::create` call and `#[pyclass]` attributes[^rs-py-lease].
- `src/rs/vertebra-db/src/py_async.rs`, `src/rs/vertebra-mssql/src/py_client.rs` — `run_sync_with_completion_queue` implementations[^rs-db-async][^rs-mssql-py].
- `src/rs/vertebra-db/src/arrow_shm.rs`, `src/rs/vertebra-duckdb/src/{exec,broker}.rs`, and all 11 sibling Arrow export modules (`sqlite`, `postgres`, `mysql`, `bigquery`, `spanner`, `databricks`, `mongodb`, `db2`, `sybase`, `mssql`, `oracle` — 12 Arrow-producing DB crates total)[^rs-db-arrow][^rs-duckdb-exec].

## Contracts & Edge Cases

1. **`run_sync_with_completion_queue` -> `block_on_db`**:
   - Replace the `Arc<SyncCompletionQueue>` + `db_runtime_handle().spawn(...)` body in `src/rs/vertebra-db/src/py_async.rs::run_sync_with_completion_queue` with `py.detach(|| block_on_db(fut))` so panicking futures unwind cleanly instead of deadlocking forever in `pop_blocking()`[^rs-db-async].
   - Delete the duplicate function in `src/rs/vertebra-mssql/src/py_client.rs::run_sync_with_completion_queue` and import `vertebra_db::py_async::run_sync_with_completion_queue`[^rs-mssql-py].
2. **`ShmRegion::create_in_process` & `LeaseBroker` `EPERM` fallback + `frozen`**:
   - Add `pub fn create_in_process(size: usize) -> Result<Self, ShmError>` to `ShmRegion` in `src/rs/vertebra-core/src/shm.rs`: on Unix, allocate page-aligned anonymous private memory via `MAP_PRIVATE | MAP_ANONYMOUS` with `owns_handle: false`, `owns_mapping: true`, and `unlink_name: Mutex::new(None)`; on Windows, delegate directly to existing `src/rs/vertebra-core/src/shm/windows.rs::create_windows_region(size)` (anonymous pagefile-backed `CreateFileMappingW(INVALID_HANDLE_VALUE, ...)` + `MapViewOfFile`, matching `ShmRegion::Drop`'s `UnmapViewOfFile` + `CloseHandle`)[^rs-shm].
   - Update `src/rs/vertebra-py/src/broker/lease.rs::LeaseBroker::new` to catch `ShmError::Sys(err)` where `err.kind() == ErrorKind::PermissionDenied` (or `EPERM`/`EACCES`/`EROFS`/`ENOSYS`) and fall back to `ShmRegion::create_in_process(req_size)`[^rs-py-lease].
   - Mark `LeaseBroker` `#[pyclass(frozen, immutable_type)]` (completing the 11th frozen pyclass in `vertebra-py`).
3. **Coherent Arrow `EPERM` in-process fallback across `vertebra-db` and all 12 DB crates**:
   - Standardize on one coherent EPERM fallback in `src/rs/vertebra-db/src/arrow_shm.rs`: add `pub fn is_shm_permission_error(err: &str) -> bool` and make `src/rs/vertebra-db/src/arrow_shm.rs::allocate_shm_region` fall back to `ShmRegion::create_in_process(alloc_size)` on `PermissionDenied`/`EPERM`/`EACCES` so `ShmArrowStreamWriter::create`, writer resize, and `write_shm_arrow_region_unregistered` succeed zero-copy in-process while still rejecting invalid names and size overflows[^rs-db-arrow].
   - Preserve `threshold_rows == 0` invariants in `src/rs/vertebra-duckdb/src/inner.rs` and `src/rs/vertebra-duckdb/src/broker.rs` (reserve `ArrowResultPayload::Inline` strictly for explicit inline paths below `threshold_rows`, never returning `Inline` when `threshold_rows == 0`)[^rs-duckdb-exec].
   - Wire all 12 Arrow-producing DB crates (`duckdb`, `sqlite`, `postgres`, `mysql`, `bigquery`, `spanner`, `databricks`, `mongodb`, `db2`, `sybase`, `mssql`, `oracle`) through `vertebra-db/src/arrow_shm.rs`'s permission-fallback path cleanly without leaking unregistered SHM names or panicking on `unlink_now()` for in-process regions.

## Test Matrix

| Defect / Area | Test Location | Assertion |
|---|---|---|
| Panicking sync future | `src/rs/vertebra-db/src/py_async.rs` unit test | Panicking future passed to `run_sync_with_completion_queue` propagates panic immediately instead of hanging. |
| `ShmRegion::create_in_process` | `src/rs/vertebra-core/src/shm.rs` unit test | Allocates page-aligned zeroed slice (`MAP_PRIVATE \| MAP_ANONYMOUS` on Unix, `create_windows_region` on Windows), supports `ShmCapsule::from_arc`, drops and unmaps cleanly without touching `/dev/shm`. |
| `Arrow` `EPERM` in-process fallback | `src/rs/vertebra-db/tests/arrow_shm_stream_tests.rs` + `src/py/tests/unit/db/test_arrow.py` | Simulated `EPERM` on SHM creation falls back to `ShmRegion::create_in_process` inside `allocate_shm_region`, succeeding zero-copy for 5,000-row and `threshold_rows == 0` Arrow queries with intact schema and row values. |
| `LeaseBroker` `frozen` & fallback | `src/rs/vertebra-py/src/broker/lease.rs` tests | Concurrent acquire/release on frozen `LeaseBroker` backed by in-process `ShmRegion` succeeds with zero `BorrowMutError`. |

## Verification

```bash
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-core -p vertebra-db -p vertebra-duckdb -p vertebra-mssql -p vertebra-sqlite -p vertebra-postgres --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db --features arrow-shm,pyo3 --test arrow_shm_stream_tests -- --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db --features arrow-shm,pyo3 --lib -- --quiet
make dev-ext EXT=duckdb
uv run --no-sync pytest src/py/tests/unit/db/test_arrow.py -q --tb=short
```

## Acceptance Criteria

- [ ] `run_sync_with_completion_queue` delegates directly to `py.detach(|| block_on_db(fut))` and the `vertebra-mssql` duplicate is removed.
- [ ] `ShmRegion::create_in_process` uses `MAP_PRIVATE | MAP_ANONYMOUS` on Unix and delegates to `create_windows_region(size)` on Windows without `/dev/shm` access, and `LeaseBroker` is `frozen` with `EPERM` fallback.
- [ ] `src/rs/vertebra-db/src/arrow_shm.rs::allocate_shm_region` falls back to `ShmRegion::create_in_process` on `EPERM`/`EACCES`, keeping `ShmArrowStreamWriter::create` and `write_shm_arrow_region_unregistered` working zero-copy across all 12 Arrow DB crates without breaking `threshold_rows == 0` invariants.

[^ch01-spec]: `../spec.md`
[^rs-shm]: `src/rs/vertebra-core/src/shm.rs::ShmRegion`
[^rs-py-lease]: `src/rs/vertebra-py/src/broker/lease.rs::LeaseBroker`
[^rs-db-async]: `src/rs/vertebra-db/src/py_async.rs::run_sync_with_completion_queue`
[^rs-mssql-py]: `src/rs/vertebra-mssql/src/py_client.rs::run_sync_with_completion_queue`
[^rs-db-arrow]: `src/rs/vertebra-db/src/arrow_shm.rs::ShmArrowStreamWriter`
[^rs-duckdb-exec]: `src/rs/vertebra-duckdb/src/exec.rs`
