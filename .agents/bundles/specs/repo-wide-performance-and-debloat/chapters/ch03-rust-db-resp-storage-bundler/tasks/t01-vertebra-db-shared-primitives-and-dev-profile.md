---
type: Task
id: "ch03:t01"
chapter_id: ch03-rust-db-resp-storage-bundler
title: "Build vertebra-db shared primitives and dev DuckDB opt-level"
description: "Add ABA-safe StructHydrationPlan cache, PyList column helper, monomorphized wire_encode + hoisted WireQuery, PyOnceLock ArrowCursor handoff, GenericBrokerEngine, shared Arrow/civil/error/cursor helpers, and dev libduckdb-sys optimization."
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/rs/Cargo.toml
  - src/rs/vertebra-db/Cargo.toml
  - src/rs/vertebra-db/src/lib.rs
  - src/rs/vertebra-db/src/py_cursor.rs
  - src/rs/vertebra-db/src/wire_encode.rs
  - src/rs/vertebra-db/src/py_async.rs
  - src/rs/vertebra-db/src/broker_capsule.rs
  - src/rs/vertebra-db/src/arrow_shm.rs
  - src/rs/vertebra-db/src/civil.rs
  - src/rs/vertebra-db/src/py_errors.rs
files:
  - src/rs/Cargo.toml
  - src/rs/vertebra-db/Cargo.toml
  - src/rs/vertebra-db/src/lib.rs
  - src/rs/vertebra-db/src/py_cursor.rs
  - src/rs/vertebra-db/src/wire_encode.rs
  - src/rs/vertebra-db/src/py_async.rs
  - src/rs/vertebra-db/src/broker_state.rs
  - src/rs/vertebra-db/src/arrow_shm.rs
  - src/rs/vertebra-db/src/civil.rs
  - src/rs/vertebra-db/src/py_errors.rs
tests:
  - src/rs/vertebra-db/tests/arrow_shm_stream_tests.rs
  - src/rs/vertebra-db/tests/broker_engine_capsule_tests.rs
estimated_loc: 950
plan_revision: 3
plan_commit: f9db7db3
commit: 883072b4
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:55:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: rs-cargo
    resource: repo:src/rs/Cargo.toml
    title: "Rust workspace dev profile configuration"
  - id: rs-db-cursor
    resource: repo:src/rs/vertebra-db/src/py_cursor.rs::StructHydrationPlan
    title: "BufferedCursorState and StructHydrationPlan compiler"
  - id: rs-db-wire
    resource: repo:src/rs/vertebra-db/src/wire_encode.rs
    title: "Dynamic-dispatch JSON and MessagePack wire encoder"
  - id: rs-db-async
    resource: repo:src/rs/vertebra-db/src/py_async.rs::construct_py_arrow_cursor
    title: "ArrowCursor PyCapsule constructor"
  - id: rs-db-arrow-shm
    resource: repo:src/rs/vertebra-db/src/arrow_shm.rs
    title: "Shared VTBARROW SHM stream writer"
  - id: rs-db-errors
    resource: repo:src/rs/vertebra-db/src/py_errors.rs
    title: "Shared Python database exception hierarchy"
tags:
  - rust
  - database
  - performance
  - debloat
---

# Build vertebra-db shared primitives and dev DuckDB opt-level

## Objective & Scope Boundary

Deliver all shared foundations inside `vertebra-db` and `src/rs/Cargo.toml` so downstream SQL crate migrations (`ch03:t02`..`ch03:t05`) proceed in parallel without editing `vertebra-db`:

1. Add `[profile.dev.package.libduckdb-sys] opt-level = 3` and `[profile.dev.package.libsqlite3-sys] opt-level = 3` in `src/rs/Cargo.toml`[^rs-cargo], and in `src/rs/vertebra-db/Cargo.toml` add already-locked `itoa = "1"`, `ryu = "1"`, non-optional `serde`, and set `broker = ["arrow-shm"]` so `broker_state` compiles cleanly with `--features broker`.
2. Upgrade `py_cursor.rs`[^rs-db-cursor] with an ABA-safe weakref-guarded + exact column-slice `StructHydrationPlan` cache, `PyList_New` pre-allocation, `&[impl AsRef<str>]` column input, `names_to_py_list` (for opt-in `list_names: bool = False` / `fetch_rows_list_names` paths while preserving default `tuple[str, ...]` returns), and declarative sync/async cursor `#[pymethods]` delegation macros.
3. Monomorphize `src/rs/vertebra-db/src/wire_encode.rs`[^rs-db-wire]: declare `encode_rows`, `encode_rows_to_json`, and `encode_rows_to_msgpack` with sized `<E: RowWireEncoder>` (zero callers use `dyn RowWireEncoder`), add `encode_row_into<S: WireCellSink>` on `RowWireEncoder` defaulting to `self.encode_row(row_idx, sink)`, add `column_count`/`column_name`, `itoa`/`ryu`, fast unescaped-string memcpy, single contiguous key-prefix buffer, streaming `serde::de::Visitor` JSON->MsgPack, hoist `WireQuery`, and hoist pure-Rust `WireResult` into `wire_encode.rs` (keeping `impl WireResult::into_response` under `#[cfg(feature = "pyo3")]` and re-exporting `WireResult` from `src/rs/vertebra-db/src/py_async.rs`).
4. Cache `ArrowCursor._from_shm_capsule` in a `PyOnceLock` inside `src/rs/vertebra-db/src/py_async.rs`[^rs-db-async].
5. Create `src/rs/vertebra-db/src/broker_state.rs` exporting `GenericBrokerEngine<D: BrokerDialect>` and extend `src/rs/vertebra-db/src/arrow_shm.rs`[^rs-db-arrow-shm] (gating `write_batches_to_shm_ipc` under `#[cfg(all(feature = "arrow-shm", feature = "arrow-ffi"))]`), `src/rs/vertebra-db/src/civil.rs` (ISO date/time/timestamp formatters and `days_from_civil`), and `src/rs/vertebra-db/src/py_errors.rs`[^rs-db-errors] (SQLSTATE classifier and GCP error attributes).

Out of scope: modifying downstream SQL crates (`t02`..`t05`) or adding new crates outside `Cargo.lock`.

## Bounded Read Manifest

- `src/rs/Cargo.toml` — existing `[profile.dev.package.*]` entries.
- `src/rs/vertebra-db/Cargo.toml` — feature flags (`arrow-shm`, `broker`, `pyo3`, `gcp`).
- `src/rs/vertebra-db/src/{lib,py_cursor,wire_encode,py_async,broker_capsule,arrow_shm,civil,py_errors}.rs` — existing public symbols and unit tests.

## Contracts & Edge Cases

- Follow all shared contracts defined in `../spec.md` (`StructHydrationPlan` cache, monomorphized `RowWireEncoder` + `WireQuery` + hoisted `WireResult`, `GenericBrokerEngine<D: BrokerDialect>`, `arrow_shm::write_batches_to_shm_ipc`, `civil`, `py_errors`, and R4 cursor macros).
- Preserve backward compatibility on `RowWireEncoder::encode_row(&self, usize, &mut dyn WireCellSink)` and `column_names(&self) -> &[String]` via default methods so existing crates compile cleanly before `t05`, and re-export `WireResult` from `src/rs/vertebra-db/src/py_async.rs` so existing imports remain intact.
- Verify feature-gate independence: `cargo check -p vertebra-db --no-default-features`, `--features arrow-shm`, `--features broker`, and `--all-features` all compile cleanly (`broker = ["arrow-shm"]` in `Cargo.toml`; `#[cfg(all(feature = "arrow-shm", feature = "arrow-ffi"))]` on `write_batches_to_shm_ipc`; `#[cfg(feature = "pyo3")]` on `WireResult::into_response`).
- `StructHydrationPlan` cache must reject recycled pointer addresses after Python GC (verify weakref upgrade matches pointer), handle non-weakrefable callables (fall back to uncached compilation without error), and verify exact column-name slice equality.
- Streaming JSON->MsgPack `serde::de::Visitor` must preserve `wire_encode.rs` failure on integers outside `i64::MIN..=u64::MAX` and malformed JSON without rounding to `f64`.
- `GenericBrokerEngine<D>` must preserve generation fencing (`encode_stale_generation_err`), savepoint name validation, and transaction cleanup on drop/cancel without holding slot locks across async I/O.

## Test Matrix

| Case | Target | Assertion |
|---|---|---|
| Weakref ABA safety & GC eviction | `py_cursor::tests` | Dynamically defined `msgspec.Struct` classes freed by `gc.collect()` never reuse stale plans; non-weakrefable lambdas succeed |
| `PyList` column names & pre-allocation | `py_cursor::tests` | `names_to_py_list` returns `list[str]`; `rows_to_structs` handles 0, 1, and >32 columns |
| Monomorphic JSON & streaming MsgPack | `wire_encode::tests` | Exact byte parity with existing tests including escaped keys, `i64::MIN`/`u64::MAX`, overflow rejection, and `WireQuery` |
| Arrow SHM `EPERM` in-process fallback & civil helpers | `arrow_shm_stream_tests.rs`, `civil::tests` | `write_batches_to_shm_ipc` falls back to `ShmRegion::create_in_process` on simulated permission error while preserving `Inline` strictly for below-threshold rows; civil round-trip across leap/century dates |
| `GenericBrokerEngine` pinning & fencing | `broker_engine_capsule_tests.rs` | Pin/unpin, stale generation rejection, savepoint lifecycle, and Arrow page draining pass on mock `BrokerDialect` |

## Verification

```bash
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-db --all-features --all-targets -- -D warnings && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db --all-features -- --quiet
```

## Acceptance Criteria

1. `vertebra-db` compiles cleanly with `--all-features` and default features, and all unit and integration tests pass under `cargo test -p vertebra-db`.
2. Downstream workspace crates still compile cleanly against `vertebra-db` with zero breaking API changes.
3. `[profile.dev.package.libduckdb-sys]` and `[profile.dev.package.libsqlite3-sys]` set `opt-level = 3` in `src/rs/Cargo.toml`.

[^rs-cargo]: `src/rs/Cargo.toml`
[^rs-db-cursor]: `src/rs/vertebra-db/src/py_cursor.rs::StructHydrationPlan`
[^rs-db-wire]: `src/rs/vertebra-db/src/wire_encode.rs`
[^rs-db-async]: `src/rs/vertebra-db/src/py_async.rs::construct_py_arrow_cursor`
[^rs-db-arrow-shm]: `src/rs/vertebra-db/src/arrow_shm.rs`
[^rs-db-errors]: `src/rs/vertebra-db/src/py_errors.rs`
