---
type: Task
id: "ch01:t02"
chapter_id: ch01-optional-pyo3-and-upgrades
title: "Extract pure-Rust vertebra_core::runtime, vertebra_db pure helpers, and migrate next_shm_name"
description: "Move runtime.rs out of py_async behind feature = \"runtime\", lift pure-Rust PlanLruCache/lock_state/DbErrorClass/classify_sqlstate out of py_cursor/py_errors into unconditional vertebra-db modules, switch pure-Rust callers off py_async/py_cursor/py_errors, and migrate all py_broker::next_shm_name imports to vertebra_db::arrow_shm::next_shm_name."
status: stable
state: completed
priority: P0
verification_strategy: characterization
worksheet_format: compact
depends_on:
  - "ch01:t01"
read_set:
  - crates/vertebra-core/Cargo.toml
  - crates/vertebra-core/src/lib.rs
  - crates/vertebra-core/src/py_async/mod.rs
  - crates/vertebra-core/src/runtime.rs
  - crates/vertebra-core/src/py_async/tests.rs
  - crates/vertebra-db/Cargo.toml
  - crates/vertebra-db/src/lib.rs
  - crates/vertebra-db/src/py_async.rs
  - crates/vertebra-db/src/py_broker.rs
  - crates/vertebra-db/src/py_cursor.rs
  - crates/vertebra-db/src/py_errors.rs
  - crates/vertebra-db/src/arrow_shm.rs
  - crates/vertebra-http/Cargo.toml
  - crates/vertebra-http/src/main.rs
  - crates/vertebra-storage/src/store/engine.rs
  - crates/vertebra-postgres/src/lib.rs
  - crates/vertebra-postgres/src/errors.rs
  - crates/vertebra-postgres/src/pool.rs
  - crates/vertebra-postgres/src/notifications.rs
  - crates/vertebra-postgres/src/session/handle.rs
  - crates/vertebra-postgres/src/session/state.rs
  - crates/vertebra-postgres/src/copy/copy_in.rs
  - crates/vertebra-postgres/src/portal/row.rs
  - crates/vertebra-postgres/src/portal/arrow_stream.rs
  - crates/vertebra-postgres/src/portal/arrow_async.rs
  - crates/vertebra-postgres/src/arrow/ipc_writer.rs
  - crates/vertebra-db2/src/broker.rs
  - crates/vertebra-db2/src/config.rs
  - crates/vertebra-db2/src/connection.rs
  - crates/vertebra-db2/src/errors.rs
  - crates/vertebra-db2/src/pool.rs
  - crates/vertebra-db2/src/runner.rs
  - crates/vertebra-db2/src/streaming.rs
  - crates/vertebra-db2/src/transport.rs
  - crates/vertebra-db2/src/arrow_export.rs
  - crates/vertebra-mysql/src/lib.rs
  - crates/vertebra-mysql/src/errors.rs
  - crates/vertebra-mysql/src/loopback.rs
  - crates/vertebra-mysql/src/arrow_ipc.rs
  - crates/vertebra-mssql/src/broker.rs
  - crates/vertebra-mssql/src/errors.rs
  - crates/vertebra-mssql/src/arrow_export.rs
  - crates/vertebra-sybase/src/broker.rs
  - crates/vertebra-sybase/src/client.rs
  - crates/vertebra-sybase/src/errors.rs
  - crates/vertebra-sybase/src/arrow_export.rs
  - crates/vertebra-oracle/src/dialer.rs
  - crates/vertebra-oracle/src/client/py.rs
  - crates/vertebra-oracle/src/client/sql_facts.rs
  - crates/vertebra-oracle/src/client/worker/break_handle.rs
  - crates/vertebra-oracle/src/client/worker/handle.rs
  - crates/vertebra-oracle/src/client/worker/session.rs
  - crates/vertebra-oracle/src/client/worker/tests.rs
  - crates/vertebra-bigquery/src/arrow_ipc.rs
  - crates/vertebra-databricks/src/arrow_ipc.rs
  - crates/vertebra-duckdb/src/broker.rs
  - crates/vertebra-duckdb/src/exec.rs
  - crates/vertebra-duckdb/src/inner.rs
  - crates/vertebra-sqlite/src/client.rs
  - crates/vertebra-sqlite/src/worker.rs
  - crates/vertebra-sqlite/src/arrow_bridge.rs
  - crates/vertebra-mongodb/src/arrow_export.rs
files:
  - crates/vertebra-core/Cargo.toml
  - crates/vertebra-core/src/lib.rs
  - crates/vertebra-core/src/runtime.rs
  - crates/vertebra-core/src/py_async/mod.rs
  - crates/vertebra-core/src/py_async/tests.rs
  - crates/vertebra-db/Cargo.toml
  - crates/vertebra-db/src/lib.rs
  - crates/vertebra-db/src/runtime.rs
  - crates/vertebra-db/src/plan_cache.rs
  - crates/vertebra-db/src/sync_util.rs
  - crates/vertebra-db/src/errors.rs
  - crates/vertebra-db/src/py_async.rs
  - crates/vertebra-db/src/py_cursor.rs
  - crates/vertebra-db/src/py_errors.rs
  - crates/vertebra-http/Cargo.toml
  - crates/vertebra-http/src/main.rs
  - crates/vertebra-storage/src/store/engine.rs
  - crates/vertebra-postgres/src/lib.rs
  - crates/vertebra-postgres/src/errors.rs
  - crates/vertebra-postgres/src/pool.rs
  - crates/vertebra-postgres/src/notifications.rs
  - crates/vertebra-postgres/src/session/handle.rs
  - crates/vertebra-postgres/src/session/state.rs
  - crates/vertebra-postgres/src/copy/copy_in.rs
  - crates/vertebra-postgres/src/portal/row.rs
  - crates/vertebra-postgres/src/portal/arrow_stream.rs
  - crates/vertebra-postgres/src/portal/arrow_async.rs
  - crates/vertebra-postgres/src/arrow/ipc_writer.rs
  - crates/vertebra-db2/src/broker.rs
  - crates/vertebra-db2/src/config.rs
  - crates/vertebra-db2/src/connection.rs
  - crates/vertebra-db2/src/errors.rs
  - crates/vertebra-db2/src/pool.rs
  - crates/vertebra-db2/src/runner.rs
  - crates/vertebra-db2/src/streaming.rs
  - crates/vertebra-db2/src/transport.rs
  - crates/vertebra-db2/src/arrow_export.rs
  - crates/vertebra-mysql/src/lib.rs
  - crates/vertebra-mysql/src/errors.rs
  - crates/vertebra-mysql/src/loopback.rs
  - crates/vertebra-mysql/src/arrow_ipc.rs
  - crates/vertebra-mssql/src/broker.rs
  - crates/vertebra-mssql/src/errors.rs
  - crates/vertebra-mssql/src/arrow_export.rs
  - crates/vertebra-sybase/src/broker.rs
  - crates/vertebra-sybase/src/client.rs
  - crates/vertebra-sybase/src/errors.rs
  - crates/vertebra-sybase/src/arrow_export.rs
  - crates/vertebra-oracle/src/dialer.rs
  - crates/vertebra-oracle/src/client/py.rs
  - crates/vertebra-oracle/src/client/sql_facts.rs
  - crates/vertebra-oracle/src/client/worker/break_handle.rs
  - crates/vertebra-oracle/src/client/worker/handle.rs
  - crates/vertebra-oracle/src/client/worker/session.rs
  - crates/vertebra-oracle/src/client/worker/tests.rs
  - crates/vertebra-bigquery/src/arrow_ipc.rs
  - crates/vertebra-databricks/src/arrow_ipc.rs
  - crates/vertebra-duckdb/src/broker.rs
  - crates/vertebra-duckdb/src/exec.rs
  - crates/vertebra-duckdb/src/inner.rs
  - crates/vertebra-sqlite/src/client.rs
  - crates/vertebra-sqlite/src/worker.rs
  - crates/vertebra-sqlite/src/arrow_bridge.rs
  - crates/vertebra-mongodb/src/arrow_export.rs
tests:
  - crates/vertebra-core/src/runtime.rs
  - crates/vertebra-db/src/plan_cache.rs
  - crates/vertebra-db/src/sync_util.rs
  - crates/vertebra-db/src/errors.rs
estimated_loc: 460
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: null
claimed_at: null
commit: "de7a848cb"
last_verified_at: "2027-01-02T00:20:00Z"
last_verified_commit: "de7a848cb"
verification_evidence: "vertebra-core --no-default-features --features runtime (323+54+1 passed), vertebra-db --no-default-features --features runtime,arrow-shm (38+3 passed), vertebra-http --no-default-features exit 0, zero py_broker::next_shm_name in crates/"
sources:
  - id: core-runtime
    resource: repo:crates/vertebra-core/src/runtime.rs::RuntimeConfig
    title: "Pure-Rust Tokio runtime holder"
  - id: core-py-async
    resource: repo:crates/vertebra-core/src/py_async/mod.rs
    title: "PyO3 completion bridge re-exporting runtime helpers"
  - id: db-py-async
    resource: repo:crates/vertebra-db/src/py_async.rs
    title: "vertebra-db async runtime and PyO3 bridge"
  - id: db-arrow-shm
    resource: repo:crates/vertebra-db/src/arrow_shm.rs::next_shm_name
    title: "Canonical pure-Rust SHM name generator"
  - id: db-py-broker
    resource: repo:crates/vertebra-db/src/py_broker.rs::next_shm_name
    title: "Legacy py_broker SHM name wrapper with zero driver callers"
  - id: db-py-cursor
    resource: repo:crates/vertebra-db/src/plan_cache.rs::PlanLruCache
    title: "Pure-Rust PlanLruCache and ShardedPlanCache extracted from py_cursor"
  - id: db-py-errors
    resource: repo:crates/vertebra-db/src/errors.rs::DbErrorClass
    title: "Pure-Rust DbErrorClass, SqlStateCategory, and classify_sqlstate extracted from py_errors"
  - id: http-main
    resource: repo:crates/vertebra-http/src/main.rs
    title: "vertebra-server embedded Tokio runtime registration"
tags:
  - runtime
  - shm
  - pure-rust
  - vertebra-core
  - vertebra-db
---

# `ch01:t02` — Extract Pure-Rust `vertebra_core::runtime`, Pure `vertebra_db` Helpers & Migrate `next_shm_name`

## Objective & Scope Boundary

Decouple the shared Tokio runtime holder, POSIX SHM naming helper, and pure-Rust plan-cache/mutex/SQLSTATE helpers from `#[cfg(feature = "pyo3")]` modules so pure-Rust crates never import `py_async`, `py_broker`, `py_cursor`, or `py_errors`.

- **In scope**: Moving `crates/vertebra-core/src/py_async/runtime.rs` to `crates/vertebra-core/src/runtime.rs` under `feature = "runtime"` (owning `format_runtime_thread_name_and_worker_resolution`); re-exporting it through `vertebra_core::py_async` (when `pyo3`) and `vertebra_db::runtime` (under `feature = "runtime"`); lifting pure-Rust `PlanLruCache`/`DEFAULT_PLAN_CACHE_CAPACITY` into unconditional `crates/vertebra-db/src/plan_cache.rs`, `lock_state` into unconditional `crates/vertebra-db/src/sync_util.rs`, and `DbErrorClass`/`SqlStateCategory`/`classify_sqlstate` into unconditional `crates/vertebra-db/src/errors.rs` (re-exported from `py_cursor.rs` / `py_errors.rs` when `pyo3` is enabled); migrating pure-Rust imports across the 7 driver crates (`duckdb`, `sqlite`, `db2`, `oracle`, `sybase`, `postgres`, `mssql`, plus `mysql/src/errors.rs`); updating `crates/vertebra-http/src/main.rs` and all pure-Rust runtime callers (`vertebra-storage`, `vertebra-postgres`, `vertebra-db2`, `vertebra-mysql`, `vertebra-mssql`, `vertebra-sybase`, `vertebra-oracle`); migrating all 13 driver source files across 11 crates from `vertebra_db::py_broker::next_shm_name` to `vertebra_db::arrow_shm::next_shm_name`.
- **Out of scope**: Turning `pyo3` optional inside individual driver and storage `Cargo.toml` manifests (`ch01:t03`).

## Bounded Read Manifest

- Core runtime & bridge: `crates/vertebra-core/{Cargo.toml,src/lib.rs,src/runtime.rs,src/py_async/mod.rs,src/py_async/tests.rs}`[^core-runtime][^core-py-async].
- Shared DB runtime, pure helpers, & SHM: `crates/vertebra-db/{Cargo.toml,src/lib.rs,src/py_async.rs,src/py_broker.rs,src/py_cursor.rs,src/py_errors.rs,src/arrow_shm.rs}`[^db-py-async][^db-arrow-shm][^db-py-broker][^db-py-cursor][^db-py-errors].
- HTTP runtime wiring: `crates/vertebra-http/{Cargo.toml,src/main.rs}`[^http-main].
- Pure-Rust runtime, plan-cache/sync/error, and all 13 `py_broker::next_shm_name` driver files listed in `read_set`.

## Contracts & Edge Cases

- **Feature Wiring**: Follow the exact `runtime` and `pyo3` feature contract in [`spec.md`](../spec.md) §2.2 (`vertebra-core`: `runtime = ["tokio/rt", "tokio/rt-multi-thread"]`, `pyo3 = ["dep:pyo3", "runtime"]`; `vertebra-db`: `runtime = ["vertebra-core/runtime"]`, `pyo3 = ["dep:pyo3", "dep:tokio", "runtime", "vertebra-core/pyo3"]`).
- **Unconditional Pure-Rust `vertebra-db` Helper Modules**:
  - `crates/vertebra-db/src/plan_cache.rs` (unconditional `pub mod plan_cache;`): owns `DEFAULT_PLAN_CACHE_CAPACITY` and `PlanLruCache<V>` (zero `pyo3` items).
  - `crates/vertebra-db/src/sync_util.rs` (unconditional `pub mod sync_util;`): owns `lock_state` (zero `pyo3` items).
  - `crates/vertebra-db/src/errors.rs` (unconditional `pub mod errors;`): owns `DbErrorClass`, `SqlStateCategory`, and `classify_sqlstate` (zero `pyo3` items).
  - Re-export these items from `crates/vertebra-db/src/py_cursor.rs` and `crates/vertebra-db/src/py_errors.rs` (under `#[cfg(feature = "pyo3")]`) so PyO3-only cursor/error files keep compiling without churn.
  - Migrate pure-Rust driver files off `py_cursor`/`py_errors` onto `vertebra_db::{plan_cache,sync_util,errors}` across all 7 affected driver crates (`duckdb`: `inner.rs`; `sqlite`: `worker.rs`; `db2`: `connection.rs`, `runner.rs`, `config.rs`, `broker.rs`, `pool.rs`, `errors.rs`; `oracle`: `client/sql_facts.rs`, `client/worker/{handle.rs,break_handle.rs,session.rs,tests.rs}`; `sybase`: `broker.rs`, `client.rs`, `errors.rs`; `postgres`: `lib.rs`, `errors.rs`; `mssql`: `errors.rs`; plus `mysql`: `errors.rs`).
- **Backwards-Compatible PyO3 Re-Exports**: Keep `vertebra_core::py_async::{RuntimeConfig, configure_runtime, set_embedded_runtime_handle, runtime_handle, block_on_runtime}` and `vertebra_db::py_async::{RuntimeConfig, configure_runtime, block_on_db, db_runtime_handle}` re-exported so PyO3-only files keep compiling without churn.
- **Unconditional Server Runtime Registration**: Enable `vertebra-core/runtime` in `crates/vertebra-http/Cargo.toml` and call `vertebra_core::runtime::set_embedded_runtime_handle(rt.handle().clone())` in `crates/vertebra-http/src/main.rs` when `config.worker_threads > 1` without `#[cfg(feature = "python")]`.
- **Zero `py_broker::next_shm_name` in Drivers**: Update all 13 driver files across the 11 crates (`oracle`, `mysql`, `databricks`, `duckdb`, `mssql`, `bigquery`, `db2`, `sqlite`, `mongodb`, `sybase`, `postgres`) to import `vertebra_db::arrow_shm::next_shm_name` directly. Keep `vertebra_db::py_broker::next_shm_name` only as a thin `pyo3`-gated forwarding item if external compatibility requires it, with zero in-repo callers remaining.
- **Pure-Rust Unit Tests**: Confirm `crates/vertebra-core/src/runtime.rs` owns `format_runtime_thread_name_and_worker_resolution` (relocated out of `#[cfg(feature = "pyo3")]` `crates/vertebra-core/src/py_async/tests.rs`) and add pure-Rust `block_on_runtime` + `set_embedded_runtime_handle` tests (testing rejection of `current_thread` handles and panic propagation across nested `block_on_runtime`). Move unit tests for `PlanLruCache`, `lock_state`, and `classify_sqlstate` into `plan_cache.rs`, `sync_util.rs`, and `errors.rs` so they execute under `cargo test -p vertebra-db --no-default-features`.

## Test Matrix

| Test | Crate / Scope | Assertion |
| --- | --- | --- |
| `runtime::tests::format_runtime_thread_name_and_worker_resolution` | `vertebra-core --no-default-features --features runtime` | Owned by `crates/vertebra-core/src/runtime.rs`; all 16 extension labels <= 15 bytes; `current_thread` handle ignored; worker clamp `1..=64` |
| `runtime::tests::block_on_runtime_nested_and_panic_unwind` | `vertebra-core --no-default-features --features runtime` | Nested `block_on_runtime` succeeds without deadlock and propagates panic payload |
| Pure-Rust `vertebra-core --lib` & `vertebra-db` check | `vertebra-core --no-default-features --features runtime --lib`, `vertebra-db --no-default-features --features runtime,arrow-shm` | Compiles cleanly with zero `pyo3` and tests `plan_cache`, `sync_util`, `errors`, `db_runtime_handle`, `block_on_db`, and `arrow_shm::next_shm_name` |
| Zero `py_broker::next_shm_name` grep | `crates/` | `rg "py_broker::next_shm_name" crates/` returns zero matches |

## Verification

```bash
cargo check -p vertebra-core --no-default-features --features runtime --lib && cargo test -p vertebra-core --no-default-features --features runtime --quiet && cargo test -p vertebra-db --no-default-features --features runtime,arrow-shm --quiet && cargo check -p vertebra-http --no-default-features && ! rg -q "py_broker::next_shm_name" crates/
```

## Acceptance Criteria

- `crates/vertebra-core/src/py_async/runtime.rs` is removed and replaced by `crates/vertebra-core/src/runtime.rs` behind `feature = "runtime"`, owning `format_runtime_thread_name_and_worker_resolution`.
- `vertebra-db::{plan_cache,sync_util,errors}` unconditionally export `PlanLruCache`/`DEFAULT_PLAN_CACHE_CAPACITY`, `lock_state`, and `DbErrorClass`/`SqlStateCategory`/`classify_sqlstate` (re-exported from `py_cursor`/`py_errors` under `pyo3`), and all pure-Rust driver modules in `duckdb`, `sqlite`, `db2`, `oracle`, `sybase`, `postgres`, `mssql`, and `mysql` import from them.
- `vertebra-db::runtime` exports `RuntimeConfig`, `configure_runtime`, `set_embedded_runtime_handle`, `runtime_handle` (`db_runtime_handle`), and `block_on_runtime` (`block_on_db`) without `pyo3`.
- `crates/vertebra-http/src/main.rs` and all listed pure-Rust driver/storage files import runtime helpers from `vertebra_core::runtime` or `vertebra_db::runtime`.
- Zero driver crates reference `vertebra_db::py_broker::next_shm_name`.

[^core-runtime]: `crates/vertebra-core/src/runtime.rs::RuntimeConfig` — Pure-Rust Tokio runtime holder.
[^core-py-async]: `crates/vertebra-core/src/py_async/mod.rs` — PyO3 completion bridge re-exporting runtime helpers.
[^db-py-async]: `crates/vertebra-db/src/py_async.rs` — `vertebra-db` async runtime and PyO3 bridge.
[^db-arrow-shm]: `crates/vertebra-db/src/arrow_shm.rs::next_shm_name` — Canonical pure-Rust SHM name generator.
[^db-py-broker]: `crates/vertebra-db/src/py_broker.rs::next_shm_name` — Legacy `py_broker` SHM name wrapper with zero driver callers.
[^db-py-cursor]: `crates/vertebra-db/src/plan_cache.rs::PlanLruCache` — Pure-Rust `PlanLruCache` and `ShardedPlanCache` extracted from `py_cursor`.
[^db-py-errors]: `crates/vertebra-db/src/errors.rs::DbErrorClass` — Pure-Rust `DbErrorClass`, `SqlStateCategory`, and `classify_sqlstate` extracted from `py_errors`.
[^http-main]: `crates/vertebra-http/src/main.rs` — `vertebra-server` embedded Tokio runtime registration.
