---
type: Task
id: "ch01:t03"
chapter_id: ch01-optional-pyo3-and-upgrades
title: "Make pyo3 optional across vertebra-storage and all 14 driver crates"
description: "Add default = [\"pyo3\"], pyo3, and extension-module features, gate build.rs on CARGO_FEATURE_PYO3 and CARGO_CFG_UNIX, and cfg-gate #[pymodule], FREE_THREADED, PyO3 wrappers, and PyO3 tests across all 15 crates."
status: stable
state: completed
priority: P0
verification_strategy: static_validation
worksheet_format: full
depends_on:
  - "ch01:t02"
read_set:
  - crates/vertebra-core/build.rs
  - crates/vertebra-db/build.rs
  - crates/vertebra-resp/build.rs
  - crates/vertebra-storage/Cargo.toml
  - crates/vertebra-storage/build.rs
  - crates/vertebra-storage/src/lib.rs
  - crates/vertebra-storage/src/signing.rs
  - crates/vertebra-bigquery/Cargo.toml
  - crates/vertebra-bigquery/build.rs
  - crates/vertebra-bigquery/src/lib.rs
  - crates/vertebra-databricks/Cargo.toml
  - crates/vertebra-databricks/build.rs
  - crates/vertebra-databricks/src/lib.rs
  - crates/vertebra-databricks/src/client.rs
  - crates/vertebra-db2/Cargo.toml
  - crates/vertebra-db2/build.rs
  - crates/vertebra-db2/src/lib.rs
  - crates/vertebra-duckdb/Cargo.toml
  - crates/vertebra-duckdb/build.rs
  - crates/vertebra-duckdb/src/lib.rs
  - crates/vertebra-mongodb/Cargo.toml
  - crates/vertebra-mongodb/build.rs
  - crates/vertebra-mongodb/src/lib.rs
  - crates/vertebra-mongodb/src/bson_decode.rs
  - crates/vertebra-mongodb/src/config.rs
  - crates/vertebra-mongodb/src/engine.rs
  - crates/vertebra-mssql/Cargo.toml
  - crates/vertebra-mssql/build.rs
  - crates/vertebra-mssql/src/lib.rs
  - crates/vertebra-mysql/Cargo.toml
  - crates/vertebra-mysql/build.rs
  - crates/vertebra-mysql/src/lib.rs
  - crates/vertebra-mysql/src/loopback.rs
  - crates/vertebra-oracle/Cargo.toml
  - crates/vertebra-oracle/build.rs
  - crates/vertebra-oracle/src/lib.rs
  - crates/vertebra-oracle/src/client/worker/handle.rs
  - crates/vertebra-postgres/Cargo.toml
  - crates/vertebra-postgres/build.rs
  - crates/vertebra-postgres/src/lib.rs
  - crates/vertebra-postgres/src/arrow/ipc_writer.rs
  - crates/vertebra-postgres/src/wire_encode.rs
  - crates/vertebra-postgres/src/pipeline_guard.rs
  - crates/vertebra-redis/Cargo.toml
  - crates/vertebra-redis/build.rs
  - crates/vertebra-redis/src/lib.rs
  - crates/vertebra-spanner/Cargo.toml
  - crates/vertebra-spanner/build.rs
  - crates/vertebra-spanner/src/lib.rs
  - crates/vertebra-sqlite/Cargo.toml
  - crates/vertebra-sqlite/build.rs
  - crates/vertebra-sqlite/src/lib.rs
  - crates/vertebra-sybase/Cargo.toml
  - crates/vertebra-sybase/build.rs
  - crates/vertebra-sybase/src/lib.rs
  - crates/vertebra-sybase/src/codecs/temporal.rs
  - crates/vertebra-valkey/Cargo.toml
  - crates/vertebra-valkey/build.rs
  - crates/vertebra-valkey/src/lib.rs
files:
  - crates/vertebra-db/build.rs
  - crates/vertebra-resp/build.rs
  - crates/vertebra-storage/Cargo.toml
  - crates/vertebra-storage/build.rs
  - crates/vertebra-storage/src/lib.rs
  - crates/vertebra-storage/src/oci.rs
  - crates/vertebra-storage/src/signing.rs
  - crates/vertebra-storage/src/store/engine.rs
  - crates/vertebra-storage/src/store/mod.rs
  - crates/vertebra-bigquery/Cargo.toml
  - crates/vertebra-bigquery/build.rs
  - crates/vertebra-bigquery/src/lib.rs
  - crates/vertebra-bigquery/src/errors.rs
  - crates/vertebra-databricks/Cargo.toml
  - crates/vertebra-databricks/build.rs
  - crates/vertebra-databricks/src/lib.rs
  - crates/vertebra-databricks/src/client.rs
  - crates/vertebra-databricks/src/errors.rs
  - crates/vertebra-databricks/src/token.rs
  - crates/vertebra-db2/Cargo.toml
  - crates/vertebra-db2/build.rs
  - crates/vertebra-db2/src/lib.rs
  - crates/vertebra-db2/src/errors.rs
  - crates/vertebra-duckdb/Cargo.toml
  - crates/vertebra-duckdb/build.rs
  - crates/vertebra-duckdb/src/lib.rs
  - crates/vertebra-duckdb/src/broker.rs
  - crates/vertebra-duckdb/src/errors.rs
  - crates/vertebra-mongodb/Cargo.toml
  - crates/vertebra-mongodb/build.rs
  - crates/vertebra-mongodb/src/lib.rs
  - crates/vertebra-mongodb/src/bson_decode.rs
  - crates/vertebra-mongodb/src/config.rs
  - crates/vertebra-mongodb/src/engine.rs
  - crates/vertebra-mongodb/src/error.rs
  - crates/vertebra-mongodb/src/tls_ca.rs
  - crates/vertebra-mssql/Cargo.toml
  - crates/vertebra-mssql/build.rs
  - crates/vertebra-mssql/src/lib.rs
  - crates/vertebra-mssql/src/errors.rs
  - crates/vertebra-mssql/src/codecs.rs
  - crates/vertebra-mssql/src/params.rs
  - crates/vertebra-mysql/Cargo.toml
  - crates/vertebra-mysql/build.rs
  - crates/vertebra-mysql/src/lib.rs
  - crates/vertebra-mysql/src/client.rs
  - crates/vertebra-mysql/src/errors.rs
  - crates/vertebra-mysql/src/loopback.rs
  - crates/vertebra-oracle/Cargo.toml
  - crates/vertebra-oracle/build.rs
  - crates/vertebra-oracle/src/arrow.rs
  - crates/vertebra-oracle/src/lib.rs
  - crates/vertebra-oracle/src/errors.rs
  - crates/vertebra-oracle/src/notify.rs
  - crates/vertebra-oracle/src/pool.rs
  - crates/vertebra-oracle/src/types.rs
  - crates/vertebra-oracle/src/client/mod.rs
  - crates/vertebra-oracle/src/client/sql_facts.rs
  - crates/vertebra-oracle/src/client/worker/handle.rs
  - crates/vertebra-oracle/src/client/worker/mod.rs
  - crates/vertebra-oracle/src/client/worker/session.rs
  - crates/vertebra-postgres/Cargo.toml
  - crates/vertebra-postgres/build.rs
  - crates/vertebra-postgres/src/lib.rs
  - crates/vertebra-postgres/src/bind_plan.rs
  - crates/vertebra-postgres/src/errors.rs
  - crates/vertebra-postgres/src/metadata.rs
  - crates/vertebra-postgres/src/arrow/ipc_writer.rs
  - crates/vertebra-postgres/src/arrow/mod.rs
  - crates/vertebra-postgres/src/pipeline_guard.rs
  - crates/vertebra-postgres/src/pipeline_scope.rs
  - crates/vertebra-postgres/src/pool.rs
  - crates/vertebra-postgres/src/portal/arrow_async.rs
  - crates/vertebra-postgres/src/portal/arrow_stream.rs
  - crates/vertebra-postgres/src/portal/mod.rs
  - crates/vertebra-postgres/src/portal/row.rs
  - crates/vertebra-postgres/src/query.rs
  - crates/vertebra-postgres/src/replication/mod.rs
  - crates/vertebra-postgres/src/session/connection.rs
  - crates/vertebra-postgres/src/session/connection_query.rs
  - crates/vertebra-postgres/src/session/handle.rs
  - crates/vertebra-postgres/src/session/mod.rs
  - crates/vertebra-postgres/src/session/state.rs
  - crates/vertebra-postgres/src/wire_encode.rs
  - crates/vertebra-redis/Cargo.toml
  - crates/vertebra-redis/build.rs
  - crates/vertebra-redis/src/lib.rs
  - crates/vertebra-redis/src/pubsub.rs
  - crates/vertebra-spanner/Cargo.toml
  - crates/vertebra-spanner/build.rs
  - crates/vertebra-spanner/src/lib.rs
  - crates/vertebra-spanner/src/errors.rs
  - crates/vertebra-spanner/src/rw_tx.rs
  - crates/vertebra-sqlite/Cargo.toml
  - crates/vertebra-sqlite/build.rs
  - crates/vertebra-sqlite/src/lib.rs
  - crates/vertebra-sqlite/src/broker.rs
  - crates/vertebra-sqlite/src/errors.rs
  - crates/vertebra-sqlite/src/value.rs
  - crates/vertebra-sqlite/src/worker.rs
  - crates/vertebra-sybase/Cargo.toml
  - crates/vertebra-sybase/build.rs
  - crates/vertebra-sybase/src/lib.rs
  - crates/vertebra-sybase/src/client.rs
  - crates/vertebra-sybase/src/codecs/temporal.rs
  - crates/vertebra-sybase/src/errors.rs
  - crates/vertebra-valkey/Cargo.toml
  - crates/vertebra-valkey/build.rs
  - crates/vertebra-valkey/src/lib.rs
  - crates/vertebra-valkey/src/client.rs
  - crates/vertebra-valkey/src/config.rs
  - crates/vertebra-valkey/src/pubsub.rs
tests:
  - crates/vertebra-storage/tests/it/engine.rs
  - crates/vertebra-mysql/tests/it/wire_conformance.rs
  - crates/vertebra-postgres/tests/it/main.rs
  - crates/vertebra-postgres/tests/it/postgres_arrow.rs
  - crates/vertebra-postgres/tests/it/postgres_arrow_import.rs
  - crates/vertebra-postgres/tests/it/postgres_pgoutput.rs
  - crates/vertebra-postgres/tests/it/python_value_contract.rs
  - crates/vertebra-postgres/tests/it/support/mod.rs
  - crates/vertebra-mssql/tests/it/tds_wire_loopback.rs
  - crates/vertebra-databricks/tests/it/databricks_thrift_fetch.rs
  - crates/vertebra-sqlite/tests/it/sqlite_client.rs
  - crates/vertebra-redis/tests/redis_client.rs
  - crates/vertebra-valkey/tests/it/valkey_client.rs
estimated_loc: 980
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: null
claimed_at: null
commit: "284454710"
last_verified_at: "2027-01-02T00:20:00Z"
last_verified_commit: "284454710"
verification_evidence: "15/15 crates pass --no-default-features --all-targets and clippy --no-default-features --lib -D warnings; workspace --all-targets with default pyo3 passes with 0 warnings"
sources:
  - id: core-build
    resource: repo:crates/vertebra-core/build.rs
    title: "Reference CARGO_FEATURE_PYO3 + CARGO_CFG_UNIX build script"
  - id: storage-cargo
    resource: repo:crates/vertebra-storage/Cargo.toml
    title: "vertebra-storage manifest"
  - id: storage-signing
    resource: repo:crates/vertebra-storage/src/signing.rs
    title: "SigningError PyErr conversion cfg-gated on feature = pyo3"
  - id: dbx-client
    resource: repo:crates/vertebra-databricks/src/client.rs
    title: "DatabricksClient holding pyo3 LeaseGuard cfg-gated on feature = pyo3"
  - id: pg-cargo
    resource: repo:crates/vertebra-postgres/Cargo.toml
    title: "vertebra-postgres manifest"
  - id: redis-cargo
    resource: repo:crates/vertebra-redis/Cargo.toml
    title: "vertebra-redis manifest forwarding vertebra-resp/pyo3"
  - id: valkey-cargo
    resource: repo:crates/vertebra-valkey/Cargo.toml
    title: "vertebra-valkey manifest forwarding vertebra-resp/pyo3"
tags:
  - optional-pyo3
  - cargo-features
  - build-rs
  - drivers
  - storage
---

# `ch01:t03` — Make `pyo3` Optional Across `vertebra-storage` & All 14 Driver Crates

## Objective & Scope Boundary

Enable pure-Rust compilation (`--no-default-features`) across `vertebra-storage` and all 14 database driver crates (`bigquery`, `databricks`, `db2`, `duckdb`, `mongodb`, `mssql`, `mysql`, `oracle`, `postgres`, `redis`, `spanner`, `sqlite`, `sybase`, `valkey`) with zero `pyo3` dependency, zero `PyInit__native` symbol emission, and full preservation of default Python wheel builds.

- **In scope**: Updating `Cargo.toml`, `build.rs`, `src/lib.rs`, PyO3-touching submodules, and PyO3-only integration tests across all 15 crates, plus aligning `vertebra-db/build.rs` and `vertebra-resp/build.rs` to use `CARGO_CFG_UNIX`.
- **Out of scope**: Cross-crate zero-`libpython` binary verification (`ch01:t04`) and `vertebra-py`/`vertebra-bundler` (Python-only extensions).

## Bounded Read Manifest

- Reference build scripts: `crates/vertebra-core/build.rs`[^core-build], `crates/vertebra-db/build.rs`, `crates/vertebra-resp/build.rs`.
- All 15 target crate manifests, build scripts, and `src/lib.rs` files listed in `read_set`, plus PyO3-touching core files (`crates/vertebra-storage/src/signing.rs`[^storage-signing], `crates/vertebra-databricks/src/client.rs`[^dbx-client], and each driver's error/broker/client modules).
- PyO3-touching integration tests listed in `tests`.

## Symbol & Signature Contracts

### Per-Crate Cargo Feature Contract (All 15 Crates)

Every target crate defines the exact feature contract from [`spec.md`](../spec.md) §2.2:

```toml
[features]
default = ["pyo3"]
pyo3 = ["dep:pyo3", ...]
extension-module = ["pyo3", "pyo3/extension-module"]
```

Per-crate `pyo3` feature forwarding and unconditional `runtime` needs:

| Crate | Unconditional Workspace Features (Non-PyO3) | `pyo3` Feature Forwarding |
| --- | --- | --- |
| `vertebra-storage`[^storage-cargo] | `vertebra-core`: `gcp-auth`, `outbound-http`, `runtime`, `tls-client` | `dep:pyo3`, `vertebra-core/pyo3` |
| `vertebra-bigquery` | `vertebra-core`: `gcp-auth`, `rustls-provider`; `vertebra-db`: `arrow-ffi`, `arrow-shm`, `gcp` | `dep:pyo3`, `vertebra-db/pyo3` |
| `vertebra-databricks` | `vertebra-core`: `tls-client`; `vertebra-db`: `arrow-ffi`, `arrow-shm`, `rustls-provider` | `dep:pyo3`, `vertebra-db/pyo3` |
| `vertebra-db2` | `vertebra-core`: `rustls-provider`; `vertebra-db`: `arrow-ffi`, `arrow-shm`, `broker`, `runtime`, `rustls-provider` | `dep:pyo3`, `vertebra-db/pyo3` |
| `vertebra-duckdb` | `vertebra-db`: `arrow-ffi`, `arrow-shm`, `broker`, `codecs-duckdb` | `dep:pyo3`, `vertebra-db/pyo3` |
| `vertebra-mongodb` | `vertebra-db`: `arrow-shm`, `rustls-provider` | `dep:pyo3`, `vertebra-db/pyo3` |
| `vertebra-mssql` | `vertebra-db`: `arrow-ffi`, `arrow-shm`, `broker`, `codecs-mssql`, `runtime`, `transport` | `dep:pyo3`, `vertebra-db/pyo3` |
| `vertebra-mysql` | `vertebra-core`: `gcp-auth`, `rustls-provider`; `vertebra-db`: `arrow-ffi`, `arrow-shm`, `broker`, `dialer`, `runtime`, `rustls-provider` | `dep:pyo3`, `vertebra-core/pyo3`, `vertebra-db/pyo3` |
| `vertebra-oracle` | `vertebra-core`: `gcp-auth`, `rustls-provider`; `vertebra-db`: `arrow-ffi`, `arrow-shm`, `broker`, `codecs-oracle`, `runtime` | `dep:pyo3`, `vertebra-db/pyo3` |
| `vertebra-postgres`[^pg-cargo] | `vertebra-core`: `gcp-auth`, `rustls-provider`; `vertebra-db`: `arrow-ffi`, `arrow-shm`, `broker`, `codecs-pg`, `dialer`, `runtime`, `transport` | `dep:pyo3`, `vertebra-core/pyo3`, `vertebra-db/pyo3` |
| `vertebra-redis`[^redis-cargo] | `vertebra-db`: `rustls-provider`; `vertebra-resp`: `default-features = false` | `dep:pyo3`, `vertebra-db/pyo3`, `vertebra-resp/pyo3` |
| `vertebra-spanner` | `vertebra-core`: `gcp-auth`, `rustls-provider`; `vertebra-db`: `arrow-ffi`, `arrow-shm`, `gcp` | `dep:pyo3`, `vertebra-db/pyo3` |
| `vertebra-sqlite` | `vertebra-db`: `arrow-ffi`, `arrow-shm`, `broker` | `dep:pyo3`, `vertebra-db/pyo3` |
| `vertebra-sybase` | `vertebra-core`: `tls-client`; `vertebra-db`: `arrow-ffi`, `arrow-shm`, `broker`, `runtime`, `rustls-provider` | `dep:pyo3`, `vertebra-db/pyo3` |
| `vertebra-valkey`[^valkey-cargo] | `vertebra-db`: `default-features = false`; `vertebra-resp`: `default-features = false` | `dep:pyo3`, `vertebra-db/pyo3`, `vertebra-resp/pyo3` |

### `build.rs` Contract (All 15 Crates + `vertebra-db` + `vertebra-resp`)

- Emit `cargo:rerun-if-env-changed=PYO3_PYTHON` and `cargo::rustc-check-cfg=cfg(Py_GIL_DISABLED)`.
- Wrap all `pyo3_build_config` calls (`use_pyo3_cfgs()`, optional `add_extension_module_link_args()`, and `lib_dir()` rpath) inside `if std::env::var_os("CARGO_FEATURE_PYO3").is_some()`.
- Gate Unix-specific rpath/link args with `std::env::var_os("CARGO_CFG_UNIX").is_some()` instead of host `#[cfg(unix)]`.

### Source Gating Contract

- Gate `#[pymodule(name = "_native", gil_used = false)]`, `pub use vertebra_db::py_broker::FREE_THREADED;`, `broker_engine_capsule`, PyO3 wrapper modules (`py_*`, `cursor`, `sync_client`, `async_client`, `python_pool`, `python_values`, `replication::py_bridge`), `PyErr` impls, and `LeaseGuard` fields on `#[cfg(feature = "pyo3")]`.
- Keep pure-Rust engines, pools, clients, codecs, Arrow exporters, `GenericBrokerEngine` backends, and `ObjectStoreEngine` + signing APIs publicly exported with `--no-default-features`.
- Preserve `crate-type = ["cdylib", "rlib"]`; linking as `rlib` with `default-features = false` exports zero `PyInit__native` symbols.

## Edge Cases & Error Semantics

- **Cross-Compilation Target vs Host**: Using `#[cfg(unix)]` in `build.rs` inspects the host OS rather than the compilation target; always check `CARGO_CFG_UNIX` so cross-builds targeting Windows from Linux/macOS do not emit `-Wl,-rpath`.
- **Mixed Pure-Rust / PyO3 Files**:
  - Lift pure-Rust `DecodeOptions` and `parse_uuid_representation` out of `crates/vertebra-mongodb/src/bson_decode.rs` into `crates/vertebra-mongodb/src/config.rs` (re-exporting them from `bson_decode.rs` under `#[cfg(feature = "pyo3")]`), update `crates/vertebra-mongodb/src/engine.rs` and `config.rs` to import `crate::config::DecodeOptions`, and gate `mod bson_decode` on `#[cfg(feature = "pyo3")]`.
  - Gate only the PyO3 items (`pyo3::*` imports, `PyAny`/`PyBytes`/`PyOnceLock`, `TaskAwaitable`, `spawn_rust_db_task_with_attr`, `construct_py_arrow_cursor`, `shm_output_into_py_cursor`, `PyErr`, `LeaseGuard`, `broker_engine_capsule`, and `#[pyclass]`/`#[pymethods]`) inside `crates/vertebra-storage/src/signing.rs`, `crates/vertebra-databricks/src/client.rs`, `crates/vertebra-mysql/src/{client.rs,loopback.rs}`, `crates/vertebra-sqlite/src/broker.rs`, `crates/vertebra-duckdb/src/broker.rs`, `crates/vertebra-db2/src/broker.rs`, `crates/vertebra-redis/src/pubsub.rs`, `crates/vertebra-valkey/src/{client.rs,pubsub.rs}`, `crates/vertebra-oracle/src/client/worker/{break_handle.rs,handle.rs}`, `crates/vertebra-postgres/src/arrow/ipc_writer.rs`, and `crates/vertebra-sybase/src/codecs/temporal.rs`, rather than hiding the underlying pure-Rust engines or codecs.
  - Gate the PyO3 unit test modules in `crates/vertebra-postgres/src/{wire_encode.rs,pipeline_guard.rs}` with `#[cfg(all(test, feature = "pyo3"))]` and gate `crates/vertebra-mysql/src/loopback.rs`'s `#[pyclass] MySQLWireTestServer` / `#[pymethods]` (or module gate `#[cfg(all(any(test, feature = "test-server"), feature = "pyo3"))]`) so `--no-default-features --all-targets` compiles cleanly.
- **`vertebra-resp` Dev-Dependency**: In `crates/vertebra-redis/Cargo.toml` and `crates/vertebra-valkey/Cargo.toml`, do not let `[dependencies]` activate `vertebra-resp/pyo3` outside the `pyo3` feature, and remove `"pyo3"` from `[dev-dependencies]` `vertebra-resp` (keeping `vertebra-resp = { path = "../vertebra-resp", features = ["test-support"] }`) so `--no-default-features` test targets do not pull `pyo3` through `dev-dependencies`.
- **No Dead-Code Warnings Under Either Feature Set**: Both `--no-default-features` and default `pyo3` builds must pass `clippy -D warnings` with zero `dead_code` or `unused_imports` warnings.
- **Integration Tests Using PyO3**: Gate PyO3-dependent integration test files (`tests/it/*.rs`, `tests/*_client.rs`) with `#![cfg(feature = "pyo3")]` (or per-test `#[cfg(feature = "pyo3")]`) so `--no-default-features --all-targets` compiles cleanly.

## Public-Seam Test Blueprint

- Verify every one of the 15 crates compiles as a pure-Rust library with zero Python environment required:
  - `for c in storage bigquery databricks db2 duckdb mongodb mssql mysql oracle postgres redis spanner sqlite sybase valkey; do cargo check -p "vertebra-$c" --no-default-features --lib; done`
- Verify Clippy cleanliness on representative pure-Rust and default-PyO3 builds (`vertebra-storage`, `vertebra-postgres`, `vertebra-bigquery`, `vertebra-redis`).
- Verify `maturin` `features = ["extension-module"]` compatibility via `cargo check -p vertebra-storage --features extension-module --lib` and `cargo check -p vertebra-postgres --features extension-module --lib`.

## Verification

```bash
for c in storage bigquery databricks db2 duckdb mongodb mssql mysql oracle postgres redis spanner sqlite sybase valkey; do cargo check -p "vertebra-$c" --no-default-features --lib || exit 1; done && cargo clippy -p vertebra-storage -p vertebra-postgres -p vertebra-bigquery -p vertebra-redis --no-default-features --lib -- -D warnings && cargo check -p vertebra-storage -p vertebra-postgres --features extension-module --lib
```

## Acceptance Criteria

- All 15 crates (`vertebra-storage` + 14 driver crates) define `default = ["pyo3"]`, `pyo3 = ["dep:pyo3", ...]`, and `extension-module = ["pyo3", "pyo3/extension-module"]`.
- All 15 crates plus `vertebra-db` and `vertebra-resp` gate `build.rs` on `CARGO_FEATURE_PYO3` and `CARGO_CFG_UNIX`.
- All 15 crates pass `cargo check -p <crate> --no-default-features --lib` with zero `pyo3` dependencies and pass default `pyo3` / `extension-module` checks with unchanged Python exports.

## Notes & Discoveries

- `vertebra-redis` and `vertebra-valkey` share `vertebra-resp`; forwarding `vertebra-resp/pyo3` strictly through their `pyo3` feature keeps pure-Rust RESP clients linkable without `pyo3`.
- Keep `[dev-dependencies]` `pyo3 = { workspace = true, features = ["auto-initialize"] }` scoped strictly to PyO3 tests; full zero-`libpython` dynamic symbol verification runs in `ch01:t04` from `vertebra-test-support` where `pyo3` is absent from the dependency graph.

[^core-build]: `crates/vertebra-core/build.rs` — Reference `CARGO_FEATURE_PYO3` + `CARGO_CFG_UNIX` build script.
[^storage-cargo]: `crates/vertebra-storage/Cargo.toml` — `vertebra-storage` manifest.
[^storage-signing]: `crates/vertebra-storage/src/signing.rs` — `SigningError` `PyErr` conversion `cfg`-gated on `feature = "pyo3"`.
[^dbx-client]: `crates/vertebra-databricks/src/client.rs` — `DatabricksClient` holding `pyo3` `LeaseGuard` `cfg`-gated on `feature = "pyo3"`.
[^pg-cargo]: `crates/vertebra-postgres/Cargo.toml` — `vertebra-postgres` manifest.
[^redis-cargo]: `crates/vertebra-redis/Cargo.toml` — `vertebra-redis` manifest forwarding `vertebra-resp/pyo3`.
[^valkey-cargo]: `crates/vertebra-valkey/Cargo.toml` — `vertebra-valkey` manifest forwarding `vertebra-resp/pyo3`.
