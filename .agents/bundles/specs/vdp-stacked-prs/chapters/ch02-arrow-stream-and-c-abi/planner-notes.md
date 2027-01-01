# Planner Notes: `ch02-arrow-stream-and-c-abi`

## Files Written

- `chapters/ch02-arrow-stream-and-c-abi/spec.md`
- `chapters/ch02-arrow-stream-and-c-abi/tasks/t01-arrow-stream-source-and-dialect-tags.md`
- `chapters/ch02-arrow-stream-and-c-abi/tasks/t02-pure-rust-arrow-c-abi-and-ipc.md`
- `chapters/ch02-arrow-stream-and-c-abi/tasks/t03-driver-arrow-stream-source-impls.md`
- `chapters/ch02-arrow-stream-and-c-abi/tasks/t04-olap-broker-capsules-and-docs.md`
- `chapters/ch02-arrow-stream-and-c-abi/planner-notes.md`

## Task Summaries

- `ch02:t01`: Lift `BoxFuture`, `CancelHandle`, and `TransportError` out of `#[cfg(feature = "transport")]` into unconditional `crates/vertebra-db/src/cancel.rs` (keeping `connection.rs` re-exports), define pure-Rust `ArrowStreamSource` and `ArrowStreamBlockingReader` in `crates/vertebra-db/src/arrow_stream.rs`, and add `DIALECT_TAG_DATABRICKS = 13` and `DIALECT_TAG_MONGODB = 14` to `crates/vertebra-core/src/broker/mod.rs`.
- `ch02:t02`: Implement pure-Rust Arrow C Data Interface (`FFI_ArrowArray`, `FFI_ArrowSchema`, `FFI_ArrowArrayStream`), `ArrowStreamSource` <-> `FFI_ArrowArrayStream` export/import, and raw Arrow IPC `Bytes` encode/decode helpers in `crates/vertebra-db/src/arrow_c_abi.rs` (verified under `--no-default-features --features arrow-ffi` with nested types, schema metadata, malformed input, and early-drop leak tests).
- `ch02:t03`: Implement pure-Rust `ArrowStreamSource` across all 12 Arrow-capable Rust driver crates (`postgres`, `oracle`, `mssql`, `mysql`, `duckdb`, `sqlite`, `db2`, `sybase`, `bigquery`, `databricks`, `spanner`, `mongodb`), adding `vertebra-db/arrow-ffi` to `crates/vertebra-mongodb/Cargo.toml`.
- `ch02:t04`: Implement paged `select_arrow_ipc` on `DuckDBBrokerDialect` (`6`), add `BrokerDialect` / `GenericBrokerEngine` / `broker_engine_capsule()` for `vertebra-bigquery` (`7`) and `vertebra-databricks` (`13`), update `BrokerEngineDiscovery.ENGINE_MODULES`, `BaseBrokerTransport._DIALECT_TAGS` / `_SUPPORTED_BROKER_DIALECT_TAGS`, `_native.pyi` stubs, and OKF docs (`database-drivers-and-dialers.md`, `broker-and-shm-leases.md`).

## Root Spec Issues

- **`CancelHandle` and `TransportError` feature gating in `vertebra-db`**: Root `spec.md` §2.2 places `ArrowStreamSource` (using `CancelHandle` and `TransportError`) and `arrow_c_abi.rs` under `--no-default-features --features arrow-ffi`, while `CancelHandle` and `TransportError` currently live in `crates/vertebra-db/src/connection.rs` behind `#[cfg(feature = "transport")]` (which pulls in `rustls`, `rcgen`, `socket2`, and `tokio-rustls`, and is disabled in 10 of 12 Arrow-capable drivers). `ch02:t01` resolves this cleanly by lifting `BoxFuture`, `CancelHandle`, and `TransportError` into unconditional `crates/vertebra-db/src/cancel.rs` with identical re-exports at `vertebra_db::connection::*`, narrowing optional `tokio` to `features = ["sync"]` (with `dialer`/`transport`/`pyo3` enabling `net`/`time`/`io-util`/`rt-multi-thread`), and adding `runtime`, `dep:bytes`, and `dep:tokio` to `vertebra-db`'s `arrow-ffi` feature so `ChannelArrowStreamSource` compiles under `--no-default-features --features arrow-ffi --lib`.
- **`BaseBrokerTransport` allowlist in `python/vertebra/extensions/broker/transport.py`**: Root `spec.md` mentions registering BigQuery and Databricks in `BrokerEngineDiscovery.ENGINE_MODULES`, but `BaseBrokerTransport._SUPPORTED_BROKER_DIALECT_TAGS` (`frozenset({1, 2, 3, 4, 5, 6, 15, 16})`) and `_DIALECT_TAGS` (missing `"databricks": 13` and `"mongodb": 14`) would reject DBRPC execution for tags `7` and `13`. `ch02:t04` updates both `engines.py` and `transport.py`.
- **`vertebra-mongodb` `arrow-ffi` dependency**: `crates/vertebra-mongodb/Cargo.toml` currently enables only `["pyo3", "rustls-provider", "arrow-shm"]` on `vertebra-db` without `"arrow-ffi"`; `ch02:t03` adds `"arrow-ffi"` so `MongoArrowStream` can implement `ArrowStreamSource`.

## Open Questions

- None.
