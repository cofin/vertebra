---
type: Spec
parent_flow: repo-wide-performance-and-debloat
chapter_id: ch03-rust-db-resp-storage-bundler
title: "Rust DB, RESP3, Storage, Bundler & MongoDB Acceleration and Consolidation"
description: "Optimize and consolidate vertebra-db and 11 SQL crates (R1-R4, cached StructHydrationPlan, monomorphized wire_encode, hoisted WireQuery, Oracle dialer cache, dev DuckDB opt-level), vertebra-resp/redis/valkey, vertebra-storage, vertebra-bundler, and vertebra-mongodb without breaking public APIs."
status: stable
state: active
planning_status: complete
depends_on_chapters:
  - ch01-baseline-and-p0-safety
replan_trigger: null
planning_quality: standard
planning_degraded_reason: null
plan_revision: 3
plan_commit: f9db7db3
current_task: null
last_verified_checkpoint: 9d331c89
last_reviewed_commit: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:55:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: repo-audit
    resource: ../../research/repo-wide-performance-and-debloat_20261219.md
    title: "Repo-wide performance, correctness, and non-breaking debloat audit"
  - id: sqlspec-audit
    resource: ../../research/sqlspec-perf-debloat-and-polyglot-surfaces_20261219.md
    title: "SQLSpec, Rust DB, WASM, MCP, and TypeScript deep-dive audit"
  - id: rs-cargo
    resource: repo:src/rs/Cargo.toml
    title: "Rust workspace manifest and dev profile overrides"
  - id: rs-db-cursor
    resource: repo:src/rs/vertebra-db/src/py_cursor.rs::StructHydrationPlan
    title: "Buffered cursor state and uncached StructHydrationPlan compiler"
  - id: rs-db-wire
    resource: repo:src/rs/vertebra-db/src/wire_encode.rs
    title: "Dynamic-dispatch JSON and MessagePack wire encoder"
  - id: rs-db-async
    resource: repo:src/rs/vertebra-db/src/py_async.rs::construct_py_arrow_cursor
    title: "Cross-extension ArrowCursor capsule handoff"
  - id: rs-db-arrow-shm
    resource: repo:src/rs/vertebra-db/src/arrow_shm.rs
    title: "Shared VTBARROW SHM framing and stream writer"
  - id: rs-db-civil
    resource: repo:src/rs/vertebra-db/src/civil.rs
    title: "Shared proleptic Gregorian civil calendar conversions"
  - id: rs-db-errors
    resource: repo:src/rs/vertebra-db/src/py_errors.rs
    title: "Shared Python database exception hierarchy resolver"
  - id: rs-oracle-dialer
    resource: repo:src/rs/vertebra-oracle/src/dialer.rs
    title: "Oracle dialer per-call Tokio runtime and uncached GCP token cache"
  - id: rs-resp-client
    resource: repo:src/rs/vertebra-resp/src/client.rs
    title: "RESP3 ClusterTopology 256 KiB clone and L1 idle-pool drain"
  - id: rs-storage-oci
    resource: repo:src/rs/vertebra-storage/src/oci.rs
    title: "OCI per-request RSA PEM parsing and serial get_ranges"
  - id: rs-storage-engine
    resource: repo:src/rs/vertebra-storage/src/store/engine.rs
    title: "Conditional multipart upload pre-flight HEAD TOCTOU"
  - id: rs-bundler-linker
    resource: repo:src/rs/vertebra-bundler/src/linker/mod.rs
    title: "Oxc bundler quadratic newline scan and double parse"
  - id: rs-mongo-cursor
    resource: repo:src/rs/vertebra-mongodb/src/cursor.rs
    title: "MongoDB per-document Tokio timeout registration"
tags:
  - performance
  - debloat
  - rust
  - database
  - resp
  - storage
  - bundler
  - mongodb
---

# Rust DB, RESP3, Storage, Bundler & MongoDB Acceleration and Consolidation

<!-- truth: start -->
- **Chapter ID**: `ch03-rust-db-resp-storage-bundler` (`parent_flow: repo-wide-performance-and-debloat`, `depends_on_chapters: [ch01-baseline-and-p0-safety]`, parallel with `ch02`).
- **Scope**: Optimize and deduplicate `vertebra-db` + 11 Rust SQL crates (R1–R4 `-6.8k–9.3k` prod LOC), `vertebra-resp`/`redis`/`valkey` (`-1.95k–2.9k` prod LOC), `vertebra-storage` (`-550–850` prod LOC), `vertebra-bundler` (`-1.55k–1.95k` prod LOC), and `vertebra-mongodb` (`-850–1.2k` prod LOC).
- **Zero breaking changes**: Every exported PyO3 class, method signature, exception attribute, and wire format remains backward compatible.
- **Stacking guard**: Do not change companion extension `module-name` values, `.pyi` file paths, or `pyproject.toml` packaging rules owned by `refactor/relocate-native-extensions-and-pyprojects`.
- **Execution concurrency**: 9 disjoint tasks (`ch03:t01`..`ch03:t09`); 5 start immediately in parallel (`t01`, `t06`, `t07`, `t08`, `t09`), followed by 3 parallel DB migration tasks (`t02`, `t03`, `t04`) and `t05` (after `t04` so cursor `PyList` helpers exist before client/pool `#[pymethods]` and `.pyi` stubtests).
- **Fast Chapter Gate**: Scoped `cargo clippy -p <crate> --all-targets -- -D warnings && cargo test -p <crate> --lib` (`< 60s`).
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

Across Vertebra's Rust database, RESP3, object-storage, bundler, and MongoDB crates, hot paths incur avoidable allocations, locks, re-parsing, and cross-crate copy-paste bloat[^repo-audit][^sqlspec-audit]. Executing these fixes in parallel with `ch02` unblocks `ch05` (SQLSpec and Python DB) and `ch07` (storage, cache, and queues) without altering any public Python contract.

Objectives:
1. Accelerate `vertebra-db` struct hydration, JSON/MessagePack wire encoding, Arrow capsule creation, Oracle token dialing, and debug DuckDB execution, while removing `-6,750` to `-9,300` prod LOC across R1–R4[^sqlspec-audit].
2. Eliminate 256 KiB per-command `ClusterTopology` clones, L1 pool-drain sweeps, and codec allocations in `vertebra-resp`, while consolidating `-1,950` to `-2,900` prod LOC across `vertebra-redis` and `vertebra-valkey`[^repo-audit].
3. Cache RSA signing keys, parallelize range/multipart I/O, add hardware CRC32C, close conditional multipart TOCTOU, and trim `-550` to `-850` prod LOC in `vertebra-storage`[^repo-audit].
4. Eliminate quadratic newline scans, double Oxc parses, uncached config reads, UTF-8 panics/corruption, and mutex cache contention in `vertebra-bundler` (`-1,550` to `-1,950` prod LOC)[^repo-audit].
5. Remove per-document Tokio timeouts, accelerate BSON encoding and `PyDateTime` conversion, and trim `-850` to `-1,200` prod LOC in `vertebra-mongodb`[^repo-audit].

### 1.2 Scoped Code Inventory

| Crate Family | Primary Files Examined | Bottleneck or Consolidation Target |
|---|---|---|
| `vertebra-db` + 11 SQL crates | `py_cursor.rs`[^rs-db-cursor], `wire_encode.rs`[^rs-db-wire], `py_async.rs`[^rs-db-async], `arrow_shm.rs`[^rs-db-arrow-shm], `civil.rs`[^rs-db-civil], `py_errors.rs`[^rs-db-errors], `vertebra-oracle/src/dialer.rs`[^rs-oracle-dialer], `src/rs/Cargo.toml`[^rs-cargo] | Uncached `StructHydrationPlan`, `dyn` wire dispatch, uncached `ArrowCursor._from_shm_capsule`, 8x duplicated broker state machines, 11x Arrow/error/cursor boilerplate, throwaway Oracle Tokio runtime, unoptimized debug `libduckdb-sys` |
| `vertebra-resp` / `redis` / `valkey` | `vertebra-resp/src/{client,cluster,codec,transport,tracking,py_commands}.rs`[^rs-resp-client], `vertebra-{redis,valkey}/src/*` | 256 KiB `ClusterTopology` clone per cluster op, full idle-pool drain on L1 hit, `format!` + scalar `find_crlf` + `write_buf.split()`, duplicated Redis/Valkey PyO3 wrappers |
| `vertebra-storage` | `oci.rs`[^rs-storage-oci], `signing.rs`, `store/{engine,multipart,digest,config,error,gcs_compose}.rs`[^rs-storage-engine], `r2.rs`, `gcp_auth.rs` | Per-request RSA PEM parsing, serial `get_ranges`/`write_chunk`, software-only CRC32C, pre-flight `HEAD` multipart TOCTOU, duplicated HTTP/header/error helpers |
| `vertebra-bundler` | `linker/{mod,visit,rewrite,live_bindings}.rs`[^rs-bundler-linker], `resolver/{mod,scanner,tsconfig,package}.rs`, `declarations.rs`, `css.rs`, `ssr.rs`, `bundler.rs` | O(N^2) newline scan, double Oxc parse + manual AST walkers, repeated `tsconfig.json`/`package.json` disk reads, UTF-8 slice panic and CSS byte-cast/`calc()` corruption, `Mutex` SSR cache |
| `vertebra-mongodb` | `cursor.rs`[^rs-mongo-cursor], `bson_{encode,decode}.rs`, `py_{sync,async}_client.rs`, `py_{cursor,raw_cursor,client_args}.rs`, `arrow_export.rs` | Per-document `tokio::time::timeout`, `bson::Document` intermediate trees, Python `datetime` attribute lookups, duplicated sync/async PyO3 wrappers |

## 2. Requirements, Concrete Contracts & Architecture

### Requirements

- **R3.1 — `vertebra-db` Core Primitives & Dev Profile (`ch03:t01`)**: Add `[profile.dev.package.libduckdb-sys] opt-level = 3` (and `libsqlite3-sys`) in `src/rs/Cargo.toml`[^rs-cargo]; add weakref ABA-safe + exact column-slice `StructHydrationPlan` cache, `PyList_New` pre-allocation, `&[impl AsRef<str>]` input, `names_to_py_list`, and R4 cursor macros in `py_cursor.rs`[^rs-db-cursor]; monomorphize `wire_encode.rs` with `<E: RowWireEncoder>`, `encode_row_into<S: WireCellSink>`, `itoa`/`ryu`, contiguous key prefixes, streaming JSON->MsgPack `serde::de::Visitor`, hoisted `WireQuery`, and hoisted pure-Rust `WireResult`[^rs-db-wire]; cache `ArrowCursor._from_shm_capsule` in `PyOnceLock`[^rs-db-async]; extract `GenericBrokerEngine<D: BrokerDialect>` in `broker_state.rs` (gating `broker = ["arrow-shm"]`); extend `arrow_shm.rs` (`#[cfg(all(feature = "arrow-shm", feature = "arrow-ffi"))]` on `write_batches_to_shm_ipc`)[^rs-db-arrow-shm], `civil.rs`[^rs-db-civil], and `py_errors.rs`[^rs-db-errors].
- **R3.2 — R1 Broker State Machine Consolidation (`ch03:t02`)**: Migrate all 8 duplicated pinned-slot broker implementations (`sqlite`, `duckdb`, `mssql`, `db2`, `sybase` `broker.rs` and `postgres`, `mysql`, `oracle` `lib.rs`) to `GenericBrokerEngine<D: BrokerDialect>` (`-5,200` to `-6,400` prod LOC)[^sqlspec-audit].
- **R3.3 — R2/R3 Arrow/Civil/Errors & Oracle Dialer (`ch03:t03`)**: Adopt shared `arrow_shm::write_batches_to_shm_ipc` (`EPERM` in-process fallback) and `civil` helpers across the 11 SQL Arrow modules (scoping Oracle R2 here to `src/rs/vertebra-oracle/src/arrow.rs`; `client/py.rs` SHM migration runs in `ch03:t05`, `-350` to `-650` prod LOC); adopt shared `py_errors` SQLSTATE and GCP attribute helpers across all 11 SQL `errors.rs` files (`-200` to `-450` prod LOC); replace throwaway Tokio runtime and per-dial `GcpTokenCache` in `src/rs/vertebra-oracle/src/dialer.rs::resolve_bearer_token` with a persistent cache and `block_on_db`[^rs-oracle-dialer].
- **R3.4 — R4 Cursor Macros & Opt-In `PyList` Hydration (`ch03:t04`)**: Adopt declarative sync/async cursor `#[pymethods]` macros across SQL cursor files (`-1,000` to `-1,800` prod LOC), preserve `tuple[str, ...]` on existing public `rows_and_names`/`fetch_rows` contracts, expose opt-in `list_names: bool = False` (or `rows_and_names_list`) via `names_to_py_list` for SQLSpec (`ch05`), and switch `src/rs/vertebra-postgres/src/cursor.rs::rows_to_python_structs` to zero-clone `StructHydrationPlan` hydration[^rs-db-cursor].
- **R3.5 — Monomorphized Wire Encoding, Hoisted `WireQuery` & Opt-In `PyList` Names (`ch03:t05`)**: Migrate `postgres`, `sqlite` (including `src/rs/vertebra-sqlite/src/value.rs`), and `duckdb` onto monomorphized `RowWireEncoder::encode_row_into` and hoisted `WireQuery`, migrate `src/rs/vertebra-oracle/src/client/py.rs` Arrow SHM onto `vertebra-db` shared helpers, wire native `WireQuery` projections (`fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`) across the 8 remaining Rust SQL crates (`mysql`, `mssql`, `oracle`, `db2`, `sybase`, `bigquery`, `spanner`, `databricks`; DataFusion is the 9th SQL engine via `ch02`'s `arrow_wire.rs`), preserve `tuple[str, ...]` on default `fetch_rows` while exposing opt-in `list_names: bool = False` (or `fetch_rows_list_names`) on column-name-returning crates (excluding `databricks`, whose `fetch_rows` returns rows only), and update method declarations in place across companion `.pyi` stubs with targeted `mypy.stubtest`[^rs-db-wire].
- **R3.6 — RESP3 Hot Paths & `_redis`/`_valkey` Consolidation (`ch03:t06`)**: Wrap 256 KiB `ClusterTopology` in `Arc`, stop draining idle pooled sockets on L1 hits (`src/rs/vertebra-resp/src/client.rs::drain_pooled_tracking_pushes`, `refresh_cluster_topology`, `ensure_cluster_topology`), replace `format!`/scalar `find_crlf`/`write_buf.split()` with `itoa`/`memchr`/reused `write_buf`, and share PyO3 client/pipeline/pubsub macros across `_redis` and `_valkey` (`-1,950` to `-2,900` prod LOC)[^rs-resp-client].
- **R3.7 — `vertebra-storage` Signing, Parallel I/O, CRC32C & TOCTOU (`ch03:t07`)**: Cache parsed RSA `SigningKey`/`VerifyingKey` for OCI and GCS V4 (`oci.rs`, `signing.rs`), parallelize `OciObjectStore::get_ranges` and `MultipartUploadSession::write_chunk`, add runtime-dispatched hardware CRC32C (`sse4.2`/`crc` with slice-by-8 fallback), close conditional multipart TOCTOU (`src/rs/vertebra-storage/src/store/engine.rs::ObjectStoreEngine::create_multipart`), map `StorageError::NotSupported` -> `PyNotImplementedError` in `src/rs/vertebra-storage/src/lib.rs::to_py_err`, and deduplicate `-550` to `-850` prod LOC[^rs-storage-oci][^rs-storage-engine].
- **R3.8 — `vertebra-bundler` Oxc Single-Pass, UTF-8 & SSR Pool (`ch03:t08`)**: Replace O(N^2) newline rescan with incremental `line_offset`, switch to single-pass Oxc parsing and `oxc_ast_visit::{Visit, VisitMut}` (`-900` to `-1,050` LOC), cache `tsconfig.json` and `package.json` reads, fix `src/rs/vertebra-bundler/src/declarations.rs::TypeDeclarationGenerator::emit_dts` UTF-8 slice panic and `src/rs/vertebra-bundler/src/css.rs::minify_css` UTF-8/`calc()` corruption, and upgrade `SSRPool` cache to `RwLock` (`-1,550` to `-1,950` total prod LOC)[^rs-bundler-linker].
- **R3.9 — `vertebra-mongodb` Cursor, Direct BSON & Dedup (`ch03:t09`)**: Remove per-document `tokio::time::timeout` in `cursor.rs`, stream Python documents directly into BSON buffers using PyO3 0.30.1 `pyo3::types::{PyDateTime, PyDateAccess, PyTimeAccess, PyTzInfoAccess, PyTzInfo}`, and deduplicate sync/async client, cursor, and BSON decode wrappers (`-850` to `-1,200` prod LOC)[^rs-mongo-cursor].

### Concrete Shared Contracts

- **`StructHydrationPlan` cache & non-breaking column names (`src/rs/vertebra-db/src/py_cursor.rs`)**:
  - `pub fn names_to_py_list<'py, S: AsRef<str>>(py: Python<'py>, columns: &[S]) -> PyResult<Bound<'py, PyList>>` returns a pre-sized `PyList` of `PyString` column names for opt-in `list_names=True` (or `fetch_rows_list_names`) SQLSpec paths matching upstream mypyc `PyList_Check`. Existing default `fetch_rows` and `rows_and_names` signatures continue returning `tuple[str, ...]` to preserve full backward compatibility across `db/adapters/{sqlite,duckdb,postgres,db2,sybase}/_native.pyi` and `sqlite/test_cursor.py` (and `db/adapters/databricks/_native.pyi::fetch_rows` remains rows-only).
  - `pub fn rows_to_structs<'py, S, T, F>(py: Python<'py>, columns: &[S], rows: &[Vec<T>], schema_type: &Bound<'py, PyAny>, convert_cell: F) -> PyResult<Bound<'py, PyList>> where S: AsRef<str>` caches compiled plans keyed by `(type_ptr, PyWeakrefReference, Box<[Box<str>]>)` verifying exact weakref liveness and column-slice equality before reusing cached `Identity | Permuted | Keywords` plans; pre-allocates output via `PyList_New(rows.len())` + `PyList_SET_ITEM`.
- **Monomorphized `RowWireEncoder`, `WireQuery` & hoisted `WireResult` (`src/rs/vertebra-db/src/wire_encode.rs`)**:
  - `RowWireEncoder` adds `fn column_count(&self) -> usize`, `fn column_name(&self, idx: usize) -> &str`, and `fn encode_row_into<S: WireCellSink>(&self, row_idx: usize, sink: &mut S) -> Result<(), String>` (defaulting to `self.encode_row(row_idx, sink)` so existing crates compile cleanly across incremental commits).
  - Declare `pub fn encode_rows<E: RowWireEncoder>(encoder: &E, format: WireOutputFormat) -> Result<Vec<u8>, String>`, `encode_rows_to_json<E: RowWireEncoder>`, and `encode_rows_to_msgpack<E: RowWireEncoder>` with sized `<E: RowWireEncoder>` (zero callers use `dyn RowWireEncoder`), dispatching to monomorphized `JsonRowSink` and `MsgPackRowSink` using one contiguous key prefix buffer (`Vec<u8>` + `Vec<(usize, usize)>`), `itoa`/`ryu`, unescaped ASCII string fast copy, and a streaming `serde::de::Visitor` that rejects JSON integers outside `i64`/`u64`.
  - Hoist pure-Rust `pub struct WireResult` into `src/rs/vertebra-db/src/wire_encode.rs` (keeping `impl WireResult::into_response` under `#[cfg(feature = "pyo3")]` and re-exporting `WireResult` from `src/rs/vertebra-db/src/py_async.rs`), and provide `pub enum WireQuery { Rows(WireOutputFormat), JsonValue }` with `encode_rows_or_json<E: RowWireEncoder>(...) -> WireResult`.
- **`GenericBrokerEngine<D: BrokerDialect>` (`src/rs/vertebra-db/src/broker_state.rs`)**:
  - Enable `broker = ["arrow-shm"]` in `src/rs/vertebra-db/Cargo.toml` so `GenericBrokerEngine` compiles cleanly with `--features broker`.
  - Trait `BrokerDialect: Send + Sync + 'static` defines dialect hooks (`dialect_tag`, `placeholder_style`, `acquire_native`, `execute_pinned`, `reset_connection`, `cancel_handle`, `classify_error`, `select_arrow_ipc`).
  - `GenericBrokerEngine<D>` owns the pinned-slot table, generation fencing, savepoint validation, Arrow SHM paging queue, and `BrokerEngineBackend`/`BrokerDbrpcHandler` implementation.
- **Shared Arrow/Civil/Error/Cursor APIs (`src/rs/vertebra-db/src/{arrow_shm,civil,py_errors,py_cursor}.rs`)**:
  - `#[cfg(all(feature = "arrow-shm", feature = "arrow-ffi"))] pub fn write_batches_to_shm_ipc(...) -> Result<ArrowIpcDelivery, String>` routes through `allocate_shm_region`'s `ShmRegion::create_in_process` `EPERM` fallback (reserving `ArrowIpcDelivery::Inline(Vec<u8>)` strictly for explicit inline paths below threshold).
  - `civil::{days_from_civil, format_iso_date, format_iso_time_us, format_iso_timestamp_us}` provides zero-allocation stack-buffer formatting.
  - `py_errors::{SqlStateCategory, classify_sqlstate, attach_gcp_error_attrs}` unifies SQLSTATE-to-exception routing and GCP metadata attachment.
  - `py_cursor::{impl_sync_buffered_cursor_methods!, impl_async_buffered_cursor_methods!}` generates PEP 249 `fetchone`, `fetchmany`, `fetchall`, `description`, `rowcount`, `lastrowid`, `arraysize`, `close`, and context-manager `#[pymethods]`.
- **RESP3, Storage, Bundler & MongoDB Boundaries**:
  - `RespEngine` stores `topology: parking_lot::RwLock<Arc<ClusterTopology>>` and tracks invalidation state per connection without sweeping idle pools on L1 hits.
  - `vertebra-storage::signing` caches `Arc<SigningKey<Sha256>>` and `Arc<VerifyingKey<Sha256>>` keyed by `[u8; 32]` SHA-256 of trimmed PEM in a bounded `RwLock` map; `OciObjectStore` stores its parsed `Arc<SigningKey<Sha256>>` directly.
  - `MultipartUploadSession` stores conditional commit constraints (`CreateOnly | IfMatch(String) | IfNoneMatch(String)`) and enforces them atomically on completion or fails closed with `StorageError::NotSupported`.

### Non-Goals / Out-of-Scope

- Do not modify companion extension `module-name` values, `.pyi` locations, or maturin packaging rules owned by `refactor/relocate-native-extensions-and-pyprojects`.
- Do not modify `vertebra-core`, `vertebra-http`, or `vertebra-py` (owned by `ch01` and `ch02`).
- Do not modify Python SQLSpec adapters, Python DB wrappers, or Cargo test binary layout (owned by `ch05` and `polyglot-test-suite-overhaul`).
- Do not introduce new crates absent from `src/rs/Cargo.lock` (reuse locked `itoa`, `ryu`, `memchr`, `oxc_ast_visit`, and `std::arch` intrinsics for CRC32C).

### Failure Modes / Invariants

- **Weakref ABA safety**: `StructHydrationPlan` cache entries must never match a recycled type address after GC; check `weakref.upgrade().is_some_and(|t| t.as_ptr() == key.type_ptr)` and exact column-name slice equality before returning a cached plan.
- **MessagePack integer fidelity**: Streaming JSON->MsgPack must preserve `wire_encode.rs` failure on JSON integers exceeding `i64::MIN..=u64::MAX` without silent float rounding.
- **Free-threaded 3.14t/3.15t safety**: Every global cache (`StructHydrationPlan`, RSA key cache, Oracle `GcpTokenCache`, `PyOnceLock`) uses thread-safe synchronization without holding locks across Python callbacks or blocking network I/O; `SSRPool` never acquires the GIL while holding slot or cache locks.
- **Multipart conditional atomicity**: Conditional multipart uploads must fail closed when a backend cannot enforce atomic conditional completion rather than silently relying on a racy pre-upload `HEAD`.
- **UTF-8 & CSS preservation**: `declarations.rs` must never slice inside multi-byte UTF-8 characters; `css.rs` must preserve UTF-8 identifiers/strings and whitespace around `+`/`-` inside `calc()`/`min()`/`max()`/`clamp()`.
- **Stub parity tracking**: `ch03:t05` updates method declarations (`fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`, and opt-in `list_names: bool = False` / `fetch_rows_list_names`) in place across the 8 companion `.pyi` stubs and SQL `.pyi` stubs at their post-rebase relocated paths (without moving or renaming any `.pyi` file) and verifies them with targeted `mypy.stubtest`.

## 3. Documentation & OKF Knowledge Plan

Tracking `[0/3 files documented]` (applied by `ch08:t09` once `ch03` converges):

- [ ] `.agents/bundles/knowledge/domains/data/broker-and-shm-leases.md` (`ch08:t09`) — Document `GenericBrokerEngine<D: BrokerDialect>`, shared `arrow_shm::write_batches_to_shm_ipc`, and persistent Oracle token dialer caching.
- [ ] `.agents/bundles/knowledge/domains/data/rust-driver-crate-limitations.md` (`ch08:t09`) — Retire `WireQuery` 3-engine restriction, uncached `StructHydrationPlan`, and Oracle dialer runtime overhead.
- [ ] `.agents/bundles/knowledge/architecture/frontend/bundler-hmr-and-ssr.md` (`ch08:t09`) — Document single-pass Oxc linking with `oxc_ast_visit`, incremental line offsets, config caching, and `RwLock` SSR cache.

## 4. Requirement-to-Task Traceability Matrix

| Req | Owning Task | Depends On | Verification Strategy |
|---|---|---|---|
| R3.1 | `ch03:t01` (`tasks/t01-vertebra-db-shared-primitives-and-dev-profile.md`) | — | `behavior_tdd` |
| R3.2 | `ch03:t02` (`tasks/t02-sql-brokers-r1-consolidation.md`) | `ch03:t01` | `behavior_tdd` |
| R3.3 | `ch03:t03` (`tasks/t03-sql-arrow-civil-errors-r2-r3.md`) | `ch03:t01` | `behavior_tdd` |
| R3.4 | `ch03:t04` (`tasks/t04-sql-cursors-r4-and-pylist-hydration.md`) | `ch03:t01` | `behavior_tdd` |
| R3.5 | `ch03:t05` (`tasks/t05-sql-wire-query-and-monomorphic-encode.md`) | `ch03:t01`, `ch03:t04` | `behavior_tdd` |
| R3.6 | `ch03:t06` (`tasks/t06-resp-redis-valkey-perf-and-dedup.md`) | — | `behavior_tdd` |
| R3.7 | `ch03:t07` (`tasks/t07-storage-signing-parallel-crc32c-toctou.md`) | — | `regression_tdd` |
| R3.8 | `ch03:t08` (`tasks/t08-bundler-oxc-single-pass-utf8-ssr.md`) | — | `regression_tdd` |
| R3.9 | `ch03:t09` (`tasks/t09-mongodb-cursor-bson-capi-dedup.md`) | — | `behavior_tdd` |

## 5. Implementation Plan

- [x] [883072b4] `ch03:t01` — Build `vertebra-db` shared primitives (`StructHydrationPlan` cache, monomorphized `wire_encode` + `WireQuery`, `PyOnceLock` Arrow capsule, `GenericBrokerEngine`, `arrow_shm`/`civil`/`py_errors`, R4 cursor macros) and dev DuckDB opt-level (`tasks/t01-vertebra-db-shared-primitives-and-dev-profile.md`)
- [x] [9c98c036] `ch03:t02` — Migrate 8 SQL crate broker engines onto `GenericBrokerEngine<D: BrokerDialect>` (`tasks/t02-sql-brokers-r1-consolidation.md`)
- [x] [9d331c89] `ch03:t03` — Migrate 11 SQL crates onto shared `arrow_shm`/`civil`/`py_errors` (R2/R3) and fix `vertebra-oracle` dialer token cache (`tasks/t03-sql-arrow-civil-errors-r2-r3.md`)
- [~] `ch03:t04` — Adopt R4 cursor macros across SQL cursors, zero-clone `StructHydrationPlan` hydration in Postgres, and opt-in `PyList` column names preserving `tuple[str, ...]` defaults (`tasks/t04-sql-cursors-r4-and-pylist-hydration.md`)
- [ ] `ch03:t05` — Adopt monomorphized `RowWireEncoder` and hoisted `WireQuery` across 11 SQL crates (preserving default `tuple[str, ...]` column names, exposing opt-in `list_names` / `fetch_rows_list_names` excluding `databricks`, migrating Oracle `client/py.rs` Arrow SHM, and updating companion `.pyi` stubs in place) (`tasks/t05-sql-wire-query-and-monomorphic-encode.md`)
- [~] `ch03:t06` — Optimize `vertebra-resp` (`Arc<ClusterTopology>`, L1 pool-drain fix, zero-alloc codec) and share PyO3 wrappers across `_redis`/`_valkey` (`tasks/t06-resp-redis-valkey-perf-and-dedup.md`)
- [x] [4869118f] `ch03:t07` — Cache RSA signing keys, parallelize `get_ranges`/`write_chunk`, add hardware CRC32C, fix multipart TOCTOU, map `StorageError::NotSupported`, and trim `vertebra-storage` (`tasks/t07-storage-signing-parallel-crc32c-toctou.md`)
- [x] [8562c156] `ch03:t08` — Fix bundler O(N^2) newlines, single-pass Oxc + `oxc_ast_visit`, config caches, UTF-8/`calc()` bugs, and `RwLock` SSR cache (`tasks/t08-bundler-oxc-single-pass-utf8-ssr.md`)
- [x] [f002fe9d] `ch03:t09` — Remove MongoDB per-doc timeouts, add direct BSON + PyO3 `PyDateTime` wrappers, and deduplicate client/cursor/BSON layers (`tasks/t09-mongodb-cursor-bson-capi-dedup.md`)

### Fast Chapter Gate (`< 60s`)

Run scoped per-family Rust checks during chapter execution (reserving full workspace verification, wheel checks, and live DB conformance for `/flow finish`):

```bash
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-db --features arrow-shm,arrow-ffi,broker,pyo3 --lib -- -D warnings && \
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-sqlite -p vertebra-duckdb -p vertebra-postgres -p vertebra-oracle -p vertebra-resp -p vertebra-redis -p vertebra-valkey -p vertebra-storage -p vertebra-bundler -p vertebra-mongodb --lib -- -D warnings && \
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db --features arrow-shm,arrow-ffi,broker,pyo3 --lib -- --quiet && \
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sqlite -p vertebra-duckdb -p vertebra-postgres -p vertebra-oracle -p vertebra-resp -p vertebra-redis -p vertebra-valkey -p vertebra-storage -p vertebra-bundler -p vertebra-mongodb --lib -- --quiet
```

## 6. Current State & Remaining Plan Snapshot

- **State**: `active` (`status: stable`, `plan_revision: 3`, `plan_commit: f9db7db3`, `last_verified_checkpoint: 9d331c89`).
- **Progress**: `6/9` tasks completed (`t01`–`t03`, `t07`–`t09`); `ch03:t04` and `ch03:t06` in progress; `ch03:t05` remaining before extension rebuilds, `stubtest`, Fast Chapter Gate, and review.

[^repo-audit]: `../../research/repo-wide-performance-and-debloat_20261219.md`
[^sqlspec-audit]: `../../research/sqlspec-perf-debloat-and-polyglot-surfaces_20261219.md`
[^rs-cargo]: `src/rs/Cargo.toml`
[^rs-db-cursor]: `src/rs/vertebra-db/src/py_cursor.rs::StructHydrationPlan`
[^rs-db-wire]: `src/rs/vertebra-db/src/wire_encode.rs`
[^rs-db-async]: `src/rs/vertebra-db/src/py_async.rs::construct_py_arrow_cursor`
[^rs-db-arrow-shm]: `src/rs/vertebra-db/src/arrow_shm.rs`
[^rs-db-civil]: `src/rs/vertebra-db/src/civil.rs`
[^rs-db-errors]: `src/rs/vertebra-db/src/py_errors.rs`
[^rs-oracle-dialer]: `src/rs/vertebra-oracle/src/dialer.rs`
[^rs-resp-client]: `src/rs/vertebra-resp/src/client.rs`
[^rs-storage-oci]: `src/rs/vertebra-storage/src/oci.rs`
[^rs-storage-engine]: `src/rs/vertebra-storage/src/store/engine.rs`
[^rs-bundler-linker]: `src/rs/vertebra-bundler/src/linker/mod.rs`
[^rs-mongo-cursor]: `src/rs/vertebra-mongodb/src/cursor.rs`
