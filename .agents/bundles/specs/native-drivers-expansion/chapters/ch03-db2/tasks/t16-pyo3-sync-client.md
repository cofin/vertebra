---
type: Task
id: "ch03-db2:t16"
chapter_id: ch03-db2
title: "Implement PyO3 SyncDb2Client, SyncDb2LobReader, and SyncDb2ArrowStream"
description: "Expose immutable synchronous client, lazy Arrow batch stream, and LOB reader pyclasses over hoisted vertebra-db helpers with pool-safe early drop cleanup."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t11"
  - "ch03-db2:t13"
  - "ch03-db2:t14"
  - "ch03-db2:t15"
read_set:
  - "src/py/vertebra/_mssql.pyi:27-124"
  - "src/rs/vertebra-db/src/py_async.rs:60-65"
files:
  - src/rs/vertebra-db2/src/sync_client.rs
  - src/rs/vertebra-db2/src/lib.rs
tests: []
estimated_loc: 300
plan_revision: 4
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-06T03:45:00Z"
commit: null
sources:
  - id: adr-004
    resource: .agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md
    title: "Companion wheel boundaries and ShmCapsule ownership"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Native cursor, single runner, and connection-scoped lease rules"
tags:
  - db2
  - rust
  - pyo3
  - sync
---

# Implement PyO3 `SyncDb2Client`, `SyncDb2LobReader`, and `SyncDb2ArrowStream`

## Objective & Scope Boundary

Implement `src/rs/vertebra-db2/src/sync_client.rs` and add `pub mod sync_client;` to `src/lib.rs`. Every blocking DRDA call releases the GIL through hoisted `vertebra_db::py_async::run_sync_with_completion_queue` and uses hoisted `vertebra_db::lease_guard::LeaseSlot` (`t15`) [^adr-004] [^adr-006]. The pool class belongs to `t18`.

## Bounded Read Manifest

- `src/py/vertebra/_mssql.pyi:27-124`
- `src/rs/vertebra-db/src/py_async.rs:60-65`

## Symbol & Signature Contracts

- Every exported `#[pyclass]` in this file carries `#[pyclass(module = "vertebra._db2", frozen, immutable_type)]` (no `Py` prefix): `SyncDb2Client`, `SyncDb2LobReader`, and `SyncDb2ArrowStream`.
- `SyncDb2Client` holds `Arc<Db2ClientConfig>`, `Arc<Db2StagedSecrets>`, a `SharedConnection` (`Arc<tokio::sync::Mutex<Option<Db2OwnedConn>>>`), and a `vertebra_db::lease_guard::LeaseSlot`. Any `std::sync::Mutex` lock uses `vertebra_db::py_cursor::lock_state` / `PoisonError::into_inner`.
- `__new__(dsn=None, **kwargs)` uses `build_config_from_kwargs` and stages secrets once; the client keeps the `Arc` until it drops so reconnects and interrupts find the files.
- Properties: `dsn`, `host`, `port`, `database`, `application_name`, `security`, `tls_enabled`, `tls_profile`, `in_transaction`, `closed`, `cancel_supported`. `__repr__` uses `redacted_repr`.
- Lifecycle: `connect()`, `ping() -> bool`, `close()`, `attach_lease(release)`, `release_lease()`, `cancel()`.
- Runner-backed methods: `cursor(lazy_begin=False)`, `fetch_rows(sql, params=None)`, `fetch_dicts(sql, params=None)`, `fetch_value(sql, params=None)`, `execute_dml(sql, params=None)`, `execute(sql, parameters=None) -> int`, `execute_many(sql, parameter_sets) -> int`.
- Transactions: `begin(isolation_level=None)`, `commit()`, `rollback()`, `savepoint(name)`, `rollback_to_savepoint(name)`, `release_savepoint(name)`.
- Arrow and LOBs:
  - `select_to_arrow(sql, parameters=None) -> ArrowCursor` calls `run_to_arrow_shm` (single `ShmArrowStreamWriter` region) and hands off via `construct_py_arrow_cursor` + `wrap_shm_region_capsule`.
  - `stream_arrow_batches(sql, parameters=None, batch_size=1024) -> SyncDb2ArrowStream` moves `Db2OwnedConn` into `open_arrow_batch_stream` (`t13`) and returns a lazy iterator yielding one `ArrowCursor` per `__next__` call (never pre-allocating a `Vec<ShmArrowBatchPart>`). Reattaches standalone connections on EOF/close, or drops broken pooled connections cleanly so pool slots return immediately.
  - `stream_lob(sql, parameters=None, column_index=0) -> SyncDb2LobReader` moves `Db2OwnedConn` into `open_lob_stream` (`t13`). Properties `is_binary`, `total_length`, `closed`; methods `read(size=None) -> bytes`, `close()`, `__iter__`, `__next__`, `__enter__`, `__exit__`. On EOF or explicit `close()`, returns `Db2OwnedConn` to the client (or back to `Db2PoolCore`). On early drop before EOF, closing `Db2LobChannel` triggers the producer to drop `PooledDb2Connection` cleanly so pool slots are never leaked.
- Stats: `lease_stats()`, `statement_cache_stats()`. Context manager `__enter__`/`__exit__`.
- `cancel()` delegates to `Db2CancelHandle::cancel()`, which spawns the interrupt on the DB runtime and raises `NotSupportedError` when the server gave no interrupt token.

## Edge Cases & Error Semantics

- Closed client: `InterfaceError`. A client busy with an open LOB or Arrow stream: `InterfaceError("stream in progress")`.
- `close()` and `release_lease()` are idempotent and run the lease callback once.
- `read(size)` returns `b""` at EOF and rejects `size <= 0`.
- `fetch_value` raises `NotFoundError` for zero rows.

## Public-Seam Test Blueprint

- `test_sync_client_repr_redacts_password_and_token`.
- `test_sync_client_close_releases_lease_once`.
- `test_sync_client_closed_guard_raises_interface_error`.
- `test_sync_lob_reader_reads_chunks_eof_and_close` (in-memory channel, plus early-drop pool-slot return check).
- `test_sync_arrow_stream_yields_lazy_batches_and_releases_on_early_close`.
- `test_sync_client_cancel_without_token_raises_not_supported`.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 --lib sync_client:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-db2 --quiet -- -D warnings
```

## Acceptance Criteria

- All three pyclasses declare `#[pyclass(module = "vertebra._db2", frozen, immutable_type)]`.
- All blocking calls release the GIL via `vertebra_db::py_async::run_sync_with_completion_queue`.
- Arrow batch streaming is lazy (one `/dev/shm` region per yielded `ArrowCursor`), and early drop of LOB or Arrow streams returns pool slots cleanly.

## Notes & Discoveries

- Moving `Db2OwnedConn` out of `SharedConnection` for the lifetime of a stream guarantees exclusive session ownership without holding the `tokio::sync::Mutex` across Python iteration calls.

[^adr-004]: `.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md` — Companion wheel boundaries and ShmCapsule ownership.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Native cursor, single runner, and connection-scoped lease rules.
