---
type: Spec
parent_flow: clean-break-overhaul
chapter_id: ch05-dead-code-and-dedup
title: "Chapter 05: Dead Code Deletion, 17 MiB Slab Removal & Cross-Module Deduplication"
description: "Delete unused Rust slab BatchWriter allocations (~17 MiB startup RAM), duplicate HTTP compression and test-only twins, 7 dead _vertebra bindings, unused build config, and dead Python helpers/shims while consolidating 6,674 LOC of SQL queues, unifying KV stores on AsyncCacheStore, trimming Litestar queue wrappers, and deduplicating SSRF guards, auth helpers, and SQLSpec ADK CRUD."
status: stable
state: planned
planning_status: complete
depends_on_chapters:
  - ch01-wire-routing-discovery
  - ch04-runtime-drivers-ingress-perf
replan_trigger: null
current_task: ch05:t01
planning_quality: standard
planning_degraded_reason: null
kind: Spec
parent_prd: null
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
last_reviewed_commit: null
created_at: "2026-12-12T17:32:00Z"
tags:
  - dead-code
  - deduplication
  - sql-queues
  - kv-stores
  - adk
  - rust-core
sources:
  - id: perf-research
    resource: "repo:.agents/bundles/specs/clean-break-overhaul/research/performance-headroom_20261211.md"
    title: "Primary-Source Audit: Non-Breaking Performance and Cleanup Headroom"
  - id: core-bridge
    resource: "repo:src/rs/vertebra-core/src/bridge.rs::BatchBridge"
    title: "In-process BatchBridge and unused slab BatchWriter"
  - id: core-transport
    resource: "repo:src/rs/vertebra-core/src/transport/mod.rs::BufferPool"
    title: "Unused DataSlab, TransportArena, and BufferPool types"
  - id: http-compression
    resource: "repo:src/rs/vertebra-http/src/compression.rs::compress_response_body"
    title: "Duplicate compress_response_body helper"
  - id: http-tls
    resource: "repo:src/rs/vertebra-http/src/tls.rs::extract_client_identity_from_der"
    title: "TLS client-identity parsers wired in ch01 and preserved"
  - id: http-server
    resource: "repo:src/rs/vertebra-http/src/server.rs::ServerState"
    title: "WebSocket mount fields wired in ch01 and preserved"
  - id: http-twins
    resource: "repo:src/rs/vertebra-http/src/cors.rs::CorsOffloadConfig"
    title: "Test-only HTTP wrapper twins across vertebra-http"
  - id: workspace-cargo
    resource: "repo:src/rs/Cargo.toml"
    title: "Workspace Cargo manifest containing unused [profile.ci]"
  - id: py-lib
    resource: "repo:src/rs/vertebra-py/src/lib.rs::populate_vertebra_module"
    title: "Native _vertebra module function registrations"
  - id: py-stubs
    resource: "repo:src/py/vertebra/_vertebra.pyi"
    title: "Native _vertebra extension type stubs"
  - id: py-finalize
    resource: "repo:src/rs/vertebra-py/src/asgi/finalize.rs::try_submit_native_special_checked"
    title: "Rust-to-Python attribute lookup audit anchor"
  - id: sqlite-queue
    resource: "repo:src/py/vertebra/db/adapters/sqlite/queue.py::SyncSQLiteQueueStore"
    title: "SQLite SQL queue store"
  - id: postgres-queue
    resource: "repo:src/py/vertebra/db/adapters/postgres/queue.py::SyncPostgresQueueStore"
    title: "PostgreSQL SQL queue store"
  - id: oracle-queue
    resource: "repo:src/py/vertebra/db/adapters/oracle/queue.py::SyncOracleQueueStore"
    title: "Oracle SQL queue store"
  - id: spanner-queue
    resource: "repo:src/py/vertebra/db/adapters/spanner/queue.py::SyncSpannerQueueStore"
    title: "Cloud Spanner SQL queue store"
  - id: cache-async
    resource: "repo:src/py/vertebra/cache/_async.py::AsyncCacheStore"
    title: "Framework-neutral AsyncCacheStore public seam"
  - id: cache-backends
    resource: "repo:src/py/vertebra/cache/_backends.py::_AsyncCacheBackend"
    title: "Unified async cache backend hierarchy"
  - id: framework-stores
    resource: "repo:src/py/vertebra/framework/stores.py::BaseKeyValueStore"
    title: "Framework key-value stores"
  - id: litestar-store
    resource: "repo:src/py/vertebra/extensions/litestar/store.py::_AsyncCacheStoreAdapter"
    title: "Litestar store adapters and ObjectKVStore"
  - id: litestar-queues
    resource: "repo:src/py/vertebra/extensions/litestar/queues/shm_backend.py::_SharedQueueBackendImpl"
    title: "Litestar queue backends duplicating framework/queues primitives"
  - id: mcp-ssrf
    resource: "repo:src/py/vertebra/agent/mcp/oauth_proxy.py::_is_disallowed_ip"
    title: "Duplicated MCP SSRF IP address guards"
  - id: auth-accounts
    resource: "repo:src/py/vertebra/framework/auth/accounts.py::_aware_utc"
    title: "Duplicated auth timestamp, strict-text, and token helpers"
  - id: adk-session
    resource: "repo:src/py/vertebra/extensions/sqlspec/_adk/session.py::AdapterSyncADKStore"
    title: "SQLSpec ADK session and memory store bases"
  - id: dead-py-helpers
    resource: "repo:src/py/vertebra/server/_responses.py::_guard_native_coro"
    title: "Dead Python server and framework helpers and compatibility shims"
---

# Chapter 05: Dead Code Deletion, 17 MiB Slab Removal & Cross-Module Deduplication

<!-- truth: start -->
- Chapter 05 delivers root requirement `R-10`, removing dead Rust, build, and Python surfaces and consolidating duplicated SQL queues, KV stores, Litestar queue wrappers, SSRF IP guards, auth helpers, and SQLSpec ADK CRUD before `ch06-monolith-rewrites` splits monoliths.
- Removing unused `BatchWriter`, `BufferPool`, `TransportArena`, `DataSlab`, and `WriteRequest` from `vertebra-core` eliminates ~17 MiB of unused startup RAM and simplifies `BatchBridge::init(max_workers)` while preserving `SnapshotBacking::Slab` (for `BatchSnapshot::new` / SHM overflow) and `ShmBatchWriter`[^core-bridge][^core-transport][^perf-research].
- Removing duplicate `compress_response_body`, unused `tokio-test`, unused `[profile.ci]`, and test-only HTTP twins across `profile.rs`, `cors.rs`, `access_log.rs`, `sse.rs`, `pubsub.rs`, `workers/supervisor.rs`, and `dispatcher/correlation.rs` moves tests onto live production APIs while preserving TLS XFCC/DER parsers and WS-mount fields wired in `ch01`[^http-compression][^http-tls][^http-server][^http-twins][^workspace-cargo].
- All 7 dead `_vertebra` functions (`submit_results`, `stream_file_chunks`, `decode_alloydb_metadata_response`, `strip_pg_jsonb_header`, `uuid4_hex`, `uuid4_str`, `uuid7_str`) plus unused `FileRangeError` are removed from `vertebra-py` and `_vertebra.pyi` (keeping `read_file_range_sync` and Rust-internal `vertebra-core`/`vertebra-db` functions intact)[^py-lib][^py-stubs].
- 6,674 LOC of duplicated SQL queue stores across `db/adapters/{sqlite,postgres,oracle,spanner}/queue.py` consolidate onto a shared dialect base in `src/py/vertebra/db/driver/_sql_queue.py`[^sqlite-queue][^postgres-queue][^oracle-queue][^spanner-queue].
- `framework/stores.py` and `extensions/litestar/store.py` (`_AsyncCacheStoreAdapter`) unify onto a public `AsyncCacheStore` seam (preserving `shm://`/`l1_url` for `ResponseCacheStore` and ADR-005 `_ObjectKVStoreImpl` semantics), and `extensions/litestar/queues/` trims shared SHM ring wakeup/CAS and store-mapping wrappers onto `framework/queues/`[^cache-async][^cache-backends][^framework-stores][^litestar-store][^litestar-queues].
- SSRF IP guards (`agent/mcp/{oauth_proxy,client,openapi}.py`), shared auth timestamp/strict-text/epoch/base64url helpers (`framework/auth/{accounts,oauth_accounts,local}.py`), and SQLSpec ADK session/memory CRUD across all 8 database adapters deduplicate onto shared helpers and dialect bases[^mcp-ssrf][^auth-accounts][^adk-session].
- Dead Python helpers and shims (`_guard_native_coro`, `scalar_query_converter`, `parse_lenient_bool_query`, `_try_submit_native_special_return`, `_build_mount_adapters`, `ExceptionDispatchContext.with_overrides`, `Worker.cgroup_quota`, `Route.with_prefix`, `framework/email/base.py` backward-compat `str` shim, and `src/py/vertebra/framework/queues/memory.py::release_identity` alias) are deleted after verifying zero `src/rs` string lookups break[^py-finalize][^dead-py-helpers].
<!-- truth: end -->

## 1. Specification, Context & Provenance

This chapter executes Step 5 of `clean-break-overhaul` (`parent_flow: clean-break-overhaul`, `plan_commit: ac9f8e6`) immediately after `ch01-wire-routing-discovery` and `ch04-runtime-drivers-ingress-perf` settle the wire protocol, ingress TLS/WS wiring, and runtime fast paths. Completing dead-code deletion and cross-module deduplication here guarantees `ch06-monolith-rewrites` decomposes clean, deduplicated modules once instead of splitting obsolete code.

Direct source inspection confirmed five categories of dead allocations, dead bindings, and duplicated logic:

1. **Unused Rust startup allocations and build/HTTP dead surfaces**:
   - `BatchBridge::init_with_codec` allocates a 1 MiB `DataSlab`, a `TransportArena`, and a `BufferPool` of `channel_depth.max(16) + max_workers.max(1)` slab pairs (~17 MiB on startup), even though every production embedded caller invokes `submit_inprocess_batch(Vec<InProcessRequest>)` directly[^core-bridge][^core-transport][^perf-research].
   - `vertebra-http` retains a second response compressor (`compress_response_body`, `CompressionConfig`, `negotiate_response_codec`), unused `tokio-test` dev-dependency, unused workspace `[profile.ci]`, and test-only wrapper twins across `profile.rs`, `cors.rs`, `access_log.rs`, `sse.rs`, `pubsub.rs`, `workers/supervisor.rs`, and `dispatcher/correlation.rs`[^http-compression][^http-twins][^workspace-cargo].
   - Seven PyO3 functions in `vertebra._vertebra` have zero production or test callers (`submit_results` also dropped in `ch01:t19`, plus `stream_file_chunks`, `decode_alloydb_metadata_response`, `strip_pg_jsonb_header`, `uuid4_hex`, `uuid4_str`, `uuid7_str`)[^py-lib][^py-stubs].
   - Crucially, TLS client-identity DER/XFCC parsers (`vertebra-http/src/tls.rs`) and WebSocket mount fields (`vertebra-http/src/server.rs`, `ws_mount.rs`) were wired into live ingress in `ch01` and MUST remain untouched here[^http-tls][^http-server].
2. **6,674 LOC of duplicated SQL queue stores**: `db/adapters/sqlite/queue.py` (2,202 LOC), `spanner/queue.py` (1,679 LOC), `oracle/queue.py` (1,549 LOC), and `postgres/queue.py` (1,244 LOC) repeat the same queue store structure[^sqlite-queue][^postgres-queue][^oracle-queue][^spanner-queue]. Each store duplicates table resolution, row normalization, validation, SQL builders, and paired sync/async methods across 33–48 methods.
3. **Duplicated KV stores and Litestar queue wrappers**: `framework/stores.py` re-implements an `OrderedDict` L1 LRU, `threading.Lock`, `SCAN+UNLINK`, `SET PX NX`, and `PTTL` already present in `AsyncCacheStore` / `cache/_backends.py`, while `extensions/litestar/store.py` (`_AsyncCacheStoreAdapter`) pokes private attributes on `AsyncCacheStore` (`_state`, `_driver`, `_l1`, `_scheme`) to inject drivers, query TTLs, and attach invalidation listeners[^cache-async][^cache-backends][^framework-stores][^litestar-store]. `_ObjectKVStoreImpl` stays intact in `extensions/litestar/store.py` to preserve ADR-005 key layout (`vertebra-store/~{hex}`), integer-ms deadlines, nonpositive-TTL immediate expiry, and clock injection. Similarly, `extensions/litestar/queues/shm_backend.py` (1,604 LOC) and `backend.py` (1,381 LOC) repeat `SharedQueue` wakeup/drain/CAS primitives and `AsyncQueueStore` bridge helpers from `framework/queues/`[^litestar-queues].
4. **Cross-module helper and ADK CRUD duplication**: SSRF IP guards repeat across `agent/mcp/{oauth_proxy,client,openapi}.py` with inconsistent coverage of CGNAT, 6to4, and Teredo ranges[^mcp-ssrf]; auth timestamp, strict-text, security-epoch, and base64url helpers repeat across `framework/auth/{accounts,oauth_accounts,local}.py`[^auth-accounts]; and all 8 SQLSpec ADK adapters repeat identical table-drop, session lookup/list/delete/cleanup, state-delta merge, and memory delete/scope SQL builders[^adk-session].
5. **Dead Python helpers and compatibility shims**: Ten helpers/shims (`_guard_native_coro`, `scalar_query_converter`, `parse_lenient_bool_query`, `_try_submit_native_special_return`, `_build_mount_adapters`, `ExceptionDispatchContext.with_overrides`, `Worker.cgroup_quota`, `Route.with_prefix`, `framework/email/base.py` `str`-returning backward-compat `EmailService.send` shim, and `src/py/vertebra/framework/queues/memory.py::release_identity`) have zero production callers. Auditing every `py.import` and `getattr` across `src/rs/` confirmed `vertebra-py/src/asgi/finalize.rs` resolves only `_is_background_response`, `_DIRECT_SUBMIT_TYPES`, `submit_response`, `_dispatch_special_return`, `submit_stream_frame`, and `_format_default_native_error`, leaving all ten safe to remove[^py-finalize][^dead-py-helpers].

## 2. Requirements, Concrete Contracts & Architecture

### Chapter Requirements

| ID | Deliverable | Concrete Scope | Sources |
| --- | --- | --- | --- |
| CH05-R01 | Unused Slab & Startup RAM Removal | Delete `DataSlab`, `TransportArena`, `BufferPool`, `BatchWriter`, `WriteRequest`, `BatchSnapshot::new_pooled`, `Drop for BatchSnapshot`, `TransportError::{ArenaFull, SlabFull}`, `init_with_codec`, `push_request`, `seal_batch`, `try_compress_slab`; simplify `BatchBridge::init(max_workers: usize)` and update all call sites. | [^core-bridge][^core-transport][^perf-research] |
| CH05-R02 | HTTP Dead Code, Build Cleanup & Test-Only Twins | Delete duplicate `compress_response_body`/`CompressionConfig`/`negotiate_response_codec`, unused `tokio-test` dev-dep, unused `[profile.ci]`, and test-only twins (`ProfileEndpoint::try_handle`, `CorsOffloadConfig` uncompiled methods, `format_utc_clf_timestamp`, `SseHub::subscribe_response`, `PubSubBroker::{subscribe_pattern, subscribe_with_replay}`, `Supervisor::{poll_workers, handle_worker_exit}`, `CorrelationSlab::sweep_for_worker`), migrating tests to production APIs. Preserve TLS XFCC/DER parsers and WS-mount fields wired in `ch01`. | [^http-compression][^http-tls][^http-server][^http-twins][^workspace-cargo] |
| CH05-R03 | Dead `_vertebra` PyO3 Bindings & Stub Sync | Confirm `submit_results` is removed (`ch01:t19`) and delete `stream_file_chunks`, `FileRangeError`, `decode_alloydb_metadata_response`, `strip_pg_jsonb_header`, `uuid4_hex`, `uuid4_str`, and `uuid7_str` from `vertebra-py` and `_vertebra.pyi` while keeping `read_file_range_sync` and Rust-internal `vertebra-core`/`vertebra-db` functions; rebuild `_vertebra` and pass `mypy.stubtest`. | [^py-lib][^py-stubs] |
| CH05-R04 | 6,674 LOC SQL Queue Consolidation | Introduce `db/driver/_sql_queue.py` (`SqlQueueDialect`, `_BaseSqlQueueStore`, `BaseSyncSqlQueueStore`, `BaseAsyncSqlQueueStore`) and migrate `db/adapters/{postgres,oracle,sqlite,spanner}/queue.py` onto thin dialect subclasses while preserving all public classes, protocols, and behavioral tests. | [^sqlite-queue][^postgres-queue][^oracle-queue][^spanner-queue] |
| CH05-R05 | KV Store Unification & Litestar Queue Trimming | Add `capacity == 0` support to `cache/_memory.py`, `remaining_ttl`/`ttl_milliseconds` on `cache/_backends.py`, and a public injected-driver, `set_if_absent`, `get_and_renew`, `invalidate_l1`, and `l1_snapshot` seam on `AsyncCacheStore` (`cache/_async.py`); delegate `framework/stores.py` and `src/py/vertebra/extensions/litestar/store.py::_AsyncCacheStoreAdapter` onto `AsyncCacheStore` while keeping `shm://` and ADR-005 `_ObjectKVStoreImpl` intact; extract `framework/queues/_shm_ops.py` and trim duplicated SHM/store boilerplate in `extensions/litestar/queues/{shm_backend,backend,_time}.py` onto `framework/queues/`. | [^cache-async][^cache-backends][^framework-stores][^litestar-store][^litestar-queues] |
| CH05-R06 | SSRF, Auth & SQLSpec ADK CRUD Deduplication | Consolidate SSRF IP guards into `agent/core/_validation.py` across `agent/mcp/{oauth_proxy,client,openapi}.py`; extract shared auth timestamp, strict-text, security-epoch, and base64url helpers into `framework/auth/_common.py` for `accounts.py`, `oauth_accounts.py`, and `local.py`; add dialect CRUD SQL builders, drop-table, metadata-key, returning-clause, timestamp-encoding, and partition-filter hooks, and default state-delta merge helpers to `extensions/sqlspec/_adk/{_exec,session,memory}.py` and migrate all 8 ADK adapters. | [^mcp-ssrf][^auth-accounts][^adk-session] |
| CH05-R07 | Dead Python Helper & Shim Deletion | Delete `_guard_native_coro`, `scalar_query_converter`, `parse_lenient_bool_query`, `_try_submit_native_special_return`, `_build_mount_adapters`, `ExceptionDispatchContext.with_overrides`, `Worker.cgroup_quota`, `Route.with_prefix` (updating `docs/reference/vertebra/application.md`), `framework/email/base.py` backward-compat `str` shim (`EmailService.send` returns `EmailReceipt` directly; remove `send_with_receipt`), and `src/py/vertebra/framework/queues/memory.py::release_identity` alias after confirming zero `src/rs` lookup impact. | [^py-finalize][^dead-py-helpers] |

### Concrete Contracts & Architecture

1. **`BatchBridge` (`vertebra-core/src/bridge.rs` & `transport/mod.rs`)**:
   - `BatchBridge` retains only `batch_tx`, `pub transport: Transport`, `resp_tx`, `resp_rx`, response/stream/pubsub/realtime/webtransport sinks, `sse_detached`, `discovery`, `request_notifier`, `consumer_sleeping`, and `consumer_count`.
   - `BatchBridge::init(max_workers: usize) -> Result<(), &'static str>` allocates zero slabs or arenas at startup.
   - `SnapshotBacking::Slab` drops `pool: Option<Arc<BufferPool>>` and retains `slab: Vec<u8>`, `nodes: Vec<TransportNode>`, and `#[cfg(feature = "compression")] decompressed_slab: Option<Vec<u8>>` for `BatchSnapshot::new` and `BatchSnapshot::new_with_flags` (used by `ring_pair.rs`, `vertebra-py/src/request.rs`, and `synthetic.rs`).
2. **HTTP & PyO3 Clean Surfaces (`vertebra-http` & `vertebra-py`)**:
   - `vertebra-http/src/compression.rs` exposes `CompressionBackend` and `CompressionOffloadConfig::compress_if_eligible` as the sole HTTP compression surface; `ResponseCodec` becomes `pub(crate)`.
   - `vertebra-http/src/profile.rs` exposes `ProfileEndpoint::try_handle_async`; `cors.rs` exposes `CompiledCorsOffload` (`CorsOffloadConfig::compile()`); `sse.rs` exposes `try_subscribe_response_with_guard`; `pubsub.rs` exposes `try_subscribe_pattern`, `try_subscribe_with_replay`, and `subscribe_raw` (live in `src/rs/vertebra-http/src/realtime.rs:831`); `workers/supervisor.rs` exposes `poll_workers_with_readers` and `handle_worker_exit_with_readers`; `dispatcher/correlation.rs` exposes `take_for_worker`.
   - `vertebra-py/src/file_io.rs` retains only `pub fn read_file_range_sync(path: &str, start: Option<u64>, end: Option<u64>) -> std::io::Result<bytes::Bytes>`.
   - `vertebra-core/src/id.rs` (`uuid4_str` used by `vertebra-bigquery`) and `vertebra-db/src/postgres/mod.rs` (`strip_pg_jsonb_header` used by `vertebra-postgres`) remain intact; only their uncalled PyO3 wrappers and `_vertebra.pyi` entries are deleted.
3. **Shared SQL Queue Dialect Base (`src/py/vertebra/db/driver/_sql_queue.py`)**:
   - `SqlQueueDialect(msgspec.Struct, frozen=True)` specifies `name: str`, `placeholder_style: Literal["qmark", "dollar", "colon", "at"]`, `named_params: bool = False`, `id_column: str = "job_id"`, `lease_key_column: str = "lease_key"`, `lease_owner_column: str = "owner_id"`, `list_predicate: Literal["in", "any"] = "in"`, `limit_style: Literal["limit", "fetch_next"] = "limit"`, `supports_returning: bool = False`, and `has_dlq_table: bool = False`, plus `param(index, name)`, `bind(pairs) -> tuple[Any, ...] | dict[str, Any]`, `in_clause(...)`, and `limit_clause(...)`.
   - `_BaseSqlQueueStore` declares `_sql_dialect: ClassVar[SqlQueueDialect]` (avoiding collision with Spanner's public `@property def dialect`), centralizes `_init_sql_store(...)`, `table_name`, `lease_table_name`, `unique_keys_table_name`, `_now_ms()`, `_select_entry_columns()`, `_decode_entry(...)`, `validate_positive_limit()`, `resolve_companion_table()`, `row_to_queue_entry(...)` (supporting `id_column`, `max_attempts_column`, and `extra_columns`), and overridable dialect-parameterized SQL builders (supporting both positional `tuple` and named `dict` binds) for `ack`, `release`, `nack`, `heartbeat`, `reap_stale`, `promote_scheduled` (accepting optional `now_ms: int | None = None`), `cancel`, `get_entry`, `get_entry_status`, `list_entries`, `cleanup_terminal`, `get_entry_by_key`, `get_reservation`, `reset_identity`, `assign_worker`, `touch_heartbeats`, `null_heartbeats`, `interrupt_task`, `expire_overdue`, `next_due_delay` (passing `now_ms` into `_next_due_delay_sql`), `release_unique_key`, and `release_lease` (using `lease_key_column` and `lease_owner_column`).
   - `BaseSyncSqlQueueStore(_BaseSqlQueueStore, SyncQueueStore)` and `BaseAsyncSqlQueueStore(_BaseSqlQueueStore, AsyncQueueStore)` implement all common sync/async driver methods once; each adapter overrides only engine-specific DDL, atomic claim/enqueue/nack transactions, dialect-specific statement and decoder hooks (Oracle `_select_entry_columns`/`_decode_entry`/`_get_entry_by_key_sql`/`_reap_stale_sql`; SQLite `_select_entry_columns`/`_decode_entry` for `max_retries` and `headers["lane"]`, plus `_release_sql`/`cancel`/`_promote_scheduled_sql`/`_list_entries_sql`/`_get_entry_by_key_sql`/`_get_reservation_sql`/`_interrupt_task_sql`/`_expire_overdue_sql`/`_next_due_delay_sql`/`cleanup_terminal`; Spanner `_decode_entry`, `_release_unique_key_sql`/`_release_lease_sql` via `self._render(...)`, transactional `expire_overdue`, and float-second `next_due_delay`), and notification wakeups.
4. **Unified KV Seam on `AsyncCacheStore` (`src/py/vertebra/cache/{_memory,_backends,_async}.py`)**:
   - `_MemoryState` in `cache/_memory.py` accepts `capacity >= 0` (`capacity == 0` disables caching without storing entries) and exposes `snapshot_entries(*, key_prefix="")`.
   - `cache/_backends.py` exports `ttl_milliseconds` (for positive-TTL KV stores) and `remaining_ttl(key) -> float | None` on `_AsyncCacheBackend`, while `_AsyncRespBackend.add` falls back to `driver.set(..., nx=True)` when `execute_command` is absent.
   - `AsyncCacheStore` in `cache/_async.py` keeps `__init__` parity with `SyncCacheStore` (still rejecting `capacity < 1` via `__init__`) and exposes `@classmethod from_driver(driver=None, *, key_prefix=..., capacity=..., client_tracking=True, is_valkey=False, ...)` (supporting `capacity >= 0`), `driver` property, `remaining_ttl(key)`, `get_and_renew(key, *, renew_for=..., renew_only_expiring=...)`, `set_if_absent(key, value, *, ttl=...)`, `invalidate_l1(keys)`, and `l1_snapshot()`.
   - `src/py/vertebra/framework/stores.py::BaseKeyValueStore` delegates onto `AsyncCacheStore.from_driver(...)` (exposing `@property def _entries`), and `src/py/vertebra/extensions/litestar/store.py::_AsyncCacheStoreAdapter` delegates onto `AsyncCacheStore` (preserving `url`, `l1_url`, and `shm://` for `ResponseCacheStore` with zero private `_state`/`_driver`/`_l1`/`_scheme` access). `_ObjectKVStoreImpl` keeps its ~84-LOC ADR-005 implementation intact (`vertebra-store/~{hex}`, integer-ms deadlines, nonpositive-TTL immediate expiry, and module clock).
5. **Shared SHM Queue Ops (`src/py/vertebra/framework/queues/_shm_ops.py`)**:
   - Exposes only the four primitives genuinely shared by both `src/py/vertebra/framework/queues/backends.py::SharedQueueBackend` and `src/py/vertebra/extensions/litestar/queues/shm_backend.py::_SharedQueueBackendImpl`: `emit_ring_wakeup`, `drain_ring_wakeups`, `cas_record_update`, and `cas_delete_fenced_record`. Litestar-only `ctrl:epoch` (`notify_worker_control`/`wait_for_worker_control`) and local-event `wait_for_wakeups` remain local to `extensions/litestar/queues/shm_backend.py` with zero import cycle to `extensions/litestar/queues/backend.py`.
6. **SSRF, Auth & ADK Shared Primitives**:
   - `agent/core/_validation.py` exports `is_disallowed_ip(addr, *, allow_loopback: bool = False) -> bool` (unwrapping IPv4-mapped IPv6 with `allow_loopback`, while checking 6to4 and Teredo embedded IPv4 addresses unconditionally with `allow_loopback=False`; covering CGNAT `100.64.0.0/10`, private, loopback, link-local, multicast, reserved, unspecified, and non-global addresses), `parse_literal_ip(host: str) -> ipaddress.IPv4Address | ipaddress.IPv6Address | None`, and `resolve_os_host_ips(host: str, port: int | None = None) -> tuple[str, ...]`.
   - `framework/auth/_common.py` exports `ASCII_CONTROL_LIMIT`, `ASCII_DELETE`, `MAX_SECURITY_EPOCH`, `BASE64URL_CHARS`, `utc_now`, `aware_utc`, `is_strict_text`, `valid_security_epoch`, `encode_b64url`, and `decode_b64url` (migrating `accounts.py`, `oauth_accounts.py`, and `local.py` so `ch06:t14` imports `encode_b64url`/`decode_b64url` directly from `_common.py`).
   - `extensions/sqlspec/_adk/_exec.py` exports `ADKSQLDialect(msgspec.Struct, frozen=True)` plus shared placeholder, table-quoting, and row builders. It distinguishes `limit_style` `"limit_offset"`, `"offset_fetch"` for Oracle optional OFFSET, and `"tsql_offset_fetch"` for MSSQL always-emit OFFSET, and adds optional `delete_returning_clause: str = ""` for DuckDB's `" RETURNING 1 AS deleted"`.
   - `_adk/session.py` and `_adk/memory.py` implement default dialect-parameterized CRUD SQL builders and read-modify-upsert state-delta merges inherited by all 8 adapters. Overridable hooks cover `_render_drop_table_sql(table_name)` (MSSQL `drop_if_exists_sql`, Oracle `plsql_ignore_missing`), `_metadata_key_column()` (Spanner GoogleSQL `` "`key`" `` vs Spangres `'"key"'`), `_session_extra_where(...)` and `_memory_extra_where()` (BigQuery partition filters and `lookup_window_days`), and `_encode_memory_timestamp(dt)` (SQLite Julian, DuckDB/BigQuery/Spanner ISO-8601).
7. **EmailService Clean-Break (`framework/email/base.py`)**:
   - `EmailService.send(self, message: EmailMessage) -> EmailReceipt` normalizes `message` and returns `await self._transport.send(normalized)` directly, matching `EmailTransport.send` and `EmailService.send_batch -> list[EmailReceipt]`. The redundant `send_with_receipt` method and `str`-returning backward-compatibility shim are deleted.

### Alternatives Considered

| Interface Shape | Module Depth | Locality of Change | Adapter Count | Decision |
| --- | --- | --- | --- | --- |
| **A. Shared dialect bases (`db/driver/_sql_queue.py`, public `AsyncCacheStore` seam in `cache/_async.py`, `framework/queues/_shm_ops.py`, `ADKSQLDialect` in `_adk/session.py`) plus clean-break deletions** (`repo:src/py/vertebra/db/adapters/sqlite/queue.py::SyncSQLiteQueueStore`, `repo:src/py/vertebra/cache/_async.py::AsyncCacheStore`, `repo:src/rs/vertebra-core/src/bridge.rs::BatchBridge`) | High: centralizes SQL queue state transitions, KV L1/L2 invalidation and TTL seams, SHM wakeup/CAS loops, and ADK CRUD in four deep internal modules while adapters stay thin dialect definitions. | High: fixing a lease fence, TTL rounding rule, SSRF IP range, or ADK state merge lands once instead of across 4–8 engine files. | 1 base per subsystem (`_sql_queue.py`, `AsyncCacheStore`, `_shm_ops.py`, `ADKSQLDialect`). | **Selected** |
| **B. Per-adapter helper functions without shared Sync/Async base classes** (`repo:src/py/vertebra/db/driver/_queue_rows.py::row_to_reservation`, `repo:src/py/vertebra/framework/stores.py::BaseKeyValueStore`) | Low: factors tiny row decoders while leaving 30+ paired sync/async methods copy-pasted across all 4 SQL queue modules and 8 ADK adapters. | Low: adding or fixing any queue or ADK protocol method still edits 8–16 classes. | 4+ SQL queue pairs and 8 ADK adapter pairs. | Rejected: retains ~4,500+ LOC of duplicated sync/async wrappers. |
| **C. Dynamic SQL ORM/query-builder abstraction generating DDL and engine-specific claim CTEs/MERGE/transactions** (`repo:src/py/vertebra/db/adapters/spanner/queue.py::SyncSpannerQueueStore`, `repo:src/py/vertebra/db/adapters/oracle/queue.py::SyncOracleQueueStore`) | Medium: hides SQL behind an AST builder, adding runtime query-construction overhead on hot queue claim/ack paths and obscuring engine-specific `SKIP LOCKED`, `BEGIN IMMEDIATE`, and Spanner `ReadWrite` transactions. | Low: leaks engine-specific transaction and sharding quirks into a complex AST dialect layer. | 1 heavy AST compiler plus 4 engine renderers. | Rejected: sacrifices readability and hot-path speed for unneeded SQL generation complexity. |

### Non-Goals

- **Do not remove TLS XFCC/DER client-identity parsers or WebSocket mount fields**: `vertebra-http/src/tls.rs` (`extract_client_identity_from_der`, `normalize_trusted_proxy_headers`, `TlsAcceptor::peer_identity`) and `vertebra-http/src/server.rs` / `ws_mount.rs` WS-mount fields are live production features wired in `ch01` and must stay intact[^http-tls][^http-server].
- **Do not remove `SnapshotBacking::Slab`, `BatchSnapshot::{new, new_with_flags}`, `ShmBatchWriter`, or `file_io::read_file_range_sync`**: All four have active production callers in `ring_pair.rs`, `dispatcher/shm.rs`, `vertebra-py/src/request.rs`, `response.rs`, `asgi/protocol.rs`, `wsgi/input.rs`, and `rsgi/http.rs`.
- **Do not remove `PubSubBroker::subscribe_raw` or Rust-internal `vertebra-core::id::uuid4_str` / `vertebra-db::postgres::strip_pg_jsonb_header`**: All three are called by live Rust production crates (`realtime.rs`, `vertebra-bigquery`, `vertebra-postgres`).
- **Do not split monoliths into subpackages or strip `from __future__ import annotations` here**: Those belong to `ch06-monolith-rewrites` and `ch08-annotations-docs-verification`.
- **Do not remove `CAP_REJECT_BODY` from `vertebra-http/src/sse.rs`**: `src/rs/vertebra-http/src/sse.rs:1220-1223` uses `Bytes::from_static(CAP_REJECT_BODY)` in the production `Acquired::Full` rejection path; only `SseHub::subscribe_response` is removed.
- **Do not touch `src/py/vertebra/extensions/starlette/store.py` or rewrite ADR-005 `_ObjectKVStoreImpl` onto `_AsyncObjectBackend`**: Scope is bounded to delegating `framework/stores.py` and `src/py/vertebra/extensions/litestar/store.py::_AsyncCacheStoreAdapter` onto `AsyncCacheStore` while keeping `shm://` (`ResponseCacheStore`) and ADR-005 `_ObjectKVStoreImpl` intact.

### Failure Modes

- **Partial `BatchBridge::init` signature change breaking workspace compilation**: Changing `BatchBridge::init(max_workers)` in `vertebra-core` breaks `vertebra-http` and `vertebra-py` until callers update. Mitigated by running `ch05:t02` immediately after `ch05:t01` before any downstream `vertebra-http` or `vertebra-py` task starts.
- **Hidden Rust-to-Python string lookup regression**: Deleting a Python helper looked up dynamically from Rust would pass static Python lint yet fail at runtime. Mitigated by auditing all `src/rs` `py.import`/`getattr` call sites (`finalize.rs` and peer crates) and exercising `drive_native_batch` integration tests in `ch05:t31`–`ch05:t33`.
- **SQL queue or ADK dialect regression (placeholder numbering, Oracle ORA errors, Spanner FarmHash shards, SQLite WAL pipelines)**: Shared base queries could misbind parameters or drop transaction boundaries. Mitigated by keeping engine-specific DDL, claim transactions, and Spanner sharding in thin dialect overrides and running every adapter's full unit queue/ADK test suite in `ch05:t10`–`ch05:t13` and `ch05:t23`–`ch05:t30`.
- **Litestar `shm_backend.py` import-isolation break**: Importing `extensions/litestar/queues/backend.py` transitively when loading `shm_backend.py` fails `src/py/tests/unit/extensions/litestar/test_queues.py:1453`. Mitigated by hosting shared SHM primitives in `framework/queues/_shm_ops.py` with zero reverse imports from `extensions/litestar/queues/`.
- **Same-crate Cargo compilation races across `vertebra-py` and `vertebra-http`**: `vertebra-http` depends on `vertebra-py` by default and compiles all `tests/it/*.rs` modules into a single integration test binary (`tests/it/main.rs`). Mitigated by serializing the Rust dependency chain (`ch05:t01 -> ch05:t02 -> ch05:t07 -> ch05:t04 -> ch05:t05 -> ch05:t06 -> ch05:t03 -> ch05:t08`) so no two concurrent tasks edit or compile the same Cargo crate or its direct dependency.
- **Stub drift and shared-object rebuild races after removing 7 dead `_vertebra` bindings**: Running `make dev-ext EXT=core` concurrently with Python `pytest` tasks can corrupt extension imports, and any mismatch between `vertebra-py` exports and `_vertebra.pyi` fails CI `make stubtest`. Mitigated by serializing `ch05:t08` as the final chapter step after all Rust and Python tasks complete, then rebuilding `_vertebra` and running `mypy.stubtest vertebra._vertebra`.

## 3. Documentation & OKF Knowledge Plan

OKF v0.3 knowledge chapter promotions and public changelog updates are consolidated in `ch08-annotations-docs-verification` once `ch05`–`ch07` complete. This chapter tracks the exact knowledge updates to hand off to `ch08`:

- `.agents/bundles/knowledge/architecture/ipc/tiered-rings-and-batch-bridge.md`: document `BatchWriter`, `BufferPool`, `TransportArena`, and `DataSlab` deletion (~17 MiB startup RAM reduction) and `BatchBridge::init(max_workers)`.
- `.agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md`: note removal of duplicate `compress_response_body` and test-only HTTP wrapper twins, confirming TLS XFCC/DER and WS-mount wiring stay live.
- `.agents/bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md`: record removal of the 7 dead `_vertebra` bindings and dead Python server helpers (`_guard_native_coro`, `_try_submit_native_special_return`, `_build_mount_adapters`, `Worker.cgroup_quota`, `ExceptionDispatchContext.with_overrides`, `scalar_query_converter`, `parse_lenient_bool_query`).
- `.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md` and `knowledge/domains/framework/distributed-queues-and-email.md`: document `db/driver/_sql_queue.py`, `framework/queues/_shm_ops.py`, public `AsyncCacheStore` KV seam (`from_driver`, `remaining_ttl`, `get_and_renew`, `set_if_absent`, `invalidate_l1`, `l1_snapshot`), `EmailService.send -> EmailReceipt`, and `MemoryQueueBackend.release_identity` removal.
- `.agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md` and `knowledge/domains/agent/mcp-and-a2a-protocol-harness.md`: document `ADKSQLDialect`, unified `agent/core/_validation.py` SSRF IP guards, and `framework/auth/_common.py`.
- `.agents/bundles/knowledge/workflow.md` and `product/tech-stack.md`: remove `[profile.ci]` and `tokio-test` references.
- `docs/reference/vertebra/application.md`: updated directly in `ch05:t33` to remove `- with_prefix` under `::: vertebra.framework._router.Route` so `make docs` stays green immediately.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Deliverable Summary | Implementing Tasks | Primary Verification Strategy | Canonical Test Targets |
| --- | --- | --- | --- | --- |
| CH05-R01 | Delete unused `BatchWriter`/`BufferPool`/`TransportArena`/`DataSlab` (~17 MiB startup RAM) and simplify `BatchBridge::init(max_workers)` | `ch05:t01`, `ch05:t02` | `characterization` | `cargo test -p vertebra-core`, `cargo test -p vertebra-http`, `cargo test -p vertebra-py` |
| CH05-R02 | Delete `compress_response_body`, `tokio-test`, `[profile.ci]`, and test-only HTTP twins across 7 `vertebra-http` modules while preserving `ch01` TLS/WS wiring | `ch05:t03`, `ch05:t04`, `ch05:t05`, `ch05:t06` | `characterization` | `cargo test -p vertebra-http --features tls,http3,compression` |
| CH05-R03 | Remove 7 dead `_vertebra` bindings (`submit_results`, `stream_file_chunks`, `decode_alloydb_metadata_response`, `strip_pg_jsonb_header`, `uuid4_hex`, `uuid4_str`, `uuid7_str`) and update `_vertebra.pyi` | `ch05:t07`, `ch05:t08` | `static_validation` | `cargo test -p vertebra-py`, `mypy.stubtest vertebra._vertebra`, `src/py/tests/unit/ffi/test_ffi.py` |
| CH05-R04 | Consolidate 6,674 LOC of SQL queue stores (`postgres`, `oracle`, `sqlite`, `spanner`) onto `db/driver/_sql_queue.py` | `ch05:t09`, `ch05:t10`, `ch05:t11`, `ch05:t12`, `ch05:t13` | `characterization` | `src/py/tests/unit/db/driver/test_sql_queue_base.py`, `src/py/tests/unit/db/adapters/{postgres,oracle,sqlite,spanner}/test_queue.py` |
| CH05-R05 | Unify `framework/stores.py` and `src/py/vertebra/extensions/litestar/store.py::_AsyncCacheStoreAdapter` onto `AsyncCacheStore` and trim `extensions/litestar/queues/` onto `framework/queues/` | `ch05:t14`, `ch05:t15`, `ch05:t16`, `ch05:t17`, `ch05:t18` | `characterization` | `src/py/tests/unit/cache/test_cache.py`, `src/py/tests/unit/framework/{test_stores,test_kv_stores,test_queue_backends_and_channels}.py`, `src/py/tests/unit/extensions/litestar/{test_plugin,test_queues,test_mcp}.py` |
| CH05-R06 | Deduplicate SSRF IP guards (`agent/mcp/{oauth_proxy,client,openapi}.py`), auth helpers (`framework/auth/{accounts,oauth_accounts,local}.py`), and SQLSpec ADK session/memory CRUD across 8 adapters | `ch05:t19`, `ch05:t20`, `ch05:t21`, `ch05:t22`, `ch05:t23`, `ch05:t24`, `ch05:t25`, `ch05:t26`, `ch05:t27`, `ch05:t28`, `ch05:t29`, `ch05:t30` | `regression_tdd` | `src/py/tests/unit/agent/mcp/{test_oauth_proxy,test_client,test_composition_and_openapi}.py`, `src/py/tests/unit/framework/auth/`, `src/py/tests/unit/extensions/sqlspec/` |
| CH05-R07 | Delete dead Python helpers and shims after verifying `src/rs` string lookups | `ch05:t31`, `ch05:t32`, `ch05:t33` | `regression_tdd` | `src/py/tests/unit/testing/test_background_response_and_direct_submit.py`, `src/py/tests/unit/server/{test_e2e,test_exception_policy,test_routing,test_runtime_tuning,test_hotpath_dispatch_and_freethreaded}.py`, `src/py/tests/unit/framework/{test_email_providers,test_queue_plugin,test_queue_introspection_events_and_background}.py` |

## 5. Implementation Plan

- [ ] t37 — Delete unused DataSlab, TransportArena, and BufferPool from vertebra-core transport (tasks/t37-delete-unused-transport-slab-types.md)
Every concurrent step runs tasks with separate `files:` and `tests:` write sets, `<= 4` production code files per task, and `estimated_loc <= 250`. At most one Rust task runs per step so workers never concurrently edit or compile `vertebra-http` (`tests/it/main.rs`) or its default `vertebra-py` dependency.

### Execution Steps

- **Step 1 (9 parallel; 1 Rust `vertebra-core` + 8 Python)**: `ch05:t01`, `ch05:t09`, `ch05:t14`, `ch05:t17`, `ch05:t19`, `ch05:t21`, `ch05:t22`, `ch05:t31`, `ch05:t32`
- **Step 2 (18 parallel; 1 Rust `vertebra-http`/`vertebra-py` + 17 Python)**: `ch05:t02`, `ch05:t10`, `ch05:t11`, `ch05:t12`, `ch05:t13`, `ch05:t15`, `ch05:t16`, `ch05:t18`, `ch05:t20`, `ch05:t23`, `ch05:t24`, `ch05:t25`, `ch05:t26`, `ch05:t27`, `ch05:t28`, `ch05:t29`, `ch05:t30`, `ch05:t33`
- **Step 3 (1 Rust task, `--locked`, `vertebra-py` before downstream `vertebra-http`)**: `ch05:t07`
- **Step 4 (1 Rust task, `--locked`, `vertebra-http`)**: `ch05:t04`
- **Step 5 (1 Rust task, `--locked`, `vertebra-http`)**: `ch05:t05`
- **Step 6 (1 Rust task, `--locked`, `vertebra-http`)**: `ch05:t06`
- **Step 7 (1 Rust task, updates workspace `Cargo.toml`, `vertebra-http/Cargo.toml`, and `src/rs/Cargo.lock` after all `--locked` Rust tasks finish)**: `ch05:t03`
- **Step 8 (1 task, serialized final `_vertebra` removals, stub update, `make dev-ext EXT=core` rebuild, and stubtest after all Rust and Python tasks finish)**: `ch05:t08`

### Task Checklist

- [ ] `ch05:t01` — Delete unused `BatchWriter`, `BufferPool`, `TransportArena`, and `DataSlab` in `vertebra-core` (`tasks/t01-delete-unused-slab-batch-writer.md`)
- [ ] `ch05:t02` — Migrate all `BatchBridge::init` callers to `BatchBridge::init(max_workers)` (`tasks/t02-update-batch-bridge-init-callers.md`)
- [ ] `ch05:t03` — Delete duplicate `compress_response_body`, unused `tokio-test` dev-dep, and `[profile.ci]` (`tasks/t03-delete-compress-body-tokio-test-profile-ci.md`)
- [ ] `ch05:t04` — Remove test-only HTTP twins in `profile.rs`, `cors.rs`, and `access_log.rs` (`tasks/t04-remove-http-twins-profile-cors-access-log.md`)
- [ ] `ch05:t05` — Remove test-only `SseHub::subscribe_response` and `PubSubBroker` subscribe twins (`tasks/t05-remove-http-twins-sse-pubsub.md`)
- [ ] `ch05:t06` — Remove test-only `Supervisor` and `CorrelationSlab::sweep_for_worker` twins (`tasks/t06-remove-http-twins-supervisor-correlation.md`)
- [ ] `ch05:t07` — Remove dead `_vertebra` bindings `stream_file_chunks`, `FileRangeError`, and UUID string wrappers (`tasks/t07-remove-dead-pyo3-file-io-and-uuid-bindings.md`)
- [ ] `ch05:t08` — Remove dead `_vertebra` DB codec bindings, update `_vertebra.pyi`, rebuild, and verify stubtest (`tasks/t08-remove-dead-pyo3-db-codecs-and-sync-stubs.md`)
- [ ] `ch05:t09` — Build shared SQL queue dialect base in `db/driver/_sql_queue.py` (`tasks/t09-build-shared-sql-queue-base.md`)
- [ ] `ch05:t10` — Migrate `db/adapters/postgres/queue.py` onto `db/driver/_sql_queue.py` (`tasks/t10-migrate-postgres-queue-to-shared-base.md`)
- [ ] `ch05:t11` — Migrate `db/adapters/oracle/queue.py` onto `db/driver/_sql_queue.py` (`tasks/t11-migrate-oracle-queue-to-shared-base.md`)
- [ ] `ch05:t12` — Migrate `db/adapters/sqlite/queue.py` onto `db/driver/_sql_queue.py` (`tasks/t12-migrate-sqlite-queue-to-shared-base.md`)
- [ ] `ch05:t13` — Migrate `db/adapters/spanner/queue.py` onto `db/driver/_sql_queue.py` (`tasks/t13-migrate-spanner-queue-to-shared-base.md`)
- [ ] `ch05:t14` — Expose public `AsyncCacheStore` KV seam and `capacity == 0` support on `cache/{_memory,_backends,_async}.py` (`tasks/t14-cache-kv-backend-seam.md`)
- [ ] `ch05:t15` — Delegate `framework/stores.py` onto `AsyncCacheStore` (`tasks/t15-unify-framework-stores-on-cache-backends.md`)
- [ ] `ch05:t16` — Delegate `src/py/vertebra/extensions/litestar/store.py::_AsyncCacheStoreAdapter` onto public `AsyncCacheStore` APIs (`tasks/t16-unify-litestar-store-on-cache-backends.md`)
- [ ] `ch05:t17` — Extract shared SHM ring wakeup and CAS primitives into `framework/queues/_shm_ops.py` (`tasks/t17-extract-framework-queues-shm-ops.md`)
- [ ] `ch05:t18` — Trim duplicate `extensions/litestar/queues/` wrappers onto `framework/queues/` (`tasks/t18-trim-litestar-queues-onto-framework-queues.md`)
- [ ] `ch05:t19` — Deduplicate SSRF IP guards into `agent/core/_validation.py` across `oauth_proxy.py` and `client.py` (`tasks/t19-dedup-mcp-ssrf-guards-oauth-and-client.md`)
- [ ] `ch05:t20` — Migrate `agent/mcp/openapi.py` SSRF guard onto `agent/core/_validation.py` (`tasks/t20-dedup-mcp-openapi-ssrf-guard.md`)
- [ ] `ch05:t21` — Deduplicate shared auth timestamp, strict-text, security-epoch, and base64url helpers into `framework/auth/_common.py` (`tasks/t21-dedup-auth-common-helpers.md`)
- [ ] `ch05:t22` — Add `ADKSQLDialect` CRUD SQL builders and default state-delta merges to `sqlspec/_adk/` (`tasks/t22-sqlspec-adk-dialect-crud-base.md`)
- [ ] `ch05:t23` — Deduplicate PostgreSQL ADK session and memory CRUD (`tasks/t23-dedup-postgres-adk-crud.md`)
- [ ] `ch05:t24` — Deduplicate SQLite ADK session and memory CRUD (`tasks/t24-dedup-sqlite-adk-crud.md`)
- [ ] `ch05:t25` — Deduplicate DuckDB ADK session and memory CRUD (`tasks/t25-dedup-duckdb-adk-crud.md`)
- [ ] `ch05:t26` — Deduplicate MySQL ADK session and memory CRUD (`tasks/t26-dedup-mysql-adk-crud.md`)
- [ ] `ch05:t27` — Deduplicate MSSQL ADK session and memory CRUD (`tasks/t27-dedup-mssql-adk-crud.md`)
- [ ] `ch05:t28` — Deduplicate Oracle ADK session and memory CRUD (`tasks/t28-dedup-oracle-adk-crud.md`)
- [ ] `ch05:t29` — Deduplicate BigQuery ADK session and memory CRUD (`tasks/t29-dedup-bigquery-adk-crud.md`)
- [ ] `ch05:t30` — Deduplicate Spanner ADK session and memory CRUD (`tasks/t30-dedup-spanner-adk-crud.md`)
- [ ] `ch05:t31` — Delete dead Python server helpers `_guard_native_coro`, `scalar_query_converter`, `parse_lenient_bool_query`, and `_try_submit_native_special_return` (`tasks/t31-delete-dead-python-server-dispatch-helpers.md`)
- [ ] `ch05:t32` — Delete dead Python helpers `_build_mount_adapters`, `ExceptionDispatchContext.with_overrides`, and `Worker.cgroup_quota` (`tasks/t32-delete-dead-python-mount-policy-worker-helpers.md`)
- [ ] `ch05:t33` — Delete `Route.with_prefix` (updating `docs/reference/vertebra/application.md`), `framework/email/base.py` compat shim, and `src/py/vertebra/framework/queues/memory.py::release_identity` alias (`tasks/t33-delete-dead-route-email-queue-shims.md`)

### Chapter Verification Commands

Run these quiet checks after `ch05:t08` and all Python tasks complete:

```bash
make dev-ext EXT=core
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-core -p vertebra-http -p vertebra-py --all-targets --features tls,http3,compression,gcp -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core -p vertebra-http -p vertebra-py --features tls,http3,compression,gcp -q
uv run --no-sync python -m mypy.stubtest vertebra._vertebra
uv run --no-sync ruff check src/py/vertebra/db/ src/py/vertebra/cache/ src/py/vertebra/framework/ src/py/vertebra/extensions/litestar/ src/py/vertebra/extensions/sqlspec/ src/py/vertebra/agent/ src/py/vertebra/server/ src/py/vertebra/_vertebra.pyi
uv run --no-sync mypy src/py/vertebra/db/ src/py/vertebra/cache/ src/py/vertebra/framework/ src/py/vertebra/extensions/litestar/ src/py/vertebra/extensions/sqlspec/ src/py/vertebra/agent/ src/py/vertebra/server/
uv run --no-sync pytest src/py/tests/unit/ffi/ src/py/tests/unit/db/driver/ src/py/tests/unit/db/adapters/sqlite/test_queue.py src/py/tests/unit/db/adapters/postgres/test_queue.py src/py/tests/unit/db/adapters/oracle/test_queue.py src/py/tests/unit/db/adapters/spanner/test_queue.py src/py/tests/unit/cache/ src/py/tests/unit/framework/test_stores.py src/py/tests/unit/framework/test_kv_stores.py src/py/tests/unit/framework/test_email_providers.py src/py/tests/unit/framework/test_queue_plugin.py src/py/tests/unit/framework/test_queue_backends_and_channels.py src/py/tests/unit/framework/test_queue_introspection_events_and_background.py src/py/tests/unit/framework/auth/ src/py/tests/unit/extensions/litestar/test_plugin.py src/py/tests/unit/extensions/litestar/test_queues.py src/py/tests/unit/extensions/litestar/test_mcp.py src/py/tests/unit/agent/mcp/test_oauth_proxy.py src/py/tests/unit/agent/mcp/test_client.py src/py/tests/unit/agent/mcp/test_composition_and_openapi.py src/py/tests/unit/extensions/sqlspec/test_adk.py src/py/tests/unit/extensions/sqlspec/adapters/ src/py/tests/unit/server/ src/py/tests/unit/testing/test_background_response_and_direct_submit.py -q --tb=short
```

## 6. Current State & Remaining Plan Snapshot

- **Chapter State**: `planned` (`planning_status: complete`, `planning_quality: standard`, `plan_revision: 2`, `plan_commit: ac9f8e6`).
- **Completed Tasks**: `0 / 33`.
- **Next Ready Tasks (Step 1)**: `ch05:t01`, `ch05:t09`, `ch05:t14`, `ch05:t17`, `ch05:t19`, `ch05:t21`, `ch05:t22`, `ch05:t31`, `ch05:t32`.
- **Remaining Tasks**: `ch05:t01` through `ch05:t33` (33 tasks total across 8 steps).
