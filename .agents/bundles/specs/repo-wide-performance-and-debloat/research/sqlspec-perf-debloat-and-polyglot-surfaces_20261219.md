---
type: Research
title: "SQLSpec Performance, Non-Breaking Debloat, and Polyglot Surface Audit"
description: "Source-verified assessment of non-breaking performance optimizations, code reduction feasibility, and correctness fixes across vertebra.extensions.sqlspec, Rust DB/core crates, WASM, MCP, and @vertebra/client."
status: stable
state: promoted
promoted_to: repo-wide-performance-and-debloat
tags:
  - research
  - sqlspec
  - performance
  - rust
  - wasm
  - mcp
  - typescript
generated:
  by: agent:researcher
  at: "2026-12-19T19:50:00Z"
verified:
  - by: agent:researcher
    at: "2026-12-19T19:50:00Z"
    commit: "63857e00"
sources:
  - id: sqlspec-config
    resource: repo:src/py/vertebra/extensions/sqlspec/driver/config.py::SyncAdapterConfig
    title: "SyncAdapterConfig and AsyncAdapterConfig pass-through replica methods"
  - id: sqlspec-base
    resource: repo:src/py/vertebra/extensions/sqlspec/driver/base.py::BaseSyncDriver
    title: "SQLSpec base drivers, projection wrappers, and raw-select setup"
  - id: sqlspec-contexts
    resource: repo:src/py/vertebra/extensions/sqlspec/driver/contexts.py::InitializedConnections
    title: "SQLSpec connection and session context lifecycle"
  - id: sqlspec-projection
    resource: repo:src/py/vertebra/extensions/sqlspec/driver/projection.py
    title: "SQLSpec projection helpers and raw-select executor"
  - id: sqlspec-native
    resource: repo:src/py/vertebra/extensions/sqlspec/native.py::SQLSpecPlugin
    title: "Native Vertebra SQLSpecPlugin and session teardown handles"
  - id: sqlspec-leases
    resource: repo:src/py/vertebra/extensions/sqlspec/leases.py::acquire_lease_async
    title: "Broker lease acquisition, quarantine, and release helpers"
  - id: sqlspec-reconcile
    resource: repo:src/py/vertebra/extensions/sqlspec/reconcile.py
    title: "Extension migration reconciliation planning"
  - id: sqlspec-statement
    resource: repo:src/py/vertebra/extensions/sqlspec/statement.py::native_statement_config
    title: "Cached statement config builder and outer RLock"
  - id: sqlspec-storage
    resource: repo:src/py/vertebra/extensions/sqlspec/storage.py
    title: "SQLSpec ObjectStore storage bridge"
  - id: sqlspec-provider-arrow
    resource: repo:src/py/vertebra/extensions/sqlspec/provider/arrow.py::_unlink_arrow_shm
    title: "Provider VTBARROW SHM writer and unlink helper"
  - id: dispatch-batch
    resource: repo:src/py/vertebra/server/dispatch/batch.py
    title: "Inline zero-middleware sync dispatch gate"
  - id: db-registry
    resource: repo:src/py/vertebra/db/registry.py
    title: "Database pool registry and LeaseBroker SHM fallback"
  - id: rs-db-async
    resource: repo:src/rs/vertebra-db/src/py_async.rs::run_sync_with_completion_queue
    title: "Shared sync future bridge and Arrow capsule helper"
  - id: rs-db-cursor
    resource: repo:src/rs/vertebra-db/src/py_cursor.rs::StructHydrationPlan
    title: "Buffered cursor state and struct hydration planner"
  - id: rs-db-wire
    resource: repo:src/rs/vertebra-db/src/wire_encode.rs
    title: "Dynamic-dispatch JSON and MsgPack wire encoder"
  - id: rs-py-arrow-wire
    resource: repo:src/rs/vertebra-py/src/db/arrow_wire.rs
    title: "Arrow batch to JSON and MsgPack wire encoder"
  - id: rs-core-async
    resource: repo:src/rs/vertebra-core/src/py_async.rs
    title: "Rust-to-asyncio completion bridge and task canceller"
  - id: rs-duckdb-exec
    resource: repo:src/rs/vertebra-duckdb/src/exec.rs
    title: "DuckDB Arrow IPC SHM writer without EPERM fallback"
  - id: rs-oracle-dialer
    resource: repo:src/rs/vertebra-oracle/src/dialer.rs
    title: "Oracle dialer per-call Tokio runtime and GCP token cache"
  - id: rs-queue-ring
    resource: repo:src/rs/vertebra-py/src/queue_ring.rs::SharedQueue
    title: "Non-frozen SharedQueue PyO3 class with &mut self close"
  - id: rs-bundler
    resource: repo:src/rs/vertebra-bundler/src/bundler.rs::Bundler
    title: "Non-frozen Bundler PyO3 class with &mut self methods"
  - id: py-wasm
    resource: repo:src/py/vertebra/wasm/__init__.py::WASMPluginHost
    title: "Python Wasmtime plugin host and sandbox policy"
  - id: ts-wasm
    resource: repo:src/ts/vertebra-client/src/wasm.ts::WASMClient
    title: "TypeScript browser WASM linear-memory client"
  - id: mcp-tools
    resource: repo:src/py/vertebra/agent/mcp/_core/tools.py
    title: "MCP tool execution and DIContext teardown"
  - id: mcp-streams
    resource: repo:src/py/vertebra/agent/mcp/_core/streams.py
    title: "MCP POST progress and lazy-SSE stream lifecycle"
  - id: mcp-lifecycle
    resource: repo:src/py/vertebra/agent/mcp/_core/lifecycle.py
    title: "MCP JSON-RPC batch dispatch and middleware pipeline"
  - id: mcp-subscriptions
    resource: repo:src/py/vertebra/agent/mcp/_core/subscriptions.py
    title: "MCP event and resource subscription handlers"
  - id: mcp-proxy
    resource: repo:src/py/vertebra/agent/mcp/proxy.py
    title: "MCP mounted proxy dispatcher and local catalog merging"
  - id: mcp-routes
    resource: repo:src/py/vertebra/agent/mcp/routes.py
    title: "MCP HTTP transport route entry and scope checks"
  - id: mcp-auth
    resource: repo:src/py/vertebra/agent/mcp/auth.py::MCPAuthPolicy
    title: "MCP auth policy cache and token provider locking"
  - id: mcp-stdio
    resource: repo:src/py/vertebra/agent/mcp/transports/stdio.py
    title: "MCP stdio transport stdout reader loop"
  - id: agent-sql-sessions
    resource: repo:src/py/vertebra/agent/sessions/sql.py
    title: "SQLSpec-backed agent session persistence"
  - id: agent-acp-sessions
    resource: repo:src/py/vertebra/agent/acp/sessions.py::SQLSpecACPSessionIndex
    title: "SQLSpec and KV ACP session indexes"
  - id: security-rate-limit
    resource: repo:src/py/vertebra/framework/security/rate_limit.py::SQLSpecRateLimitStore
    title: "SQLSpec-backed security rate limit store"
  - id: ts-webmcp
    resource: repo:src/ts/vertebra-client/src/webmcp.ts
    title: "WebMCP entry importing full agent barrel"
  - id: ts-client
    resource: repo:src/ts/vertebra-client/src/client/client.ts
    title: "Core TypeScript HTTP client"
  - id: ts-sse-events
    resource: repo:src/ts/vertebra-client/src/internal/sse_events.ts
    title: "Shared SSE chunk line parser"
  - id: ts-query-cache
    resource: repo:src/ts/vertebra-client/src/internal/query_cache.ts
    title: "QueryCache canonicalization and eviction"
  - id: ts-arrow
    resource: repo:src/ts/vertebra-client/src/arrow.ts::ArrowStreamClient
    title: "TypeScript Arrow IPC stream client"
  - id: ts-acp-http
    resource: repo:src/ts/vertebra-client/src/acp/http_transport.ts
    title: "ACP HTTP transport notification and delete requests"
  - id: ts-vite
    resource: repo:src/ts/vertebra-client/src/vite/index.ts
    title: "Vite plugin type polling and dev loader"
---

# SQLSpec Performance, Non-Breaking Debloat, and Polyglot Surface Audit

<!-- truth: start -->
- **Baseline**: `HEAD` `63857e00` (`chore/post-merge-spec-and-knowledge-sync`, post-merge of all 5 PR lanes; zero code drift from `a9a9cf81`).
- **Scope footprint**: `src/py/vertebra/extensions/sqlspec/` = `46,000 LOC` (135 `.py` files + 10 stale `__pycache__`-only directories); `src/py/vertebra/agent/mcp/` = `34,879 LOC` (63 files); `src/ts/vertebra-client/src/` = `17,189 LOC` (52 files); `src/py/vertebra/wasm/__init__.py` = `1,031 LOC`.
- **+20% performance target**: Easily exceedable (**+30%–65%+** on SQLSpec struct, wire, and session paths; **~1.8x** on Python WASM instantiation; **~75 KB** bundle cut in `dist/webmcp.js`) without breaking changes.
- **-20% non-breaking code reduction target**: Achievable in `extensions/sqlspec/` (**-8,520 to -11,100 LOC**, **-18.5% to -24.1%**) and Rust DB crates (**-6,750 to -9,300 prod LOC**, anchored by R1 8-crate broker consolidation). Structural ceilings prevent exceeding ~24% in SQLSpec or hitting 20% in MCP (-3.5%–5.2%) and TS without breaking public APIs, sync/async signatures, or typing DX.
- **Highest-leverage single fix**: Removing pass-through `provide_replica_session` / `provide_routing_session` / `provide_replica_connection` on `SyncAdapterConfig` / `AsyncAdapterConfig` fixes `supports_read_routing=True` on all 12 adapters (including DataFusion) and restores zero-middleware inline sync dispatch for apps without replicas.
- **Critical correctness defects verified**: `run_sync_with_completion_queue` panics deadlock forever; `LeaseBroker` and DuckDB/10-crate Arrow SHM crash on `EPERM` without in-process/inline fallback; MCP `ToolCallOutput(isError=True)` and post-DI `outputSchema` failures commit SQLSpec transactions; MCP stream capacity limits are bypassed on POST progress/lazy SSE; Python WASM crashes on generic `return_type` and allows unbounded `table.grow`.
- **Remaining validation**: Release-build (`make build`) microbenchmarks and free-threaded Python 3.14t/3.15t (`.venv-ft`) stress runs remain open before locking implementation acceptance thresholds.
<!-- truth: end -->

## 1. Soft Target Feasibility Summary

| Target | Measured Baseline (`63857e00`) | Achievable Non-Breaking Outcome | Verdict |
|---|---|---|---|
| **SQLSpec performance (+20%)** | Debug SQLite `provide_session + select_one(Item)`: `21.08 us` vs native `8.69 us` (`+142.6%` Python overhead); `SQLSpecPlugin` unconditionally installs `_SQLSpecRoutingMiddleware` on all 12 adapters, evicting all app routes from inline sync dispatch | **+30%–65%+** on SQLSpec struct/wire/session paths (larger share on release `.so` builds) + restores zero-middleware inline dispatch | **Exceedable** |
| **SQLSpec LOC reduction (-20%)** | `46,000 LOC` across 135 files in `extensions/sqlspec/` (target `-9,200 LOC`) | **-8,520 to -11,100 LOC (-18.5% to -24.1%)** preserving public imports, typed `__init__` DX, and wheel isolation | **Achievable (tight ceiling ~24%)** |
| **Rust DB prod LOC reduction** | `33,645 prod LOC` across broker, Arrow, error, and cursor modules in 12 DB crates | **-6,750 to -9,300 prod LOC** (`-20% to -28%` of those 4 subsystems; R1 broker state machine supplies `-5,200 to -6,400 LOC`) | **Achievable in DB layer** |
| **WASM / MCP / TS cleanup** | MCP `34,879 LOC`, TS `17,189 LOC`, Python WASM `1,031 LOC` | MCP **-1,200 to -1,800 LOC** (-3.5%–5.2%); TS **-500 to -750 LOC** + **~75 KB** cut from `dist/webmcp.js`; major correctness & latency fixes | **Perf exceedable; LOC <20% due to distinct protocol specs** |

### Why Non-Breaking Code Reduction Plateaus Around ~24% in SQLSpec (and Lower in MCP/TS)

1. **Python sync/async color split**: Public `def` and `async def` driver, context, provider, proxy, and store methods (plus ~360 LOC of `@overload` annotations) cannot be replaced with generator-based sans-I/O wrappers without degrading hot-path latency and static type checking.
2. **IDE and static-typing DX surface**: Preserving typed `__init__` signatures on 12 adapter configs, `if TYPE_CHECKING:` blocks (`915 LOC` across 14 `__init__.py` files), explicit `__all__` lists (`807 LOC`), and public `TypedDict` configs places a hard floor on deletions.
3. **Public re-exports and SQL dialect metadata**: Existing aliases in `adapters/*/core.py` and distinct vendor SQL/data-dictionary queries must remain importable and dialect-accurate.
4. **Already-shared Rust utilities**: `vertebra-db/src/{py_errors,arrow_shm,civil,py_cursor}.rs` already centralize exception registration, SHM Arrow streaming, and buffered cursor state; remaining Rust bloat concentrates heavily in the 8 duplicated broker state machines.
5. **Protocol surface diversity in MCP and TypeScript**: Most LOC in `agent/mcp/` and `@vertebra/client` implements distinct wire protocols (MCP 2026-07-28, OAuth Proxy, ACP, A2A, A2UI, LiveState) rather than copy-pasted wrappers.

## 2. SQLSpec Python Performance Findings

### 2.1 Reproduced Embedded Benchmarks (Debug `.so` at `a9a9cf81`/`63857e00`)

| Operation (SQLite `:memory:`, `share_pool=False`, 4,000 iters) | Native | SQLSpec | Overhead | Root Cause |
|---|---:|---:|---:|---|
| `fetch_rows` / `execute` (1 row, cached) | `7.52 us` | `8.97 us` | `+1.45 us (+19.3%)` | `_run_cached_statement` + `list(names)` required by mypyc `create_cached_select` |
| `select` dict (1 row, `_raw_select_executor`) | `7.52 us` | `9.74 us` | `+2.22 us (+29.5%)` | Pure-Python `_prepare_raw_select_hit` + `type(conn).__name__` string compare |
| `fetch_structs` / `select_one(Item)` (1 row) | `8.69 us` | `14.70 us` | **`+6.01 us (+69.2%)`** | `_projection_query` bypasses `_stmt_cache` + `_project` ctx + 2x `is_struct_type` |
| `fetch_raw_json_value` / `select_raw_json_value` | `13.57 us` | `18.67 us` | **`+5.10 us (+37.6%)`** | Same `_stmt_cache` bypass + `_wire_projection` + `_project` |
| `fetch_json_bytes` (20 rows) | `32.89 us` | `37.44 us` | `+4.55 us (+13.8%)` | Same bypass (+50–100%+ share on release builds) |
| `fetch_msgpack_bytes` (20 rows) | `24.43 us` | `28.98 us` | `+4.55 us (+18.6%)` | Same bypass |
| Empty `with cfg.provide_session()` | — | **`6.60 us`** | `62 calls/op` | Nested connection + session ctx allocs, `dict(driver_features)`, `RLock`, probes |
| `provide_session() + select_one(Item)` | `8.69 us` | **`21.08 us`** | **`+12.39 us (+142.6%)`** | Checkout overhead + uncached projection |
| `SQLSpecPlugin` on `Vertebra` (0 replicas) | `0` mw | **`1` mw** | Evicts all routes from inline sync dispatch | Pass-through `provide_replica_session` forces `supports_read_routing=True` |

Additional embedded timings (debug build):
- **DataFusion (`DataFusionSyncConfig`)**: Native `100.1 us`, SQLSpec `select_one` `98.8 us` (~1.0x), `select_to_arrow` `95.4 us`; `_enable_raw_select_executor` is currently `False`.
- **DuckDB (`:memory:`, `share_pool=False`)**: Native `2,728.7 us`, SQLSpec `select_one` `3,000.7 us` (1.10x). Dev latency is dominated by unoptimized C++ `libduckdb-sys` in `[profile.dev]` (`src/rs/Cargo.toml:118-122` only optimizes `num-bigint-dig` and `rsa`).

### 2.2 High-Impact Non-Breaking Python Optimizations

1. **Remove pass-through replica methods on `SyncAdapterConfig` and `AsyncAdapterConfig`** (`driver/config.py:751-797, 998-1044`)[^sqlspec-config]:
   - Upstream `DatabaseConfigProtocol.supports_read_routing` checks `self.has_replicas or type(self).provide_replica_session not in _BASE_REPLICA_SESSION_PROVIDERS`. Because `SyncAdapterConfig` and `AsyncAdapterConfig` define pass-through wrappers calling `super()`, `supports_read_routing` evaluates `True` on **all 12 Vertebra adapters** (including `DataFusionSyncConfig`, which rejects replicas).
   - Deleting these runtime pass-through wrappers (keeping `if TYPE_CHECKING:` signatures if needed) restores `supports_read_routing=False` when `has_replicas=False` across Vertebra's `SQLSpecPlugin`[^sqlspec-native] and upstream Litestar/FastAPI/Starlette/Flask plugins, restoring the zero-middleware inline dispatch gate in `server/dispatch/batch.py:236-240`[^dispatch-batch].
   - Add Vertebra adapter assertions to `test_routing_off_registers_no_middleware_hooks_or_routing_provider` (`test_native_sqlspec_plugin.py:2063-2085`), which previously only tested upstream `SqliteConfig`/`AiosqliteConfig`.

2. **Add safe `_stmt_cache` fast path to all projection and wire methods** (`driver/base.py:194-205, 393-461, 1279-1349`[^sqlspec-base], `driver/projection.py:157-200`[^sqlspec-projection]):
   - First-miss `_projection_query` already populates `_stmt_cache` via `_compiled_sql`. Adding a fast lookup before `_projection_query` hits cache at ~100% warm rate.
   - Required guards: `type(statement) is str`, matching `statement_config`, empty `kwargs`, passthrough `seq_params`, `cached.simple_wire_fast_path`, matching `param_count`, inactive observability, and `self.connection is not _CLOSED_CONNECTION` (identity check, replacing `type(driver.connection).__name__ == "_ClosedConnection"` at `projection.py:197`).
   - Require `returns_rows=True` for `select_structs` and `json_decode_mode="raw"`, NOT for `return_format="json_bytes"|"msgpack_bytes"` (ADR-010 writes emit `[]` with `_row_count`).
   - Replace `self._project()` context manager entry (`base.py:1065-1069`) with direct `try/except`; pre-bind Rust client projection callables only with `_mark_closed()` invalidation AND `self.connection is self._bound_connection` verification (preventing use-after-release on closed sessions); fast-path `isinstance(schema_type, type) and issubclass(schema_type, msgspec.Struct)` ahead of `is_struct_type`; skip `validate_projection(None, "decode")`; reuse `_stmt_cache` in `select_to_arrow`, `stream_arrow_batches`, and `Proxy*Driver`.

3. **Slim `provide_session()` from 62 calls (`6.60 us`) to ~14 calls (`~1.8–2.2 us`)** (`driver/contexts.py`[^sqlspec-contexts], `driver/base.py`[^sqlspec-base], `native.py`[^sqlspec-native]):
   - All 24 adapter connection contexts subclass `_AdapterSync/AsyncConnectionContext` while 0/24 override `__enter__`/`__exit__`. Gate session+connection context fusion on `conn_ctx_cls.__enter__ is _AdapterSyncConnectionContext.__enter__` (covering all 12 engines).
   - Precompute `_standard_dispatch: ClassVar[bool]` in `__init_subclass__`; lazy-allocate `_exception_handler`; drop redundant `_raw_select_state` (reuse `_cache_hit_state`); make `InitializedConnections.__contains__` lock-free via copy-on-write dict swap; skip `dict(self._config.driver_features)` copy (`contexts.py:326, 677`, verified unmutated upstream); check `driver._open_streams is not None` directly; cache pool dispatch mode, `reset_on_release`, and `on_connection_create` on config.
   - In `_ActiveSessionHandle` (`native.py:138-180`)[^sqlspec-native], bind sync vs async commit/rollback once to avoid per-request `_maybe_await`. Keep `_ActiveSessionHandle` calling `session.commit()` (required by `test_native_sqlspec_plugin.py:834, 854`), and short-circuit no-tx FFI calls inside `BaseSyncDriver.commit()` / `BaseAsyncDriver.commit()` when `not self._connection_in_transaction()`.

4. **Broaden `_enable_raw_select_executor` and guard `_execute_many_hit_executor`** (`driver/base.py`[^sqlspec-base]):
   - Enable `_enable_raw_select_executor = True` on `Postgres`, `MySQL`, `MSSQL`, `DB2`, `Sybase`, `Databricks`, and `DataFusion` (plus `Oracle` once `Oracle*Driver` preserves `execute` identity checked by `projection.py:176`, and dedicated raw-select on `Proxy*Driver`).
   - Upstream `sqlspec 0.76.2` `run_cached_execute_many` calls `driver._execute_many_hit_executor` without checking hook identity or `_CLOSED_CONNECTION`. Any wired `_execute_many_hit_executor` must guard `type(self).dispatch_execute_many is BaseSyncDriver.dispatch_execute_many` and `self.connection is not _CLOSED_CONNECTION`.

5. **Targeted hotspots across `leases.py`, `statement.py`, `storage.py`, `store.py`, `litestar.py`, `provider/`, `proxy/`, and SQLSpec consumers**:
   - `leases.py`[^sqlspec-leases]: Check `SyncBrokerTransport` before `_is_async_callable` (eliminating 2x `inspect.iscoroutinefunction` + `isinstance(..., Awaitable)` per call), short-circuit `if lease is None: return False` in `_is_lease_quarantined` (avoiding `_ProtocolMeta.__instancecheck__` on `None`), replace 4 `@runtime_checkable` Protocols with direct `getattr`, and add missing `_SyncTeardownLease` (`release_sync()`) handling in `release_lease_async` (`L257-280`).
   - `statement.py`[^sqlspec-statement]: Remove the outer `_STATEMENT_CONFIG_LOCK` around CPython 3.12+/3.14t/3.15t thread-safe `@lru_cache` (locking only on miss) to remove global free-threaded contention.
   - `reconcile.py:210-218`[^sqlspec-reconcile]: Fix logic bug where nested `ctx_ext[runner_ext]` overrides (e.g. `{"litestar": {"manage_schema": False}}`) are skipped when `runner_ext in _KNOWN_EXTENSIONS`.
   - `storage.py:277-294, 324-331`[^sqlspec-storage]: Replace O(N) recursive `list_objects_sync` in `is_path_sync`/`is_path_async` and non-recursive deletes with O(1) `list_page(..., limit=1)`.
   - `provider/arrow.py:173-194`[^sqlspec-provider-arrow]: Fix macOS POSIX SHM leak in `_unlink_arrow_shm` (remove `/dev/shm` existence gate before `NativeArrowCursor(shm_name, 0).release()`), precompile `_is_arrow_segment_name` regex, and add `EPERM` inline fallback to `_write_vtbarrow_cursor`.
   - Pre-format static SQL in `__init__` across `store.py`, all 12 `adapters/*/litestar.py` (currently re-validating `pg_table_ref` per call), `agent/sessions/sql.py`[^agent-sql-sessions], and `framework/security/rate_limit.py:522-677`[^security-rate-limit] (switch to `select_value`); replace uncached `inspect.signature()` calls in Spanner/BigQuery/store/Oracle with `BaseSyncDriver._callable_accepts_param`; skip `[tuple(row) for row in rows]` copy in `proxy/_common.py:122,129`; fix `cli/sqlspec.py:101-122` `sys.path` leak when user config prepends to `sys.path`.
   - **SQLSpec consumer bugs & perf**:
     - `agent/sessions/sql.py:144-207`[^agent-sql-sessions]: Combine 3 sequential `SELECT`s in `load_state()` into 1 query (-66% round-trips); replace full-blob `WHERE messages = :expected_messages` compare with version/hash CAS.
     - `agent/acp/sessions.py:259-353`[^agent-acp-sessions]: Replace non-atomic `DELETE` + `INSERT` in `SQLSpecACPSessionIndex.put()` with atomic upsert, add `(owner, updated_at DESC)` index, lock `ensure_table()`, and remove N+1 sequential `store.get()` calls in `KVACPSessionIndex.put()`.

## 3. Non-Breaking Code Reduction Plan (`extensions/sqlspec/`: -18.5% to -24.1%)

Baseline: `src/py/vertebra/extensions/sqlspec/` = `46,000 LOC` across 135 `.py` files (plus 10 empty `__pycache__`-only directories to remove: `_adk/`, `_driver/`, and 8 `adapters/{bigquery,duckdb,mssql,mysql,oracle,postgres,spanner,sqlite}/adk/`).

| Stream | Refactoring (Preserves Public API, Typing DX & Wheel Split) | Target Files | Current LOC | Realistic Savings |
|---|---|---|---:|---:|
| 1 | Declarative `derive_pool` + replica parser + remove pass-through `provide_replica_*` on `_AdapterLifecycleMixin` (keep typed `__init__` signatures) | `adapters/*/config.py` (12), `driver/config.py` | 6,615 | **-1,500 to -1,950** |
| 2 | Shared `driver/_helpers.py`: replace 3 duplicate `map_native_database_exception` copies (`postgres`/`oracle`/`spanner`, 228L) with 1-line re-exports; unify UTC/row/identifier/table-ref/JSON/statement-config/URL helpers with 1-line public aliases | `adapters/*/core.py` (12) | 6,281 | **-1,600 to -2,000** |
| 3 | Sync/async driver & context pure mixins: hoist `_data_dictionary_cls`, lazy `data_dictionary`, `_SAVEPOINT_SQL`; pure mixins for Spanner/BigQuery/Oracle/DataFusion; delegate `_arrow_cursor_to_pyarrow` to `_coerce_arrow_payload` (must NOT delete — imported by BigQuery & Spanner); drop dead branch `base.py:888-891`; share `TypedDict` bases in 12 `_typing.py` | `driver/{base,contexts}.py`, `adapters/*/{driver,_typing}.py` | 11,954 | **-1,800 to -2,300** |
| 4 | Declarative `AdapterLitestarStore` SQL templates + data-driven `SQLSpecStore` `_DialectSpec` (also pre-formats SQL in `__init__`) | `litestar.py`, `adapters/*/litestar.py` (12), `store.py` | 3,358 | **-1,100 to -1,350** |
| 5 | Shared Events backend & `AdapterEventQueueStore` base across 10–12 `adapters/*/events.py` | `events.py`, `adapters/*/events.py` (12) | 4,314 | **-800 to -1,050** |
| 6 | Consolidate pure request/response validation, param normalization, Arrow unpack, and stream state into `proxy/_common.py` and `provider/_common.py` | `proxy/*`, `provider/*` | 4,049 | **-550 to -750** |
| 7 | Deduplicate sync/async `data_dictionary.py` twins (`Spanner` 525L, `Sybase` 327L, `Databricks` 291L, `DataFusion` 255L, `BigQuery` 238L, `Oracle` 167L) | `adapters/*/data_dictionary.py` (12) | 2,093 | **-350 to -500** |
| 8 | Grouped `lazy_exports_from_submodules` (replacing 652L `_EXPORT_MAP`) + `storage.py` pure helpers + `Proxy*Config` mixin in `plugin.py` + `leases.py`/`reconcile.py` cleanup | `*/__init__.py` (14), `storage.py`, `plugin.py`, `leases.py`, `reconcile.py` | 5,161 | **-570 to -800** |
| **Total** | Preserves `vertebra-core` vs `vertebra-server` packaging boundary | **135 files** | **46,000** | **-8,520 to -11,100 (-18.5% to -24.1%)** |

## 4. Backing Rust Layer Audit (`vertebra-db`, `vertebra-py`, `vertebra-core`, Native DB Crates)

### 4.1 Hot-Path Performance & Correctness Findings

1. **Panic deadlock & per-call alloc in `run_sync_with_completion_queue`** (`vertebra-db/src/py_async.rs:32-46`, duplicated in `vertebra-mssql/src/py_client.rs:29`)[^rs-db-async]: Allocates `Arc<SyncCompletionQueue>` + spawns a Tokio task per sync call and **deadlocks indefinitely in `pop_blocking()` if the spawned future panics**. Replace with `py.detach(|| block_on_db(fut))` (already imported at `L22`).
2. **SHM `EPERM` crashes in `LeaseBroker` and Arrow IPC**:
   - `db/registry.py:664-668`[^db-registry] falls back to `LeaseBroker(...)` on `PermissionError`, which still calls `ShmRegion::create` (`shm_open`) and crashes (`DuckDBSyncConfig(database=":memory:")` fails under restricted SHM). Default `:memory:` databases to `share_pool=False` and add `ShmRegion::create_in_process` / mutex fallback in `LeaseBroker`.
   - `vertebra-duckdb/src/exec.rs:328`[^rs-duckdb-exec] (and 9 sibling DB crates calling `ShmArrowStreamWriter::create`) crashes on `EPERM` when rows exceed `threshold_rows` or 65,536 IPC bytes (and raw `SyncDuckDBClient.select_to_arrow()` defaults to `threshold_rows=0`). Add automatic fallback to `ArrowResultPayload::Inline`.
3. **Uncached `StructHydrationPlan::compile` & tuple-to-list column copy** (`vertebra-db/src/py_cursor.rs:453-575`[^rs-db-cursor], `vertebra-postgres/src/cursor.rs:125-193`): Cache `StructHydrationPlan` using weakref ABA-safe type keys (matching `vertebra-py/src/msgspec_bridge.rs:63-105`) **plus exact column-name slice equality** (avoiding hash-collision and pointer-ABA hazards), pre-allocate `PyList_New`, accept `&[impl AsRef<str>]`, and return `PyList` directly for column names (matching upstream mypyc `PyList_Check` in `SQLResult.create_cached_select`).
4. **Monomorphize `wire_encode.rs` and `arrow_wire.rs`** (`vertebra-db/src/wire_encode.rs:45-243`[^rs-db-wire], `vertebra-py/src/db/arrow_wire.rs:55-180`[^rs-py-arrow-wire]):
   - `wire_encode.rs`: Eliminate `&dyn RowWireEncoder` + `&mut dyn WireCellSink` double vtable per cell; use `itoa`/`ryu` + fast unescaped-string memcpy; pack pre-encoded key prefixes into one contiguous buffer + offsets; stream JSON-to-MsgPack via a `serde::de::Visitor` instead of `serde_json::from_slice::<Value>` DOM round-trip.
   - `arrow_wire.rs`: Iterate batch-by-batch with pre-downcasted typed arrays instead of per-cell `partition_point`, `DataType` match, `Any::downcast_ref`, and `&mut dyn FnMut`; emit MsgPack maps directly for `StructArray`.
   - Cache `ArrowCursor._from_shm_capsule` in `PyOnceLock` (`vertebra-db/src/py_async.rs:249-264`)[^rs-db-async] and hoist `WireQuery` into `vertebra-db` to bring native wire projections to the remaining 9 SQL engines (currently only `postgres`, `sqlite`, and `duckdb`).
5. **Async per-op allocation collapse** (`vertebra-core/src/py_async.rs:455-546`)[^rs-core-async]: Every async DB call allocates 7 heap objects, calls Python `asyncio.get_running_loop()`, and schedules `CustomTaskCanceller.__call__` onto the event loop even on normal completion. Collapse cancel state into one refcounted object shared with `TaskAwaitable`, preserve full `asyncio.wait_for`/`task.cancel()` protocol cancellation while skipping `CustomTaskCanceller` scheduling on normal completion, and thread-local cache `(loop_ptr, Arc<CompletionRing>)` with weakref validation.
6. **Oracle dialer per-call Tokio runtime & defeated token cache** (`vertebra-oracle/src/dialer.rs:378-388`)[^rs-oracle-dialer]: Constructs a fresh `GcpTokenCache` and throwaway single-thread Tokio `Runtime` on every dial; reuse a persistent token cache and `block_on_db`.
7. **Free-threaded Python 3.14t/3.15t & dev build findings**:
   - All 17 PyO3 crates declare `#[pymodule(gil_used = false)]`; all 14 DB crates have 0 non-frozen `#[pyclass]` structs and detach the GIL on sync blocking calls.
   - **Real `BorrowMutError` hazards**: `SharedQueue` (`vertebra-py/src/queue_ring.rs:38, 742`, non-frozen, omits `immutable_type`, `&mut self` on `close`)[^rs-queue-ring] and `Bundler` (`vertebra-bundler/src/bundler.rs:30, 88, 111, 141`, non-frozen, `&mut self` on `__exit__`/`start_dev`/`stop_dev`)[^rs-bundler].
   - **Avoidable `PyCell` borrow overhead**: 8 non-frozen `#[pyclass]` structs in `vertebra-py` (`LogSink`, `JWTGuard`, `RateLimiter`, `LeaseBroker`, `BrokerAttachServer`, `StatementCache`, `SharedCache`, `SharedCacheStats`) and 15 in `vertebra-bundler` take zero `&mut self` in `#[pymethods]` and can be marked `frozen`.
   - Add `[profile.dev.package.libduckdb-sys] opt-level = 3` (and `libsqlite3-sys`) in `src/rs/Cargo.toml` to eliminate ~2.7–3.0 ms/op debug DuckDB stalls.

### 4.2 Verified Per-Crate Rust Non-Breaking Production LOC Reduction

| Stream | Exact Scope (Prod vs Inline Test LOC) | Existing `vertebra-db` Reuse | Target Extraction | Realistic Prod LOC Saved |
|---|---|---|---|---:|
| **R1: Generic Pinned-Slot Broker** | 8 crates (`sqlite`, `duckdb`, `mssql`, `db2`, `sybase` `broker.rs` + `postgres`, `mysql`, `oracle` `lib.rs`) = `10,254 prod LOC` (+`1,262` inline tests) | None (8x copy-paste) | `vertebra-db/src/broker_state.rs` (`GenericBrokerEngine<D: BrokerDialect>`) | **-5,200 to -6,400** |
| **R2: Shared Arrow SHM/IPC & Civil** | 10 Arrow files = `6,474 prod LOC` (+`2,079` inline tests) | `arrow_shm.rs` (9/10) & `civil.rs` already exist | Extend `arrow_shm.rs` (`write_batches_to_shm_ipc` + `EPERM` fallback) & `civil.rs` | **-350 to -650** |
| **R3: Shared SQLSTATE & GCP Errors** | 12 `errors.rs` = `3,402 prod LOC` (+`1,828` inline tests) | `py_errors.rs` already used by 12/12 crates | Add SQLSTATE classifier & GCP attr helper to `py_errors.rs` | **-200 to -450** |
| **R4: PyO3 Cursor Delegation Macros** | 22 cursor files = `13,515 prod LOC` (+`4,321` inline tests) | `py_cursor.rs` (`BufferedCursorState`) used by 13/22 | Add declarative sync/async `#[pymethods]` macros in `py_cursor.rs` | **-1,000 to -1,800** |
| **Total** | `33,645 prod LOC` (+`7,283 LOC` across 8 `broker_pinning_tests.rs` binaries) | | | **-6,750 to -9,300** |

## 5. End-to-End WASM Audit (Python Host, TypeScript Client, HTTP/Bundler)

1. **Python `WASMPluginHost` (`src/py/vertebra/wasm/__init__.py`, 1,031 LOC)**[^py-wasm]:
   - **Live-reproduced crash (`L436, L480`)**: `call_json` and `call_msgpack` check `not isinstance(raw_out, return_type)`, crashing with `TypeError` for parameterized generics (`list[int]`, `dict[str, Any]`, PEP 604 unions) when using host `exports=`.
   - **Mutable `env_vars` breaks sandbox policy (`L94, L190-193`)**: `WASMSandboxPolicy.env_vars: dict[str, str]` can be mutated after construction, bypassing `__post_init__` validation and `_widened_fields()` ceilings.
   - **Memory limit bypass via `table.grow` (`L353`)**: `Store.set_limits(memory_size=...)` leaves `table_elements=-1` unbounded.
   - **WASI preopen defaults RW & leaks host paths (`L675-677`)**: `WasiConfig.preopen_dir(path, guest_path, fs_mutable=True)` exposes host paths as `guest_path` with mutable writes; keep `Path.resolve(strict=True)` (`L79-80`) as a symlink-escape guard when preopens are configured.
   - **Core ABI gap (`L441, L485, L515`)**: Passing `bytes(mv)` directly to core Wasm exports fails without linear-memory `alloc`/`free`/packed-i64 marshaling matching TS `owned-v1`.
   - **Concurrency & perf (`L196-199, L248-255, L350-399, L741-769`)**: `WASMPluginHost` mutates registries without a lock (3.14t/3.15t hazard); `set_epoch_deadline()` runs before `_build_wasi_config()` and `ticker.acquire()`; `_EpochTicker` spawns a new OS thread on every idle-to-active transition; sharing one `Engine` per feature set + caching `Linker.instantiate_pre` for core modules (`wasmtime 51.0.0` `component.Linker` lacks `instantiate_pre`, so cache configured `component.Linker` instead) yields ~1.8x faster instantiation. Deduplicate `call_json`/`call_msgpack` (~45 LOC).
2. **TypeScript `WASMClient` (`src/ts/vertebra-client/src/wasm.ts`, 278 LOC)**[^ts-wasm]:
   - Default `"borrowed"` ABI (`L188-206`) calls `allocFn` and never calls `free`; `"owned-v1"` (`L179-184`) leaks `inPtr` if `freeFn(outPtr, outLen)` throws (needs nested `try/finally`); `L70` exact `"application/wasm"` MIME check rejects valid parameters/casing and skips `instantiateStreaming`; `validateMemories()` (`L52-53, L88-94`) runs after instantiation.
3. **Rust HTTP / Bundler serving**: Verified clean (`application/wasm` MIME, compression, and dev proxy handling).

## 6. MCP Deep Audit (`src/py/vertebra/agent/mcp/`, 34,879 LOC / 63 Files)

### 6.1 Verified Correctness, Security & Concurrency Bugs

1. **Live-reproduced SQLSpec commit leak on MCP tool errors (`_core/tools.py:504-522, 641-686`[^mcp-tools] + `extensions/sqlspec/native.py:181-187`[^sqlspec-native])**: Tools returning `ToolCallOutput(content=..., isError=True)` or failing `outputSchema` validation *after* `DIContext` exits commit DB writes (`exc=None, response_status=None` -> `_should_commit(None) is True`). Validate `isError` and `outputSchema` inside `DIContext` and set `request_ctx.response_status = 500` on error.
2. **Stream capacity DoS bypass (`_core/streams.py:132-139, 230-237`)**[^mcp-streams]: Neither `_open_post_progress_stream()` nor `_dispatch_stateful_post_with_lazy_sse()` passes `max_streams_per_owner=self.config.max_streams_per_owner` or catches `StreamLimitExceededError` (HTTP 503).
3. **Orphaned task, unretrieved exception, dropped headers & raw error leak (`_core/streams.py:114-129, 293-312`)**[^mcp-streams]: Caller cancellation during `asyncio.wait` orphans `run_task`; upgraded `run_task` lacks a done callback; non-upgraded replies drop `ETag` and `mcp_created_session_id`; `L120` leaks raw `str(exc)` instead of `"Internal error"`.
4. **JSON-RPC batch data race (`_core/lifecycle.py:551-567`)**[^mcp-lifecycle]: `TaskGroup` runs batch items concurrently against one shared mutable `AgentContext`.
5. **Silently discarded `taskIds`/`resourceUris` & cap TOCTOU (`_core/subscriptions.py:156-214, 367-378, 472-518`)**[^mcp-subscriptions]: Validates and fetches `taskIds`/`resourceUris` then discards them; suspending on `subscribe_events_from_params` between cap check and insert allows concurrent cap bypass.
6. **Dead `Last-Event-ID` resumability (`client/http.py:90, 206, 725-761` + `client/models.py:660-665`)**: `_iter_sse_chunks()` ignores SSE `id:` lines and `_last_event_id` is never assigned.
7. **Proxy catalog truncation at 50 items (`proxy.py:502, 587, 625, 699`)**[^mcp-proxy] and ignored pagination `cursor` in `MultiServerMCPTransport` (`transports/multi.py:188, 226, 256, 285`).
8. **Reader-loop deadlock vs SSE stall**: `transports/stdio.py:520`[^mcp-stdio] deadlocks re-entrant RPCs from notification callbacks on `_read_stdout_loop`; `transports/memory.py:440-447` and `client/http.py:771-775` stall SSE dispatch (and deadlock nested server-initiated requests on GET SSE).
9. **Free-threaded 3.14t/3.15t lock gaps (`auth.py:341, 372-378, 579-623`)**[^mcp-auth]: `MCPAuthPolicy.authorize()` reads `_verifications` without `_verifications_lock`; `MCPTokenProvider` mutates `_locks` and `_generation` without a `threading.Lock`.

### 6.2 Hot-Path Performance & Non-Breaking Bloat Reduction (-1,200 to -1,800 LOC)

- Short-circuit `_check_tool_call_scopes()` (`routes.py:435-483`)[^mcp-routes] before `decode_json(body)` when scopes are empty and forward pre-decoded JSON into `MCPHttpRequest` (eliminating double JSON decode, duplicate frame validation, and triple host/origin checks).
- Skip lazy-SSE task+future creation (`_core/http.py:564-577`) when client lacks sampling/elicitation capabilities; compile middleware chain once in `add_middleware()` (`_core/lifecycle.py:382-395`)[^mcp-lifecycle]; cache `(di_bindings, has_app_scope)` per `(tool, registry)` (`_core/tools.py:604-630`)[^mcp-tools]; replace pervasive `copy.deepcopy` in `events.py`, `tasks.py`, `middleware.py`, `mrtr.py`, and `experimental/` with frozen `msgspec.Struct` or shallow JSON cloning.
- Dispatch `_CoreProxyBackend._rpc` directly in-process without JSON round-trips and parallelize `ProxyDispatcher.list_*` / `MultiServerMCPTransport.*` with `TaskGroup`[^mcp-proxy].
- Factor `_MCPTransportMethodsMixin` across transports (-500 to -700 LOC), generic `_merge_catalog()` in `proxy.py` (-160 LOC), and deduplicate `MCPServer.as_asgi()` into `AsgiMCPApp`.

## 7. TypeScript SDK Audit (`src/ts/vertebra-client/src/`, 17,189 LOC / 52 Files)

1. **Bundle bloat in `@vertebra/client/webmcp` (`webmcp.ts:1`)**[^ts-webmcp]: Imports `MCPClient` from barrel `./agent/index` instead of `./agent/mcp`, pulling ~75 KB of unrelated chunks (`chunk-OQWSUVB2.js` 49 KiB, `chunk-IYX3JAEE.js` 14 KiB, `chunk-XSCHTD53.js` 10 KiB) into `dist/webmcp.js`. Fix by direct import plus additive granular `./agent/*` subpath exports.
2. **Correctness & socket-leak fixes**:
   - Guard `Number(rawRequestId)` with `Number.isSafeInteger(parsed)` to prevent 64-bit `X-Request-ID` corruption (`client/client.ts:505`)[^ts-client].
   - Drain/cancel `response.body` on unused/error responses in `acp/http_transport.ts:181-240` (`sendHttpNotification`, `postHttpReply`, `sendHttpDeleteBestEffort`)[^ts-acp-http], `arrow.ts:41-52` (`validateArrowResponse`)[^ts-arrow], and `vite/index.ts:158-212` (also add `AbortSignal.timeout` so a hung poll cannot wedge `session.inFlight = true`)[^ts-vite].
   - Surface silent ticket-protocol failures in `websocket.ts:318-321`; clear `initialLastEventId` on empty `id:` in `sse.ts:225-232`.
3. **Hot-path allocations & DX**:
   - Replace per-line `matchAll(LINE_END)` + array join in `internal/sse_events.ts:137-144`[^ts-sse-events] with `indexOf` + carry string; hoist `new TextEncoder()` singleton in `agent/mcp_protocol.ts:72`; add `TraceContext.formatChild(ctx)` to avoid throwaway `{}` allocation in `agent/mcp.ts:176` / `agent/a2a.ts:187` (while preserving required `new Headers(this.configuredHeaders)` and root `traceparent` generation).
   - Remove default `seen = new WeakSet<object>()` allocation on primitive calls in `internal/query_cache.ts:5`[^ts-query-cache] and replace O(N) eviction scans (`L554-567, L639-663`); avoid wrapping an already-built `Headers` at `client/client.ts:371` when both `managedAuth` and `csrf` are active[^ts-client].
   - Add `fetchImpl`, timeout, retry, `tokenProvider`, and CSRF hooks to `ArrowStreamClient` (`arrow.ts:94-160`)[^ts-arrow].
4. **Non-breaking LOC cleanup (~500–750 LOC)**: Extract duplicate route-segment helpers (`client/client.ts:690-751` == `router.ts:95-156`, -62 LOC) into `internal/route_path.ts`; reuse existing `internal/abort.ts` in `query_cache.ts` and `acp/ws_transport.ts` (-65 LOC); share mutation/invalidation/options normalization across `react`/`vue`/`svelte`/`angular` adapters (-200 to -300 LOC).

## 8. Remaining Validation & Recommended Spec Split

1. **Before locking implementation acceptance thresholds**: Run release-build (`make build`) SQLite/DuckDB/DataFusion/WASM benchmarks and `.venv-ft` (`make bench-ft`) contention tests on `SharedQueue`, `Bundler`, `WASMPluginHost`, `MCPAuthPolicy`, and `MCPTokenProvider`; line-by-line review `agent/mcp/oauth_proxy/`, `mrtr.py`, `openapi.py`, `skills.py`, and `src/ts/vertebra-client/src/acp/{client,reverse_rpc,parsers}.ts` if included in scope.
2. **Recommended `/flow spec` tracks**:
   - Track 1: **SQLSpec Python performance & non-breaking debloat** (replica middleware fix, `_stmt_cache` projection fast path, `provide_session()` 12-engine fusion, 8-stream LOC reduction, SQLSpec consumer fixes).
   - Track 2: **Rust DB runtime, FFI & broker consolidation** (`block_on_db`, `LeaseBroker`/Arrow `EPERM` fallback, `StructHydrationPlan` cache + `PyList` names, `wire_encode.rs`/`arrow_wire.rs`, 3.14t `frozen` fixes, R1–R4 debloat).
   - Track 3: **WASM, MCP & TypeScript correctness, bundle & perf overhaul**.

[^sqlspec-config]: `src/py/vertebra/extensions/sqlspec/driver/config.py::SyncAdapterConfig`
[^sqlspec-base]: `src/py/vertebra/extensions/sqlspec/driver/base.py::BaseSyncDriver`
[^sqlspec-contexts]: `src/py/vertebra/extensions/sqlspec/driver/contexts.py::InitializedConnections`
[^sqlspec-projection]: `src/py/vertebra/extensions/sqlspec/driver/projection.py`
[^sqlspec-native]: `src/py/vertebra/extensions/sqlspec/native.py::SQLSpecPlugin`
[^sqlspec-leases]: `src/py/vertebra/extensions/sqlspec/leases.py::acquire_lease_async`
[^sqlspec-reconcile]: `src/py/vertebra/extensions/sqlspec/reconcile.py`
[^sqlspec-statement]: `src/py/vertebra/extensions/sqlspec/statement.py::native_statement_config`
[^sqlspec-storage]: `src/py/vertebra/extensions/sqlspec/storage.py`
[^sqlspec-provider-arrow]: `src/py/vertebra/extensions/sqlspec/provider/arrow.py::_unlink_arrow_shm`
[^dispatch-batch]: `src/py/vertebra/server/dispatch/batch.py`
[^db-registry]: `src/py/vertebra/db/registry.py`
[^rs-db-async]: `src/rs/vertebra-db/src/py_async.rs::run_sync_with_completion_queue`
[^rs-db-cursor]: `src/rs/vertebra-db/src/py_cursor.rs::StructHydrationPlan`
[^rs-db-wire]: `src/rs/vertebra-db/src/wire_encode.rs`
[^rs-py-arrow-wire]: `src/rs/vertebra-py/src/db/arrow_wire.rs`
[^rs-core-async]: `src/rs/vertebra-core/src/py_async.rs`
[^rs-duckdb-exec]: `src/rs/vertebra-duckdb/src/exec.rs`
[^rs-oracle-dialer]: `src/rs/vertebra-oracle/src/dialer.rs`
[^rs-queue-ring]: `src/rs/vertebra-py/src/queue_ring.rs::SharedQueue`
[^rs-bundler]: `src/rs/vertebra-bundler/src/bundler.rs::Bundler`
[^py-wasm]: `src/py/vertebra/wasm/__init__.py::WASMPluginHost`
[^ts-wasm]: `src/ts/vertebra-client/src/wasm.ts::WASMClient`
[^mcp-tools]: `src/py/vertebra/agent/mcp/_core/tools.py`
[^mcp-streams]: `src/py/vertebra/agent/mcp/_core/streams.py`
[^mcp-lifecycle]: `src/py/vertebra/agent/mcp/_core/lifecycle.py`
[^mcp-subscriptions]: `src/py/vertebra/agent/mcp/_core/subscriptions.py`
[^mcp-proxy]: `src/py/vertebra/agent/mcp/proxy.py`
[^mcp-routes]: `src/py/vertebra/agent/mcp/routes.py`
[^mcp-auth]: `src/py/vertebra/agent/mcp/auth.py::MCPAuthPolicy`
[^mcp-stdio]: `src/py/vertebra/agent/mcp/transports/stdio.py`
[^agent-sql-sessions]: `src/py/vertebra/agent/sessions/sql.py`
[^agent-acp-sessions]: `src/py/vertebra/agent/acp/sessions.py::SQLSpecACPSessionIndex`
[^security-rate-limit]: `src/py/vertebra/framework/security/rate_limit.py::SQLSpecRateLimitStore`
[^ts-webmcp]: `src/ts/vertebra-client/src/webmcp.ts`
[^ts-client]: `src/ts/vertebra-client/src/client/client.ts`
[^ts-sse-events]: `src/ts/vertebra-client/src/internal/sse_events.ts`
[^ts-query-cache]: `src/ts/vertebra-client/src/internal/query_cache.ts`
[^ts-arrow]: `src/ts/vertebra-client/src/arrow.ts::ArrowStreamClient`
[^ts-acp-http]: `src/ts/vertebra-client/src/acp/http_transport.ts`
[^ts-vite]: `src/ts/vertebra-client/src/vite/index.ts`
