---
type: Spec
flow_id: clean-break-overhaul
title: "Vertebra Clean-Break Overhaul"
description: "Single consolidated clean-break PR closing 19 open issues across Wire Protocol v2, native routing, serializers, direct DB-to-HTTP SQLSpec serialization, runtime performance headroom, dead code removal, monolith splits, dev HMR, TypeScript SDK, and annotation cleanup."
status: stable
state: active
has_chapters: true
chapters:
  - ch02-serializers-bridge-caches
  - ch01-wire-routing-discovery
  - ch03-sqlspec-data-plane
  - ch04-runtime-drivers-ingress-perf
  - ch05-dead-code-and-dedup
  - ch07-frontend-hmr-and-ts-sdk
  - ch06-monolith-rewrites
  - ch08-annotations-docs-verification
current_chapter: ch01-wire-routing-discovery
current_task: ch01:t20
planning_quality: standard
planning_degraded_reason: null
kind: Spec
parent_prd: null
plan_revision: 4
plan_commit: ea74084
state_revision: 1
last_reviewed_commit: null
created_at: "2026-12-12T16:47:26Z"
tags:
  - architecture
  - performance
  - wire-protocol
  - sqlspec
  - serializers
  - refactoring
  - frontend-hmr
  - okf-docs
sources:
  - id: perf-research
    resource: repo:.agents/bundles/specs/clean-break-overhaul/research/performance-headroom_20261211.md
    title: "Primary-Source Audit: Non-Breaking Performance and Cleanup Headroom"
  - id: alloc-research
    resource: repo:.agents/bundles/specs/clean-break-overhaul/research/allocator-override_20261211.md
    title: "Primary-Source Audit: Allocator Override for Tokio Paths and DuckDB"
  - id: transport-node
    resource: repo:src/rs/vertebra-core/src/transport/mod.rs::TransportNode
    title: "Compact request descriptor and slab transport structures"
  - id: ring-pair
    resource: repo:src/rs/vertebra-core/src/transport/ring_pair.rs::ResponseFrameView
    title: "SHM response framing and response ring set"
  - id: py-transport
    resource: repo:src/rs/vertebra-py/src/transport.rs::init_transport
    title: "PyO3 transport initialization and response submission surface"
  - id: http-routing
    resource: repo:src/rs/vertebra-core/src/router.rs::Router
    title: "Native matchit router and RouteTable"
  - id: http-discovery
    resource: repo:src/rs/vertebra-http/src/discovery.rs::WellKnownDiscoveryCache
    title: "Rust discovery cache and SHM update channel"
  - id: http-tls
    resource: repo:src/rs/vertebra-http/src/tls.rs::extract_client_identity_from_der
    title: "TLS proxy header handling and client identity parsers"
  - id: http-server
    resource: repo:src/rs/vertebra-http/src/server.rs::IdleTimeoutStream
    title: "HTTP connection stream and WebSocket mount fields"
  - id: py-responses
    resource: repo:src/py/vertebra/server/_responses.py::_await_async_item
    title: "Response encoding, direct-submit types, and async coercion"
  - id: py-ws-bridge
    resource: repo:src/py/vertebra/server/_asgi/_ws_bridge.py::AsgiWebSocketRegistry
    title: "ASGI WebSocket bridge session registry and cross-loop forwarding"
  - id: msgspec-bridge
    resource: repo:src/rs/vertebra-py/src/msgspec_bridge.rs::hydrate_rows_vectorcall
    title: "C-API msgspec, pydantic-core, gRPC, and vectorcall hydration bridge"
  - id: serializers-json
    resource: repo:src/py/vertebra/utils/serializers/_json.py::JSONSerializer
    title: "Unified JSON serializer and thread-local encoder pool"
  - id: typing-structs
    resource: repo:src/py/vertebra/_typing.py::BaseStruct
    title: "Canonical BaseStruct and FrozenBaseStruct definitions"
  - id: sqlspec-plugin
    resource: repo:src/py/vertebra/extensions/sqlspec/native.py::SQLSpecPlugin
    title: "Native SQLSpec plugin lifecycle and session tracking"
  - id: sqlspec-driver
    resource: repo:src/py/vertebra/extensions/sqlspec/_driver/base.py::BaseSyncDriver
    title: "SQLSpec base sync and async database drivers"
  - id: py-response
    resource: repo:src/rs/vertebra-py/src/response.rs::Response
    title: "PyO3 Response type and buffer extraction"
  - id: duckdb-exec
    resource: repo:src/rs/vertebra-duckdb/src/exec.rs::query_rows_on_conn
    title: "DuckDB statement preparation and execution"
  - id: sqlite-client
    resource: repo:src/rs/vertebra-sqlite/src/client.rs::AsyncSQLiteClient
    title: "SQLite sync and async native driver clients"
  - id: core-py-async
    resource: repo:src/rs/vertebra-core/src/py_async.rs::CompletionDrainer
    title: "Shared Rust-to-Python async completion bridge"
  - id: storage-store
    resource: repo:src/py/vertebra/storage/_store.py::_BaseObjectStore
    title: "Local and cloud object storage wrapper"
  - id: storage-engine
    resource: repo:src/rs/vertebra-storage/src/store/engine.rs::ObjectStoreEngine
    title: "Rust object storage runtime and backend engine"
  - id: core-bridge
    resource: repo:src/rs/vertebra-core/src/bridge.rs::BatchWriter
    title: "In-process BatchBridge and unused slab BatchWriter"
  - id: sql-queues
    resource: repo:src/py/vertebra/db/adapters/sqlite/queue.py::SyncSQLiteQueueStore
    title: "Database-backed SQL queue store implementation"
  - id: framework-app
    resource: repo:src/py/vertebra/framework/_app.py::Vertebra
    title: "Core Vertebra application monolith"
  - id: http-hmr
    resource: repo:src/rs/vertebra-http/src/hmr.rs::HmrState
    title: "Rust ingress HMR WebSocket and signal endpoints"
  - id: dev-middleware
    resource: repo:src/py/vertebra/framework/dev.py::DevMiddleware
    title: "Dev middleware script injection and legacy WebSocket endpoint"
  - id: import-map
    resource: repo:src/py/vertebra/build/_import_map.py::ImportMapGenerator
    title: "Import map generation and wheel-bundled client sync"
  - id: ts-index
    resource: repo:src/ts/vertebra-client/src/index.ts
    title: "TypeScript @vertebra/client root barrel exports"
  - id: ts-tsup
    resource: repo:src/ts/vertebra-client/tsup.config.ts
    title: "TypeScript client build and minification configuration"
  - id: review-validator
    resource: repo:tools/scripts/review_setup/validator.py::ReviewSetupValidator
    title: "OKF bundle and review-setup structural validator"
  - id: changelog
    resource: repo:docs/changelog/index.md
    title: "Public release changelog"
---

# Vertebra Clean-Break Overhaul

<!-- truth: start -->
- This specification governs a single consolidated clean-break PR on `main` after PR stack `#338` merged, closing all 19 open issues (`#339` through `#356`, plus `#359`).
- Breaking changes are approved across wire layouts, dead shims, module paths, and serializer defaults. Every product feature stays intact, including all 18 `@vertebra/client/src/index.ts` root exports[^ts-index] and wired TLS XFCC/DER and WebSocket mount fields[^http-tls][^http-server].
- `ch01` delivers Wire Protocol v2 (24-byte SHM response frame, 64-byte `TransportNode`, two PyO3 submit functions) and PyO3 `matchit` `Router` replacing `server/_route_matcher.py`[^ring-pair][^transport-node][^http-routing]. It also lands Litestar path normalization, parameterized mounts, flattened mounted routes, unified discovery, and WebSocket bridge fixes[^py-ws-bridge].
- `ch02` bumps `msgspec>=0.23.0`, unifies thread-local serializer pools, and cuts buffer copies[^serializers-json]. It rebuilds `msgspec_bridge.rs` with L1/L2 caches and `ColumnPermutationPlan` hydration, and flips `BaseStruct`/`FrozenBaseStruct` to `gc=True` with an explicit `gc=False` audit[^msgspec-bridge][^typing-structs].
- `ch03` delivers direct DB-to-HTTP SQLSpec serialization (`execute(..., return_format='json_bytes'|'msgpack_bytes')` returning zero-copy `RawJsonResponse`/`RawMsgPackResponse`) plus `json_decode_mode='raw'`[^sqlspec-driver][^py-response]. It also makes `SQLSpecPlugin` route-scoped and lock-free on `DIContext` and removes driver copy overhead[^sqlspec-plugin].
- `ch04` folds in measured performance headroom across DuckDB `prepare_cached`, SQLite metadata caches, 2-hop async driver hand-offs, and local storage root caching[^perf-research][^alloc-research][^duckdb-exec][^sqlite-client]. It also adds HTTP ingress vectored writes, compressor reuse, Python dispatch fast paths, and benchmark parity.
- `ch05` deletes dead Rust, Python, and build code including the unused 17 MiB startup `BatchWriter` allocation and consolidates 6,674 LOC of duplicated SQL queue stores into `db/driver/_sql_queue.py` plus unified KV stores[^core-bridge][^sql-queues].
- `ch06` splits Python and Rust monoliths into cohesive packages and `tests.rs` submodules following Vertebra layout rules with zero inline Python `#` comments[^framework-app][^py-responses].
- `ch07` fixes all five dev HMR defects on Rust `hmr.rs`, repairs import-map subpath resolution, and modernizes `@vertebra/client` while keeping all 18 root exports[^http-hmr][^dev-middleware][^import-map][^ts-tsup].
- `ch08` removes `from __future__ import annotations` repo-wide (`#355`), adds `.agents/bundles/specs/index.md` link checks to `make review-check`, curates OKF v0.3 knowledge chapters and four ADRs, updates `docs/changelog/index.md`, and runs full release and free-threaded verification[^review-validator][^changelog].
<!-- truth: end -->

## 1. Specification, Context & Provenance

Vertebra serves Python web applications and database workloads over a Rust HTTP ingress, shared-memory and in-process IPC transports, 17 PyO3 extensions, and the `@vertebra/client` TypeScript SDK. Following PR stack `#338` (which landed Litestar-compatible mounted Vertebra app execution, native WebSocket routes, and media-type rules in `ac9f8e6`), 19 follow-up issues (`#339`–`#356`, `#359`), two primary-source performance audits[^perf-research][^alloc-research], and an architectural review surfaced four structural bottlenecks. `ch02` and `ch01` resolve the first and the serializer half of the second on `feat/clean-break-overhaul`; the rest stand on HEAD:

1. **Transport and routing layers (delivered by `ch01`)**: SHM responses use one 24-byte `VRE2` frame that keeps flags on small frames (`#359`)[^ring-pair], and `TransportNode` carries custom HTTP method bytes (`#346`)[^transport-node]. Python resolves routes through the PyO3 `matchit` `Router`[^http-routing], and discovery runs through `WellKnownDiscoveryCache` without `WeakSet`/`ContextVar` hooks in `_app.py` (`#347`, `#348`)[^framework-app][^http-discovery]. Two open tasks finish the chapter: `ch01:t20` removes a stale test import, and `ch01:t21` limits mount flattening to prefixes no parent route can reach.
2. **Serialization and DB-to-HTTP copies (serializers delivered by `ch02`; data plane open)**: `msgspec>=0.23.0`, the unified thread-local serializer pool, and the L1/L2 `msgspec_bridge.rs` caches are on HEAD (`#339`–`#345`)[^msgspec-bridge][^serializers-json]. Database results still decode into Python dicts or tuples only to re-encode for HTTP responses, and `SQLSpecPlugin` holds an app-global `before_send` hook and `self._lock` on non-DB routes[^sqlspec-plugin][^sqlspec-driver].
3. **Measured runtime headroom and dead allocations**: Primary-source audits measured 40% to 66% latency cuts on DuckDB statement reuse, local storage root resolution, compression backend caching, and query parsing[^perf-research][^alloc-research]. Blocking async drivers pay four thread hand-offs[^sqlite-client][^core-py-async], startup preallocates ~17 MiB for unused `BatchWriter` slabs[^core-bridge], and SQL queues duplicate 6,674 LOC across four adapters[^sql-queues].
4. **Monolith drift, broken dev HMR, and annotation debt**: Fifteen Python files exceed 1,500 LOC, and ten Rust files mix runtime code with large inline tests. Five dev HMR defects and broken import-map subpaths stall local iteration[^http-hmr][^dev-middleware][^import-map], while 1,144 tracked Python/stub files (including `_valkey.pyi`) still import future annotations (`#355`).

This specification consolidates all eight workstreams into one clean-break PR on `feat/clean-break-overhaul` branched from `ac9f8e6`. Breaking refinements are approved where they improve throughput, memory use, or readability. Two preservation rules stay fixed: every product feature remains working (including wired TLS XFCC/DER and WebSocket mount fields[^http-tls][^http-server]), and all 18 root exports in `src/ts/vertebra-client/src/index.ts` stay intact alongside subpath exports[^ts-index].

## 2. Requirements, Concrete Contracts & Architecture

### Functional & Performance Requirements

| ID | Scope | Requirement | Issues / Audits |
| --- | --- | --- | --- |
| R-01 | Wire Protocol v2 & Transport | Replace dual SHM response magics with one 24-byte response frame preserving flags on small frames; fix `BatchBridge` silent drop in `vertebra-py/src/transport.rs`; expand `TransportNode` to 64 bytes with custom HTTP method bytes; collapse 5 PyO3 submit functions into 2; drop dead `init_transport` sizing parameters and env vars[^ring-pair][^transport-node][^py-transport]. | `#346`, `#359` |
| R-02 | Native Routing, Discovery & Ingress Wiring | Expose Rust `matchit` `Router` via PyO3 and delete `server/_route_matcher.py`; implement Litestar path normalization (`//` and trailing `/` leaving `raw_path` untouched); support parameterized mount prefixes (`/tenants/{id:int}` into `scope["path_params"]`); flatten a mounted Vertebra app's routes into ingress `RouteTable` when no parent route, parent WebSocket route, or sibling mount can reach its prefix, keeping every other mount on its fallback mount entry; unify discovery routing with SHA-256 ETag, `DISCOVERY_HANDLER_ID` fallback, and SHM publish/withdraw updates removing `_app.py` `WeakSet`/`ContextVar` hooks; wire dormant TLS XFCC/DER parsers and WebSocket mount fields into ingress[^http-routing][^http-discovery][^http-tls][^http-server][^framework-app]. | `#347`, `#348`, `#349`, `#356` |
| R-03 | Native Response Dispatch & WS Bridge | Pass `raw_header` directly into Rust `drive_native_batch` and delete `_with_route_content_type`; wire `type_encoders` into `_encode_msgpack_body`; label unrenderable 500 errors with route `media_type`; register `TopicSubscription` and `GrpcResponseStream` in `_DIRECT_SUBMIT_TYPES`; fix `_asgi/_ws_bridge.py` owner-checked `_SESSION_OWNERS.pop` and `CancelledError`/`RuntimeError` in `_forward`[^py-responses][^py-ws-bridge]. | `#350`, `#351`, `#354` |
| R-04 | `msgspec >= 0.23.0` & Serializer Unification | Bump `msgspec>=0.23.0` in `pyproject.toml`; adopt `is_struct`/`is_struct_type`, `Encoder(decimal_format=...)`, `TypedDict` `convert(from_attributes=True)`, `msgspec.Raw` in `agent/core/jsonrpc.py`, `TypeForm`, and cached `numpy` handles; unify thread-local serializer pool keyed by `(enc_hook, decimal_format, uuid_format)`; add O(1) writable buffer export probes before `encode_into`; normalize dataclass queue keys; support zero-copy `Buffer \| str` in `JSONSerializer.decode` and `encode_lines`/`decode_lines`; cut envelope copies in `cache/_keys.py`, `extensions/broker/dbrpc.py`, and `wasm/__init__.py`; replace encode-decode roundtrips with `msgspec.to_builtins`, single-pass typed `decode_json`, cached FastAPI `CompiledRoute` `Decoder`, `msgspec.msgpack.Ext` in `alchemy/cache.py`, and batched OpenAPI `schema_components`[^serializers-json]. | `#339`, `#342`, `#343`, `#345` |
| R-05 | `msgspec_bridge.rs`, Vectorcall Hydration & GC Safety | Rebuild `msgspec_bridge.rs` with lock-free L1 thread-local direct-mapped cache, L2 16-shard `RwLock`, and capped LRU for un-weakrefable `GenericAlias`/`UnionType`/`Annotated`; unify `TypeDispatchEntry` eliminating gRPC `AttributeError` probes; freeze `CachedCallableBox`; match `PyErr_ExceptionMatches(PyExc_KeyError)`; fix `kw_len > 32` mapping hydration; guard `PyList` under free-threaded critical sections; add `request.decode_with`, `ColumnPermutationPlan` positional `PyObject_Vectorcall` Struct hydration, cached `__pydantic_validator__`, and zero-copy `decode_pydantic_from_buffer`; remove per-row tuple rebuilds in `sqlspec/_driver/base.py` and `django/orm.py`; flip `BaseStruct` and `FrozenBaseStruct` to `gc=True` and audit every explicit `gc=False` struct across the repo; cap `TypeCodecRegistry._cache` and lock shared module caches[^msgspec-bridge][^typing-structs]. | `#340`, `#341`, `#344` |
| R-06 | Route-Scoped `SQLSpecPlugin` & Direct DB-to-HTTP Serialization | Inspect compiled route DI graphs at freeze in `extensions/sqlspec/native.py`, attach per-request teardown only on DB routes, store active handles on `DIContext` with pre-bound sync/async commit/rollback callables, and remove app-global `before_send` and `self._lock`; add Rust `RawJsonResponse` and `RawMsgPackResponse` (PEP 3118 + `to_fastpath_tuple` + `_DIRECT_SUBMIT_TYPES`); add `execute(..., return_format='json_bytes'\|'msgpack_bytes')` on `BaseSyncDriver`/`BaseAsyncDriver` and native Rust clients (`vertebra-postgres`, `vertebra-sqlite`, `vertebra-duckdb`) backed by a shared `vertebra-db` serializer trait plus `ArrowCursor.to_json_buffer()`/`to_msgpack_buffer()`; add `json_decode_mode='raw'` returning `msgspec.Raw` and `select_raw_json_value()`; override `select`/`select_one`/`select_one_or_none` for vectorcall hydration plus Rust `fetch_structs` and `ArrowCursor.to_structs`[^sqlspec-plugin][^sqlspec-driver][^py-response]. | Direct Data Plane |
| R-07 | SQLSpec Driver, Proxy, DuckDB & Consumer Cleanups | Fix Postgres UUID cell construction (`python_values.rs`) to avoid per-UUID `PyDict`; add `execute_dml` on MySQL and MSSQL and direct Rust `execute_with_description`/`execute_dml` bindings on Postgres, Oracle, Spanner, and BigQuery SQLSpec drivers; replace `sqlspec.utils.serializers` imports with Vertebra codecs and centralize cached `StatementConfig`; cache `PyOnceLock` JSON bind encoders in `vertebra-sqlite/src/value.rs` and `vertebra-duckdb/src/values.rs`; stop DuckDB `:memory:` autoloading `parquet`/`httpfs` and delete the `httpfs_connection_caching` string-replace hack; eliminate triple copy in `src/py/vertebra/extensions/sqlspec/provider/arrow.py::_write_vtbarrow_cursor`, cache parsed URI/root in `src/py/vertebra/extensions/sqlspec/storage.py::ObjectStoreBackend._qualify`, cache `StoragePipeline`, switch `BrokerRPCResponse.rows` to positional sequences, fix double-encode in `_should_spill_select`, wire cached-statement + vectorcall on `ProxySyncDriver`/`ProxyAsyncDriver`; remove redundant JSON passes in `queues/_sql.py`, Postgres `change_stream.py`, `sqlspec/events.py`, `_adk/_exec.py`, and `framework/live.py`[^sqlspec-driver][^duckdb-exec][^alloc-research]. | Direct Data Plane, Perf Audit |
| R-08 | Measured Driver, Storage & Async Runtime Headroom | Implement DuckDB `Connection::prepare_cached` reuse with invalidation rules (multi-statement, whitespace, `ALTER`/`DROP`/`SET` schema, rollback, Arrow bulk load, row and byte limits, `statement_cache_size` config) and skip default-matching bootstrap `SET`s; add SQLite column-name cache with schema-version invalidation, presized row lists, O(1) `PlanLruCache`, and inline pid-lease helpers; collapse blocking async driver hand-offs from 4 to 2 via a shared `spawn_blocking` completion helper across SQLite, DuckDB, and Oracle; trim `CompletionDrainer` (single eventfd read, single cancelled check, cached attr name); cache local storage root once per store in `_resolve_local`, run local reads GIL-released on calling thread, use single native `memory://` put, and unify `ObjectStoreEngine` onto one Tokio runtime[^perf-research][^alloc-research][^duckdb-exec][^sqlite-client][^core-py-async][^storage-store][^storage-engine]. | Perf Audit |
| R-09 | HTTP Ingress, Python Dispatch & Benchmark Parity | Forward `poll_write_vectored` on `IdleTimeoutStream`; add thread-local zstd/gzip compressor reuse; run single-pass proxy header stripping; compute exact-size header and path-param buffers; ref-count access log capture; wake the SHM condition variable only when waiters are active; drop `TIER_BIT_SMALL`; reuse static zero-copy JSON headers and large immutable `bytes` bodies; skip ASCII UTF-8 re-checks; remove `Request.cached_headers`; ship Python dispatch fast paths (exact `dict`/`list` skip in `_responses.py`, split query parser, cached `CompressionMiddleware` backend, capped sync return memo, lazy middleware partials, direct ASGI send, internal `DIContext` fast constructor, native Rust `TestResponseSink` replacing `dispatch_batch` `submit=` seam, native Rust protocol hooks replacing pure-Python WSGI/ASGI stream-queue shims with `_mount_pipeline.py` kept as a thin orchestrator); fix `Makefile` `bench-check` baseline, add `vtb-h2c`/`vtb-h2-tls` targets, point Criterion router benchmark at `Router::resolve_method`, add `static_serving` to `make rs-bench`, and measure and lock release profile and free-threaded 3.14t/3.15t cache-line padding[^perf-research][^http-server][^http-tls][^ring-pair][^py-responses]. | Perf Audit |
| R-10 | Dead Code Deletion & Cross-Module Deduplication | Delete unused slab `BatchWriter`/`BufferPool`/`TransportArena`/`DataSlab` saving ~17 MiB startup RAM, duplicate `compress_response_body`, 7 dead `_vertebra` functions (`submit_results` and peers) with stub updates, test-only HTTP twins (moving tests to production functions), and unused `tokio-test` dev-dep and `[profile.ci]` while preserving TLS XFCC and WS-mount code wired in `ch01`; consolidate 6,674 LOC of SQL queue stores (`sqlite`, `spanner`, `oracle`, `postgres`) onto `db/driver/_sql_queue.py`; unify KV stores (`framework/stores.py`, `extensions/litestar/store.py` onto `cache/_backends.py`) and trim `extensions/litestar/queues/` wrappers onto `framework/queues/`; deduplicate SSRF IP guards, auth timestamp/token helpers, and SQLSpec ADK session/memory CRUD; delete dead Python helpers and shims after checking `src/rs` string lookups[^perf-research][^core-bridge][^sql-queues]. | Perf Audit, Clean-Break |
| R-11 | Python & Rust Monolith Decomposition | Split 15 Python monoliths into cohesive packages under strict layout rules (module docstring, grouped top-level imports, `__all__`, public symbols before private helpers, zero inline `#` comments, hoist `framework/email/ses.py` nested import) and split 10 Rust monoliths extracting inline `#[cfg(test)]` suites into `tests.rs` submodules[^framework-app][^py-responses][^py-transport][^storage-store]. | Clean-Break |
| R-12 | End-to-End Dev HMR & Import-Map Fix | Unify HMR on Rust `vertebra-http/src/hmr.rs` (`/__vertebra/hmr` + `/__vertebra/hmr/signal`) with periodic server keepalive pings; serve CSP-safe external `/__vertebra/hmr-boot.js` invoking `initHotReload()`; recalculate `content-length` on injected HTML; wire `vtb dev` watcher events; delete `framework/dev.py` broken `/__vertebra/ws`; fix `build/_import_map.py` subpath mapping so `@vertebra/client/react` maps to `/__vertebra/client/react/index.js` and `../chunk-*.js` resolves[^http-hmr][^dev-middleware][^import-map]. | Perf Audit, Clean-Break |
| R-13 | `@vertebra/client` SDK Overhaul | Preserve all 18 root barrel exports in `src/index.ts` alongside subpath exports; split `src/acp.ts` and `src/agent/a2ui.ts`; deduplicate abort, fetch, and JSON-RPC helpers across `webmcp.ts`, `agent/mcp.ts`, `csrf.ts`, and `agent/mcp_protocol.ts`; delete dead `computeBackoffDelay` re-export from `src/client/types.ts`; enable full syntax and identifier minification and omit bundled wheel sourcemaps in `tsup.config.ts`; add per-key `QueryCache.versionOf(key)`, copy-on-write A2UI pointer updates, plain `Injectable(...)(ClientService)`, Vue `shallowRef`, lazy WS import in `HttpClient.subscribe()`, stable React hook identities, Svelte `.data` identity emit, lazy `localStorage` read, and synchronous ACP path[^ts-index][^ts-tsup][^perf-research]. | Perf Audit, Clean-Break |
| R-14 | Annotation Cleanup, Stability Checks & Release Verification | Remove `from __future__ import annotations` from all Python files in `src/py/vertebra/`, `src/py/tests/`, `tools/`, and `src/py/vertebra/_valkey.pyi`, quoting only forward references and `TYPE_CHECKING`-only names; verify `#352` and `#353` tests pass without flakiness; add `.agents/bundles/specs/index.md` link-integrity check to `tools/scripts/review_setup/validator.py`; curate OKF v0.3 knowledge and 4 ADRs; update `docs/changelog/index.md`; pass `make check`, free-threaded 3.14t/3.15t tests, and release before/after benchmarks[^review-validator][^changelog]. | `#352`, `#353`, `#355` |

### Concrete Contracts & Architecture

1. **Wire Protocol v2 (`ch01`)**:
   - **SHM Response Frame (24 bytes fixed header)**: `[magic: u32 = 0x5652_4532 ("VRE2")][correlation_id: u64][status: u16][flags: u16][headers_len: u32][body_len: u32]` followed immediately by `headers_raw` and `body`. Both unary and streaming frames use one layout, keeping `flags` intact on small response ring entries (`#359`) and removing the legacy 20-byte `VRES` vs 22-byte `VRSF` split[^ring-pair]. Overflow frames retain `VROV` with the same `flags` field.
   - **`TransportNode` (64 bytes, `#[repr(C)]`)**: Extends the request descriptor to carry `custom_method_len: u8` (stored in the data slab after `peer_addr` when `method_tag == 255`) with explicit padding verified by a compile-time `size_of::<TransportNode>() == 64` assertion (`#346`)[^transport-node].
   - **PyO3 Submit Surface**: Collapse the five submission functions (`submit_results`, `submit_response`, `submit_response_raw`, `submit_batch_raw`, `submit_raw_response`) into two entry points: `submit_batch_raw` for unary batches and `submit_stream_frame` for streams. Fix `BatchBridge` so full queues propagate errors rather than silently dropping responses, and drop unused `init_transport` sizing args and env vars[^py-transport].
   - **Native Routing & Discovery**: Expose `Router` (wrapping `matchit::Router` + parameterized mount table + Litestar normalization of `//` and trailing `/` while keeping `raw_path` verbatim, `#349`, `#356`) via `vertebra._vertebra` and delete `src/py/vertebra/server/_route_matcher.py`[^http-routing]. Flatten a mounted Vertebra app's routes directly into the ingress `RouteTable` when its prefix is isolated (no route, WebSocket route, or sibling mount of the mounting app can reach it); every other mount keeps its fallback mount entry so parent routes keep precedence per method. Route discovery requests through `WellKnownDiscoveryCache` with SHA-256 ETag computation, `DISCOVERY_HANDLER_ID` worker fallback, and SHM publish/withdraw frames (`#347`, `#348`), deleting `_INSTANCES` and `_BUILDING_MOUNT_TARGET` from `_app.py`[^http-discovery][^framework-app].
   - **Ingress Security & WS Bridge**: Wire `extract_client_identity_from_der` and XFCC parsers from `vertebra-http/src/tls.rs` into the TLS/proxy request context and wire `WsConfig` mount fields from `vertebra-http/src/server.rs` into WebSocket upgrade enforcement[^http-tls][^http-server]. In `server/_asgi/_ws_bridge.py`, pop `_SESSION_OWNERS` only when the stored `(registry, loop)` matches `self` and handle `asyncio.CancelledError` and `RuntimeError` cleanly inside `_forward`[^py-ws-bridge].

2. **Serializer & C-API Bridge Contracts (`ch02`)**:
   - **Dependency Floor**: `pyproject.toml` sets `msgspec>=0.23.0` (`#345`).
   - **Pool & Codec Surface**: Thread-local encoder/decoder cache keyed by `(enc_hook, decimal_format, uuid_format)` with O(1) `PyObject_CheckBuffer` / writable `memoryview` probe before `encode_into`, `JSONSerializer.decode` accepting `Buffer | str`, `encode_lines`/`decode_lines`, and `msgspec.Raw` in `agent/core/jsonrpc.py` (`#339`, `#342`, `#343`)[^serializers-json].
   - **C-API Cache Hierarchy**: `msgspec_bridge.rs` replaces its four global `RwLock` maps with a lock-free thread-local L1 table backed by a 16-shard L2 `RwLock` weakref cache (`#340`)[^msgspec-bridge]. Un-weakrefable `GenericAlias`, `UnionType`, and `Annotated` targets use a 256-entry LRU cache. A unified `TypeDispatchEntry` records codec kind (`Msgspec`, `Pydantic`, `Protobuf`, `Generic`) so gRPC dispatch skips `AttributeError` probes. `CachedCallableBox` becomes `frozen`; `hydrate_rows_vectorcall` adds `ColumnPermutationPlan` positional calls (`#341`), handles `kw_len > 32`, matches `PyErr_ExceptionMatches(PyExc_KeyError)`, and guards `PyList` with free-threaded critical sections.
   - **Struct GC Default (`#344`)**: `BaseStruct` and `FrozenBaseStruct` in `src/py/vertebra/_typing.py` default to `gc=True` so user subclasses holding nested mutable containers cannot leak cycles[^typing-structs]. Every internal struct carrying explicit `gc=False` is audited and restricted to flat primitive or flat-tuple fields. `TypeCodecRegistry._cache` is capped and shared module caches use locks for free-threaded safety.

3. **Direct DB-to-HTTP SQLSpec Data Plane (`ch03`)**:
   - **Zero-Copy Response Buffers**: `RawJsonResponse` and `RawMsgPackResponse` are immutable PyO3 classes in `vertebra-py/src/response.rs` owning a Rust `Bytes` payload. Each exports a read-only PEP 3118 buffer (`__buffer__`), provides `to_fastpath_tuple(status, headers)`, and registers in `_DIRECT_SUBMIT_TYPES` so worker dispatch submits without copying into Python `bytes`[^py-response][^py-responses].
   - **Direct Wire Encoding**: A shared `RowWireEncoder` trait in `vertebra-db` streams native database columns directly into a `Vec<u8>` JSON or MessagePack buffer inside `py.detach(|| ...)`, implemented in `vertebra-postgres`, `vertebra-sqlite`, and `vertebra-duckdb` plus `ArrowCursor.to_json_buffer()` and `ArrowCursor.to_msgpack_buffer()`. `BaseSyncDriver.execute(..., return_format="json_bytes" | "msgpack_bytes")` and `BaseAsyncDriver.execute(...)` return `RawJsonResponse` or `RawMsgPackResponse` directly[^sqlspec-driver]. `json_decode_mode="raw"` returns `msgspec.Raw` verbatim for JSON, JSONB, `row_to_json`, and `json_agg` columns, paired with `select_raw_json_value()`.
   - **Route-Scoped Lock-Free `SQLSpecPlugin`**: At app freeze, `SQLSpecPlugin` inspects each compiled route's resolved DI dependency graph. Routes that do not request a SQLSpec session or connection incur zero plugin hooks and zero locks. DB routes receive a pre-bound teardown callback storing active session handles directly on `DIContext` with pre-bound sync or async commit/rollback callables, removing app-global `before_send` and `self._lock`[^sqlspec-plugin].

4. **Performance Headroom & Clean-Break Removals (`ch04`, `ch05`, `ch06`)**:
   - **DuckDB Statement Cache**: `Connection::prepare_cached` in `vertebra-duckdb/src/exec.rs` reuses prepared statements with bypass and invalidation on multi-statement SQL, whitespace boundaries, DDL (`ALTER`/`DROP`/`SET` schema), rollback, and Arrow bulk load[^duckdb-exec]. Cache capacity respects `statement_cache_size` plus row and byte limits, and `:memory:` connections skip `parquet`/`httpfs` autoload[^alloc-research].
   - **2-Hop Async Blocking Drivers**: A shared `spawn_blocking_completion` helper in `vertebra-core/src/py_async.rs` pushes completions directly from the blocking thread into `CompletionDrainer`[^core-py-async]. That cuts thread hand-offs from four to two across SQLite, DuckDB, and Oracle while preserving panic mapping and cancellation[^sqlite-client].
   - **Approved Breaking-Surface Register**:

| Surface | Previous Contract | New Clean-Break Contract | Owning Chapter |
| --- | --- | --- | --- |
| SHM response wire header | 20-byte `VRES` (no flags) + 22-byte `VRSF` | Unified 24-byte `VRE2` header with `flags: u16` | `ch01` |
| `TransportNode` layout | 60/64-byte struct without custom method bytes | 64-byte `#[repr(C)]` with `custom_method_len: u8` | `ch01` |
| `vertebra._vertebra` submit fns | 5 submit functions + `init_transport` sizing args | 2 submit functions (`submit_batch_raw`, `submit_stream_frame`) | `ch01`, `ch05` |
| Python route matcher | `vertebra.server._route_matcher.RouteMatcher` | Deleted; Rust `matchit` `Router` via PyO3 | `ch01` |
| `BaseStruct` / `FrozenBaseStruct` | `gc=False` by default | `gc=True` by default; `gc=False` only on audited acyclic structs | `ch02` |
| `msgspec` dependency floor | `msgspec>=0.18` | `msgspec>=0.23.0` | `ch02` |
| `SQLSpecPlugin` session lifecycle | App-global `before_send` + `self._lock` | Route-scoped freeze-time DI teardown on `DIContext` | `ch03` |
| `DuckDB` defaults | Auto-loads `parquet`/`httpfs` + `httpfs_connection_caching` string replace | Clean `:memory:` defaults; string-replace hack deleted | `ch03` |
| `Request.cached_headers` & `dispatch_batch(submit=...)` | Cached header property + Python test seam | Removed; native `TestResponseSink` in Rust | `ch04` |
| Unused slab `BatchWriter` & dead helpers | Preallocates ~17 MiB + 9 dead Python shims | Deleted; zero compat aliases (`PY-07`) | `ch05` |
| SQL queue stores & KV stores | 4 separate SQL queue modules; 3 KV store modules | Shared `db/driver/_sql_queue.py`; unified `cache/_backends.py` | `ch05` |
| Internal monolith modules | Single `_app.py`, `worker.py`, `_responses.py`, etc. | Package submodules; public `vertebra.*` exports preserved | `ch06` |
| Dev HMR WebSocket | Python `DevMiddleware` `/__vertebra/ws` | Rust `hmr.rs` `/__vertebra/hmr` + external `/__vertebra/hmr-boot.js` | `ch07` |
| `@vertebra/client` `src/client/types.ts` | Duplicate `computeBackoffDelay` re-export; unminified wheel assets + sourcemaps | Dead re-export removed; minified ESM without wheel sourcemaps; all 18 root exports in `src/index.ts` preserved | `ch07` |
| Future annotations | `from __future__ import annotations` in 1,144 tracked files (including `_valkey.pyi`) | Removed repo-wide; forward refs quoted explicitly | `ch08` |

### Alternatives Considered

#### Crossroad 1: Wire Protocol & Native Routing Convergence (`ch01`)

| Interface Shape | Module Depth | Locality of Change | Adapter Count | Decision |
| --- | --- | --- | --- | --- |
| **A. Unified 24-byte `VRE2` frame + 64-byte `TransportNode` + PyO3 `matchit` `Router` + flattened `RouteTable`** (`repo:src/rs/vertebra-core/src/transport/ring_pair.rs::ResponseFrameView`, `repo:src/rs/vertebra-core/src/router.rs::Router`) | High: single wire parser, single routing engine across ingress and test client, two PyO3 submit functions | High: wire codec and routing stay in `vertebra-core`, bindings in `vertebra-py`, Python `_route_matcher.py` deleted | 1 (PyO3 `Router` + `submit_batch_raw`/`submit_stream_frame`) | **Selected** |
| **B. Keep dual `VRES`/`VRSF` magics + patch the Python route matcher for Litestar rules** (`repo:src/rs/vertebra-core/src/transport/ring_pair.rs::ResponseFrameView`) | Low: duplicates normalization, trailing-slash, and mount-prefix parsing in two languages | Low: every routing fix requires synchronized edits in Rust and Python | 3 (dual parsers, Python matcher, 5 PyO3 submit functions) | Rejected: leaves `#359` flag loss on small frames and keeps Rust/Python routing drift |
| **C. Separate per-mount IPC ring channel and control-plane router** (`repo:src/rs/vertebra-core/src/bridge.rs::BatchWriter`, `repo:src/rs/vertebra-core/src/router.rs::RouteTable`) | Medium: isolates mounts but multiplies ring buffers and discovery caches | Low: requires supervisor lifecycle changes across `RingFactory`, `worker.py`, and `discovery.rs` | 4+ (per-mount rings, control channel, mount dispatcher, discovery relay) | Rejected: increases RSS per mount and adds IPC hops |

#### Crossroad 2: Direct DB-to-HTTP Data Plane & `SQLSpecPlugin` (`ch03`)

| Interface Shape | Module Depth | Locality of Change | Adapter Count | Decision |
| --- | --- | --- | --- | --- |
| **A. Shared `vertebra-db` `RowWireEncoder` trait + Rust `RawJsonResponse`/`RawMsgPackResponse` + route-scoped freeze-time `SQLSpecPlugin` on `DIContext`** (`repo:src/rs/vertebra-db/src/lib.rs`, `repo:src/rs/vertebra-py/src/response.rs::Response`, `repo:src/py/vertebra/extensions/sqlspec/native.py::SQLSpecPlugin`) | High: streams wire rows directly to HTTP buffers with `py.detach` and attaches teardown only to DB routes | High: common JSON/MsgPack formatting in `vertebra-db`, thin driver bindings, zero impact on non-DB HTTP routes | 2 (`RowWireEncoder` trait + `Raw*Response` direct-submit pair) | **Selected** |
| **B. Python-side `msgspec.json.encode` on driver tuple rows + app-global `before_send` lock** (`repo:src/py/vertebra/extensions/sqlspec/_driver/base.py::BaseSyncDriver`, `repo:src/py/vertebra/extensions/sqlspec/native.py::SQLSpecPlugin`) | Low: forces intermediate Python object allocation per cell and locks every HTTP request | Medium: Python-only edits but leaves GIL contention and double-copy intact | 3 (driver decode, Python encode, global `before_send` registry) | Rejected: misses the primary DB-to-HTTP throughput gain and penalizes non-DB routes |
| **C. Engine-specific response classes per driver without a shared `vertebra-db` trait** (`repo:src/rs/vertebra-postgres/src/python_values.rs`, `repo:src/rs/vertebra-sqlite/src/client.rs::AsyncSQLiteClient`, `repo:src/rs/vertebra-duckdb/src/exec.rs::query_rows_on_conn`) | Low: duplicates JSON/MsgPack escaping and PEP 3118 buffer boilerplate across driver crates | Low: every escaping fix or header format change edits 4+ crates | 4+ (one response type and serializer per engine crate) | Rejected: violates wheel isolation (`ADR-004`) and duplicates serializer code |

#### Crossroad 3: Deduplication & Monolith Decomposition (`ch05`, `ch06`)

| Interface Shape | Module Depth | Locality of Change | Adapter Count | Decision |
| --- | --- | --- | --- | --- |
| **A. Clean-break package submodules + shared `db/driver/_sql_queue.py` dialect base + unified `cache/_backends.py`** (`repo:src/py/vertebra/framework/_app.py::Vertebra`, `repo:src/py/vertebra/db/adapters/sqlite/queue.py::SyncSQLiteQueueStore`) | High: single queue state machine parameterized by SQL dialect and focused <500-LOC domain modules | High: dialect bug fixes land once; private modules follow uniform package boundaries | 1 (shared dialect base + thin per-engine SQL template adapters) | **Selected** |
| **B. In-place pruning without package splits** (`repo:src/py/vertebra/framework/_app.py::Vertebra`, `repo:src/py/vertebra/server/worker.py`) | Low: leaves 1,500–2,500 LOC monoliths mixing unrelated concerns | Medium: avoids file moves but keeps high merge contention and cognitive load | 4 (duplicated SQL queues and KV stores remain) | Rejected: fails maintainability and deduplication goals |
| **C. Package splits plus compatibility shim modules re-exporting old internal paths** (`repo:src/py/vertebra/framework/email/base.py`, `repo:src/py/vertebra/framework/queues/memory.py`) | Low: keeps dead alias modules that confuse imports and violate `PY-07` | Low: doubles import surface to maintain and type-check | 2x (new packages plus legacy shim files) | Rejected: violates `PY-07` clean-break rules in `product-guidelines.md` |

### Non-Goals

- **No per-extension Rust `#[global_allocator]`**: Primary-source measurements established `vertebra-server` already uses `mimalloc` while per-extension overrides yield 0% on point queries, at most ~10% on allocation-heavy async results, and 1.7x–2.3x peak RSS; DuckDB C++ allocations stay on libc `malloc` regardless[^alloc-research].
- **No bundled DuckDB jemalloc via `bundled-cmake`**: `libduckdb-sys` `1.20001.0` marks `bundled-cmake` experimental and omits CMake/jemalloc sources from crates.io; statement reuse closes the comparator gap without changing allocators[^alloc-research].
- **No removal of shipped user-facing features or `@vertebra/client` root barrel exports**: All 18 root exports in `src/ts/vertebra-client/src/index.ts` stay available[^ts-index]. Dormant TLS XFCC/DER and WebSocket mount fields are wired into ingress rather than deleted[^http-tls][^http-server].
- **No backward-compatibility alias modules or `X = Y` shims**: Clean-break domain naming (`PY-07`) applies across every renamed or relocated internal symbol.

### Failure Modes

- **Wire magic or struct size mismatch across Rust crates and workers**: A partial update between `vertebra-core`, `vertebra-http`, and `vertebra-py` would corrupt SHM ring reads. Mitigated by compile-time `size_of::<TransportNode>() == 64` assertions, `VRE2` magic rejection tests, and full `make dev` + `make rs-test` runs in `ch01`.
- **Flattened mount routes outranking parent routes**: Flattened child routes share one `matchit` tree per method with parent routes, so a child catch-all beside a parent parameter route aborts startup with `Conflict`, and a flattened static child route outranks a parent parameter route. Mitigated by flattening only mounts whose prefix no parent route, parent WebSocket route, or sibling mount can reach, and serving every other mount through its fallback mount entry (`ch01:t21`).
- **Stale prepared statements in DuckDB or column names in SQLite**: Schema changes (`ALTER`/`DROP`/`SET` schema), multi-statement batches, or rollbacks could serve wrong columns or types. Mitigated by explicit invalidation hooks, schema-version checks (`PRAGMA schema_version` / statement-kind guards), and adversarial DDL/rollback tests in `ch04`.
- **Free-threaded 3.14t/3.15t data races or reference leaks**: Unsynchronized module caches, `PyList` mutations without critical sections, or `gc=False` structs containing cyclic references could crash or leak under `Py_GIL_DISABLED`. Mitigated by L1 thread-local / L2 sharded caches, PyO3 critical sections, `gc=True` default flip, and explicit 3.14t/3.15t concurrent stress tests in `ch02`, `ch04`, and `ch08`.
- **Rust-to-Python string attribute lookup breakage during dead-code removal or monolith splits**: Deleting or renaming a Python helper referenced by `src/rs/**/*.rs` via `getattr` or `py.import` would fail only at runtime. Mitigated by auditing all `src/rs` string lookups before removing any Python helper in `ch05` and keeping public package re-exports tested via `make stubtest` and `make py-test` in `ch06`.
- **CSP violations or truncated HTML under dev HMR**: Inline `<script>` tags break strict CSP headers and unadjusted `content-length` truncates injected pages. Mitigated by serving external `/__vertebra/hmr-boot.js`, recalculating `content-length` (or stripping it on streamed HTML), and adding end-to-end HMR WebSocket + import-map tests in `ch07`.
- **Runtime `NameError` after removing `from __future__ import annotations`**: Unquoted forward references or `TYPE_CHECKING`-only names evaluated at class/function definition time fail on import. Mitigated by quoting only genuine forward and `TYPE_CHECKING` references and verifying every module via `ruff`, `mypy --strict`, `pyright`, 17-extension `mypy.stubtest`, and full `pytest` in `ch08`.

## 3. Documentation & OKF Knowledge Plan

`ch08` updates repository documentation and OKF v0.3 knowledge chapters after `ch01`–`ch07` land so published knowledge reflects verified code rather than prospective design:

1. **New Architectural Decision Records (`.agents/bundles/knowledge/decisions/`)**:
   - `adr-008-wire-protocol-v2.md` — Unified 24-byte `VRE2` SHM frame, 64-byte `TransportNode` custom method layout, and 2-function PyO3 submit surface.
   - `adr-009-flattened-native-routing.md` — PyO3-exposed Rust `matchit` `Router`, flattened routes for isolated mounted Vertebra apps with fallback mount entries for the rest, Litestar path normalization, and unified discovery routing.
   - `adr-010-direct-db-to-http-data-plane.md` — Shared `vertebra-db` `RowWireEncoder` trait, `RawJsonResponse`/`RawMsgPackResponse`, `return_format`, and `json_decode_mode="raw"`.
   - `adr-011-route-scoped-sqlspec-plugin.md` — Freeze-time DI graph inspection attaching per-request teardown directly to `DIContext` without app-global hooks or locks.
   - Update `.agents/bundles/knowledge/decisions/index.md` and `.agents/bundles/index.md` with relative links to ADR-008 through ADR-011.
2. **OKF Knowledge Chapter Updates (`.agents/bundles/knowledge/` & `product/`)**:
   - `product/product-guidelines.md` and `knowledge/patterns/python/module-and-class-layout.md`: update `BaseStruct`/`FrozenBaseStruct` `gc=True` default, explicit `gc=False` audit rule, removal of `from __future__ import annotations`, and new package module paths.
   - `product/tech-stack.md`: update `msgspec>=0.23.0` floor, release profile lock, removal of `[profile.ci]` and `tokio-test`, and minified `@vertebra/client` wheel bundle settings.
   - `knowledge/architecture/ipc/ring-buffers-and-shm.md` and `tiered-rings-and-batch-bridge.md`: document Wire Protocol v2 (`VRE2`), 64-byte `TransportNode`, `TIER_BIT_SMALL` removal, and `BatchWriter` removal.
   - `knowledge/architecture/http/ingress-and-routing.md` and `protocol-and-offload-modules.md`: document flattened mounted routes, PyO3 `Router`, unified discovery SHA-256 ETag / `DISCOVERY_HANDLER_ID`, wired TLS XFCC/DER and WebSocket mounts, and `IdleTimeoutStream` vectored writes.
   - `knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md`: document 2-function submit surface, `RawJsonResponse`/`RawMsgPackResponse`, L1/L2/LRU `msgspec_bridge.rs`, `TestResponseSink`, and 2-hop async driver completion bridge.
   - `knowledge/architecture/frontend/bundler-hmr-and-ssr.md` and `knowledge/patterns/typescript/client-and-adapter-subpaths.md`: document unified Rust `hmr.rs` + `/__vertebra/hmr-boot.js`, fixed import-map subpaths, minified wheel assets, and `@vertebra/client` optimizations while keeping all 18 root exports.
   - `knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md`, `sqlspec-limitations.md`, `knowledge/domains/data/database-drivers-and-dialers.md`, and `knowledge/domains/storage/object-storage.md`: document direct DB-to-HTTP `return_format`, `json_decode_mode="raw"`, route-scoped `SQLSpecPlugin`, DuckDB `prepare_cached`, SQLite metadata cache, shared `_sql_queue.py`, and single-runtime `ObjectStoreEngine`.
   - `knowledge/testing/benchmarks-and-free-threaded.md` and `knowledge/workflow.md`: document `bench-check` baseline fix, `vtb-h2c`/`vtb-h2-tls` targets, `static_serving` in `make rs-bench`, and `.agents/bundles/specs/index.md` link-integrity check in `tools/scripts/review_setup/validator.py`[^review-validator].
3. **Public Changelog**: Update `docs/changelog/index.md` with breaking changes, performance improvements, and closed issue references (`#339`–`#356`, `#359`)[^changelog].

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Issues / Audits | Owning Chapter | Primary Verification Strategy | Canonical Test Targets |
| --- | --- | --- | --- | --- |
| R-01 (Wire Protocol v2 & Transport) | `#346`, `#359` | `ch01-wire-routing-discovery` | `behavior_tdd` | `cargo test -p vertebra-core`, `cargo test -p vertebra-py`, `src/py/tests/unit/server/test_dispatch.py` |
| R-02 (Native Routing, Discovery & Ingress Wiring) | `#347`, `#348`, `#349`, `#356` | `ch01-wire-routing-discovery` | `behavior_tdd` | `cargo test -p vertebra-core -p vertebra-http`, `src/py/tests/unit/server/test_vertebra_mount.py`, `src/py/tests/unit/server/test_discovery_documents.py`, `src/py/tests/integration/server/test_server_nested_vertebra.py` |
| R-03 (Native Response Dispatch & WS Bridge) | `#350`, `#351`, `#354` | `ch01-wire-routing-discovery` | `regression_tdd` | `src/py/tests/unit/framework/test_response_content_type.py`, `src/py/tests/unit/server/test_websocket_asgi.py` |
| R-04 (`msgspec>=0.23.0` & Serializers) | `#339`, `#342`, `#343`, `#345` | `ch02-serializers-bridge-caches` | `behavior_tdd` | `src/py/tests/unit/utils/test_serializers.py`, `src/py/tests/unit/extensions/fastapi/`, `src/py/tests/unit/extensions/alchemy/` |
| R-05 (`msgspec_bridge.rs`, Vectorcall & GC Safety) | `#340`, `#341`, `#344` | `ch02-serializers-bridge-caches` | `regression_tdd` | `cargo test -p vertebra-py`, `src/py/tests/unit/server/test_zero_copy_buffer.py`, `src/py/tests/unit/test_typing.py`, `src/py/tests/unit/extensions/django/` |
| R-06 (Route-Scoped `SQLSpecPlugin` & Direct DB-to-HTTP) | Direct Data Plane | `ch03-sqlspec-data-plane` | `behavior_tdd` | `cargo test -p vertebra-db -p vertebra-postgres -p vertebra-sqlite -p vertebra-duckdb`, `src/py/tests/unit/extensions/sqlspec/` |
| R-07 (SQLSpec Driver, Proxy, DuckDB & Consumer Cleanups) | Direct Data Plane, Perf Audit | `ch03-sqlspec-data-plane` | `regression_tdd` | `make sqlite-test`, `make duckdb-test`, `make mysql-test`, `make mssql-test`, `src/py/tests/unit/framework/test_queues*.py` |
| R-08 (Measured Driver, Storage & Async Runtime Headroom) | Perf Audit | `ch04-runtime-drivers-ingress-perf` | `behavior_tdd` | `make duckdb-test`, `make sqlite-test`, `make oracle-test`, `cargo test -p vertebra-storage -p vertebra-core`, `src/py/tests/unit/storage/` |
| R-09 (HTTP Ingress, Python Dispatch & Benchmark Parity) | Perf Audit | `ch04-runtime-drivers-ingress-perf` | `integration_acceptance` | `cargo test -p vertebra-http -p vertebra-py`, `src/py/tests/unit/server/`, `make rs-bench`, `make bench-micro` |
| R-10 (Dead Code Deletion & Cross-Module Deduplication) | Perf Audit, Clean-Break | `ch05-dead-code-and-dedup` | `characterization` | `cargo test --workspace`, `src/py/tests/unit/db/`, `src/py/tests/unit/cache/`, `src/py/tests/unit/framework/auth/`, `make stubtest` |
| R-11 (Python & Rust Monolith Decomposition) | Clean-Break | `ch06-monolith-rewrites` | `characterization` | `make lint-all`, `make rs-test`, `make py-test` |
| R-12 (End-to-End Dev HMR & Import-Map Fix) | Perf Audit, Clean-Break | `ch07-frontend-hmr-and-ts-sdk` | `regression_tdd` | `cargo test -p vertebra-http`, `src/py/tests/unit/framework/test_dev_middleware.py`, `src/py/tests/unit/build/test_import_map.py` |
| R-13 (`@vertebra/client` SDK Overhaul) | Perf Audit, Clean-Break | `ch07-frontend-hmr-and-ts-sdk` | `behavior_tdd` | `make lint-ts`, `make ts-test`, `make ts-build` |
| R-14 (Annotations, `#352`/`#353`, OKF Docs & Release Verification) | `#352`, `#353`, `#355` | `ch08-annotations-docs-verification` | `static_validation` | `make review-check`, `make check`, `make docs`, `make bench-ft`, `make bench` |

## 5. Implementation Plan

Work is partitioned into eight cohesive chapters coordinated through [the chapter catalog](chapters/index.md). Each chapter planner authors `chapters/<ch_id>/spec.md` and per-task worksheets under `chapters/<ch_id>/tasks/tNN-<slug>.md` sized for one worker run (`<= 300` LOC where module boundaries allow), with separate `files:` and `tests:` write sets across independent tasks and narrow `path:start-end` or `path::Symbol` `read_set` entries.

### Chapter Execution Checklist

- [~] ch02-serializers-bridge-caches — `msgspec>=0.23.0`, Unified Serializer Pool, L1/L2 `msgspec_bridge.rs`, Vectorcall Hydration & Struct GC Safety (chapters/ch02-serializers-bridge-caches/spec.md)
- [~] ch01-wire-routing-discovery — Wire Protocol v2, PyO3 `matchit` Router, Discovery, Ingress TLS/WS Wiring & WS Bridge (chapters/ch01-wire-routing-discovery/spec.md)
- [~] ch03-sqlspec-data-plane — Route-Scoped Lock-Free `SQLSpecPlugin`, Direct DB-to-HTTP `RawJsonResponse`/`RawMsgPackResponse` & Driver/Pipeline Cleanups (chapters/ch03-sqlspec-data-plane/spec.md)
- [ ] ch04-runtime-drivers-ingress-perf — DuckDB `prepare_cached`, SQLite Caches, 2-Hop Async Drivers, Storage & Ingress Fast Paths, Benchmark Parity (chapters/ch04-runtime-drivers-ingress-perf/spec.md)
- [ ] ch05-dead-code-and-dedup — 17 MiB `BatchWriter` & Dead Code Removal, 6,674 LOC SQL Queue Consolidation, KV Store & Helper Dedup (chapters/ch05-dead-code-and-dedup/spec.md)
- [ ] ch07-frontend-hmr-and-ts-sdk — Unified Rust Dev HMR, Import-Map Subpath Fix & `@vertebra/client` Clean-Break Overhaul (chapters/ch07-frontend-hmr-and-ts-sdk/spec.md)
- [~] ch06-monolith-rewrites — Cohesive Python Package Splits, Rust Module Splits & `tests.rs` Extraction (chapters/ch06-monolith-rewrites/spec.md)
- [ ] ch08-annotations-docs-verification — Repo-Wide Future-Annotations Removal (`#355`), `#352`/`#353` Stability, OKF Knowledge/ADRs, Changelog & Full Release Check (chapters/ch08-annotations-docs-verification/spec.md)

### Execution Order

Chapters execute strictly sequentially (one chapter at a time, with parallel separate-file tasks inside each chapter) so shared `.venv` extension rebuilds, `Cargo.lock`, and `vertebra-http` edits never collide:

1. **Step 1**: `ch02-serializers-bridge-caches` lands `msgspec>=0.23.0`, the unified thread-local serializer pool, lock-free L1/L2 `msgspec_bridge.rs`, `ColumnPermutationPlan` vectorcall hydration, and `gc=True` struct safety first.
2. **Step 2**: `ch01-wire-routing-discovery` runs after `ch02-serializers-bridge-caches`, routing MsgPack `type_encoders` through `ch02`'s unified pool and building on settled `ResponseContentType` (`gc=True`) and `msgspec_bridge` seams. Its last two tasks, `ch01:t20` and `ch01:t21`, edit separate files and run together.
3. **Step 3**: `ch03-sqlspec-data-plane` runs after `ch01` and `ch02` to ship route-scoped `SQLSpecPlugin`, direct DB-to-HTTP `RawJsonResponse`/`RawMsgPackResponse`, and native driver wire serialization.
4. **Step 4**: `ch04-runtime-drivers-ingress-perf` runs after `ch01` and `ch03` so DuckDB `prepare_cached`, SQLite `schema_epoch` caches, 2-hop async drivers, ingress vectored writes, and Python dispatch fast paths land on finalized wire and driver seams.
5. **Step 5**: `ch05-dead-code-and-dedup` runs after `ch01` and `ch04` so dead Rust/Python surfaces, ~17 MiB `BatchWriter` allocations, `Cargo.lock` removals, and 6,674 LOC of duplicated SQL queues are removed after all active callers settle.
6. **Step 6**: `ch07-frontend-hmr-and-ts-sdk` runs after `ch05` so `vertebra-http/src/hmr.rs`, `dev.py`, `_import_map.py`, and `@vertebra/client` execute cleanly without colliding with `.venv` rebuilds or `Cargo.lock` edits.
7. **Step 7**: `ch06-monolith-rewrites` runs after `ch05` and `ch07` so Python and Rust monoliths (and `test_orchestrator.py`) are split once in their final deduplicated form.
8. **Step 8**: `ch08-annotations-docs-verification` runs after `ch06` and `ch07` to strip `from __future__ import annotations` across the final module tree, verify `#352` and `#353`, curate OKF v0.3 docs and four ADRs, update `docs/changelog/index.md` and `CHANGELOG.md`, and run final full verification and benchmarks.

### Quiet Verification Commands

Run targeted checks once per completed chapter before moving to the next chapter, and run the full verification suite in `ch08`:

```bash
# Python targeted check (touched files and canonical tests)
uv run --no-sync ruff check <files> && uv run --no-sync ruff format --check <files>
uv run --no-sync mypy <files>
uv run --no-sync pytest <test_paths> -q --tb=short

# Rust targeted check (rebuild touched PyO3 extensions via make dev-ext EXT=<name> before pytest)
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p <crate> --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p <crate> -q

# TypeScript check (ch07)
make lint-ts && make ts-test && make ts-build

# Final consolidated verification (ch08)
make review-check
make check
make docs
make bench-ft
make bench
```

## 6. Current State & Remaining Plan Snapshot

- **Root Spec State**: `status: stable`, `state: active`, `plan_revision: 4`, verified against code commit `ea74084` on `feat/clean-break-overhaul`. Execution is paused.
- **On HEAD**: `ch02:t01`–`ch02:t26` (commit `8a0d5302`), `ch01:t01`–`ch01:t19` (commit `ea60b4a6`), and the Redoc CDN pin and `Session.clear()` ID rotation (commit `eae372aa`). Neither chapter has had an independent review.
- **Measured on `ea74084`**: `ruff`, `mypy`, `pyright`, `mypy.stubtest vertebra._vertebra`, `cargo fmt`, `cargo clippy`, and `cargo test` for `vertebra-core`, `vertebra-http`, and `vertebra-py` pass. The Python unit suite reports 19,336 passed, 36 failed, and one collection error; `test_mount_and_parent_routes_share_a_prefix` fails at server startup; `python -m tools.scripts.review_setup validate` reports one error.
- **Open Tasks That Clear Those Failures**: `ch02:t27` (MCP tool dependency bindings from resolved hints) and `ch02:t28` (A2A bridge test asserts the wire shape); `ch01:t20` (stale route matcher references), `ch01:t21` (flatten only isolated mounts), `ch01:t22` (unresolvable PEP 695 aliases), `ch01:t23` (ASGI `scope["path"]` as sent), `ch01:t24` (mounted-app requests from the path as sent), and `ch01:t25` (Django and WSGI fastpaths route on the path as sent).
- **Path Contract (`#356`)**: `Request.path` is normalized for native handlers; `Request.raw_path` is the bytes as sent; ASGI `scope["path"]`, WSGI `PATH_INFO`, and framework URL matching use the path as sent, so mounted and primary ASGI and WSGI apps keep their own trailing-slash rules.
- **Worksheet Refinement Against `ea74084`**: every `ch01` and `ch02` open worksheet is at `plan_revision: 4`. In `ch03`, `ch04`, `ch05`, and `ch07`, the worksheets marked `plan_revision: 4` are re-anchored to HEAD; the worksheets still at `plan_revision: 3` in those chapters, and all of `ch06` and `ch08`, keep anchors from `ac9f8e6` and need `/black_belt_studio:spec refine` before their chapter runs. A script comparison with HEAD finds stale line anchors or removed symbols in 128 of the 199 worksheets written at `ac9f8e6`.
- **Run Order**: `ch02:t27`–`ch02:t28`, `ch01:t20`–`ch01:t25`, the full Python unit suite, then `ch03` -> `ch04` -> `ch05` -> `ch07` -> `ch06` -> `ch08`, each after its remaining worksheets are refined. The spec then closes out, a range review covers `main..HEAD`, and one PR from `feat/clean-break-overhaul` closes `#339`–`#356` and `#359`.
- **Follow-Up Issues Outside This PR**: `#366`–`#370` (Pydantic v2, `attrs`, Django, and SQLAlchemy bridge and hydration work) and `#371`–`#375` (remaining Litestar v3 alignment).
