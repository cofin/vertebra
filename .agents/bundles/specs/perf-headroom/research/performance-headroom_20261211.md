---
type: Research
research_id: "performance-headroom-20261211"
title: "Primary-Source Audit: Non-Breaking Performance and Cleanup Headroom"
description: "Ranked non-breaking speed-ups and removals across the Rust runtime, Python framework, database and storage layers, and TypeScript client, with the evidence level for each."
scope: architecture
status: stable
state: promoted
promoted_to: "perf-headroom"
tags: [research, performance, cleanup, dead-code]
generated:
  by: flow/0.40.0
  at: "2026-12-11T20:45:00Z"
verified:
  - by: agent:researcher
    at: "2026-12-11T20:45:00Z"
sources:
  - id: duckdb-exec
    resource: repo:src/rs/vertebra-duckdb/src/exec.rs::query_rows_on_conn
    title: "DuckDB driver statement execution"
  - id: storage-store
    resource: repo:src/py/vertebra/storage/_store.py::_BaseObjectStore
    title: "Local storage path containment check"
  - id: mw-builtin
    resource: repo:src/py/vertebra/framework/middleware/_builtin.py::_compress_body
    title: "Python compression fallback"
  - id: params-request
    resource: repo:src/py/vertebra/framework/params/_request.py::_parse_query_dict
    title: "Query string parsing"
  - id: responses
    resource: repo:src/py/vertebra/server/_responses.py::_await_async_item
    title: "Async and coerced response submission"
  - id: dispatch
    resource: repo:src/py/vertebra/server/_dispatch.py::dispatch_batch
    title: "Batch dispatch and middleware path"
  - id: sqlite-client
    resource: repo:src/rs/vertebra-sqlite/src/client.rs
    title: "SQLite async client hand-off"
  - id: core-py-async
    resource: repo:src/rs/vertebra-core/src/py_async.rs::CompletionDrainer
    title: "Shared async completion bridge"
  - id: http-server
    resource: repo:src/rs/vertebra-http/src/server.rs::IdleTimeoutStream
    title: "Connection stream wrapper"
  - id: http-compression
    resource: repo:src/rs/vertebra-http/src/compression.rs::CompressionOffloadConfig
    title: "Native compression offload"
  - id: workspace-cargo
    resource: repo:src/rs/Cargo.toml
    title: "Workspace release profile"
  - id: py-transport
    resource: repo:src/rs/vertebra-py/src/transport.rs::ShmResponseGuard
    title: "Shared-memory response submit"
  - id: core-bridge
    resource: repo:src/rs/vertebra-core/src/bridge.rs::BatchBridge
    title: "In-process batch bridge"
  - id: ring-pair
    resource: repo:src/rs/vertebra-core/src/transport/ring_pair.rs
    title: "Tiered response rings"
  - id: http-tls
    resource: repo:src/rs/vertebra-http/src/tls.rs
    title: "Proxy header handling and client identity parsing"
  - id: ts-tsup
    resource: repo:src/ts/vertebra-client/tsup.config.ts
    title: "Client build configuration"
  - id: ts-react
    resource: repo:src/ts/vertebra-client/src/react/index.tsx
    title: "React query hook"
  - id: ts-a2ui
    resource: repo:src/ts/vertebra-client/src/agent/a2ui.ts
    title: "A2UI data model updates"
  - id: ts-angular
    resource: repo:src/ts/vertebra-client/src/angular/index.ts
    title: "Angular service"
  - id: dev-hmr
    resource: repo:src/py/vertebra/framework/dev.py
    title: "Dev hot-reload script injection"
  - id: bench-store
    resource: repo:tools/benchmarks/store.py
    title: "Stored end-to-end benchmark results"
---

# Non-Breaking Performance and Cleanup Headroom

<!-- truth: start -->
- No single change gives 50% across the whole product. The default HTTP path (embedded topology, HTTP/1.1, small bodies) and the Rust-to-Python crossing are already tight; what remains there is nanoseconds to low single-digit percent.[^http-server][^py-transport]
- Reductions of 40% to 66% are measured on four specific paths: DuckDB statements, local file storage operations, Python-compressed zstd or brotli responses on Python 3.12, and query-string parsing.[^duckdb-exec][^storage-store][^mw-builtin][^params-request]
- DuckDB: reusing prepared statements takes `SELECT 1` from 280 us to 82 us and a 1,000-row scan from 412 us to 140 us.[^duckdb-exec]
- Local storage: resolving the storage root once takes a 4 KiB sync `get` from 136.1 us to 47.6 us and a `put` from 109.7 us to 55.9 us, with symlink escapes still rejected.[^storage-store]
- Python compression fallback: a zstd-configured response on Python 3.12 pays 76 us for a failed module import on every response.[^mw-builtin]
- Query strings: a split-based fast path for strings without `%` or `+` takes 0.27 to 0.50 us against 1.0 to 2.6 us for `parse_qsl`, with zero mismatches over 200,000 random inputs.[^params-request]
- Async blocking drivers take four thread hand-offs per call where two suffice; the shape repeats at 30 sites across the SQLite, Oracle, and DuckDB drivers.[^sqlite-client][^core-py-async]
- The release profile changed from `lto = true`, `codegen-units = 1` to `lto = "thin"`, `codegen-units = 4` on 2026-11-22 in a CI caching change, while review check PERF-09 still requires the former.[^workspace-cargo]
- About 1,200 lines are unreachable from production across the three languages, and server startup preallocates about 17 MiB for a batch-writer path with no production caller.[^core-bridge][^http-tls][^dispatch]
<!-- truth: end -->

## Evidence Levels

| Level | Meaning |
| --- | --- |
| Measured | Timed on a release extension or in pure Python on the measurement host (x86_64, 12 cores, glibc 2.43, Python 3.12.16). |
| Measured (probe) | Timed in a standalone probe that reproduces the code path; the product code was not modified. |
| Estimated | The mechanism is confirmed by reading the code; the size is reasoned, not timed. |

No server release binary existed on the host during this audit, so no end-to-end request benchmark was run. Stored end-to-end results from 2026-11-27 are used only to locate headroom.[^bench-store]

## Where the Headroom Is

Stored results show Vertebra's best target at about 2x the best competitor on single-query requests, at 0.67x to 0.92x on twenty-queries-per-request, and at 0.64x to 1.0x on five-updates-per-request. The ASGI adapter runs at about 0.81x of the native handler path on `hello`. Going from one worker to four raises `hello` throughput 1.2x in shared-memory mode and 1.6x embedded, which suggests the front end or the load driver saturates before the workers do.[^bench-store]

## Tier 1: Measured

| # | Change | Before | After | Level | Applies to |
| --- | --- | --- | --- | --- | --- |
| 1 | Reuse prepared statements in the DuckDB driver through `Connection::prepare_cached`[^duckdb-exec] | 280 / 412 / 326 us (`SELECT 1` / scan / `SELECT ?`) | 82 / 140 / 193 us | Measured (probe) | Every DuckDB statement |
| 2 | Resolve the local storage root once and check containment with `os.path.realpath`[^storage-store] | get 136.1 us, put 109.7 us | get 47.6 us, put 55.9 us | Measured | Every operation on a `file://` store |
| 3 | Resolve the compression backend module once in `CompressionMiddleware.__init__`[^mw-builtin] | 76 us failed `compression.zstd` import per response; 36 us per missing brotli module | one lookup at startup | Measured | zstd or brotli backend where Python compresses (mounted apps; root app without native offload) |
| 4 | Split-based query parsing when the string has no `%` or `+`[^params-request] | 1.0 to 2.6 us | 0.27 to 0.50 us | Measured | Every request with a query string |
| 5 | Skip the special-return ladder for exact `dict` and `list` results in `_await_async_item` and `_submit_coerced`[^responses] | 1.7 to 1.9 us | 0.03 us | Measured (probe) | Async handlers when the native batch driver is off (any exception handler, send hook, debug, or type encoder), and thread-offloaded sync handlers |
| 6 | Minify whitespace and syntax in the client build[^ts-tsup] | 97.4 KB | 70.3 KB | Measured on a 2026-11-26 build | The natively served client bundle |

Item 1 leaves parameterized statements behind the `duckdb` wheel (193 us against 155 us) and puts unparameterized ones ahead of it (82 us against 148 us). Item 2's remaining 26 us is the `realpath` walk; the native read is 17.8 us.

## Tier 2: Estimated

| # | Change | Expected effect | Risk |
| --- | --- | --- | --- |
| 7 | Run blocking driver work with one `spawn_blocking` that pushes the completion itself, in place of a spawned task that awaits `spawn_blocking`[^sqlite-client][^core-py-async] | SQLite async point select 26.5 us to about 15 to 18 us; DuckDB and Oracle async calls lose two hand-offs each | Panic mapping and cancellation must match today's |
| 8 | Forward `poll_write_vectored` and `is_write_vectored` in `IdleTimeoutStream`[^http-server] | HTTP/2 responses of 1 KiB or more lose one write syscall, about 5% to 15%; HTTP/1.1 100 KiB bodies lose a full-body copy, about 3% to 10% | Wire bytes identical; small HTTP/1.1 bodies switch to `writev` |
| 9 | Restore `lto = true`, `codegen-units = 1` for release, or update PERF-09 to match the current profile[^workspace-cargo] | Low single-digit percent across the whole binary | Slower release and benchmark builds |
| 10 | Reuse zstd and gzip compressor state per thread in the native offload[^http-compression] | About 25 to 100 us per compressed response | Output must stay byte-identical |
| 11 | Build middleware coercion partials only on the error path, guard the storage-resolve await, and skip `inspect.isawaitable` for plain types[^dispatch] | About 0.5 to 0.65 us per request with app or route middleware | Low |
| 12 | Classify sync returns through a small type memo and bind the default JSON encoder once[^dispatch][^responses] | 0.3 us per dict response, 0.9 us per Struct response | The memo must follow the full ladder's type-level outcome and be capped |
| 13 | Give `useQuery` a per-key snapshot in place of the cache-wide version[^ts-react] | N−1 fewer renders per settled query with N mounted queries | Same-key refetch must still wake holders of the old promise |
| 14 | Copy-on-write along the pointer path in A2UI data model updates[^ts-a2ui] | Per-message cost from model size to path depth | Low |
| 15 | Call `Injectable(...)(ClientService)` in place of decorator syntax[^ts-angular] | Removes a 4.1 KB helper chunk imported by the client entries | Low |

For scale, the stored `hello` results put the whole per-request budget at about 5.7 us on one embedded worker, so items 4, 5, 11, and 12 together are a material share of an application that has a query string, an exception handler, and middleware.[^bench-store]

## Tier 3: Small

Each is tens to low hundreds of nanoseconds per request and worth doing only alongside a change in the same file: the unconditional condition-variable wake on every shared-memory response submit[^py-transport]; the small-tier activity bit that is set and cleared every cycle and read only to decide whether to clear it[^ring-pair]; the constant JSON content-type header copied per response[^py-transport]; five proxy-header removals per request when no trusted networks are configured[^http-tls]; inexact header buffer sizing and per-header value copies in response building[^http-server]; redundant eventfd reads and a repeated cancelled check in the completion drainer.[^core-py-async]

Three candidates apply only to free-threaded builds and need a free-threaded benchmark before they are worth scheduling: per-request reference counting of the shared app object, the global mutex on path-parameter name lookup, and cache-line padding of dispatcher shards.[^py-transport]

## Removals

| Area | What | Size |
| --- | --- | --- |
| Rust core | Slab-backed batch writer in `BatchBridge` and its pool, arena, and compression passthrough; removes the startup preallocation[^core-bridge] | About 200 lines and 17 MiB reserved at startup |
| Rust HTTP | Client-identity and forwarded-certificate parsing with no production caller[^http-tls] | About 330 lines |
| Rust HTTP | Unwired WebSocket mount configuration, a second compression implementation, and unreferenced helpers[^http-server][^http-compression] | About 150 lines |
| Python | Pure-Python WSGI execution, the ASGI stream-queue classes, and test-only branches of `dispatch_batch`[^dispatch] | About 485 lines |
| Python | `_guard_native_coro`, `scalar_query_converter`, and three further helpers with no package caller[^responses] | About 90 lines |
| TypeScript | Duplicated abort helpers, a dead re-export, and unused internal methods[^ts-tsup] | About 90 lines |
| Build | Unused `tokio-test` dev-dependency and `[profile.ci]`[^workspace-cargo] | Two entries |

Several of these are `pub` inside the workspace or exported from private modules, so each removal needs a decision on whether that surface counts as public.

## Suspected Defects Found Along the Way

- Opening any DuckDB connection, including an in-memory one, auto-loads the `parquet` and `httpfs` extensions because the default session bootstrap sets their options.[^duckdb-exec]
- The dev middleware injects a module script for hot reload, but that module only connects when `initHotReload()` is called and no caller exists in the Python or Rust sources. Not run.[^dev-hmr]
- The Criterion router benchmark measures `Router::lookup`, which the server never calls, and the `static_serving` benchmark is not part of `make rs-bench`.[^http-server]

## Proposed Order

1. Rebuild release artifacts and record a baseline with `make bench` and the adapter captures, so every later step has a before number.
2. DuckDB statement reuse, then remove the two DuckDB entries from the comparator allow-list once the check passes.
3. Local storage root caching.
4. Python request-path items 3, 4, 5, 11, and 12, after adding a micro-benchmark for the middleware pipeline.
5. Async driver hand-off (item 7) with the completion drainer trims.
6. Rust HTTP items 8 and 10, after pointing the router benchmark at the production lookup and adding HTTP/2 and large-body cases.
7. Release profile decision (item 9).
8. TypeScript items 6, 13, 14, and 15.
9. Removals, one change per language.
10. Free-threaded benchmark pass to decide the three free-threaded candidates.

Each step leaves public API, wire formats, and configuration unchanged and is independently revertible.

## Limitations

- Tier 1 items 1 and 5 were timed in probes, and item 6 on a build that predates the current sources; the product-level numbers are projections.
- Tier 2 and Tier 3 sizes are estimates. Any of them can turn out smaller once measured end to end.
- The audits did not cover HTTP/3, WebTransport, SSE, WebSocket and realtime internals, the framework extension fast paths, individual database engine crates beyond SQLite and DuckDB, or the non-SQLite Python adapters.

[^duckdb-exec]: `src/rs/vertebra-duckdb/src/exec.rs` — `query_rows_on_conn` and `execute_statement_on_conn` prepare on every call; session bootstrap in `src/rs/vertebra-duckdb/src/inner.rs`.
[^storage-store]: `src/py/vertebra/storage/_store.py` — `_resolve_local` resolves the key and the root on every `_key` call.
[^mw-builtin]: `src/py/vertebra/framework/middleware/_builtin.py` — `_compress_body` calls `_load_compressor` per response.
[^params-request]: `src/py/vertebra/framework/params/_request.py` — `_parse_query_dict` and `_parse_query_multi_dict`.
[^responses]: `src/py/vertebra/server/_responses.py` — `_await_async_item`, `_submit_coerced`, `_dispatch_special_return`.
[^dispatch]: `src/py/vertebra/server/_dispatch.py` — middleware path and test-only branches; related classes in `src/py/vertebra/server/_asgi/_queues.py` and `src/py/vertebra/server/_wsgi/_adapter.py`.
[^sqlite-client]: `src/rs/vertebra-sqlite/src/client.rs` — spawned task awaiting `spawn_blocking`.
[^core-py-async]: `src/rs/vertebra-core/src/py_async.rs` — `spawn_rust_task_with_attr_and_cancel` and `CompletionDrainer`.
[^http-server]: `src/rs/vertebra-http/src/server.rs` — `IdleTimeoutStream`, WebSocket mount fields; response building in `src/rs/vertebra-http/src/response.rs`; benchmarks in `src/rs/vertebra-http/benches/`.
[^http-compression]: `src/rs/vertebra-http/src/compression.rs` — `compress_if_eligible` and the unused `compress_response_body`.
[^workspace-cargo]: `src/rs/Cargo.toml` — `[profile.release]`, `[profile.ci]`; `src/rs/vertebra-http/Cargo.toml` dev-dependencies.
[^py-transport]: `src/rs/vertebra-py/src/transport.rs` — `ShmResponseGuard`, response body and header copies; `src/rs/vertebra-py/src/request.rs` and `headers.rs` for the free-threaded candidates.
[^core-bridge]: `src/rs/vertebra-core/src/bridge.rs` — `BatchWriter`, `push_request`, `seal_batch`, `init_with_codec`; startup call in `src/rs/vertebra-http/src/main.rs`.
[^ring-pair]: `src/rs/vertebra-core/src/transport/ring_pair.rs` — `TIER_BIT_SMALL` marking and clearing.
[^http-tls]: `src/rs/vertebra-http/src/tls.rs` — `strip_untrusted_proxy_headers` and the client-identity parsers.
[^ts-tsup]: `src/ts/vertebra-client/tsup.config.ts` — `minify: false`; duplicated helpers in `src/ts/vertebra-client/src/csrf.ts` and `src/ts/vertebra-client/src/agent/mcp_protocol.ts`.
[^ts-react]: `src/ts/vertebra-client/src/react/index.tsx` — `useSyncExternalStore` over `cache.version`.
[^ts-a2ui]: `src/ts/vertebra-client/src/agent/a2ui.ts` — `cloneObjectSafe(root)` per update.
[^ts-angular]: `src/ts/vertebra-client/src/angular/index.ts` — `@Injectable` decorator.
[^dev-hmr]: `src/py/vertebra/framework/dev.py` — hot-reload script injection; `src/ts/vertebra-client/src/hmr/index.ts` has no import-time initialisation.
[^bench-store]: `tools/benchmarks/store.py` — DuckDB store of end-to-end results; runs dated 2026-11-27.
