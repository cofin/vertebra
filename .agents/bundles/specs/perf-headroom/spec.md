---
type: Spec
flow_id: perf-headroom
title: Non-Breaking Performance and Cleanup Headroom
description: Remove measured per-call waste in the DuckDB driver, local storage, the Python request path, async database hand-offs, HTTP ingress, the worker bridge, and the TypeScript client, and delete unreachable code, with no public API, wire, or configuration change.
status: stable
state: planned
planning_quality: standard
planning_degraded_reason: null
has_chapters: true
chapters: [ch01-bench-baseline, ch02-duckdb-statement-reuse, ch03-storage-local-fastpath, ch05-async-completion-path, ch06-http-ingress, ch07-bridge-submit-path, ch08-typescript-client, ch09-rust-removals, ch11-release-profile, ch12-free-threaded-contention, ch04-python-request-path, ch10-python-removals]
current_chapter: ch01-bench-baseline
last_reviewed_chapter: null
plan_revision: 3
plan_commit: 4bec977f3
current_task: null
last_verified_checkpoint: null
last_reviewed_commit: null
research: [research/performance-headroom_20261211.md, research/allocator-override_20261211.md]
generated: { by: flow/0.40.0, at: "2026-12-11T21:30:00Z" }
verified: [{ by: agent:code-reviewer, at: 2026-12-11T22:13:03Z, commit: 93a3ffab8 }]
sources:
  - id: headroom
    resource: repo:.agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md
    title: "Ranked non-breaking speed-ups and removals with evidence levels"
  - id: allocator
    resource: repo:.agents/bundles/specs/perf-headroom/research/allocator-override_20261211.md
    title: "Allocator override verdict and DuckDB per-phase timings"
  - id: duckdb-exec
    resource: repo:src/rs/vertebra-duckdb/src/exec.rs::query_rows_on_conn
    title: "DuckDB statement execution prepares on every call"
  - id: storage-store
    resource: repo:src/py/vertebra/storage/_store.py
    title: "Local storage path containment check"
  - id: responses
    resource: repo:src/py/vertebra/server/_responses.py::_await_async_item
    title: "Async and coerced response submission"
  - id: dispatch
    resource: repo:src/py/vertebra/server/_dispatch.py::dispatch_batch
    title: "Batch dispatch, middleware path, and test-only branches"
  - id: params
    resource: repo:src/py/vertebra/framework/params/_request.py
    title: "Query string parsing"
  - id: builtin-mw
    resource: repo:src/py/vertebra/framework/middleware/_builtin.py
    title: "Python compression fallback"
  - id: core-py-async
    resource: repo:src/rs/vertebra-core/src/py_async.rs
    title: "Shared async completion bridge"
  - id: sqlite-client
    resource: repo:src/rs/vertebra-sqlite/src/client.rs
    title: "SQLite async client hand-off"
  - id: http-server
    resource: repo:src/rs/vertebra-http/src/server.rs::IdleTimeoutStream
    title: "Connection stream wrapper"
  - id: http-compression
    resource: repo:src/rs/vertebra-http/src/compression.rs::CompressionOffloadConfig
    title: "Native compression offload"
  - id: http-response
    resource: repo:src/rs/vertebra-http/src/response.rs
    title: "Response building, header encoding, and access-log capture"
  - id: http-tls
    resource: repo:src/rs/vertebra-http/src/tls.rs
    title: "Proxy header stripping and client identity parsing"
  - id: py-transport
    resource: repo:src/rs/vertebra-py/src/transport.rs::ShmResponseGuard
    title: "Worker response submit"
  - id: core-bridge
    resource: repo:src/rs/vertebra-core/src/bridge.rs::BatchBridge
    title: "In-process batch bridge and unused slab writer"
  - id: ring-pair
    resource: repo:src/rs/vertebra-core/src/transport/ring_pair.rs
    title: "Tiered response rings"
  - id: workspace-cargo
    resource: repo:src/rs/Cargo.toml
    title: "Workspace release profile"
  - id: ts-client
    resource: repo:src/ts/vertebra-client/tsup.config.ts
    title: "Client build configuration and sources"
  - id: py-skill
    resource: repo:.agents/skills/python-framework/SKILL.md
    title: "Python module layout and annotation rules"
  - id: workflow
    resource: repo:.agents/bundles/knowledge/workflow.md
    title: "Fast Chapter Gate and benchmark commands"
tags: [performance, cleanup, dead-code, benchmarks, duckdb, storage, typescript]
---

# Non-Breaking Performance and Cleanup Headroom

<!-- truth: start -->
- Twelve chapters apply every finding of the performance audit that can be shown non-breaking, after each was checked against the code.[^headroom]
- No chapter removes or renames a public Python name, a `@vertebra/client` export, a CLI flag, an environment variable, a config key, a cargo feature, or a make target, and no wire or shared-memory byte changes.
- Every performance task records a before and an after number with the benchmark its requirement names.
- A change stays in the tree only if its benchmark shows a gain above noise; otherwise the task reverts it and records the result.
- Four changes carry measured reductions of 40% to 66% on their own path: DuckDB statement reuse, the local storage path check, the Python compression fallback, and query-string parsing.[^headroom]
- The default HTTP path has no large win left; its chapters are worth single-digit percent or less.[^headroom]
- Chapters 11 and 12 measure first and decide from the result by a rule written in advance: the release profile, and the free-threaded contention candidates.
- Removals delete only code that no production path, public name, or documented capability reaches.
- The allocator stays as it is.[^allocator]
- Every build and benchmark runs in the isolated release environment chapter 1 creates, never in the shared `.venv`.
- The plan is written against the commit in `plan_commit`, which holds the landed mounted-app work, the prefix-based mount router, trailing-slash routing, and `Request.app`; no task depends on unlanded code.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

The audit found per-call work that produces nothing: SQL prepared again on every DuckDB call, a storage root resolved again on every file operation, a module import retried on every compressed response, and four thread hand-offs where two suffice.[^headroom] It also found about 1,200 lines that no production path reaches.[^headroom]

Objectives:

1. Apply each finding that is provably non-breaking, with a benchmark number before and after.
2. Remove unreachable code and the startup memory it reserves.
3. Leave the product's public surface, wire formats, and configuration exactly as they are.
4. Correct the knowledge chapters that record a wrong cause or describe removed code.

### 1.2 Baseline

No server release binary existed on the audit host, so no end-to-end request benchmark backs the audit.[^headroom] Chapter 1 builds release artifacts and records the baseline every later chapter compares against.

Stored end-to-end results from 2026-11-27 put the whole `hello` request at about 5.7 us on one embedded worker.[^headroom] Sub-microsecond Python savings are therefore a material share of a request that carries a query string, an exception handler, and middleware.

### 1.3 Approach Decision

| Option | Verdict | Reason |
| --- | --- | --- |
| Override the allocator in extension modules | Rejected | At most about 10% on some async paths, with 1.7x to 2.3x peak memory; the DuckDB gap is not allocator-related.[^allocator] |
| One large optimisation branch | Rejected | A regression could not be traced to one change, and nothing could be reverted alone. |
| Small chapters, each measured and revertible | Chosen | Each chapter is one pull request with its own numbers. |

### 1.4 Code Analysis Summary

| Area | Finding | Evidence |
| --- | --- | --- |
| DuckDB driver | `conn.prepare` on every call; `prepare_cached` exists in `duckdb-rs` and is unused[^duckdb-exec] | Measured in a C probe |
| Local storage | `_resolve_local` resolves key and root per operation[^storage-store] | Measured |
| Python request path | Special-return ladder, `parse_qsl`, and per-response imports on common paths[^responses][^params][^builtin-mw] | Measured |
| Async drivers | Spawned task that only awaits `spawn_blocking`[^sqlite-client][^core-py-async] | Read; size estimated |
| HTTP ingress | Connection wrapper hides vectored writes; compressor rebuilt per response[^http-server][^http-compression] | Read; size estimated |
| Worker bridge | Condition-variable wake on every shared-memory submit; failed attribute probes on Python 3.12[^py-transport] | Read; size estimated |
| TypeScript client | Whole-model clone per A2UI update; cache-wide React subscription; unminified bundle[^ts-client] | Read; sizes from a 2026-11-26 build |
| Dead code | Slab batch writer, second compression implementation, test-only Python runners[^core-bridge][^dispatch] | Caller search |

### 1.5 Relevant Knowledge Chapters & Skills

- [Project Workflow](../../knowledge/workflow.md) for the Fast Chapter Gate and benchmark targets.[^workflow]
- [Benchmarks and Free-Threaded Testing](../../knowledge/testing/benchmarks-and-free-threaded.md) for adapter captures and the comparator allow-list.
- [Database Driver Limitations](../../knowledge/domains/data/database-driver-limitations.md) for the recorded comparator gaps.
- [Hot Path and Async Dispatch](../../knowledge/patterns/python/hot-path-and-async-dispatch.md) for Python dispatch invariants.
- [Tiered Rings and Batch Bridge](../../knowledge/architecture/ipc/tiered-rings-and-batch-bridge.md) for the bridge and ring contracts.
- Skills: `python-framework`, `performance`, `pyo3-bridge`, `http-ingress`, `runtime-ipc`, `typescript-client`, `tests`, and their paired review skills in [`.agents/skills/index.md`](../../../skills/index.md).

## 2. Requirements, Concrete Contracts & Architecture

### Requirements

Each requirement has one owning chapter. `M` marks a measured size, `E` an estimated one.

**ch01-bench-baseline**

| ID | Requirement |
| --- | --- |
| R1.1 | The router Criterion benchmark measures `Router::resolve_method`, the lookup the server calls. |
| R1.2 | `make rs-bench` and `make bench-check` run the `static_serving` benchmark. |
| R1.3 | A release build exists and a baseline note records `make bench`, the SQL and storage adapter captures, `make rs-bench`, and `make bench-micro`. |

**ch02-duckdb-statement-reuse**

| ID | Requirement | Size |
| --- | --- | --- |
| R2.1 | DuckDB execution paths reuse prepared statements for single statements through a per-connection statement cache; the execute entry points reuse only mutating text that returns no rows. Multi-statement text, text with leading or trailing whitespace, and savepoint replay are never cached. Every text that is not reused clears every connection's cache unless it is a single `SELECT`, `WITH` query, `FROM`, or `VALUES` statement; a rollback, a failed commit, and an Arrow bulk load clear it too. | M |
| R2.2 | Results, errors, and transaction behaviour stay the same, including after a schema change or a `SET schema` between two runs of one statement. A cached statement retains a result only under both a row limit and a byte limit. A differential test against a pool with the cache off proves it. | |
| R2.3 | Each DuckDB comparator allow-list entry is removed when its case passes the comparator threshold, or keeps an accurate reason. | |
| R2.4 | Session bootstrap skips each `SET` whose value equals a verified engine default; final session settings are identical. | M |
| R2.5 | `DuckDBConfig.statement_cache_size` sets the cache size per connection, and `0` takes exactly today's prepare path. | |

**ch03-storage-local-fastpath**

| ID | Requirement | Size |
| --- | --- | --- |
| R3.1 | The local storage root is resolved once per store, and a store derived by `to_async` or `to_sync` shares it; containment uses `os.path.realpath` and a prefix check. Results differ from today only when the root link is re-pointed after the store opens: keys are then checked against the root the native engine uses, which closes a case where a write could land outside it. | M |
| R3.2 | A key that escapes the root through `..` or a symlink raises the same `ValueError` text; a symlink loop raises what it raises today on each supported Python. | |
| R3.3 | Sync `file://` `get`, `get_range`, and `head` run on the calling thread with the GIL released, and fall back to the current path when the read is not immediately ready. | E |
| R3.4 | A `memory://` `put` builds its result in one native call through a new private method; the existing native `put` is unchanged. | E |
| R3.5 | The unreachable metadata-registry branch in the in-memory put path is removed. | |

**ch04-python-request-path**

| ID | Requirement | Size |
| --- | --- | --- |
| R4.1 | `_await_async_item` and `_submit_coerced` send an exact `dict` or `list` straight to the JSON submit. | M |
| R4.2 | Query strings without `%` or `+` are parsed by a split path that returns exactly what `parse_qsl(keep_blank_values=True)` returns. | M |
| R4.3 | `CompressionMiddleware` resolves its backend module once, on the first eligible response, and caches the result. Nothing is imported at construction. | M |
| R4.4 | Sync return classification checks a capped memo of plain-JSON types first; the memo follows the full ladder's type-level verdict. | E |
| R4.5 | JSON response encoding reaches the default serializer's encoder without intermediate Python frames when the default serializer is exactly `JSONSerializer`; a subclass, a replaced method, or a reset of `JSONSerializer._default` is followed as today. | E |
| R4.6 | The middleware path builds coercion partials only on error, guards the storage-resolve await, and skips `inspect.isawaitable` for exact plain types. | E |
| R4.7 | The ASGI fastpath calls the native send directly. | E |
| R4.8 | Compiled invokers build `DIContext` through an internal fast constructor; `DIContext(...)` keeps its signature and behaviour. | E |
| R4.9 | A mounted Vertebra app resolves the route once per request per nesting level. | E |
| R4.10 | `tools/benchmarks/micro.py` gains cases for the middleware pipeline, the compression fallback, and query parsing. | |

**ch05-async-completion-path**

| ID | Requirement | Size |
| --- | --- | --- |
| R5.1 | A shared helper runs a blocking closure with one `spawn_blocking` and pushes the completion from that closure. | E |
| R5.2 | The SQLite async call sites and the DuckDB query path that only wrap `spawn_blocking` and already check for cancellation before running use the helper, with the same driver error class on a panic. A call dropped unawaited or cancelled before its closure starts does not run its blocking work; a call cancelled while running runs the driver's cancel callback and its result is discarded. Call sites with no cancel check keep today's path. | E |
| R5.3 | The completion drainer reads the eventfd once per wake, checks `cancelled()` once per item, and reuses the attribute-name string. | E |
| R5.4 | `rows_to_tuples` reuses one cell buffer across rows. | E |
| R5.5 | SQLite fills a presized result list. | E |
| R5.6 | `PlanLruCache` promotes a hit in constant time and keeps strict LRU eviction order. | E |
| R5.7 | A benchmark isolates the completion bridge round trip. | |
| R5.8 | The MSSQL copy of `run_sync_with_completion_queue` becomes a re-export, and tests duplicated between `vertebra-db` and `vertebra-core` exist once. | |

**ch06-http-ingress**

| ID | Requirement | Size |
| --- | --- | --- |
| R6.1 | `IdleTimeoutStream` forwards vectored writes and still records write activity. | E |
| R6.2 | Small HTTP/1.1 responses do not regress; if they do, HTTP/1.1 keeps single-buffer writes and HTTP/2 keeps the gain. | |
| R6.3 | The compression offload reuses zstd and gzip compressor state per thread; output is byte-identical to today's. | E |
| R6.4 | Proxy identity headers are stripped in one pass that still removes all five names and every duplicate. | E |
| R6.5 | Compact header and path-parameter encoding allocate once at the exact size. | E |
| R6.6 | Response header values share the worker's header buffer when that measures faster. | E |
| R6.7 | Access-log capture holds reference-counted request parts; emitted lines are byte-identical. | E |
| R6.8 | Per-batch vectors that have one owner are reused, the shared-memory reader reads its eventfd once per wake on Linux, the idle sweeper returns early on an empty shard, and the duplicate `Upgrade` lookup is removed. | E |
| R6.9 | Criterion cases cover HTTP/2 and large bodies, compression offload, proxy header stripping, header encoding, and response building. | |

**ch07-bridge-submit-path**

| ID | Requirement | Size |
| --- | --- | --- |
| R7.1 | A shared-memory response submit wakes the condition variable only when a waiter exists. | E |
| R7.2 | On Python 3.12, the two type-level capability probes on handler return types do not build an exception on a miss. | E |
| R7.3 | The small response tier's activity bit is no longer set and cleared; ring layout and delivery order are unchanged. | E |
| R7.4 | The constant JSON content-type header is never heap-copied. | E |
| R7.5 | Immutable `bytes` bodies above a size threshold cross to Rust without a copy; other buffer types and small bodies are copied as today. | E |
| R7.6 | `Request.path` skips the second UTF-8 validation for ASCII paths and keeps the empty-string fallback. | E |
| R7.7 | The private `cached_headers` field of the native `Request` is removed; `request.headers` behaves as today. | |

**ch08-typescript-client**

| ID | Requirement | Size |
| --- | --- | --- |
| R8.1 | A2UI data model updates copy only the containers along the pointer path; earlier snapshots are never mutated. | E |
| R8.2 | `useQuery` re-renders only when its own key settles, is set, or is invalidated; `cache.version` and `onChange` keep their behaviour. A stale query no longer refetches because an unrelated key settled. | E |
| R8.3 | The Angular service registers through a plain `Injectable(...)` call and the build emits no decorator helper chunk. | M |
| R8.4 | The build minifies whitespace and syntax and keeps every identifier. | M |
| R8.7 | `mutate`, the disabled-query promise, and the settled promise keep stable identities across renders. | E |
| R8.8 | The Svelte `.data` store emits only when the data object changes identity. | E |
| R8.9 | Abort helpers with identical bodies exist once; the dead `computeBackoffDelay` re-export, repeated retry defaults, unused internal methods, and listed per-message allocations are removed. | |
| R8.10 | The session store reads `localStorage` on first access; a storage error surfaces there, not at import. | E |

**ch09-rust-removals**

| ID | Requirement |
| --- | --- |
| R9.1 | The slab-backed batch writer, its buffer pool, arena, and codec passthrough are removed, and server startup no longer preallocates their slabs. |
| R9.2 | The `compression` cargo feature name still builds on every crate that accepts it today, and `vertebra-core` still decodes compressed shared-memory batches. |
| R9.8 | `init_transport` sizing arguments and the `VERTEBRA_SLOT_SIZE`, `VERTEBRA_SLOTS`, and `VERTEBRA_BATCH_SIZE` variables stay accepted and have no effect. |
| R9.3 | Uncalled `vertebra-core` methods are removed. |
| R9.4 | Native functions in `_vertebra` that nothing references are removed with their stub entries; test hooks stay. |
| R9.5 | In `vertebra-http`, the second compression implementation, zero-caller items, and test-only twins of production paths are removed after their tests move to the production functions. |
| R9.6 | The unused `tokio-test` dev-dependency and `[profile.ci]` are removed. |
| R9.7 | Comments and knowledge text that describe removed or renamed paths are corrected. |

**ch10-python-removals**

| ID | Requirement |
| --- | --- |
| R10.1 | `_guard_native_coro`, `scalar_query_converter` with the helper only it calls, `_try_submit_native_special_return`, and `_build_mount_adapters` are removed. |
| R10.2 | `_is_background_response`, `_DIRECT_SUBMIT_TYPES`, `submit_response`, and `_dispatch_special_return` stay importable from `vertebra.server._dispatch`, because Rust looks them up by name. |
| R10.3 | `ExceptionDispatchContext.with_overrides` is removed if no public module exports the class and no reference page renders it. |

**ch11-release-profile**

| ID | Requirement |
| --- | --- |
| R11.1 | A measurement compares `lto = "thin"`, `codegen-units = 4` with `lto = true`, `codegen-units = 1` on throughput and build time. |
| R11.2 | The profile, review check PERF-09, and the workflow chapter state the same values. Full link-time optimisation returns only for a median gain of 2% or more with no regression and within the release runners' time and memory limits. |

**ch12-free-threaded-contention**

| ID | Requirement |
| --- | --- |
| R12.1 | A free-threaded release build and baseline exist for four and eight worker threads. |
| R12.2 | Per-batch app binding, a read-mostly path-parameter name table, and cache-line padding of dispatcher shards, admission counters, and the server-state reference count are each applied only if the free-threaded benchmark improves by 3% or more at four or more threads, above the spread, with no regression on GIL builds. |
| R12.3 | A research note records allocator contention under free-threaded load and a profile of one-to-four-worker scaling. |

### Contracts

**Non-breaking rule.** Every task satisfies all of these:

1. A Python name reachable through an import path with no underscore-prefixed segment keeps its signature, return type, and exceptions.
2. Every `exports` entry of `@vertebra/client`, and every symbol and type each entry exports, stays.
3. CLI flags, environment variables, config keys, cargo feature names, and make targets keep their names and meaning.
4. HTTP response bytes, shared-memory layouts, and IPC frame formats stay byte-identical.
5. Log line formats stay byte-identical.
6. Native module stubs match the modules; `make stubtest` passes for every touched extension.

Rust `pub` items are internal, because no workspace crate is published. One is removable when no workspace crate, kept test, benchmark, or tool references it.

**Removal rule.** A symbol is removed only when a search of `src/`, `tools/`, `docs/`, and the benchmarks finds no reference outside its own tests, and no knowledge or product chapter lists it as a capability. Dynamic access by name counts as a reference. When a search finds one, the task keeps the symbol and records why.

**Measurement rule.** Every `M` or `E` requirement names its benchmark in the task worksheet. The task records the number before and after in its commit body. The chapter's knowledge task copies per-call latencies into the limitation rows that already carry them. No task adds a results table or a throughput figure to a knowledge chapter; chapters 1, 11, and 12 write their tables to research notes under this spec. Comparisons run on a quiet host against release builds, interleaved, with at least five repetitions; client benchmarks run the sources under Vitest.

**Keep rule.** An `M` or `E` change stays only if the median of its benchmark improves by more than the spread. Spread is the larger of the two sides' maximum minus minimum across the repetitions. If it does not, the task reverts the change, keeps the benchmark, and records the measured result. A reverted change completes its requirement.

**Equivalence rule.** A fast path that replaces a general one ships with a test that compares both on generated inputs: `parse_qsl` for R4.2, `zstd::stream::encode_all` and the current gzip encoder for R6.3, the full special-return ladder for R4.4.

**Environment rule.** The worktree's `.venv` is a link to the primary checkout's environment. No task runs `make dev`, `make build`, `make install`, or `maturin develop` against it. Chapter 1 creates an isolated release environment inside the worktree, and every build, test run, and benchmark in this plan uses it. Two exceptions build elsewhere and still never touch the shared environment: chapter 11 builds its two profile variants in separate target directories, and chapter 12 uses the free-threaded environment that `make bench-ft` creates.

**Annotation rule.** A Python file edited by any task drops `from __future__ import annotations` and quotes its forward references, as the Python skill requires.[^py-skill] The task runs Mypy and the module's tests after that edit, before the performance change.

### Architecture

No component gains a responsibility. Three internal seams are added:

- `vertebra-core` gains a blocking-closure spawn helper beside the existing async spawn helper (R5.1).
- `_storage` gains one private method that returns put metadata as a tuple (R3.4).
- `DIContext` gains an internal constructor for compiled invokers (R4.8).

`QueryCache` gains one public method, `versionOf(key)`, for the per-key snapshot in R8.2. It is an addition; nothing existing changes.

Chapters ship as one linear series of pull requests on top of `plan_commit`, in this order: ch01, ch02, ch03, ch05, ch06, ch07, ch08, ch09, ch11, ch12, ch04, ch10. The mounted-app work that chapters 4 and 10 once waited for is in `plan_commit`; they keep their place at the end of the stack, where ch04 builds on ch07's micro cases and ch10 on ch04's and ch09's edits. Because the stack is linear, every task works on the tree its predecessors leave and names code by symbol, not by line; `depends_on_chapters` lists only the dependencies a chapter needs beyond its place in the stack. A task stays within three source files unless one change cannot compile in parts or is one mechanical change applied across modules, and the chapter spec names each such task.

### Non-Goals / Out-of-Scope

| Item | Reason |
| --- | --- |
| Allocator override for extension modules | Rejected by research.[^allocator] |
| A single re-arming WebSocket heartbeat timer | Re-arming from a timer callback is throttled in hidden browser tabs, so a missed heartbeat could be detected up to a minute later than today. |
| Repairing the development hot-reload script | A feature fix with several parts, not a speed-up; recorded under Leads for Separate Fixes. |
| Client-identity and forwarded-certificate parsing, and the WebSocket mount configuration, in `vertebra-http` | Knowledge chapters list both as capabilities. Wiring or removing them is a product decision. |
| One Tokio runtime for `_storage` | `VERTEBRA_STORAGE_IO_THREADS` is an observable setting. |
| Loading the WebSocket module lazily in `HttpClient.subscribe()` | A test pins synchronous socket creation, and a failed chunk load would be a new failure mode. |
| Removing the `submit=` seam of `dispatch_batch` and the branches behind it | About fifteen test modules and the micro-benchmarks use it. |
| The pure-Python WSGI runner, the ASGI stream-queue classes, and their methods | The API reference renders the runners that accept them, and `_mount_pipeline.py` uses the queue pair in production. |
| Inlining the two pid-lease wrappers | The annotation rule would rewrite six driver files for a ten-line cleanup. |
| Caching SQLite column names | The statement-facts cache is never invalidated on a schema change. |
| Skipping the bootstrap `SET` statements that the shipped DuckDB defaults need | Their values differ from the engine defaults, so a default open still loads `parquet` and `httpfs`. |
| Dropping source maps from the wheel | Changes SDK debugging in the browser. |
| Trailer submission in the small non-streaming branch of `submit_raw_response` | A correctness lead, listed under Leads for Separate Fixes. |
| Public methods with no package caller, such as `Worker.cgroup_quota` and `Route.with_prefix` | Public surface. |
| Identifier minification, Vue `shallowRef`, equal-value store notifications, a synchronous ACP path | Each changes observable client behaviour. |
| `pipeline_flush` on plaintext, weaker atomics in admission, zstd frame parameters other than those `encode_all` produces today | Each changes timing, a documented invariant, or output bytes. |
| Removing `from __future__ import annotations` from files no task edits | Outside the annotation rule. |
| Behaviour of HTTP/3, WebTransport, SSE, WebSocket internals, extension fast paths, and engines other than SQLite and DuckDB | Not audited. A zero-caller item in those files may still be removed. |

### Failure Modes / Invariants

- A cached DuckDB statement must not return stale columns after `ALTER` or `DROP`. R2.2 tests it.
- A cache hit on multi-statement text would skip every statement but the last, so such text is never cached.
- A panic inside a converted blocking closure keeps its driver error class; its message text changes from Tokio's join-error wording to the shared helper's.
- After a storage root symlink is retargeted while a store is open, Python keeps checking against the original target, as the native side always has.
- A cached storage root must still reject a key that leaves the root through a symlink created after the store opened.
- The query fast path must never be taken for a string that `parse_qsl` would decode differently.
- The waiter count in R7.1 is updated only under the mutex that guards the lock flag, so no wake is lost.
- A file read that returns `Pending` on the fast path is retried on the current path; a write is never retried.
- Removing a symbol that Rust resolves by name on a Python module breaks at runtime, not at import. R10.2 pins the four names Rust reads on `vertebra.server._dispatch`; Rust also reads `submit_stream_frame` and `_format_default_native_error` on `vertebra.server._responses`. Every Python removal task searches `src/rs` for the name as a string.
- A benchmark run on a host under load is discarded and repeated.

## 3. Documentation & OKF Knowledge Plan

`[0/24 files documented]`

| File | Change | Chapters |
| --- | --- | --- |
| `knowledge/workflow.md` | `rs-bench` benchmark list; removed profile; release profile values | ch01, ch09, ch11 |
| `knowledge/testing/benchmarks-and-free-threaded.md` | Release environment in a linked worktree; benchmark cases; DuckDB allow-list state; free-threaded targets | ch01, ch02, ch04, ch06, ch07, ch12 |
| `knowledge/domains/data/database-driver-limitations.md` | DuckDB, storage, and async driver rows | ch02, ch03, ch05 |
| `knowledge/domains/storage/object-storage-limitations.md` | Local path check and sync read path | ch03 |
| `knowledge/domains/data/sqlite-limitations.md` | Async hand-off cost | ch05 |
| `knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md` | Spawn helper list; native function inventory; removed helpers | ch05, ch09, ch10 |
| `knowledge/patterns/python/hot-path-and-async-dispatch.md` | Plain-type guards and memo; removed helpers | ch04, ch09, ch10 |
| `knowledge/domains/server/worker-and-protocols.md` | Removed helpers | ch10 |
| `knowledge/domains/server/dispatch-and-runtime-logging-limitations.md` | Removed helper mentions | ch10 |
| `knowledge/architecture/worker/asgi-and-wsgi-runners.md` | Removed mount-adapter helper | ch10 |
| `knowledge/architecture/http/ingress-and-routing.md` | Vectored writes; route lookup step names `resolve_method` | ch06, ch09 |
| `knowledge/architecture/http/protocol-and-offload-modules.md` | Compressor reuse; single compression implementation | ch06, ch09 |
| `knowledge/architecture/http/batching-dispatch-and-backpressure.md` | Removed batch-writer path | ch09 |
| `knowledge/domains/http/server-and-dispatch.md` | Removed lookup and reader twins | ch09 |
| `knowledge/domains/ipc/transport-and-rings.md` | Removed slab types and native functions | ch09 |
| `knowledge/architecture/ipc/tiered-rings-and-batch-bridge.md` | Slab writer removal and bridge initialisation | ch09 |
| `knowledge/architecture/ipc/ring-buffers-and-shm.md` | `publish_write` ordering statement; small-tier bit | ch07 |
| `knowledge/patterns/rust/ffi-and-gil-discipline.md` | Response lock waiter count; body copy rule | ch07 |
| `knowledge/domains/frontend/bundler-and-client-sdk.md` | Minified bundle; class name fix | ch08 |
| `knowledge/patterns/typescript/client-and-adapter-subpaths.md` | Plain `Injectable` call; minified build | ch08 |
| `product/product-guidelines.md` | Mentions of removed bridge paths | ch09 |
| `.agents/skills/review-core/references/checklist.md` | RT-11 names the snapshot backing that exists; PERF-09 values, when the measurement keeps the current profile | ch09, ch11 |
| `knowledge/domains/index.md` | Transport summary without arenas | ch09 |
| `knowledge/architecture/frontend/bundler-hmr-and-ssr.md` | Client bundle text, only where the build change makes it wrong | ch08 |

When two chapters edit one file, the later chapter rebases its sentence on the earlier chapter's text. No user guide under `docs/` changes, because no public behaviour changes; each removal task corrects any `docs/` text that names a removed internal. Changelog entries are history and stay.

## 4. Requirement-to-Task Traceability Matrix

Each chapter spec maps its requirements to task worksheets. This table maps requirement groups to chapters.

| Requirements | Chapter | Tasks |
| --- | --- | --- |
| R1.1–R1.3 | ch01-bench-baseline | See chapter spec |
| R2.1–R2.5 | ch02-duckdb-statement-reuse | See chapter spec |
| R3.1–R3.5 | ch03-storage-local-fastpath | See chapter spec |
| R4.1–R4.10 | ch04-python-request-path | See chapter spec |
| R5.1–R5.8 | ch05-async-completion-path | See chapter spec |
| R6.1–R6.9 | ch06-http-ingress | See chapter spec |
| R7.1–R7.7 | ch07-bridge-submit-path | See chapter spec |
| R8.1–R8.4, R8.7–R8.10 | ch08-typescript-client | See chapter spec |
| R9.1–R9.8 | ch09-rust-removals | See chapter spec |
| R10.1–R10.3 | ch10-python-removals | See chapter spec |
| R11.1–R11.2 | ch11-release-profile | See chapter spec |
| R12.1–R12.3 | ch12-free-threaded-contention | See chapter spec |

## 5. Implementation Plan

- [ ] ch01-bench-baseline — Benchmarks measure production paths and a release baseline is recorded (chapters/ch01-bench-baseline/spec.md)
- [ ] ch02-duckdb-statement-reuse — DuckDB reuses prepared statements and skips bootstrap statements that equal engine defaults (chapters/ch02-duckdb-statement-reuse/spec.md)
- [ ] ch03-storage-local-fastpath — Local storage resolves its root once and reads on the calling thread (chapters/ch03-storage-local-fastpath/spec.md)
- [ ] ch05-async-completion-path — Async blocking drivers hand off twice per call and the drainer does less per completion (chapters/ch05-async-completion-path/spec.md)
- [ ] ch06-http-ingress — Vectored writes, reused compressors, and fewer per-request allocations (chapters/ch06-http-ingress/spec.md)
- [ ] ch07-bridge-submit-path — Fewer wakes, probes, and copies on the worker response path (chapters/ch07-bridge-submit-path/spec.md)
- [ ] ch08-typescript-client — Smaller bundle, fewer renders, and cheaper A2UI updates (chapters/ch08-typescript-client/spec.md)
- [ ] ch09-rust-removals — Unreachable Rust code and its startup memory are removed (chapters/ch09-rust-removals/spec.md)
- [ ] ch11-release-profile — The release profile is chosen from a measurement and its documents agree (chapters/ch11-release-profile/spec.md)
- [ ] ch12-free-threaded-contention — Free-threaded candidates are applied only where a benchmark shows a gain (chapters/ch12-free-threaded-contention/spec.md)
- [ ] ch04-python-request-path — Plain responses, query strings, compression, middleware, and DI skip repeated work (chapters/ch04-python-request-path/spec.md)
- [ ] ch10-python-removals — Unreachable Python helpers are removed (chapters/ch10-python-removals/spec.md)

The checklist is in stack order.

**Chapter Recovery Checkpoints.** Each chapter spec carries its exact check command in its own section 5. Every check runs in under 60 seconds on a warm build, inside the chapter 1 environment, and covers only what the chapter touches.

| Chapter | Check covers |
| --- | --- |
| ch01 | The isolation check for the release environment; `rustfmt`, Clippy on `vertebra-http`, and Criterion test mode for `server_throughput` and `static_serving` |
| ch02 | Clippy and unit tests for `vertebra-duckdb`; the SQL adapter benchmark tests; Ruff and Mypy on the DuckDB adapter |
| ch03 | Ruff, Mypy, and unit tests for `vertebra.storage`; Clippy and engine tests for `vertebra-storage`; the storage adapter tests |
| ch04 | Ruff and Mypy on touched files; dispatch, parameter, and serializer unit tests |
| ch05 | Clippy on `vertebra-core` and touched drivers; `py_async` tests built with the `pyo3` feature and the embedded interpreter variables; the SQLite presized-list tests |
| ch06 | Clippy on `vertebra-http` with `tls,http3,compression`, and on `vertebra-core` and `vertebra-py`; filtered unit tests; the `server_throughput` bench in test mode through `cargo test --bench` |
| ch07 | Clippy on `vertebra-py` and `vertebra-core`; `vertebra-py` unit tests with the embedded interpreter variables; `vertebra-core` shared-memory tests |
| ch08 | `make lint-ts`; the touched Vitest files |
| ch09 | `rustfmt`; Clippy on `vertebra-core`, `vertebra-http`, and `vertebra-py`; bridge and transport unit tests; Ruff on the core stub |
| ch10 | Ruff and Mypy on `vertebra.server`; dispatch unit tests and the tests that pin Rust-resolved names |
| ch11 | `cargo metadata` and `make review-check` |
| ch12 | Clippy on `vertebra-py` and `vertebra-http`; request and header tests; benchmark target tests |

Benchmark runs and full suites are not part of these checks. Each task worksheet names its own benchmark command, and `/flow:finish` runs the full gate.

## 6. Current State & Remaining Plan Snapshot

- The plan is approved. No task has started, and all 123 tasks are pending.
- All twelve chapters are open.
- Every worksheet matches the code at `plan_commit`: the router builds through `Router::from_table` and resolves mounts by longest prefix beside the matchit trees, routes fold trailing slashes, `_dispatch.py` and `_responses.py` already lack `from __future__ import annotations`, `MountedAppRunner` shares mount precedence through `_route_matcher.mount_takes_precedence`, and `Request.app` exists. No task's goal is met by that code.
- Chapters 11 and 12 measure before they change anything. Chapter 11's change task applies whichever of two specified outcomes its measurement selects; each chapter 12 candidate is applied, measured, and kept or reverted by its rule.
- Chapters 4 and 10 run last in the stack; nothing outside this plan blocks them.
- The chapter 1 baseline needs a quiet host. If the one-minute load never drops below 1.0, the user decides whether to accept a noisier baseline.
- Chapter 12 profiling with `perf c2c` needs `kernel.perf_event_paranoid` at 1 or lower; the host reports 4.

### Leads for Separate Fixes

These came out of verification. Each changes behaviour or needs a product decision, so none is planned here.

| Lead | Where |
| --- | --- |
| A sync handler that returns a bare `TopicSubscription` or `GrpcResponseStream` is JSON-encoded on the native batch path. | `vertebra.server._responses::_is_potential_special_return` |
| A DuckDB pool opened with shipped defaults loads `parquet` and `httpfs`, because two defaults differ from the engine's. | `src/rs/vertebra-duckdb/src/inner.rs` |
| The Python-reported DuckDB bootstrap list names `http_keep_alive`; the native pool runs `httpfs_connection_caching`. | `vertebra.db.adapters.duckdb` |
| The hot-reload script the development middleware injects never connects: its chunk imports resolve outside `/__vertebra/client/`, and it targets `/__vertebra/hmr` while the middleware serves `/__vertebra/ws`. A repair also needs a server ping (the client closes after 45 seconds without one), an external bootstrap module (an inline module script is blocked under `script-src 'self'`), an event source under `vtb dev`, and a corrected `content-length` on injected HTML. | `src/py/vertebra/framework/dev.py`, `src/ts/vertebra-client/src/hmr/index.ts` |
| Import-map subpaths such as `@vertebra/client/react` map to `/__vertebra/client/react`, so that module's `../chunk-*.js` imports resolve outside the served directory and return 404. | `src/py/vertebra/framework/dev.py` |
| `make bench-check` fails with its default baseline name, because only `pre-refactor.json` exists. | `Makefile`, `tools/benchmarks/baselines/` |
| No benchmark target speaks HTTP/2 end to end. | `tools/benchmarks/targets.py` |
| The small non-streaming branch of `submit_raw_response` drops flags, which affects trailers. | `src/rs/vertebra-py/src/transport.rs::submit_raw_response` |

[^headroom]: `.agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md`
[^allocator]: `.agents/bundles/specs/perf-headroom/research/allocator-override_20261211.md`
[^duckdb-exec]: `src/rs/vertebra-duckdb/src/exec.rs` — `query_rows_on_conn` and `execute_statement_on_conn`.
[^storage-store]: `src/py/vertebra/storage/_store.py` — `_resolve_local`, called from `_key`.
[^responses]: `src/py/vertebra/server/_responses.py` — `_await_async_item`, `_submit_coerced`, `_dispatch_special_return`.
[^dispatch]: `src/py/vertebra/server/_dispatch.py` — `dispatch_batch` and the middleware path.
[^params]: `src/py/vertebra/framework/params/_request.py` — query dictionary parsing.
[^builtin-mw]: `src/py/vertebra/framework/middleware/_builtin.py` — `_compress_body` and `_load_compressor`.
[^core-py-async]: `src/rs/vertebra-core/src/py_async.rs` — spawn helpers and `CompletionDrainer`.
[^sqlite-client]: `src/rs/vertebra-sqlite/src/client.rs` — spawned task awaiting `spawn_blocking`.
[^http-server]: `src/rs/vertebra-http/src/server.rs` — `IdleTimeoutStream`.
[^http-compression]: `src/rs/vertebra-http/src/compression.rs` — `compress_if_eligible`.
[^http-response]: `src/rs/vertebra-http/src/response.rs` — header encoding, response building, log capture.
[^http-tls]: `src/rs/vertebra-http/src/tls.rs` — `strip_untrusted_proxy_headers`.
[^py-transport]: `src/rs/vertebra-py/src/transport.rs` — `ShmResponseGuard` and response copies.
[^core-bridge]: `src/rs/vertebra-core/src/bridge.rs` — `BatchBridge`, `BatchWriter`.
[^ring-pair]: `src/rs/vertebra-core/src/transport/ring_pair.rs` — tier activity bits.
[^workspace-cargo]: `src/rs/Cargo.toml` — `[profile.release]`, `[profile.ci]`.
[^ts-client]: `src/ts/vertebra-client/tsup.config.ts` and `src/ts/vertebra-client/src/`.
[^py-skill]: `.agents/skills/python-framework/SKILL.md`
[^workflow]: `.agents/bundles/knowledge/workflow.md`
