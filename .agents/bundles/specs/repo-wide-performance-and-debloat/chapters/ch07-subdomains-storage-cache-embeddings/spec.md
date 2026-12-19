---
type: Spec
parent_flow: repo-wide-performance-and-debloat
chapter_id: ch07-subdomains-storage-cache-embeddings
title: "Subdomains, Storage, Cache, Embeddings, and Testing"
description: "Optimize hot paths, eliminate free-threaded 3.14t/3.15t lock contention and races, and execute non-breaking code reduction (-6,630 to -7,500 prod LOC) across queues, security, auth, frontend, email, cache, storage, embeddings, and testing."
status: stable
state: planned
planning_quality: standard
planning_degraded_reason: null
planning_status: complete
depends_on_chapters:
  - ch03-rust-db-resp-storage-bundler
  - ch04-python-core-server-pipeline
replan_trigger: null
plan_revision: 3
plan_commit: f9db7db3
current_task: null
last_verified_checkpoint: null
last_reviewed_commit: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T21:00:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: repo-audit
    resource: repo:.agents/bundles/specs/repo-wide-performance-and-debloat/research/repo-wide-performance-and-debloat_20261219.md
    title: "Repo-wide performance, correctness, and non-breaking debloat audit"
  - id: queues-core
    resource: repo:src/py/vertebra/framework/queues/backends/core.py::SharedQueueBackend
    title: "SHM queue double full-table scan and DLQ-before-result lookup"
  - id: queues-resp
    resource: repo:src/py/vertebra/framework/queues/backends/resp.py::RESPStreamQueueBackend
    title: "RESP stream queue multi-RTT dequeue and 40k-entry get_task scan"
  - id: queues-sql
    resource: repo:src/py/vertebra/framework/queues/backends/sql.py::_SqlQueueBackendBase
    title: "Shared SQL queue base and caller-owned store closure"
  - id: queues-runner
    resource: repo:src/py/vertebra/framework/queues/runner.py::WorkerRunner
    title: "Per-envelope 2-task heartbeat wrapper and ungated scheduler ticks"
  - id: sec-plugin
    resource: repo:src/py/vertebra/framework/security/plugin/core.py::SecurityPlugin
    title: "Repeated route plan lookups and per-request reflection cookie scans"
  - id: sec-rate-limit
    resource: repo:src/py/vertebra/framework/security/rate_limit.py::KVRateLimitStore
    title: "Global asyncio.Lock held across remote RTTs and O(N) memory eviction"
  - id: auth-oauth
    resource: repo:src/py/vertebra/framework/auth/oauth.py::verify_apple_notification
    title: "Uncached Apple webhook JWKSVerifier construction per call"
  - id: frontend-inertia
    resource: repo:src/py/vertebra/framework/frontend/inertia/__init__.py::InertiaMiddleware
    title: "Uncached Inertia disk manifest hash and serial async prop resolution"
  - id: email-providers
    resource: repo:src/py/vertebra/framework/email/providers.py::UrllibHttpTransportClient
    title: "Unpooled urllib email transports and duplicated REST provider classes"
  - id: cache-backends
    resource: repo:src/py/vertebra/cache/backends.py::_AsyncRespBackend
    title: "Serial async get_many, 2-RTT get_with_ttl, and object-store delete/incr"
  - id: storage-files
    resource: repo:src/py/vertebra/storage/files.py::SyncWritableFile
    title: "Quadratic bytes concat in _read_verified and memmove in _take_part"
  - id: embeddings-base
    resource: repo:src/py/vertebra/embeddings/_base.py::Embedder
    title: "Boxed float round-trip on VectorView cache hits in embed_many"
  - id: testing-common
    resource: repo:src/py/vertebra/testing/_common.py::_BaseTestClient
    title: "Duplicate radix route resolution per request in test client"
tags:
  - queues
  - security
  - auth
  - frontend
  - email
  - cache
  - storage
  - embeddings
---

# Subdomains, Storage, Cache, Embeddings, and Testing

<!-- truth: start -->
- **Chapter ID**: `ch07-subdomains-storage-cache-embeddings` (`parent_flow: repo-wide-performance-and-debloat`, `plan_commit: f9db7db3`, 12 tasks `ch07:t01`..`ch07:t12`).
- **Chapter Dependencies**: `ch03-rust-db-resp-storage-bundler`, `ch04-python-core-server-pipeline`.
- **Cross-Chapter Task Edges**: `ch07:t02` depends on `ch05:t13` (shared queue test suites `test_sql_queue_base.py`, `spanner/test_queue.py`, `mongodb/test_queue.py`); `ch07:t05` depends on `ch05:t04` (`SQLSpecRateLimitStore` non-overlap in `security/rate_limit.py`); `ch07:t07` and `ch07:t09` depend on `ch01:t07` (`frontend/ssr/__init__.py` pipe drain, `cache/backends.py` `-2` TTL bug); `ch07:t08` depends on `ch01:t08` (`email/providers.py` Mailgun MIME sanitization); `ch07:t11` depends on `ch02:t07` (`VectorBatchView::from_flat_f32` PEP 3118 `PyBuffer<f32>` / `from_f32_bytes`); `ch07:t06` depends on `ch07:t04` (`JWKSVerifier` loop-safe lock). Downstream `ch08:t07` depends on `ch07:t07` (`frontend/assets.py`), and `ch08:t09`/`ch08:t10` wait on all `ch07:t01`..`ch07:t12`.
- **Performance Targets**: 5–50x SHM queue dequeue, 5–8x RESP queue dequeue, +30–50% security/auth request throughput, pooled async HTTP for email/SSR/remote embeddings, lock-free SHM L1 cache reads and 1-RTT pipelined async RESP cache, linear-time storage streaming buffers, zero-copy `VectorView` cache hits, and single-radix `TestClient` dispatch.
- **Non-Breaking LOC Target**: `-6,630 to -7,500` prod LOC across queues (`-1,080`), security (`-1,090`), auth (`-880`), frontend (`-510`), email (`-410`, ~19.5%), cache (`-940`, ~17.4%), storage (`-750`), embeddings (`-270`), and testing (`-700`).
- **Disjoint Ownership**: All 12 tasks own strictly disjoint `files:` and `tests:` sets so independent workers can execute concurrently.
- **Fast Chapter Gate (`< 60s`)**: Scoped `uv run --no-sync ruff check`, `uv run --no-sync mypy`, and targeted `uv run --no-sync pytest -q --tb=short` (reserving full repo checks, wheel checks, and live DB conformance for `/flow finish`).
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

Vertebra's nine application-layer subdomains and runtime libraries span `68,075` production Python lines[^repo-audit]. Source inspection identified repeated hot-path overhead, free-threaded Python `3.14t`/`3.15t` lock hazards, blocking I/O on async loops, and substantial cross-provider boilerplate:

1. **Queues**: `SharedQueueBackend.dequeue()` runs two full SHM scans per poll and `get_task()` scans DLQ records before O(1) `res:` lookups[^queues-core]. `RESPStreamQueueBackend.dequeue()` issues `promote_scheduled()`, `XGROUP CREATE`, `XAUTOCLAIM`, and `XREADGROUP` every poll, while `get_task()` scans up to 40,000 stream entries before returning an already-fetched `result_rec`[^queues-resp]. Seven SQL/NoSQL queue backends duplicate lifecycle code, eagerly open dual pools, and close caller-owned stores[^queues-sql]. `WorkerRunner` spawns two tasks per job for heartbeats and ticks `CronScheduler` on every 50 ms poll[^queues-runner].
2. **Security & Auth**: `SecurityPlugin` recomputes participant lists, cookie-name reflection sets, and route plan lookups on every request[^sec-plugin]. `KVRateLimitStore`, `KVRefreshTokenStore`, and `FixedWindowOperationRateLimiter` hold one global `asyncio.Lock` across remote RTTs while five `Memory*Store` classes run full-table O(N) pruning under lock[^sec-rate-limit]. `verify_apple_notification` rebuilds a fresh `JWKSVerifier` per webhook[^auth-oauth], `LocalBearerIdentityResolver` repeats epoch RTTs, memory MFA/OAuth stores lack indexes, and `BufferedAPIKeyUsage.flush()` has a duplicate/loss race.
3. **Frontend & Email**: `InertiaMiddleware` hashes the disk manifest on every call and resolves async props serially[^frontend-inertia]. `AssetManifest.resolve_entry()` re-walks chunk graphs per request, `static.py` calls `realpath()` per file, `ViteBridge._early_hints` races across requests, sidecar SSR uses unpooled `urllib`, and `StdioIPCTransport` can leave partial frames on timeout. All seven REST/SES email transports run unpooled `urllib` in worker threads with sequential `send_batch()` and duplicated provider classes[^email-providers].
4. **Cache, Storage, Embeddings & Testing**: `SyncCacheStore` locks `_SHM_FANOUT_LOCK` on every L1 read and writes L1 before L2; `_AsyncRespBackend.get_many()` loops serially and `ObjectBackend.delete()` downloads full bodies[^cache-backends]. `storage/files.py` performs quadratic `bytes` concatenation and `bytearray` `memmove`[^storage-files], `AsyncObjectStore` executes blocking local FS calls on the event loop, and `_ObjectStoreSigner` mutates token caches without a lock. `Embedder.embed_many()` boxes `VectorView` cache hits into Python float lists[^embeddings-base], 3.14t subprocess mode skips micro-batching, and `_BaseTestClient` resolves the radix router twice per HTTP request[^testing-common].

### 1.2 Scope & Cross-Chapter Coordination

- **No overlap with `ch01`**: `ch01:t07` owns the `_SyncRespBackend.get_with_ttl` `-2` TTL bug (`src/py/vertebra/cache/backends.py::_SyncRespBackend.get_with_ttl` and `_BaseRespBackend._remaining_pttl`) and the `frontend/ssr/__init__.py` subprocess `stdout=PIPE`/`stderr=PIPE` deadlock. `ch01:t08` owns Mailgun MIME header/multipart sanitization (`src/py/vertebra/framework/email/providers.py::MailgunEmailTransport._build_multipart`). Tasks `ch07:t07`, `ch07:t08`, and `ch07:t09` declare explicit `depends_on` edges to those `ch01` tasks and build cleanly atop them.
- **Cross-chapter serialization with `ch02`, `ch05`, and `ch08`**:
  - `ch07:t05` depends on `ch05:t04` to serialize edits to `src/py/vertebra/framework/security/rate_limit.py`: `ch05:t04` owns `SQLSpecRateLimitStore` (pre-formatted SQL in `__init__` and `select_value` on hit paths), while `ch07:t05` modifies only the non-SQLSpec stores (`KVRateLimitStore`, `MemoryRateLimitStore`, and shared store lock/pruning helpers) without altering `SQLSpecRateLimitStore`.
  - `ch07:t02` depends on `ch05:t13` to serialize shared test files (`src/py/tests/unit/db/driver/test_sql_queue_base.py`, `src/py/tests/unit/db/adapters/spanner/test_queue.py`, and `src/py/tests/unit/db/adapters/mongodb/test_queue.py`).
  - `ch07:t11` depends on `ch02:t07` so `Embedder.embed_many()` consumes `VectorBatchView::from_flat_f32` PEP 3118 `PyBuffer<f32>` / `from_f32_bytes` directly without Python float boxing.
  - Downstream `ch08:t07` depends on `ch07:t07` before updating `_FALLBACK_CLIENT_SUBPATHS` in `src/py/vertebra/framework/frontend/assets.py`.
- **No public API breakage**: Every public class, function, re-export, `__all__`, typed constructor signature, exception type, and protocol remains backward compatible.

## 2. Requirements, Concrete Contracts & Architecture

### Requirements

- **R7.1 — Queue Backend Hot Paths & Concurrency (`ch07:t01`)**: Fuse `SharedQueueBackend.dequeue()` into a single `list_records("task:")` pass and check `res:` before scanning `dlq:` in `get_task()`. Cache RESP consumer groups, throttle `promote_scheduled`/`xautoclaim`, pipeline `ack` and cache Lua `EVALSHA`, and short-circuit `get_task()` on `result_rec`. Guard `MemoryQueueBackend` mutable structures with `threading.Lock`.
- **R7.2 — SQL/NoSQL Queue Backend Consolidation & Pool Safety (`ch07:t02`)**: Consolidate shared lifecycle, store binding, and CRUD delegation across SQL/NoSQL backends onto `_SqlQueueBackendBase` (`~-1,080` LOC). Defer sync pool creation until first synchronous call, track store/driver ownership so `close()` skips caller-owned stores, and lock `_schema_ready` initialization.
- **R7.3 — Queue Runner, Scheduler, Events & Service DI (`ch07:t03`)**: Gate `CronScheduler.tick()` by interval and cache `CronExpression`/`ZoneInfo`. Replace per-job 2-task heartbeats with one runner-level batched heartbeat timer. Cache task DI/payload metadata, skip `DIContext` for zero-DI tasks, support opt-in/batched events, bound `_results_cache`, and lock `QueueEventLog`, `_results_cache`, `_running_tasks`, `_running_contexts`, and `_active_identities`.
- **R7.4 — Security Request Pipeline, JWKS & CSP (`ch07:t04`)**: Precompute `SecurityRuntimePlan` participant order and `security_cookie_names` / session prefixes, cache `(route, plan)` on `request.state`, materialize headers lazily, and memoize `SecurityContext.effective_authorization`. Index `JWKSVerifier` keys by `kid`, remove double header decode, use loop-safe async locks, and pre-compile CSP nonce templates.
- **R7.5 — Security Stores, Concurrency, Pruning & Crypto (`ch07:t05`)**: Cache `AESGCM` instances in `AESGCMSecretProtector`. Replace single global `asyncio.Lock` held across remote RTTs in `KVRateLimitStore`, `KVRefreshTokenStore`, and `FixedWindowOperationRateLimiter` with per-key striped/loop-safe locks or atomic store fast paths. Replace O(N) full-table pruning under lock in five `Memory*Store` classes with bounded amortized pruning, plus security debloat (`-1,090` LOC across `t04`+`t05`).
- **R7.6 — Auth JWKS Caching, Indexing & Races (`ch07:t06`)**: Cache Apple webhook `JWKSVerifier` instances, eliminate duplicate `LocalBearerIdentityResolver` epoch RTT when `epoch_store is accounts`, index `MemoryMFAStore`, `MemoryMFALoginChallengeStore` (with bounded expiration), and `MemoryOAuthAccountStore`, fix `BufferedAPIKeyUsage.flush()` duplicate/loss race, use loop-safe OAuth refresh locks, and trim `-880` LOC.
- **R7.7 — Frontend Inertia, Assets, Static, Vite & SSR (`ch07:t07`)**: Cache Inertia manifest hash by `(path, mtime_ns, size)` and gather async props concurrently. Cache `AssetManifest.resolve_entry()` graph walks, cache `static.py` canonical roots and non-nonce SPA shells, fix `ViteBridge._early_hints` via `ContextVar`, pool sidecar SSR HTTP clients, make `StdioIPCTransport` writes cancel/timeout frame-safe, and trim `-510` LOC.
- **R7.8 — Email Pooled Transports, Concurrent Batch & SMTP (`ch07:t08`)**: Switch all seven REST/SES transports to pooled `AsyncHttpClient` (retaining `UrllibHttpTransportClient` export), add bounded concurrent `send_batch()`, extract `_JsonRestEmailTransport` (`-410` LOC, ~19.5%), cache SMTP `ssl.SSLContext`, drop per-send `NOOP`, and wrap reconnect errors in `EmailDeliveryError`.
- **R7.9 — Cache Lock-Free SHM L1, Pipelined RESP & Object Store (`ch07:t09`)**: Make SHM L1 reads lock-free when no invalidations are pending, pipeline `_AsyncRespBackend.get_many()` and 1-RTT `get_with_ttl()`, fix `SyncCacheStore` L1/L2 write order to L2-first, avoid body download in `ObjectBackend.delete()`, add `if_match` CAS loop in `ObjectBackend.incr()`, and trim `-940` LOC (~17.4%).
- **R7.10 — Storage Linear Buffers, Async FS & Signer Safety (`ch07:t10`)**: Replace O(N²) concat in `_read_verified` and `del buffer[:size]` memmove in `_take_part` with linear chunk/cursor buffers. Offload blocking FS operations in `AsyncObjectStore`, cache verified local parent paths instead of per-op `realpath()`, lock `_ObjectStoreSigner` token-cache initialization, and trim `-750` LOC.
- **R7.11 — Embeddings Zero-Copy Cache, 3.14t Batching & Pooled Remote (`ch07:t11`)**: Assemble `Embedder.embed_many()` cache hits from `memoryview` float32 buffers without `.to_list()` float boxing. Enable coalesced micro-batching for 3.14t subprocess quarantine and add a subprocess `readline()` timeout. Lock `FastEmbedder` model loading, pool `RemoteEmbedder` via `AsyncHttpClient`, replace `list.pop(idx)` with `deque` in `_google.py`, and trim `-270` LOC.
- **R7.12 — Testing Single-Radix Dispatch, Cached WS Routers & Headers (`ch07:t12`)**: Pass the resolved `_HttpResolution` from `_prepare_request()` into middleware dispatch to remove the second radix lookup. Cache precompiled PyO3 `Router` instances in `WebSocketTestRouter` and `CompiledTestMount`, index `ResponseHeaders.get_all()` directly, and trim `-700` LOC.

### Shared Contracts & Interfaces

- **Loop-safe per-key async lock helper** (`security/rate_limit.py`, `security/jwt.py`, `auth/oauth_accounts/services.py`): Locks bind lazily to `asyncio.get_running_loop()` via `WeakKeyDictionary[AbstractEventLoop, ...]` so multi-loop test suites and workers never fail with cross-loop `RuntimeError`.
- **`_JsonRestEmailTransport`** (`framework/email/providers.py`): Internal base extending `_RetryableRestTransport` implementing shared JSON encoding, auth header injection, retryable POST dispatch, receipt construction, and bounded concurrent `send_batch()` across Resend, SendGrid, Postmark, Brevo, and SparkPost.
- **`AsyncHttpTransportClient`** (`framework/email/providers.py`): Default `HttpTransportClient` wrapping `vertebra._vertebra.AsyncHttpClient` with connection pooling and `aclose()` lifecycle cleanup while preserving `UrllibHttpTransportClient` as an explicit fallback export.
- **Caller -> Interface -> Collaborator**:
  - `WorkerRunner` -> batched `heartbeat(task_ids)` -> `QueueBackend` / `AsyncQueueStore` (`renew_claims` or `heartbeat`).
  - `SecurityPlugin` guards + `before_send` -> cached `(route, SecurityRuntimePlan)` on `request.state` -> `SecurityContext.effective_authorization`.
  - `verify_apple_notification` -> cached `JWKSVerifier` (`security/jwt.py`) -> loop-safe single-flight JWKS refresh.
  - `AsyncCacheStore` / `SyncCacheStore` -> L2-first mutation -> L1 update/invalidation + lock-free SHM L1 fast path.
  - `Embedder.embed_many()` -> `VectorCache.lookup()` -> `memoryview` f32 byte assembly -> `VectorBatchView.from_flat_f32()`.

### Non-Goals / Out-of-Scope

- Do not re-implement `ch01:t07` (`src/py/vertebra/cache/backends.py::_SyncRespBackend.get_with_ttl` `-2` TTL fix, `frontend/ssr/__init__.py` pipe-drain fix), `ch01:t08` (`src/py/vertebra/framework/email/providers.py::MailgunEmailTransport._build_multipart` Mailgun MIME sanitization), or `ch05:t04` (`src/py/vertebra/framework/security/rate_limit.py::SQLSpecRateLimitStore` pre-formatted SQL and `select_value`).
- Do not modify Rust crates (`src/rs/`), PyO3 `.pyi` stubs, `pyproject.toml`, or TypeScript packages (`src/ts/`).
- Do not break public exports, constructor parameter names, exception hierarchies, or sync/async parity.

### Failure Modes / Invariants

- **Free-threaded `3.14t`/`3.15t` safety**: All shared mutable dicts, deques, sets, and lazy initializers in `MemoryQueueBackend`, `QueueEventLog`, `QueueService`, `FastEmbedder`, `_ObjectStoreSigner`, and `Memory*Store` classes guard mutations with `threading.Lock` without holding locks across network/disk awaits.
- **Multi-event-loop safety**: No long-lived object stores a bare `asyncio.Lock` or `asyncio.Semaphore` instantiated in `__init__` across arbitrary event loops; locks resolve per running loop.
- **Security invariants**: Cached `static.py` and `storage/_common.py` local path checks must reject symlinks escaping the root and protected build metadata files with identical error semantics.
- **Fencing & cancellation safety**: Batched runner heartbeats must still cancel individual tasks on claim loss or cancel request; `StdioIPCTransport` must tear down/restart a worker subprocess if cancellation or timeout interrupts an in-progress stdin frame write.
- **L1/L2 cache consistency**: `SyncCacheStore` writes L2 before updating L1 so an L2 failure never leaves stale or phantom data in L1.

## 3. Documentation & OKF Knowledge Plan

Tracking `[0/6 files documented]` (rolled up into root `spec.md` §3 and synchronized in present tense by `ch08:t09` after `ch07:t01`..`ch07:t12` complete):

- [ ] `.agents/bundles/knowledge/domains/framework/distributed-queues-and-email.md` (`ch08:t09`) — Document single-pass SHM dequeue, throttled RESP dequeue, runner batched heartbeats, lazy SQL queue pools, and pooled `AsyncHttpClient` email transports.
- [ ] `.agents/bundles/knowledge/domains/framework/subdomains.md` (`ch08:t09`) — Document precomputed `SecurityRuntimePlan`, striped KV locks, cached Apple JWKS, cached Inertia/AssetManifest resolution, and `ViteBridge` `ContextVar` early hints.
- [ ] `.agents/bundles/knowledge/domains/framework/plugin-limitations.md` (`ch08:t09`) — Retire resolved built-in security, Inertia, queue, and static plugin limitations.
- [ ] `.agents/bundles/knowledge/domains/storage/object-storage.md` (`ch08:t09`) — Document linear `files.py` buffers, async local FS offloading, cached local root checks, and locked `_ObjectStoreSigner` token caches.
- [ ] `.agents/bundles/knowledge/domains/storage/object-storage-limitations.md` (`ch08:t09`) — Retire resolved streaming buffer and async FS blocking limitations.
- [ ] `.agents/bundles/knowledge/domains/agent/embeddings-and-vectors.md` (`ch08:t09`) — Document zero-copy `VectorView` cache assembly via `VectorBatchView::from_flat_f32` PEP 3118 buffer ingestion, 3.14t subprocess micro-batching, and pooled `RemoteEmbedder`.

## 4. Requirement-to-Task Traceability Matrix

| Req | Task ID | Owning Files | Verification Strategy |
|---|---|---|---|
| R7.1 | `ch07:t01` | `queues/backends/{core,resp,memory,redis,valkey}.py` | `behavior_tdd` + 3.14t concurrency |
| R7.2 | `ch07:t02` | `queues/backends/{sql,sqlite,duckdb,postgres,mysql,mssql,oracle,spanner,mongodb}.py` | `behavior_tdd` + ownership/lazy-pool tests |
| R7.3 | `ch07:t03` | `queues/{runner,scheduler,events,service/*}.py` | `behavior_tdd` + batched heartbeat/DI tests |
| R7.4 | `ch07:t04` | `security/{plugin/core,plugin/mechanisms,principal,surface,policy,jwt,headers,csrf}.py` | `behavior_tdd` + loop-safe JWKS tests |
| R7.5 | `ch07:t05` | `security/{crypto,sessions,rate_limit,operations,_refresh_stores,revocation,step_up}.py` | `behavior_tdd` + contention/pruning tests |
| R7.6 | `ch07:t06` | `auth/{_common,oauth,local,mfa,api_keys,passkeys,oauth_accounts/*,accounts/memory}.py` | `regression_tdd` + flush/index tests |
| R7.7 | `ch07:t07` | `frontend/{inertia/__init__,assets,static,vite,ssr/__init__,ssr/_ipc}.py` | `behavior_tdd` + cancel-framing/race tests |
| R7.8 | `ch07:t08` | `email/{base,providers,ses,smtp}.py` | `behavior_tdd` + pooled/batch/reconnect tests |
| R7.9 | `ch07:t09` | `cache/{_sync,_async,backends,_memory,_sql}.py` | `behavior_tdd` + cache adapter check |
| R7.10 | `ch07:t10` | `storage/{files,_sync,_async,_common,signing}.py` | `behavior_tdd` + storage adapter check |
| R7.11 | `ch07:t11` | `embeddings/{_base,_local,_broker,_remote,_google}.py` | `behavior_tdd` + 3.14t batch/timeout tests |
| R7.12 | `ch07:t12` | `testing/{_common,_websocket,_mounts,_response,_sync,_async}.py` | `behavior_tdd` + TestClient dispatch tests |

## 5. Implementation Plan

- [ ] `ch07:t01` — Optimize SHM, RESP, and Memory queue backends and add 3.14t locking (`tasks/t01-queues-shm-resp-memory-hotpaths.md`)
- [ ] `ch07:t02` — Consolidate SQL/NoSQL queue backends, lazy pools, store ownership, and schema locks (`tasks/t02-queues-sql-nosql-consolidation-and-pools.md`)
- [ ] `ch07:t03` — Optimize queue runner heartbeats, scheduler gating, events, and service DI/cache (`tasks/t03-queues-runner-scheduler-events-and-di.md`)
- [ ] `ch07:t04` — Precompute SecurityRuntimePlan, lazy headers, memoized authz, kid-indexed JWKS, and CSP templates (`tasks/t04-security-runtime-plan-jwks-and-headers.md`)
- [ ] `ch07:t05` — Stripe KV security locks, bound Memory*Store pruning, and cache AESGCM ciphers (`tasks/t05-security-stores-locks-pruning-and-crypto.md`)
- [ ] `ch07:t06` — Cache Apple JWKS, trim local Bearer RTT, index auth stores, and fix API-key flush & OAuth locks (`tasks/t06-auth-jwks-local-mfa-apikeys-and-oauth.md`)
- [ ] `ch07:t07` — Cache Inertia/AssetManifest/static, fix ViteBridge early hints, pool sidecar SSR, and harden StdioIPC (`tasks/t07-frontend-inertia-assets-static-vite-ssr.md`)
- [ ] `ch07:t08` — Pool email HTTP transports, parallelize send_batch, harden SMTP, and extract _JsonRestEmailTransport (`tasks/t08-email-pooled-transports-batch-and-smtp.md`)
- [ ] `ch07:t09` — Make SHM L1 lock-free, pipeline async RESP cache, fix SyncCacheStore order, and optimize ObjectBackend (`tasks/t09-cache-lockfree-shm-resp-pipeline-and-object.md`)
- [ ] `ch07:t10` — Fix quadratic storage buffers, offload async FS calls, cache local root checks, and lock signer (`tasks/t10-storage-linear-buffers-async-fs-and-signer.md`)
- [ ] `ch07:t11` — Zero-copy VectorView cache hits, 3.14t subprocess micro-batching, FastEmbedder lock, and pooled RemoteEmbedder (`tasks/t11-embeddings-zerocopy-batching-and-pool.md`)
- [ ] `ch07:t12` — Single-radix TestClient dispatch, cached WebSocket/mount routers, and indexed ResponseHeaders (`tasks/t12-testing-single-radix-ws-cache-and-headers.md`)

### Fast Chapter Gate (`< 60s`)

Run scoped static checks and representative subdomain unit tests after completing chapter edits:

```bash
uv run --no-sync ruff check src/py/vertebra/framework/queues src/py/vertebra/framework/security src/py/vertebra/framework/auth src/py/vertebra/framework/frontend src/py/vertebra/framework/email src/py/vertebra/cache src/py/vertebra/storage src/py/vertebra/embeddings src/py/vertebra/testing
uv run --no-sync mypy src/py/vertebra/framework/queues src/py/vertebra/framework/security src/py/vertebra/framework/auth src/py/vertebra/framework/frontend src/py/vertebra/framework/email src/py/vertebra/cache src/py/vertebra/storage src/py/vertebra/embeddings src/py/vertebra/testing
uv run --no-sync pytest src/py/tests/unit/framework/test_queue_backends_and_channels.py src/py/tests/unit/framework/test_queue_worker_and_scheduler.py src/py/tests/unit/framework/security/test_plugin.py src/py/tests/unit/framework/security/test_rate_limit.py src/py/tests/unit/framework/auth/test_local_accounts_mfa_api_keys.py src/py/tests/unit/framework/test_inertia_middleware.py src/py/tests/unit/framework/test_email_providers.py src/py/tests/unit/cache/test_cache.py src/py/tests/unit/storage/test_storage_core_and_ranges.py src/py/tests/unit/embeddings/test_vector_views.py src/py/tests/unit/testing/test_client.py -q --tb=short
```

## 6. Current State & Remaining Plan Snapshot

- **State**: `planned` (`status: stable`, `plan_revision: 3`, `plan_commit: f9db7db3`).
- **Remaining tasks**: `ch07:t01` through `ch07:t12` (`0/12` completed).
- **Parallel dispatch profile**: Tasks `t01`, `t03`, `t04`, `t10`, and `t12` have zero cross-chapter task blockers once `ch03`/`ch04` finish; `t06` runs after `t04`; `t07`, `t08`, and `t09` unlock once `ch01:t07` and `ch01:t08` complete; `t11` runs after `ch02:t07`; `t02` and `t05` run after `ch05:t13` and `ch05:t04` respectively.

[^repo-audit]: `repo:.agents/bundles/specs/repo-wide-performance-and-debloat/research/repo-wide-performance-and-debloat_20261219.md`
[^queues-core]: `repo:src/py/vertebra/framework/queues/backends/core.py::SharedQueueBackend`
[^queues-resp]: `repo:src/py/vertebra/framework/queues/backends/resp.py::RESPStreamQueueBackend`
[^queues-sql]: `repo:src/py/vertebra/framework/queues/backends/sql.py::_SqlQueueBackendBase`
[^queues-runner]: `repo:src/py/vertebra/framework/queues/runner.py::WorkerRunner`
[^sec-plugin]: `repo:src/py/vertebra/framework/security/plugin/core.py::SecurityPlugin`
[^sec-rate-limit]: `repo:src/py/vertebra/framework/security/rate_limit.py::KVRateLimitStore`
[^auth-oauth]: `repo:src/py/vertebra/framework/auth/oauth.py::verify_apple_notification`
[^frontend-inertia]: `repo:src/py/vertebra/framework/frontend/inertia/__init__.py::InertiaMiddleware`
[^email-providers]: `repo:src/py/vertebra/framework/email/providers.py::UrllibHttpTransportClient`
[^cache-backends]: `repo:src/py/vertebra/cache/backends.py::_AsyncRespBackend`
[^storage-files]: `repo:src/py/vertebra/storage/files.py::SyncWritableFile`
[^embeddings-base]: `repo:src/py/vertebra/embeddings/_base.py::Embedder`
[^testing-common]: `repo:src/py/vertebra/testing/_common.py::_BaseTestClient`
