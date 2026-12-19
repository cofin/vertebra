# Planner Notes — `ch07-subdomains-storage-cache-embeddings`

## Files Written

- `chapters/ch07-subdomains-storage-cache-embeddings/spec.md`
- `chapters/ch07-subdomains-storage-cache-embeddings/tasks/t01-queues-shm-resp-memory-hotpaths.md`
- `chapters/ch07-subdomains-storage-cache-embeddings/tasks/t02-queues-sql-nosql-consolidation-and-pools.md`
- `chapters/ch07-subdomains-storage-cache-embeddings/tasks/t03-queues-runner-scheduler-events-and-di.md`
- `chapters/ch07-subdomains-storage-cache-embeddings/tasks/t04-security-runtime-plan-jwks-and-headers.md`
- `chapters/ch07-subdomains-storage-cache-embeddings/tasks/t05-security-stores-locks-pruning-and-crypto.md`
- `chapters/ch07-subdomains-storage-cache-embeddings/tasks/t06-auth-jwks-local-mfa-apikeys-and-oauth.md`
- `chapters/ch07-subdomains-storage-cache-embeddings/tasks/t07-frontend-inertia-assets-static-vite-ssr.md`
- `chapters/ch07-subdomains-storage-cache-embeddings/tasks/t08-email-pooled-transports-batch-and-smtp.md`
- `chapters/ch07-subdomains-storage-cache-embeddings/tasks/t09-cache-lockfree-shm-resp-pipeline-and-object.md`
- `chapters/ch07-subdomains-storage-cache-embeddings/tasks/t10-storage-linear-buffers-async-fs-and-signer.md`
- `chapters/ch07-subdomains-storage-cache-embeddings/tasks/t11-embeddings-zerocopy-batching-and-pool.md`
- `chapters/ch07-subdomains-storage-cache-embeddings/tasks/t12-testing-single-radix-ws-cache-and-headers.md`

## Task Summaries

- `ch07:t01`: Single-pass SHM `dequeue()`, O(1) `res:` lookup before `dlq:` in `get_task()`, cached-group throttled pipelined RESP `dequeue()`/`ack()` with `EVALSHA` and `result_rec` short-circuit, and `threading.Lock` on `MemoryQueueBackend`.
- `ch07:t02`: Consolidate SQL/NoSQL queue backends onto `_SqlQueueBackendBase` (`~-1,080` LOC), defer sync pool creation until first sync call, preserve caller-owned stores on `close()`, and lock `_schema_ready` initialization.
- `ch07:t03`: Gate `CronScheduler.tick()` in `WorkerRunner.run()` with cached `CronExpression`/`ZoneInfo`, replace 2-task per-job heartbeats with one runner-level batched heartbeat timer, cache task DI/payload metadata with 0-DI `DIContext` skip, bound `_results_cache`, and lock `QueueEventLog`/`QueueService` registries.
- `ch07:t04`: Precompute `SecurityRuntimePlan.participant_names` and `security_cookie_names`, cache `(route, plan)` on `request.state`, materialize headers lazily, memoize `SecurityContext.effective_authorization`, index `JWKSVerifier` by `kid` with single header decode and loop-safe lock, and precompile CSP templates.
- `ch07:t05`: Cache `AESGCM` ciphers in `AESGCMSecretProtector`, replace global `asyncio.Lock` across remote RTTs in `KVRateLimitStore`/`KVRefreshTokenStore`/`FixedWindowOperationRateLimiter` with striped/per-key loop-safe locks, replace O(N) pruning in 5 `Memory*Store`s with bounded expiry heaps, and trim security boilerplate (`-1,090` LOC combined with `t04`).
- `ch07:t06`: Cache Apple webhook `JWKSVerifier` instances (depending on `ch07:t04` loop-safe lock), skip duplicate `LocalBearerIdentityResolver` epoch RTT when `epoch_store is accounts`, index `MemoryMFAStore`/`MemoryMFALoginChallengeStore`/`MemoryOAuthAccountStore` with bounded expiry, fix `BufferedAPIKeyUsage.flush()` duplicate/loss race, use loop-safe OAuth refresh locks, and trim `-880` LOC.
- `ch07:t07`: Cache Inertia disk manifest hash and gather async props, cache `AssetManifest.resolve_entry()` and `static.py` canonical roots/non-nonce shells, isolate `ViteBridge._early_hints` via `ContextVar`, pool sidecar SSR HTTP clients, harden `StdioIPCTransport` cancel/timeout framing, and trim `-510` LOC (depends on `ch01:t07`).
- `ch07:t08`: Switch all 7 REST/SES email transports to pooled `AsyncHttpClient`, parallelize `send_batch()`, extract `_JsonRestEmailTransport` (`-410` LOC = ~19.5%), cache SMTP `ssl.SSLContext`, drop per-send `NOOP`, and wrap reconnect errors in `EmailDeliveryError` (depends on `ch01:t08`).
- `ch07:t09`: Make SHM L1 reads lock-free when no invalidations are pending, pipeline `_AsyncRespBackend.get_many()` and 1-RTT `get_with_ttl()`, fix `SyncCacheStore` L2-first write order, avoid body downloads in `ObjectBackend.delete()`, add `if_match` CAS retries to `ObjectBackend.incr()`, and trim `-940` LOC (~17.4%, depends on `ch01:t07`).
- `ch07:t10`: Replace O(N²) `bytes` concat in `_read_verified` and `del buffer[:size]` memmove in `_take_part`, offload blocking local FS calls in `AsyncObjectStore`, skip per-op `os.path.realpath()` on clean local keys while keeping symlink rejection, lock `_ObjectStoreSigner` token-cache init, and trim `-750` LOC.
- `ch07:t11`: Assemble `Embedder.embed_many()` `VectorCache` hits via `memoryview` float32 bytes without `.to_list()` boxing, enable 3.14t subprocess micro-batching and `readline()` timeout, lock `FastEmbedder` model load, pool `RemoteEmbedder` via `AsyncHttpClient`, switch `_google.py` pending list to `deque`, and trim `-270` LOC.
- `ch07:t12`: Remove duplicate `_resolve_http` radix lookup in `_BaseTestClient`, cache precompiled PyO3 `Router` instances in `WebSocketTestRouter` and `CompiledTestMount`, index `ResponseHeaders.get_all()` in O(1), and trim `-700` LOC.

## Root Spec Issues

- **`VectorBatchView.from_flat_f32` zero-copy buffer fast path (`ch02` coordination)**: `_vertebra.pyi` currently exposes `VectorBatchView.from_flat_f32(values: Sequence[float], count, dimensions, ...)` rather than a dedicated `from_f32_bytes` / `from_views` constructor. `ch07:t11` assembles contiguous float32 bytes via `memoryview(vec).cast("B")` and passes a `memoryview(...).cast("f")` / `array.array("f")` buffer to `from_flat_f32` (or `from_f32_bytes` if `ch02` adds it). Verify during `ch02` whether `VectorBatchView.from_flat_f32` extracts PEP 3118 `f32` buffers directly without per-element Python float iteration, or expose a `from_f32_bytes` / `from_views` staticmethod in `ch02` so `ch07:t11` achieves full zero-copy FFI transfer.

## Open Questions

None.
