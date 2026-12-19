# Planner Notes — ch02-rust-ipc-http-pyo3

## Files Written

- `chapters/ch02-rust-ipc-http-pyo3/spec.md`
- `chapters/ch02-rust-ipc-http-pyo3/tasks/t01-core-ring-ipc-and-snapshot.md`
- `chapters/ch02-rust-ipc-http-pyo3/tasks/t02-core-cache-and-vector.md`
- `chapters/ch02-rust-ipc-http-pyo3/tasks/t03-core-py-async-bridge.md`
- `chapters/ch02-rust-ipc-http-pyo3/tasks/t04-core-outbound-and-cleanup.md`
- `chapters/ch02-rust-ipc-http-pyo3/tasks/t05-http-ingress-jwks-grpc-shm.md`
- `chapters/ch02-rust-ipc-http-pyo3/tasks/t06-http-offloads-pubsub-and-cleanup.md`
- `chapters/ch02-rust-ipc-http-pyo3/tasks/t07-py-headers-env-cache-and-batch.md`
- `chapters/ch02-rust-ipc-http-pyo3/tasks/t08-py-arrow-py-and-wire.md`
- `chapters/ch02-rust-ipc-http-pyo3/tasks/t09-py-msgspec-bridge-opt-and-debloat.md`
- `chapters/ch02-rust-ipc-http-pyo3/tasks/t10-py-finalize-wsgi-pool-and-cleanup.md`
- `chapters/ch02-rust-ipc-http-pyo3/planner-notes.md`

## Task Summaries

- `ch02:t01`: Fixes `active_tier_mask` post-write `SeqCst` ordering and drain fast path in `tiered.rs`, waiter-gates SPSC/MPMC futex counters and `should_notify_and_clear`, removes `MpmcRing::try_recv_batch` empty 64–256 KiB scratch buffer, adds `BatchSnapshot::has_reserved()`, and adds zero-allocation `validate_multipart_body`.
- `ch02:t02`: Gates `CLOCK_REF_BIT` `fetch_or` behind a read check and drops 856 B stack zero-init (`MaybeUninit`) in `SharedCache`/`ShmStatementCache`, adds zero-copy `SharedCache::get_with`/`try_get_inline_with`, hoists `l2_norm_f32(query)` in `vector.rs`, and removes per-token `String` allocs in `StaticTextEmbedder`.
- `ch02:t03`: Collapses per-op `py_async.rs` cancel allocations onto one `Arc<CancelState>`, dispatches off-thread `TaskAwaitable::drop` cancellation via `call_soon_threadsafe`, and adds a `CompletionRing` FD close hook for `asyncio` loop teardown.
- `ch02:t04`: Removes unconditional `tokio::task::yield_now().await` in `outbound/client.rs`, switches `outbound/lines.rs` to `memchr::memchr2`/`memchr`, and executes non-breaking deduplication across `outbound/provider/*`, `gcp_auth/*`, and `broker/lease/mod.rs` (`-1,800` to `-2,600` cumulative `vertebra-core` prod LOC).
- `ch02:t05`: Eliminates double proxy-header stripping (`response/mod.rs`, `tls.rs`), double multipart parse (`response/encode.rs`), unary gRPC task+mpsc wrapper (`body.rs`, `grpc.rs`), and verified JWT payload decode+re-encode (`jwks.rs`), and pools `dispatcher/shm_reader.rs` `Vec`s and `BytesMut` slabs.
- `ch02:t06`: Fixes `ShmBroadcastRing::read_since` torn read (`pubsub.rs`), removes per-request allocations in `compression.rs`, `cors.rs`, `http3.rs`, and `webtransport.rs`, and trims internal duplication across `vertebra-http` (`-1,200` to `-1,650` cumulative prod LOC).
- `ch02:t07`: Replaces process-global `PATH_PARAM_NAMES` `Mutex` (`headers.rs`) with a finalize-safe thread-local cache, caches `VERTEBRA_TRANSPORT_MODE` via an `AtomicU8` set by `init_transport` (preserving `monkeypatch.setenv` fallback when unset), serves `SharedCache` inline hits via `try_get_inline_with` without `Vec` copy or GIL bounce, and exposes `RequestBatch::has_reserved()` in `request.rs` and `_vertebra.pyi`.
- `ch02:t08`: Replaces per-cell 35-branch Arrow downcasts and Python datetime calls in `db/arrow_py.rs` and `db/cursor.rs` with column-dispatched CPython `PyDateTime` C-API hydration and cached `tzinfo`, and monomorphizes `db/arrow_wire.rs`.
- `ch02:t09`: Adds O(N) zero-alloc `Identity` fast path in `build_column_permutation_plan`, unifies duplicated `<= 32` stack-vs-heap vectorcall buffers into `SmallPyArgs`, and consolidates row-hydration loops in `msgspec_bridge.rs`.
- `ch02:t10`: Optimizes `asgi/finalize.rs` (3.14t-safe thread-local default JSON encoder, cached negative special-return check, zero-copy static headers/errors/`PyString`) and `wsgi/pool.rs` (reusable watchdog scratch `Vec`s), and consolidates duplicated runner boilerplate across `asgi/`, `rsgi/`, `wsgi/`, and `webtransport*` (`-2,400` to `-3,500` cumulative `vertebra-py` prod LOC).

## Root Spec Issues

- None. Confirmed three important implementation constraints during source inspection and encoded them cleanly inside `ch02` without requiring root spec changes:
  1. `VERTEBRA_TRANSPORT_MODE` is mutated via `monkeypatch.setenv` in `test_pubsub_bridge.py` and `test_discovery_documents.py` without calling `init_transport`, so `ch02:t07` uses an `AtomicU8` (`Unset | InProcess | Shm`) populated by `init_transport` with env fallback only while `Unset`.
  2. `VerifiedJwtClaims.claims: serde_json::Value` is a public struct field re-exported from `vertebra-http`, so `ch02:t05` adds `verify_headers_for_ingress` / `VerifiedJwtIngress` (zero `serde_json::Value` tree, zero base64 re-encode) for `response/mod.rs` while keeping `verify_token` and `VerifiedJwtClaims` backward compatible.
  3. `vertebra-core/Cargo.toml` does not yet list `memchr` directly (it is already in `Cargo.lock`), so `ch02:t04` adds `memchr = { version = "2", optional = true }` under `outbound-http`.

## Open Questions

- None.
