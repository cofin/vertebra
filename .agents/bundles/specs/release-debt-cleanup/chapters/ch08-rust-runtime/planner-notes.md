# Planner Notes: ch08-rust-runtime

## Files Written

- `chapters/ch08-rust-runtime/spec.md`
- `chapters/ch08-rust-runtime/tasks/t01-delete-dead-core-pub-and-guards.md`
- `chapters/ch08-rust-runtime/tasks/t02-delete-dead-http-and-py-pub.md`
- `chapters/ch08-rust-runtime/tasks/t03-collapse-broker-wrapper-ladders.md`
- `chapters/ch08-rust-runtime/tasks/t04-collapse-shm-dispatcher-ladders.md`
- `chapters/ch08-rust-runtime/tasks/t05-collapse-response-sse-asset-ladders.md`
- `chapters/ch08-rust-runtime/tasks/t06-collapse-storage-signing-ladders.md`
- `chapters/ch08-rust-runtime/tasks/t07-share-crypto-time-loopback-helpers.md`
- `chapters/ch08-rust-runtime/tasks/t08-share-sigv4-primitives.md`
- `chapters/ch08-rust-runtime/tasks/t09-decompose-dispatch-request-inner.md`
- `chapters/ch08-rust-runtime/tasks/t10-share-storage-store-twin-bodies.md`
- `chapters/ch08-rust-runtime/tasks/t11-rename-native-identifiers.md`
- `chapters/ch08-rust-runtime/tasks/t12-audit-core-channel-shm-transport.md`
- `chapters/ch08-rust-runtime/tasks/t13-audit-http-and-bundler.md`
- `chapters/ch08-rust-runtime/tasks/t14-split-broker-module.md`
- `chapters/ch08-rust-runtime/tasks/t15-split-gcp-auth-module.md`
- `chapters/ch08-rust-runtime/tasks/t16-split-py-db-module.md`
- `chapters/ch08-rust-runtime/tasks/t17-split-py-asgi-module.md`
- `chapters/ch08-rust-runtime/tasks/t18-split-storage-store-module.md`
- `chapters/ch08-rust-runtime/tasks/t19-split-storage-engine-tests.md`
- `chapters/ch08-rust-runtime/tasks/t20-drop-raw-response-double-encode.md`
- `chapters/ch08-rust-runtime/tasks/t21-recover-poisoned-mutexes.md`
- `chapters/ch08-rust-runtime/tasks/t22-remove-header-v1-and-rename-callback.md`
- `chapters/ch08-rust-runtime/tasks/t23-delete-knowledge-named-dead-pub.md`
- `chapters/ch08-rust-runtime/tasks/t24-sync-knowledge-and-docs.md`
- `chapters/ch08-rust-runtime/tasks/t25-native-rate-limiter-introspection.md`

## Task Summaries

- `t01` — Delete eight scan-confirmed dead vertebra-core pub items and the bench-only `guards` module with its bench target; keep `VECTOR_FLAG_L2_NORMALIZED` (`vector.rs:16`).
- `t02` — Delete seven scan-confirmed dead pub items in vertebra-http and vertebra-py; `run_with_collector` goes to `t23`.
- `t03` — Fold `broker.rs` opener and constructor ladders; delete restating comments and `Task 2.1` banners.
- `t04` — Delete dead `ShmDispatcher::dispatch_shm`; fold dispatcher constructor and dispatch ladders; bench before and after.
- `t05` — Fold `handle`/`handle_buffered` peer ladders; keep `SseEvent::with_retry_ms` and `SseEvent::with_comment` (`pub(crate)`) with their tests; narrow remaining SSE, asset, and backpressure test-only pub items.
- `t06` — Fold `HmacSigner` sign/verify pairs and the `sign_gcs_v4_*` ladders in storage `signing.rs`.
- `t07` — One `hmac_sha256`, `sha256_hex`, `unix_now_ms`, and two loopback helpers in `vertebra-core/src/util.rs`.
- `t08` — One ungated `vertebra-core/src/sigv4.rs` with SigV4 primitives for three signers; vectors unchanged.
- `t09` — Split `dispatch_request_inner` into ordered interceptors (plain `fn` for sync interceptors, `Box::pin` for cold async ones); one route lookup; zero-alloc `strip_untrusted_proxy_headers` in `tls.rs`; precomputed `OpenApiCache::content_length`; bench before and after.
- `t10` — Private sync runner and option builders shared by the storage store twins; Python signatures unchanged.
- `t11` — Rename Rust-internal `Native*` names in vertebra-py and `ollama.rs`.
- `t12` — Concrete cuts in `channel.rs`, `shm.rs`, `transport/mod.rs`, and `queue_ring.rs` (keeping SHM asserts, `SAFETY`, and `Ordering::` untouched).
- `t13` — Concrete cuts and zero-alloc SSE/asset improvements in `assets.rs`, `sse.rs`, `config.rs`, and `vertebra-bundler` (`lib.rs`, `ssr.rs`, `bundler.rs`, `hmr.rs`).
- `t14` — Pure move of `broker.rs` into `broker/{mod,lease,statement_cache,cache}.rs`.
- `t15` — Pure move of `gcp_auth.rs` into `gcp_auth/{mod,source,aws_subject_token,cache,http,capsule}.rs`.
- `t16` — Pure move of vertebra-py `db.rs` into `db/{mod,dialers,arrow_ipc,arrow_py,cursor,codecs}.rs`.
- `t17` — Pure move of vertebra-py `asgi.rs` into `asgi/{mod,scope,awaitables,protocol,finalize,stepped,batch}.rs`.
- `t18` — Pure move of storage `store.rs` into `store/{mod,error,digest,multipart,config,engine,gcs_compose}.rs`.
- `t19` — Pure move of `storage_engine_tests.rs` into a `tests/it/` binary by subject.
- `t20` — Approved (PA-21): `submit_raw_response` returns `None`, generalizes `encode_headers_compact` in `transport/mod.rs` for zero-alloc header passing, and deletes `ResponseSlot` and `AsgiRunner.last_trailer_frames`.
- `t21` — Approved (PA-22): recover poisoned locks with `unwrap_or_else(PoisonError::into_inner)` in all five crates.
- `t22` — Approved (PA-23): delete header-v1 detection; rename `_NativeBatchLoopCallback` to `_BatchLoopCallback`.
- `t23` — Approved (PA-36): delete seven dead pub items named in knowledge chapters (`recv_view`, `recv_view_timeout`, `recv_timeout_with`, `run_with_collector`, `spawn_stdout`, `SpanRecord`, `select_ring`).
- `t24` — Repoint knowledge chapter sources from split files and drop deleted symbols.
- `t25` — Expose `remaining` and `reset_after` on native `RateLimiter` in `vertebra-py/src/telemetry.rs` and `_vertebra.pyi` to unblock `ch02:t11`.

## Root Spec Issues

- **PA-36 item list.** The plan-time scan (`git grep -n -w -F <name> -- src tools docs .agents` over every `pub` item in the five runtime crates) finds seven dead items named in knowledge chapters. PA-36 names four of them; it also needs `AsyncLogCore::spawn_stdout`, `SpanRecord`, and `TieredRingSet::select_ring`. `ipc.rs::FLAG_COMPRESSED` also matches the scan and stays, because it reserves a documented wire flag bit.
- **Dead item outside `t01`/`t02` scope.** The same scan finds `vertebra-http/src/sse.rs::publish_raw` with only its definition. `t05` owns `sse.rs` but does not name it; add it to `t05` through `/flow:revise` if wanted.
- **`t03` and `vertebra-mssql`.** `vertebra-mssql/src/broker.rs` (ch09 scope) calls `ShmLeaseTable::required_size_with_statements` and `init_in_region_with_statements`, so `t03` keeps those names and deletes only the test-only short forms.
- **Cross-chapter ordering.** `ch08-rust-runtime` depends on `ch01-server-runtime` (guaranteeing `ch01:t20` baseline precedes Rust edits and `ch01:t18` precedes `ch08:t20` on `_runner.py`). `ch09-rust-drivers` depends on `ch08-rust-runtime`, cleanly serializing `t07`'s one-line import fix in `vertebra-postgres/src/cloud/material.rs` before `ch09:t02`.
- **PA-22 form.** ch08 uses the inline `unwrap_or_else(PoisonError::into_inner)` form with no helper trait, so ch09 needs no new dependency on vertebra-core. ch09 adopts the same form.
- **Rust hot-path benchmark.** The root spec names `make bench-micro`, which measures Python. `t09` also runs `cargo bench -p vertebra-http --bench server_throughput`. The root acceptance scenario may want to name the Rust bench for ch08 and ch09.

## Open Questions

- None; all PA rows in `ch08` are approved and `t12`/`t13` carry concrete `file:line` cut lists.
