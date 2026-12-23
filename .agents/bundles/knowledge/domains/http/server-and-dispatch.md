---
type: Guide
title: "Rust HTTP Ingress, Batching & Dispatch Domain"
description: "Canonical vertebra-http types grouped by module, with what each owns and whether the server binary uses it."
status: stable
tags:
  - domains
  - http
  - dispatch
  - rust
generated:
  by: flow/0.26.0
  at: "2026-12-12T01:56:52Z"
verified:
  - by: agent:bb-executor
    at: "2026-12-23T17:12:00Z"
    commit: "8bfee76b0"
  - by: agent:flow-executor
    at: "2026-12-13T16:59:04Z"
    commit: d64def3b
  - by: agent:flow-learn
    at: "2026-12-12T01:56:52Z"
    commit: 565e5a797
  - by: agent:flow-learn
    at: "2026-12-10T22:36:00Z"
    commit: 045964f1
  - by: agent:flow-setup
    at: "2026-11-27T22:10:00Z"
    commit: f3b624a2
  - by: agent:flow-archive
    at: "2026-11-14T22:49:00Z"
    commit: ff9f78cb
  - by: agent:flow-executor
    at: "2026-11-14T22:27:00Z"
    commit: ff9f78cb
  - by: agent:flow-setup
    at: "2026-11-07T03:55:00Z"
    commit: 067fa901
  - by: agent:flow-setup
    at: "2026-11-04T04:33:00Z"
    commit: f741701
sources:
  - id: src-vertebra-http-src-dispatcher-streams-rs
    resource: repo:src/rs/vertebra-http/src/dispatcher/streams.rs
    title: Bounded response stream registry and worker lifecycle cleanup
  - id: src-vertebra-http-src-lib-rs
    resource: repo:src/rs/vertebra-http/src/lib.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/lib.rs)"
  - id: src-vertebra-http-src-config-rs
    resource: repo:src/rs/vertebra-http/src/config/mod.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/config/mod.rs)"
  - id: src-vertebra-http-src-server-rs
    resource: repo:src/rs/vertebra-http/src/server.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/server.rs)"
  - id: src-vertebra-http-src-response-rs
    resource: repo:src/rs/vertebra-http/src/response/mod.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/response/mod.rs)"
  - id: src-vertebra-http-src-routing-rs
    resource: repo:src/rs/vertebra-http/src/routing.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/routing.rs)"
  - id: src-vertebra-http-src-cors-rs
    resource: repo:src/rs/vertebra-http/src/cors.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/cors.rs)"
  - id: src-vertebra-http-src-compression-rs
    resource: repo:src/rs/vertebra-http/src/compression.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/compression.rs)"
  - id: src-vertebra-http-src-tls-rs
    resource: repo:src/rs/vertebra-http/src/tls.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/tls.rs)"
  - id: src-vertebra-http-src-batcher-rs
    resource: repo:src/rs/vertebra-http/src/batcher.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/batcher.rs)"
  - id: src-vertebra-http-src-dispatcher-mod-rs
    resource: repo:src/rs/vertebra-http/src/dispatcher/mod.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/dispatcher/mod.rs)"
  - id: src-vertebra-http-src-dispatcher-bridge-rs
    resource: repo:src/rs/vertebra-http/src/dispatcher/bridge.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/dispatcher/bridge.rs)"
  - id: src-vertebra-http-src-dispatcher-shm-rs
    resource: repo:src/rs/vertebra-http/src/dispatcher/shm.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/dispatcher/shm.rs)"
  - id: src-vertebra-http-src-dispatcher-direct-rs
    resource: repo:src/rs/vertebra-http/src/dispatcher/direct.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/dispatcher/direct.rs)"
  - id: src-vertebra-http-src-dispatcher-correlation-rs
    resource: repo:src/rs/vertebra-http/src/dispatcher/correlation.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/dispatcher/correlation.rs)"
  - id: src-vertebra-http-src-dispatcher-shm-reader-rs
    resource: repo:src/rs/vertebra-http/src/dispatcher/shm_reader.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/dispatcher/shm_reader.rs)"
  - id: src-vertebra-http-src-backpressure-rs
    resource: repo:src/rs/vertebra-http/src/backpressure.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/backpressure.rs)"
  - id: src-vertebra-http-src-workers-factory-rs
    resource: repo:src/rs/vertebra-http/src/workers/factory.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/workers/factory.rs)"
  - id: src-vertebra-http-src-assets-rs
    resource: repo:src/rs/vertebra-http/src/assets/mod.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/assets/mod.rs)"
  - id: src-vertebra-http-src-zpages-rs
    resource: repo:src/rs/vertebra-http/src/zpages.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/zpages.rs)"
  - id: src-vertebra-http-src-access-log-rs
    resource: repo:src/rs/vertebra-http/src/access_log.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/access_log.rs)"
  - id: src-vertebra-http-src-main-rs
    resource: repo:src/rs/vertebra-http/src/main.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/main.rs)"
---

# Rust HTTP Ingress, Batching & Dispatch Domain

<!-- truth: start -->
- `vertebra-http` packages `ServerConfig`, `ServerState`, `Router` (`matchit 0.9`), `RequestBatcher`, `Dispatcher` / `ShmDispatcher`, and `BackpressureController` as both a Rust library and the `vertebra-server` binary.
- Ingress offloads (CORS, compression, static mounts, OpenAPI cache, health, HMR) execute natively in Rust before Python worker dispatch.
- The native bridge and SHM reader route progressive response frames from Python workers, mounted ASGI/RSGI producers, and native `App` routes through bounded `ResponseStreamRegistry` channels [^src-vertebra-http-src-dispatcher-streams-rs].
<!-- truth: end -->

[`vertebra-http`](../../../../../src/rs/vertebra-http/src/lib.rs)[^src-vertebra-http-src-lib-rs] is both a library and the `vertebra-server` binary. The crate root re-exports `Batch`, `BatchLimit`, `PendingRequest`, `RequestBatcher`, `CorrelationId`, `InFlightRequests`, `HandlerId`, `RouteTable`, `Router`, and `RouterError`. Mechanics are in [HTTP Ingress](../../architecture/http/ingress-and-routing.md) and [Request Batching, Dispatch & Backpressure](../../architecture/http/batching-dispatch-and-backpressure.md); protocol and offload modules are listed in [Protocol and Offload Modules](../../architecture/http/protocol-and-offload-modules.md).

## Configuration, server, offloads, and responses

| Symbol | Module | Responsibility |
|---|---|---|
| [`ServerConfig`](../../../../../src/rs/vertebra-http/src/config/mod.rs)[^src-vertebra-http-src-config-rs] / `Topology` (`Embedded`, `Shm`) / `WorkerConfig` / `TlsConfig` / `StaticMountConfig` / `OpenApiCacheConfig` / `ZPagesConfig` | `vertebra_http::config` | Environment-driven configuration (`ServerConfig::from_env`, `apply_offload_json`, `enable_http3`, `validate_http3`, `compute_batcher_shard_count`). |
| [`ServerState`](../../../../../src/rs/vertebra-http/src/server.rs)[^src-vertebra-http-src-server-rs] / `StaticAssetMount` / `CompiledOpenApiCache` / `bind_listener` / `run_with_listener` / `run_with_listener_state` / `run_with_collector_state` | `vertebra_http::server` | `SO_REUSEADDR` / `SO_REUSEPORT` listener binding (`listen(2048)`), `TCP_NODELAY`, zero-peek tuned `http1::Builder` (or opt-in `VERTEBRA_H2C=1` `AutoBuilder`), optional TLS + UDP HTTP/3 (`http3_port`), cached offloads/z-pages, and graceful drain. |
| [`handle_with_peer_shard`](../../../../../src/rs/vertebra-http/src/response/mod.rs)[^src-vertebra-http-src-response-rs] / `handle_buffered` / `ResponseBody` / `HttpResponse` / `FrameReceiver` / `full_body` / `stream_body` | `vertebra_http::response` (`vertebra_http::body`) | Shared TCP/QUIC ingress pipeline (`HMR` -> health -> profile -> z-pages -> discovery -> SSE/WS -> CORS preflight -> OpenAPI -> static mounts -> admission -> route lookup -> `collect_bounded_body` / `decode_buffered_body` -> batcher -> offloads -> `Alt-Svc` -> circuit breaker -> access log). |
| [`AccessLogger`](../../../../../src/rs/vertebra-http/src/access_log.rs)[^src-vertebra-http-src-access-log-rs] / `AccessLogFormat` (`Common`, `Combined`, `Json`, `Tty { color }`, `Custom`) / `AccessLogEntry` | `vertebra_http::access_log` | Access log writer that defaults to `stderr` (`AccessLogger::new`; `with_writer` accepts another sink). `ServerConfig::from_env()` enables it by default only when `stderr` is a terminal; `VERTEBRA_ACCESS_LOG=0` (`false`, `off`, `no`) opts out, `1` (`true`, `on`, `yes`) opts in, and any other value is a format name or custom pattern. The format resolves from `VERTEBRA_ACCESS_LOG_FORMAT` (`tty`, `json`, `common`, `combined`, or a custom pattern), then `Json` when `VERTEBRA_LOG_FORMAT=json`, then `Tty` on a terminal (colored unless `NO_COLOR` is set), then `Combined`. |
| [`vertebra-server`](../../../../../src/rs/vertebra-http/src/main.rs)[^src-vertebra-http-src-main-rs] (`init_tracing`, `build_rust_log_filter`, `StartupFailure`) | `vertebra-http/src/main.rs` | Installs the `tracing_subscriber` on `stderr`. A non-blank `RUST_LOG` is used verbatim; when it is unset, `VERTEBRA_LOG_LEVEL` sets the level for the Vertebra crates while `hyper`, `h2`, `quinn`, and `rustls` stay at `warn`, and `VERTEBRA_LOG_FORMAT=json` selects JSON output instead of compact lines. Embedded Python workers call `configure_logging_from_env(preserve_user_handlers=True)` after the application import. An application import failure, an embedded worker `WorkerStartupError`, or an SHM worker startup failure logs its root cause once and returns `StartupFailure`, which `main` maps to `ExitCode` `78` (`EXIT_STARTUP_FAILURE`) without a second error dump. |
| [`ZPagesEndpoint`](../../../../../src/rs/vertebra-http/src/zpages.rs)[^src-vertebra-http-src-zpages-rs] / `ZPagesConfig` / `ZPagesRequest` / `WorkerZPageOutcome` / `merge_shm_zpages_responses` | `vertebra_http::zpages` | Opt-in `/taskz`, `/debug/zpages/tasks`, `/statusz`, `/varz`, `/rpcz`, `/brokerz`, and `/debug/zpages/broker` preflight auth (Bearer token or loopback) and SHM worker fan-out merging. |
| [`CorsOffloadConfig`](../../../../../src/rs/vertebra-http/src/cors.rs)[^src-vertebra-http-src-cors-rs] / `CompiledCorsOffload` / `append_vary_token` | `vertebra_http::cors` | Zero-GIL CORS preflight and response header injection with multi-token `Vary` preservation. |
| [`CompressionOffloadConfig`](../../../../../src/rs/vertebra-http/src/compression.rs)[^src-vertebra-http-src-compression-rs] / `CompressionBackend` | `vertebra_http::compression` | Zero-GIL `Zstd`/`Brotli`/`Gzip` response compression skipping incompressible `Content-Type`s and preserving `Vary`. |
| [`TlsAcceptor`](../../../../../src/rs/vertebra-http/src/tls.rs)[^src-vertebra-http-src-tls-rs] / `MtlsConfig` / `ClientAuthMode` / `ClientIdentity` | `vertebra_http::tls` (feature `tls`) | PEM loading, optional mTLS via `WebPkiClientVerifier`, ALPN `h2` and `http/1.1`, `peer_identity`, `rustls_config`. |

## Routing

| Symbol | Module | Responsibility |
|---|---|---|
| [`HandlerId`](../../../../../src/rs/vertebra-http/src/routing.rs)[^src-vertebra-http-src-routing-rs] (`u64`) / `MOUNT_HANDLER_BASE` / `ZPAGES_HANDLER_ID` / `handler_id` / `RouteTable` | `vertebra_http::routing` | FNV-1a handler IDs shared with Python, `MOUNT_HANDLER_BASE \| mount_idx` for every HTTP method, reserved `ZPAGES_HANDLER_ID`, and startup builder (`insert`, `insert_with_id`, `insert_mount_prefix`, `insert_mount_prefix_indexed`) over crate-private `RouteEntry` rows. |
| [`Router`](../../../../../src/rs/vertebra-http/src/routing.rs) / `RouteMatch` / `RouterError` (`NotFound`, `MethodNotAllowed`) | `vertebra_http::routing` | `Router::from_table` (the only constructor) builds one `matchit 0.9` tree per method via `vertebra_core::router::normalize_typed_path` and a longest-first mount prefix list beside them; zero-alloc `lookup_method` and `allowed_methods`. |

## Batching, dispatch, and correlation

| Symbol | Module | Responsibility |
|---|---|---|
| [`RequestBatcher`](../../../../../src/rs/vertebra-http/src/batcher.rs)[^src-vertebra-http-src-batcher-rs] / `BatchLimit` / `PendingRequest` / `PendingResponse` / `http_version_tag` | `vertebra_http::batcher` | Double-buffered opportunistic batcher (`spawn_pool`, `with_shard`; `1..8` shards, capacity `16,384`, `BatchLimit::default()` = `64`) draining ready requests and gating `yield_now().await` on `!rx.is_empty() \|\| rx.capacity() < rx.max_capacity()` into `Dispatcher::dispatch_requests_from_shard_with_scratch`. |
| [`Dispatcher`](../../../../../src/rs/vertebra-http/src/dispatcher/mod.rs)[^src-vertebra-http-src-dispatcher-mod-rs] / `DispatchBackend` (`Direct`, `Bridge`, `Shm`) / `BridgeCorrelation` | `vertebra_http::dispatcher` | Routes batches by backend; `BridgeCorrelation` uses 8 `Mutex<InFlightRequests>` shards, zero-copy `BatchBridge::submit_inprocess_batch`, direct `BatchResponseSink`/`ResponseSink` (`complete_many` / `complete_bridge_batch`) and bounded `StreamSink` completion, `register_pending` / `dispatch_single`, and `spawn_bridge_sweeper`. |
| [`ShmDispatcher`](../../../../../src/rs/vertebra-http/src/dispatcher/shm.rs)[^src-vertebra-http-src-dispatcher-shm-rs] / `ShmDispatchScratch` / `ShmTargetError` | `vertebra_http::dispatcher::shm` | Lock-free 1:1 shard-sticky worker routing (`home = shard_idx % worker_count`, MRU warm-worker affinity at `prev_active == 0`, least-loaded spillover when unhealthy/full/`in_flight > 64`), per-worker `healthy` and `in_flight` state, reusable `ShmDispatchScratch`, direct `try_send_with` slot serialization (`VQOV` overflow spill for `> 64 KiB`), targeted `dispatch_to_worker`, Dekker `notify_request_if_sleeping`, and 8 `Mutex<InFlightRequests>` shards. |
| [`InFlightRequests`](../../../../../src/rs/vertebra-http/src/dispatcher/correlation.rs)[^src-vertebra-http-src-dispatcher-correlation-rs] / `CorrelationId` | `vertebra_http::dispatcher::correlation` | Generation-tagged slab (`(generation << 32) \| (slot << 8) \| shard`): `insert`, `insert_with_now`, `take_completed`, `take_completed_with_worker`, `complete`, `take_expired`, `take_expired_with_worker`, `sweep_expired`, `take_for_worker`, `sweep_for_worker`. |
| [`ResponseReaderRegistry`](../../../../../src/rs/vertebra-http/src/dispatcher/shm_reader.rs)[^src-vertebra-http-src-dispatcher-shm-reader-rs] / `spawn_response_readers` | `vertebra_http::dispatcher::shm_reader` | Per-worker `AsyncFd` reader lifecycle (`spawn_all`, `stop_and_join_worker`, `stop_and_join_all`), flag-aware `drain_frames_with`, per-stream `StreamPumpTable` staging queues, unary completion batching, shutdown-aware backpressure, and Dekker sleep handshakes. |
| [`dispatch_direct_vec`](../../../../../src/rs/vertebra-http/src/dispatcher/direct.rs)[^src-vertebra-http-src-dispatcher-direct-rs] | `vertebra_http::dispatcher::direct` | Pushes drained `Vec<PendingRequest>` batches through the Direct-mode `mpsc::Sender<Batch>`; benchmark worker helpers (`DirectWorkerPool`, `AdaptiveWorkerConfig`, `run_adaptive_worker`) live in `src/rs/vertebra-http/benches/support/mod.rs`. |

## Native response stream lifecycle

[`ResponseStreamRegistry`](../../../../../src/rs/vertebra-http/src/dispatcher/streams.rs)[^src-vertebra-http-src-dispatcher-streams-rs] handles first frames, ordered data, trailers, final/error frames, and disconnected clients. Its default capacity is 64 frames per response. The embedded sink calls `deliver_blocking` from a producer outside Tokio; the SHM reader calls `Dispatcher::deliver_stream_frame(...).await`, which forwards to `ShmDispatcher::deliver_stream_frame` and the same registry implementation. No send drops a frame merely because the queue is full.

First frames complete their correlation as `PendingResponse::streaming`, removing the pending-request timeout entry. `StreamPumpTable` immediately tracks `sender.closed()`, `FrameReceiver` drop hooks, and returned per-stream credit grants (`StreamCreditRing`), pushing `ClosedStreamRing` and waking `control_notifier` right away on client disconnect while periodic `sweep_closed` reclaims any stragglers. Final or error frames close the channel, and `close_worker` unblocks active streams when a worker exits [^src-vertebra-http-src-dispatcher-streams-rs] [^src-vertebra-http-src-dispatcher-shm-reader-rs].

Python workers emit `ResponseStreamFrame` chunks through `submit_stream_frame` / `max_stream_frame_payload`, flushing mounted ASGI (`AsgiProtocol`, `AsgiSend`), RSGI (`RsgiHttpProtocol`), and native `App` (`server/dispatch/batch.py`, `StreamingStorageResponse`, `ArrowCursor`) responses progressively across both embedded `BatchBridge` and `Shm` topologies.

## Admission and worker processes

| Symbol | Module | Responsibility |
|---|---|---|
| [`BackpressureController`](../../../../../src/rs/vertebra-http/src/backpressure.rs)[^src-vertebra-http-src-backpressure-rs] / `BackpressureConfig` / `CircuitBreakerConfig` / `AdmissionPermit` / `RejectionReason` / `StreamGuard` / `BackpressureMetricsSnapshot` | `vertebra_http::backpressure` | Lock-free zero-`Arc` atomic admission permits with `SeqCst` wakeup barriers, priority-route bypass, and 4×16 sharded atomic sliding-window circuit breaker (`503` on saturation/timeout, `429` on open circuit). |
| [`EmbeddedSupervisor`](../../../../../src/rs/vertebra-http/src/workers/factory.rs)[^src-vertebra-http-src-workers-factory-rs] | `vertebra_http::workers::factory` | Multi-process `SO_REUSEPORT` supervisor for `Topology::Embedded` (`workers > 1`), pre-allocating shared SHM broker FDs, computing CPU-clamped per-worker `(tokio_threads, py_threads)`, forwarding signals, and respawning crashed children. |
| [`RingFactory`](../../../../../src/rs/vertebra-http/src/workers/factory.rs) / `Supervisor` / `WorkerLifecycle` / `cleanup_stale_shm` / `install_panic_cleanup_hook` | `vertebra_http::workers` (`factory`, `supervisor`) | Per-worker `RingPair` factory, SHM worker spawner (`python -m vertebra.supervisor._worker`), crash-backoff supervisor (`EXIT_STARTUP_FAILURE = 78`), and dead-owner `/dev/shm` cleanup helpers. |
| [`AssetManager`](../../../../../src/rs/vertebra-http/src/assets/mod.rs)[^src-vertebra-http-src-assets-rs] / `StaticAssetServeConfig` / `ManifestEntry` | `vertebra_http::assets` | Static file serving (sidecar compression, `ETag`/`304`, `Range`/`206`, SPA fallback) and Vite manifest resolver. |

Provenance sources: [^src-vertebra-http-src-dispatcher-bridge-rs].

[^src-vertebra-http-src-lib-rs]: `src/rs/vertebra-http/src/lib.rs` — Rust implementation module (src/rs/vertebra-http/src/lib.rs).
[^src-vertebra-http-src-config-rs]: `src/rs/vertebra-http/src/config/mod.rs` — Rust implementation module (src/rs/vertebra-http/src/config/mod.rs).
[^src-vertebra-http-src-server-rs]: `src/rs/vertebra-http/src/server.rs` — Rust implementation module (src/rs/vertebra-http/src/server.rs).
[^src-vertebra-http-src-response-rs]: `src/rs/vertebra-http/src/response/mod.rs` — Rust implementation module (src/rs/vertebra-http/src/response/mod.rs).
[^src-vertebra-http-src-routing-rs]: `src/rs/vertebra-http/src/routing.rs` — Rust implementation module (src/rs/vertebra-http/src/routing.rs).
[^src-vertebra-http-src-cors-rs]: `src/rs/vertebra-http/src/cors.rs` — Rust implementation module (src/rs/vertebra-http/src/cors.rs).
[^src-vertebra-http-src-compression-rs]: `src/rs/vertebra-http/src/compression.rs` — Rust implementation module (src/rs/vertebra-http/src/compression.rs).
[^src-vertebra-http-src-tls-rs]: `src/rs/vertebra-http/src/tls.rs` — Rust implementation module (src/rs/vertebra-http/src/tls.rs).
[^src-vertebra-http-src-batcher-rs]: `src/rs/vertebra-http/src/batcher.rs` — Rust implementation module (src/rs/vertebra-http/src/batcher.rs).
[^src-vertebra-http-src-dispatcher-mod-rs]: `src/rs/vertebra-http/src/dispatcher/mod.rs` — Rust implementation module (src/rs/vertebra-http/src/dispatcher/mod.rs).
[^src-vertebra-http-src-dispatcher-bridge-rs]: `src/rs/vertebra-http/src/dispatcher/bridge.rs` — Rust implementation module (src/rs/vertebra-http/src/dispatcher/bridge.rs).
[^src-vertebra-http-src-dispatcher-shm-rs]: `src/rs/vertebra-http/src/dispatcher/shm.rs` — Rust implementation module (src/rs/vertebra-http/src/dispatcher/shm.rs).
[^src-vertebra-http-src-dispatcher-direct-rs]: `src/rs/vertebra-http/src/dispatcher/direct.rs` — Rust implementation module (src/rs/vertebra-http/src/dispatcher/direct.rs).
[^src-vertebra-http-src-dispatcher-correlation-rs]: `src/rs/vertebra-http/src/dispatcher/correlation.rs` — Rust implementation module (src/rs/vertebra-http/src/dispatcher/correlation.rs).
[^src-vertebra-http-src-dispatcher-shm-reader-rs]: `src/rs/vertebra-http/src/dispatcher/shm_reader.rs` — Rust implementation module (src/rs/vertebra-http/src/dispatcher/shm_reader.rs).
[^src-vertebra-http-src-backpressure-rs]: `src/rs/vertebra-http/src/backpressure.rs` — Rust implementation module (src/rs/vertebra-http/src/backpressure.rs).
[^src-vertebra-http-src-workers-factory-rs]: `src/rs/vertebra-http/src/workers/factory.rs` — Rust implementation module (src/rs/vertebra-http/src/workers/factory.rs).
[^src-vertebra-http-src-assets-rs]: `src/rs/vertebra-http/src/assets/mod.rs` — Rust implementation module (src/rs/vertebra-http/src/assets/mod.rs).
[^src-vertebra-http-src-zpages-rs]: `src/rs/vertebra-http/src/zpages.rs` — Rust implementation module (src/rs/vertebra-http/src/zpages.rs).
[^src-vertebra-http-src-access-log-rs]: `src/rs/vertebra-http/src/access_log.rs` — Rust implementation module (src/rs/vertebra-http/src/access_log.rs).
[^src-vertebra-http-src-main-rs]: `src/rs/vertebra-http/src/main.rs` — Rust implementation module (src/rs/vertebra-http/src/main.rs).

[^src-vertebra-http-src-dispatcher-streams-rs]: `src/rs/vertebra-http/src/dispatcher/streams.rs` — Bounded native response delivery and worker lifecycle cleanup.
