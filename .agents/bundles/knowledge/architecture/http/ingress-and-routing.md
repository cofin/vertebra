---
type: Guide
title: "HTTP Ingress, Request Pipeline & Native Routing"
description: "How vertebra-server accepts connections, orders the per-request pipeline in response::handle_with_peer_shard, matches routes in Rust, and reads its environment configuration."
status: stable
tags:
  - architecture
  - http
  - routing
  - tls
  - rust
generated:
  by: flow/0.26.0
  at: "2026-12-12T01:56:52Z"
verified:
  - by: agent:bb-executor
    at: "2026-12-16T00:19:00Z"
    commit: 00e80cd8
  - by: agent:flow-docs
    at: '2026-12-13T15:48:03Z'
    commit: 30416beb
  - by: agent:flow-learn
    at: "2026-12-12T01:56:52Z"
    commit: 565e5a797
  - by: agent:flow-setup
    at: "2026-11-27T22:10:00Z"
    commit: f3b624a2
  - by: agent:flow-archive
    at: "2026-11-14T22:49:00Z"
    commit: ff9f78cb
  - by: agent:flow-executor
    at: "2026-11-14T22:27:00Z"
    commit: ff9f78cb
  - by: agent:flow-learn
    at: "2026-11-14T17:15:00Z"
    commit: 1b191388
  - by: agent:flow-setup
    at: "2026-11-07T03:55:00Z"
    commit: 067fa901
  - by: agent:flow-setup
    at: "2026-11-04T04:33:00Z"
    commit: f741701
sources:
  - id: router-core
    resource: repo:src/rs/vertebra-core/src/router.rs::Router
    title: Request path and mount matching
  - id: router-ffi
    resource: repo:src/rs/vertebra-py/src/router.rs::PyRouter
    title: Python binding to the native router
  - id: flat-routing
    resource: repo:src/py/vertebra/framework/app/routing.py::build_ingress_route_table
    title: Flattened routes and fallback mounts
  - id: cache-discovery
    resource: repo:src/rs/vertebra-http/src/discovery.rs::WellKnownDiscoveryCache
    title: Ingress discovery cache
  - id: fallback-discovery
    resource: repo:src/rs/vertebra-http/src/response/mod.rs::DISCOVERY_HANDLER_ID
    title: Discovery fallback to workers
  - id: client-cert
    resource: repo:src/rs/vertebra-http/src/tls.rs
    title: Peer certificates and trusted forwarding
  - id: ws-state
    resource: repo:src/rs/vertebra-http/src/server.rs::ServerState
    title: Native WebSocket mount table
  - id: ws-mount
    resource: repo:src/rs/vertebra-http/src/ws_mount.rs::WsConfig
    title: WebSocket mount selection
  - id: hmr-ingress
    resource: repo:src/rs/vertebra-http/src/hmr.rs
    title: Development hot reload
  - id: src-vertebra-http-src-main-rs
    resource: repo:src/rs/vertebra-http/src/main.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/main.rs)"
  - id: src-vertebra-http-src-server-rs
    resource: repo:src/rs/vertebra-http/src/server.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/server.rs)"
  - id: src-vertebra-http-src-response-rs
    resource: repo:src/rs/vertebra-http/src/response/mod.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/response/mod.rs)"
  - id: src-vertebra-http-src-config-rs
    resource: repo:src/rs/vertebra-http/src/config/mod.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/config/mod.rs)"
  - id: src-vertebra-http-src-routing-rs
    resource: repo:src/rs/vertebra-http/src/routing.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/routing.rs)"
  - id: src-vertebra-http-src-cors-rs
    resource: repo:src/rs/vertebra-http/src/cors.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/cors.rs)"
  - id: src-vertebra-http-src-compression-rs
    resource: repo:src/rs/vertebra-http/src/compression.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/compression.rs)"
  - id: src-vertebra-http-src-assets-rs
    resource: repo:src/rs/vertebra-http/src/assets/mod.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/assets/mod.rs)"
  - id: src-vertebra-http-src-tls-rs
    resource: repo:src/rs/vertebra-http/src/tls.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/tls.rs)"
  - id: src-vertebra-http-src-hmr-rs
    resource: repo:src/rs/vertebra-http/src/hmr.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/hmr.rs)"
  - id: src-vertebra-http-src-health-rs
    resource: repo:src/rs/vertebra-http/src/health.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/health.rs)"
  - id: src-vertebra-http-src-payload-rs
    resource: repo:src/rs/vertebra-http/src/payload.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/payload.rs)"
  - id: src-vertebra-http-src-multipart-rs
    resource: repo:src/rs/vertebra-http/src/multipart.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/multipart.rs)"
  - id: src-vertebra-http-src-access-log-rs
    resource: repo:src/rs/vertebra-http/src/access_log.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/access_log.rs)"
  - id: src-vertebra-http-src-profile-rs
    resource: repo:src/rs/vertebra-http/src/profile.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/profile.rs)"
  - id: src-vertebra-http-src-discovery-rs
    resource: repo:src/rs/vertebra-http/src/discovery.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/discovery.rs)"
  - id: src-vertebra-core-src-router-rs
    resource: repo:src/rs/vertebra-core/src/router.rs
    title: "Rust implementation module (src/rs/vertebra-core/src/router.rs)"
  - id: src-framework-router-py
    resource: repo:src/py/vertebra/framework/routing/router.py
    title: "Python implementation module (src/py/vertebra/framework/routing/router.py)"
  - id: src-vertebra-http-src-ws-mount-rs
    resource: repo:src/rs/vertebra-http/src/ws_mount.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/ws_mount.rs)"
  - id: src-vertebra-http-src-pubsub-rs
    resource: repo:src/rs/vertebra-http/src/pubsub.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/pubsub.rs)"
  - id: src-vertebra-http-src-webtransport-rs
    resource: repo:src/rs/vertebra-http/src/webtransport.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/webtransport.rs)"
  - id: src-vertebra-http-src-jwks-rs
    resource: repo:src/rs/vertebra-http/src/jwks.rs
    title: "Zero-re-encode JWKS ingress JWT verification (src/rs/vertebra-http/src/jwks.rs)"
  - id: src-vertebra-http-src-zpages-rs
    resource: repo:src/rs/vertebra-http/src/zpages.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/zpages.rs)"
---

# HTTP Ingress, Request Pipeline & Native Routing

<!-- truth: start -->
- `vertebra-server` loads `ServerConfig::from_env`, validates HTTP/3 prerequisites (`validate_http3`), terminates TCP/TLS and optional UDP HTTP/3 QUIC (`--features http3`), and runs a fixed-order ingress pipeline across `response::handle_with_peer_shard` and `response::handle_buffered`.
- `Alt-Svc` is emitted only when `ServerState::http3_port` holds a live bound QUIC port; `Topology::Embedded` registers `_vertebra` via `pyo3::append_to_inittab!(pymodule_init)` before CPython startup so Rust and Python share `BRIDGE`.
- `ServerConfig::from_env` reads `VERTEBRA_SERVER_HEADER` into `server_header: Option<http::HeaderValue>` (`None` by default; `dispatch_request` calls `apply_server_header` only when no `Server` header is already present) and `VERTEBRA_H1_PIPELINE_FLUSH` into `h1_pipeline_flush: bool` (`false` by default) [^src-vertebra-http-src-config-rs][^src-vertebra-http-src-response-rs].
- Rust ingress and Python use `vertebra_core::router` through the native router and PyO3 `Router`. Matching collapses repeated slashes and folds trailing slashes while `raw_path` retains the original bytes [^router-core][^router-ffi].
- `build_ingress_route_table` flattens isolated eager Vertebra mounts. Overlaps and lazy targets retain worker routing. Parameterized prefixes populate `scope["path_params"]` [^flat-routing].
- `WellKnownDiscoveryCache` honors explicit ETags and otherwise quotes the SHA-256 digest. `DISCOVERY_HANDLER_ID` routes worker-owned documents to Python [^cache-discovery][^fallback-discovery].
- TLS exposes the DER client certificate. Forwarded XFCC identity requires a trusted proxy, and ingress normalizes untrusted proxy headers in a single pass [^client-cert]. `WsMountConfig` entries compile to `ServerState.ws_mounts: Vec<WsMount>` with per-mount `WsConfig` [^ws-mount][^ws-state].
- Ingress verifies configured bearer JWTs directly against cached JWKS keys without re-encoding decoded payloads, and validates multipart uploads zero-copy against `ServerConfig::multipart_limits` [^src-vertebra-http-src-jwks-rs][^src-vertebra-http-src-multipart-rs].
<!-- truth: end -->

The `vertebra-server` binary ([`main.rs`](../../../../../src/rs/vertebra-http/src/main.rs)[^src-vertebra-http-src-main-rs]) terminates TCP/TLS/QUIC, runs zero-GIL Rust offloads, matches routes in Rust, and dispatches matched requests through [Request Batching, Dispatch & Backpressure](batching-dispatch-and-backpressure.md). See [Protocol and Offload Modules](protocol-and-offload-modules.md) for the full module inventory.

## Startup Sequence (`main.rs`)

`vertebra-server` reads `VERTEBRA_*` env vars via [`ServerConfig::from_env`](../../../../../src/rs/vertebra-http/src/config/mod.rs)[^src-vertebra-http-src-config-rs] (default app `app:app`) and executes in order:

1. **Tokio Runtime**: `build_tokio_runtime(worker_threads)` builds a current-thread runtime when `<= 1`, else a multi-thread runtime.
2. **Multi-Process Embedded Supervision**: On Unix when `Topology::Embedded`, `workers.count > 1`, and `VERTEBRA_EMBEDDED_WORKER` is unset, starts `EmbeddedSupervisor` to pre-allocate SHM broker/pubsub FDs and supervise `W` `SO_REUSEPORT` child `vertebra-server` processes.
3. **Python Bootstrap**: Prepends `.venv/bin` to `PATH`, registers `_vertebra` via `append_to_inittab!(pymodule_init)` before the first `Python::attach`, and initializes `BatchBridge` only in `Topology::Embedded`.
4. **App & Route Loading**: Imports `VERTEBRA_APP`, extracts offload JSON (`VERTEBRA_OFFLOAD_CONFIG` or `app.state["vertebra_offload_config_json"]` after `VertebraPlugin.ensure_finalized`), and builds [`RouteTable`](../../../../../src/rs/vertebra-http/src/routing.rs)[^src-vertebra-http-src-routing-rs] from `app.handler_index` and `app.mounts` (mounts use `MOUNT_HANDLER_BASE | mount_idx` for every HTTP method; raw callables are wrapped in `Vertebra` at `/`).
5. **Dispatcher Selection**:
   - `Topology::Shm`: allocates `RingFactory`, builds `ShmDispatcher` + `BackpressureConfig`, spawns sweeper, `ResponseReaderRegistry`, Python worker subprocesses, `Supervisor`, and `PubSubBroker::spawn_shm_channel_forwarder`.
   - `Topology::Embedded`: builds bridge `Dispatcher` (wiring `ResponseSink`, `StreamSink`, and `PubSubSink` on `BatchBridge`) and spawns 1 Python worker thread on GIL builds or `thread_count.min(cpus)` threads on free-threaded Python. Any unexpected worker exit cancels `server_shutdown_token`.
6. **Batchers & Shutdown**: Spawns `1..=8` [`RequestBatcher`](../../../../../src/rs/vertebra-http/src/batcher.rs) shards (`BatchLimit` 64, channel 16,384), serves until signal/failure, drains connections, joins readers and embedded threads, or terminates SHM workers (`5 s` grace before `SIGKILL`).

## Accept Loop & Connection Lifecycle (`server.rs`)

- **Listener & `ServerState`**: [`run_with_listener`](../../../../../src/rs/vertebra-http/src/server.rs)[^src-vertebra-http-src-server-rs] / `run_with_listener_state` validates HTTP/3, binds TCP (`SO_REUSEADDR`, Unix `SO_REUSEPORT`, `TCP_NODELAY`, backlog 2,048), and shares one `ServerState` holding the router, dispatcher, config, batcher shards, health/profile/z-pages/discovery caches, SSE/WS/PubSub registries, compiled offloads, and optional `http3_port`.
- **HTTP/1.1, h2c & TLS**: Cleartext defaults directly to Hyper `http1::Builder` (`max_buf_size(65_536)`, `pipeline_flush(state.config.h1_pipeline_flush)`, `header_read_timeout` 10 s) without `MSG_PEEK`; enabling `VERTEBRA_H2C` peeks for `h2c` prior knowledge via `configure_auto_builder(&state.config, state.config.h1_pipeline_flush)`. TLS ([`tls.rs`](../../../../../src/rs/vertebra-http/src/tls.rs)[^src-vertebra-http-src-tls-rs]) uses `rustls` ring provider with ALPN `h2`/`http/1.1` and optional/required mTLS (`WebPkiClientVerifier`), keeping `pipeline_flush(true)` in `configure_auto_builder`.
- **HTTP/3 & WebTransport**: Under `--features http3` + TLS, binds UDP with `quinn::Endpoint`, records `state.http3_port`, and serves `http3::serve_http3_with_bridge` (body pre-buffering, RFC 9114 hop-by-hop header stripping, `response::handle_buffered`, and extended `CONNECT` WebTransport bidirectional/unidirectional streams and datagrams via [`webtransport.rs`](../../../../../src/rs/vertebra-http/src/webtransport.rs)[^src-vertebra-http-src-webtransport-rs] in `Embedded` mode and [`wt_shm.rs`](../../../../../src/rs/vertebra-http/src/wt_shm.rs)[^src-vertebra-http-src-webtransport-rs] in `Shm` mode).
- **Graceful Drain**: `GracefulShutdown` watches TLS/h2c/AutoBuilder tasks while `h1_drain_tx` drains upgradeable HTTP/1.1 connections up to `drain_timeout` (15 s), then closes SSE/WS registries, shuts down QUIC, and flushes `AccessLogger` (2 s).

## Per-Request Pipeline (`response/mod.rs`)

[`response::handle_with_peer_shard`](../../../../../src/rs/vertebra-http/src/response/mod.rs)[^src-vertebra-http-src-response-rs] and `handle_buffered` share `dispatch_request_inner` in fixed order:

1. In development the browser loads `/__vertebra/hmr-boot.js`, connects to `/__vertebra/hmr` and receives updates from the `/__vertebra/hmr/signal` endpoint via that socket [^hmr-ingress].
2. **Health Probes**: `/healthz`, `/livez`, `/readyz`, and `/__vertebra/health` (with live `BackpressureMetricsSnapshot`).
3. **CPU Profiling**: `/debug/pprof/profile` when `VERTEBRA_PPROF_ENABLED=1` and Bearer token matches (`spawn_blocking` under `--features profiling`; `404` otherwise).
4. **Z-Pages Diagnostics**: `/taskz`, `/debug/zpages/tasks`, `/statusz`, `/varz`, `/rpcz`, `/brokerz`, and `/debug/zpages/broker` when `VERTEBRA_ZPAGES_ENABLED=1` ([`zpages.rs`](../../../../../src/rs/vertebra-http/src/zpages.rs)[^src-vertebra-http-src-zpages-rs]; authorized via constant-time `VERTEBRA_ZPAGES_TOKEN` Bearer secret or loopback bind, dispatched via `ZPAGES_HANDLER_ID` with a `2 s` timeout).
5. **Discovery Manifests**: `GET`/`HEAD` for `/.well-known/*` (`ETag`/`304`).
6. **SSE & WebSocket Pub/Sub**: `/__vertebra/sse/{topic}` (`PubSubBroker`[^src-vertebra-http-src-pubsub-rs]) and `/__vertebra/ws/{topic}` or `ws_mounts` ([`ws_mount.rs`](../../../../../src/rs/vertebra-http/src/ws_mount.rs)[^src-vertebra-http-src-ws-mount-rs]; `426` without `Upgrade`).
7. **CORS Preflight Offload**: Answers `OPTIONS` preflights with `Origin` + `Access-Control-Request-Method` without acquiring permits.
8. **OpenAPI Cache Offload**: Serves pre-rendered OpenAPI JSON with `ETag`/`304`.
9. **Static Asset Mounts**: Serves pre-compressed sidecars, `ETag`/`304`, `Range`/`206`, and SPA fallback via `AssetManager`.
10. **Admission**: Acquires a `BackpressureController` permit (`503`/`429` with `retry-after: 1` on rejection).
11. **Route Lookup**: `Router::lookup_method` returns `HandlerId`, `404`, or `405` with `allow`.
12. **Auth, Body Validation & Batching**: When JWKS offload is configured ([`jwks.rs`](../../../../../src/rs/vertebra-http/src/jwks.rs)[^src-vertebra-http-src-jwks-rs]), verifies bearer JWTs directly against cached keys without re-encoding claims. Strips untrusted proxy headers in a single pass, fast-paths empty bodies, collects bounded bodies and decompresses `gzip`/`deflate`/`br`/`zstd` (`413` on overflow), validates multipart limits zero-copy (`413`/`400`) and `max_grpc_message_size`, compact-encodes headers, and enqueues on a `RequestBatcher` shard.
13. **Response Offloads & Logging**: Applies CORS headers and RFC 9110 `Accept-Encoding` response compression (`negotiate_accept_encoding` / `rank_accepted_encodings` in `compression.rs` and `assets/index.rs`, mirrored in Python by `vertebra.framework.routing.negotiation::{accepts_encoding,negotiate_encoding,rank_accepted_encodings}`) with `Vary`, updates the circuit breaker, then `dispatch_request` calls `apply_server_header(resp.headers_mut(), state.server_header.as_ref())` (injecting `Server` only when absent), attaches `Alt-Svc` if `http3_port` is live, and writes `AccessLogEntry` via `AsyncLogCore`.

## Native Routing (`routing.rs`)

- [`RouteTable`](../../../../../src/rs/vertebra-http/src/routing.rs) builds static startup route entries (dev reload restarts the server rather than hot-swapping `Router`), and `Router` indexes `STANDARD_METHODS` (`0..=9`, including RFC 9110 safe method `QUERY` at tag `9`, aligned with PyO3 `intern_http_method`, Python `@http_query` and `CsrfConfig.safe_methods`, and `@vertebra/client`'s `CSRF_SAFE_METHODS`).
- `routing::handler_id` hashes uppercased method + `' '` + path with FNV-1a, matching [`routing/router.py`](../../../../../src/py/vertebra/framework/routing/router.py)[^src-framework-router-py] byte-for-byte.
- `Router::from_table` compiles per-method matchit trees and parses static and typed mount prefixes. Mounts sort by static segment count, depth, static prefix preference, static byte length and registration order [^router-core].
- Mount prefixes are not matchit catch-alls. A mount covers its prefix and every path below it at a segment boundary, for every HTTP method. A parent route without a catch-all wins; a parent catch-all wins only when its fixed part has more segments than the mount prefix. A request target without a leading slash, such as an authority-form `CONNECT` or `OPTIONS *`, reaches no mount. An app without mounts never scans the mount list.

## Environment Configuration (`config/mod.rs`)

| Variable | Field | Default |
|---|---|---|
| `VERTEBRA_HOST`, `VERTEBRA_PORT` | `bind` | `127.0.0.1:8000` |
| `VERTEBRA_REUSE_PORT`, `VERTEBRA_DEV`, `VERTEBRA_H2C` | `reuse_port`, `dev_mode`, `enable_h2c_prior_knowledge` | `false` (`reuse_port` auto-enabled for multi-worker `Embedded`) |
| `VERTEBRA_SERVER_HEADER`, `VERTEBRA_H1_PIPELINE_FLUSH` | `server_header`, `h1_pipeline_flush` | `None` (invalid `HeaderValue` warns and stays `None`), `false` (`1`/`true` enables HTTP/1.1 flush) |
| `VERTEBRA_OFFLOAD_CONFIG` | CORS, compression, static, OpenAPI, discovery, limits, access log, profile JSON | auto-extracted from `app.state` |
| `VERTEBRA_MAX_BODY_SIZE`, `VERTEBRA_MAX_DECOMPRESSED_SIZE` | `payload_limits` | `10 MiB`, `32 MiB` |
| `VERTEBRA_MULTIPART_MAX_{FIELDS,FILE_SIZE,TOTAL_SIZE}` | `multipart_limits` | `128`, `16 MiB`, `32 MiB` |
| `VERTEBRA_GRPC_MAX_MESSAGE_SIZE` | `max_grpc_message_size` | `4 MiB` |
| `VERTEBRA_PPROF_ENABLED`, `VERTEBRA_PPROF_TOKEN`, `VERTEBRA_ACCESS_LOG` | `profile`, `access_log` | `false`, `None`, `None` |
| `VERTEBRA_ZPAGES_ENABLED`, `VERTEBRA_ZPAGES_TOKEN` | `zpages` | `false`, `None` (loopback-only when unset) |
| `VERTEBRA_TLS_CERT`, `VERTEBRA_TLS_KEY` | `tls` | `None` |
| `VERTEBRA_HTTP3*`, `VERTEBRA_WEBTRANSPORT*` | `http3` (`--features http3` + TLS) | `false`, `86400s`, `256` streams, WT enabled (`64` max) |
| `VERTEBRA_H2_MAX_HEADER_LIST_SIZE`, `VERTEBRA_HEADER_READ_TIMEOUT_MS`, `VERTEBRA_DRAIN_TIMEOUT_MS`, `VERTEBRA_STREAM_QUEUE_DEPTH` | connection/stream bounds | `65536`, `10000 ms`, `15000 ms`, `64` |
| `VERTEBRA_TOPOLOGY`, `VERTEBRA_WORKERS`, `VERTEBRA_THREADS`, `VERTEBRA_TOKIO_THREADS` | runtime topology & threads | `Embedded`, `0` (1 active), cgroup/affinity CPU count |
| `VERTEBRA_PYTHON_BIN`, `VERTEBRA_APP` | worker python & app path | `python3`, `app:app` |
| `VERTEBRA_BROKER_{POOL_SIZE,MAX_OVERFLOW,STMT_CAPACITY}` | SHM broker config | `20`, `10`, `512` |
| `VERTEBRA_SHM_PROFILE`, `VERTEBRA_OVERFLOW_BACKEND` | SHM sizing & overflow | auto (`46`/`12 MiB`), `shm` with `/tmp/vtb-*` fallback |
| `VERTEBRA_BP_MAX_*`, `VERTEBRA_BP_CB_*` | backpressure & circuit breaker | `4096`, `4096`, `5000 ms`; `0.5`, `20`, `10 s`, `5` |

Provenance sources: [^src-vertebra-http-src-cors-rs], [^src-vertebra-http-src-compression-rs], [^src-vertebra-http-src-assets-rs], [^src-vertebra-http-src-health-rs], [^src-vertebra-http-src-payload-rs], [^src-vertebra-http-src-multipart-rs], [^src-vertebra-http-src-access-log-rs], [^src-vertebra-http-src-profile-rs], [^src-vertebra-http-src-discovery-rs].

[^src-vertebra-http-src-main-rs]: `src/rs/vertebra-http/src/main.rs` — Rust implementation module (src/rs/vertebra-http/src/main.rs).
[^src-vertebra-http-src-server-rs]: `src/rs/vertebra-http/src/server.rs` — Rust implementation module (src/rs/vertebra-http/src/server.rs).
[^src-vertebra-http-src-response-rs]: `src/rs/vertebra-http/src/response/mod.rs` — Rust implementation module (src/rs/vertebra-http/src/response/mod.rs).
[^src-vertebra-http-src-config-rs]: `src/rs/vertebra-http/src/config/mod.rs` — Rust implementation module (src/rs/vertebra-http/src/config/mod.rs).
[^src-vertebra-http-src-routing-rs]: `src/rs/vertebra-http/src/routing.rs` — Rust implementation module (src/rs/vertebra-http/src/routing.rs).
[^src-vertebra-http-src-cors-rs]: `src/rs/vertebra-http/src/cors.rs` — Rust implementation module (src/rs/vertebra-http/src/cors.rs).
[^src-vertebra-http-src-compression-rs]: `src/rs/vertebra-http/src/compression.rs` — Rust implementation module (src/rs/vertebra-http/src/compression.rs).
[^src-vertebra-http-src-assets-rs]: `src/rs/vertebra-http/src/assets/mod.rs` — Rust implementation module (src/rs/vertebra-http/src/assets/mod.rs).
[^src-vertebra-http-src-tls-rs]: `src/rs/vertebra-http/src/tls.rs` — Rust implementation module (src/rs/vertebra-http/src/tls.rs).
[^src-vertebra-http-src-hmr-rs]: `src/rs/vertebra-http/src/hmr.rs` — Rust implementation module (src/rs/vertebra-http/src/hmr.rs).
[^src-vertebra-http-src-health-rs]: `src/rs/vertebra-http/src/health.rs` — Rust implementation module (src/rs/vertebra-http/src/health.rs).
[^src-vertebra-http-src-payload-rs]: `src/rs/vertebra-http/src/payload.rs` — Rust implementation module (src/rs/vertebra-http/src/payload.rs).
[^src-vertebra-http-src-multipart-rs]: `src/rs/vertebra-http/src/multipart.rs` — Rust implementation module (src/rs/vertebra-http/src/multipart.rs).
[^src-vertebra-http-src-access-log-rs]: `src/rs/vertebra-http/src/access_log.rs` — Rust implementation module (src/rs/vertebra-http/src/access_log.rs).
[^src-vertebra-http-src-profile-rs]: `src/rs/vertebra-http/src/profile.rs` — Rust implementation module (src/rs/vertebra-http/src/profile.rs).
[^src-vertebra-http-src-discovery-rs]: `src/rs/vertebra-http/src/discovery.rs` — Rust implementation module (src/rs/vertebra-http/src/discovery.rs).
[^src-vertebra-core-src-router-rs]: `src/rs/vertebra-core/src/router.rs` — Rust implementation module (src/rs/vertebra-core/src/router.rs).
[^src-framework-router-py]: `src/py/vertebra/framework/routing/router.py` — Python implementation module (src/py/vertebra/framework/routing/router.py).
[^src-vertebra-http-src-ws-mount-rs]: `src/rs/vertebra-http/src/ws_mount.rs` — Rust implementation module (src/rs/vertebra-http/src/ws_mount.rs).
[^src-vertebra-http-src-pubsub-rs]: `src/rs/vertebra-http/src/pubsub.rs` — Rust implementation module (src/rs/vertebra-http/src/pubsub.rs).
[^src-vertebra-http-src-webtransport-rs]: `src/rs/vertebra-http/src/webtransport.rs` — Rust implementation module (src/rs/vertebra-http/src/webtransport.rs).
[^src-vertebra-http-src-jwks-rs]: `src/rs/vertebra-http/src/jwks.rs` — Zero-re-encode JWKS ingress JWT verification.
[^src-vertebra-http-src-zpages-rs]: `src/rs/vertebra-http/src/zpages.rs` — Rust implementation module (src/rs/vertebra-http/src/zpages.rs).
[^router-core]: `src/rs/vertebra-core/src/router.rs::Router` — Request path and mount matching.
[^router-ffi]: `src/rs/vertebra-py/src/router.rs::PyRouter` — Python binding to the native router.
[^flat-routing]: `src/py/vertebra/framework/app/routing.py::build_ingress_route_table` — Flattened routes and fallback mounts.
[^cache-discovery]: `src/rs/vertebra-http/src/discovery.rs::WellKnownDiscoveryCache` — Ingress discovery cache.
[^fallback-discovery]: `src/rs/vertebra-http/src/response/mod.rs::DISCOVERY_HANDLER_ID` — Discovery fallback to workers.
[^client-cert]: `src/rs/vertebra-http/src/tls.rs` — Peer certificates and trusted forwarding.
[^ws-state]: `src/rs/vertebra-http/src/server.rs::ServerState` — Native WebSocket mount table.
[^ws-mount]: `src/rs/vertebra-http/src/ws_mount.rs::WsConfig` — WebSocket mount selection.
[^hmr-ingress]: `src/rs/vertebra-http/src/hmr.rs` — Development hot reload.
