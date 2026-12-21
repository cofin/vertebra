---
type: Guide
title: "Protocol and Offload Modules in vertebra-http"
description: "Inventory of vertebra-http protocol, body streaming, realtime, MCP bridge, and offload modules with their public symbols and server wiring."
status: stable
tags:
  - architecture
  - http
  - protocols
  - rust
generated:
  by: flow/0.26.0
  at: "2026-11-04T04:33:00Z"
verified:
  - by: agent:flow-docs
    at: '2026-12-13T15:48:03Z'
    commit: 30416beb
  - by: agent:flow-learn
    at: "2026-12-12T01:56:52Z"
    commit: 565e5a797
  - by: agent:flow-executor
    at: "2026-12-09T23:50:00Z"
    commit: ecf49a73
  - by: agent:flow-executor
    at: "2026-11-29T05:45:00Z"
    commit: ba0cc261
  - by: agent:flow-executor
    at: "2026-11-29T05:30:00Z"
    commit: 1e87eea3
  - by: agent:flow-setup
    at: "2026-11-27T22:10:00Z"
    commit: f3b624a2
  - by: agent:flow-archive
    at: "2026-11-14T22:49:00Z"
    commit: ff9f78cb
  - by: agent:flow-setup
    at: "2026-11-07T03:55:00Z"
    commit: 067fa901
  - by: agent:flow-setup
    at: "2026-11-04T04:33:00Z"
    commit: f741701
sources:
  - id: ws-state
    resource: repo:src/rs/vertebra-http/src/server.rs::ServerState
    title: Native WebSocket mount table
  - id: client-cert
    resource: repo:src/rs/vertebra-http/src/tls.rs
    title: Peer certificates and trusted forwarding
  - id: dev-hmr
    resource: repo:src/rs/vertebra-http/src/hmr.rs::HMR_BOOT_PATH
    title: Development assets and socket keepalive
  - id: wire-events
    resource: repo:src/rs/vertebra-core/src/bridge/mod.rs::BatchBridge
    title: Embedded sinks and SHM discovery events
  - id: cache-discovery
    resource: repo:src/rs/vertebra-http/src/discovery.rs::WellKnownDiscoveryCache
    title: Ingress discovery cache
  - id: encode-head
    resource: repo:src/rs/vertebra-http/src/response/encode.rs::encode_header_map_compact
    title: Compact headers and access logging
  - id: compress-http
    resource: repo:src/rs/vertebra-http/src/compression.rs::compress_if_eligible
    title: Reusable compressors
  - id: src-vertebra-http-src-dispatcher-streams-rs
    resource: repo:src/rs/vertebra-http/src/dispatcher/streams.rs::ResponseStreamRegistry
    title: "Response stream registry and close sink"
  - id: src-vertebra-core-src-transport-ring-pair-rs
    resource: repo:src/rs/vertebra-core/src/transport/ring_pair/control.rs::ClosedStreamRing
    title: "Per-worker closed-stream ring"
  - id: src-vertebra-http-src-lib-rs
    resource: repo:src/rs/vertebra-http/src/lib.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/lib.rs)"
  - id: src-vertebra-http-src-body-rs
    resource: repo:src/rs/vertebra-http/src/body.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/body.rs)"
  - id: src-vertebra-http-src-mcp-bridge-rs
    resource: repo:src/rs/vertebra-http/src/mcp_bridge.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/mcp_bridge.rs)"
  - id: src-vertebra-http-src-response-rs
    resource: repo:src/rs/vertebra-http/src/response/mod.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/response/mod.rs)"
  - id: src-vertebra-http-src-server-rs
    resource: repo:src/rs/vertebra-http/src/server.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/server.rs)"
  - id: src-vertebra-http-src-cors-rs
    resource: repo:src/rs/vertebra-http/src/cors.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/cors.rs)"
  - id: src-vertebra-http-src-compression-rs
    resource: repo:src/rs/vertebra-http/src/compression.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/compression.rs)"
  - id: src-vertebra-http-src-assets-rs
    resource: repo:src/rs/vertebra-http/src/assets/mod.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/assets/mod.rs)"
  - id: src-vertebra-http-src-h2c-rs
    resource: repo:src/rs/vertebra-http/src/h2c.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/h2c.rs)"
  - id: src-vertebra-http-src-http3-rs
    resource: repo:src/rs/vertebra-http/src/http3.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/http3.rs)"
  - id: src-vertebra-http-src-tls-rs
    resource: repo:src/rs/vertebra-http/src/tls.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/tls.rs)"
  - id: src-vertebra-http-src-health-rs
    resource: repo:src/rs/vertebra-http/src/health.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/health.rs)"
  - id: src-vertebra-http-src-hmr-rs
    resource: repo:src/rs/vertebra-http/src/hmr.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/hmr.rs)"
  - id: src-vertebra-http-src-payload-rs
    resource: repo:src/rs/vertebra-http/src/payload.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/payload.rs)"
  - id: src-vertebra-http-src-multipart-rs
    resource: repo:src/rs/vertebra-http/src/multipart.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/multipart.rs)"
  - id: src-vertebra-core-src-multipart-rs
    resource: repo:src/rs/vertebra-core/src/multipart.rs::parse_multipart_body_sync
    title: "Shared multer 3.1.0 multipart parser in vertebra-core (src/rs/vertebra-core/src/multipart.rs)"
  - id: src-vertebra-http-src-access-log-rs
    resource: repo:src/rs/vertebra-http/src/access_log.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/access_log.rs)"
  - id: src-vertebra-http-src-profile-rs
    resource: repo:src/rs/vertebra-http/src/profile.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/profile.rs)"
  - id: src-vertebra-http-src-discovery-rs
    resource: repo:src/rs/vertebra-http/src/discovery.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/discovery.rs)"
  - id: src-vertebra-http-src-grpc-rs
    resource: repo:src/rs/vertebra-http/src/grpc.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/grpc.rs)"
  - id: src-vertebra-http-src-sse-rs
    resource: repo:src/rs/vertebra-http/src/sse.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/sse.rs)"
  - id: src-vertebra-http-src-ws-mount-rs
    resource: repo:src/rs/vertebra-http/src/ws_mount.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/ws_mount.rs)"
  - id: src-vertebra-http-src-realtime-rs
    resource: repo:src/rs/vertebra-http/src/realtime.rs
    title: "Authorized realtime upgrade, grant store, and connection task"
  - id: src-vertebra-core-src-ipc-rs
    resource: repo:src/rs/vertebra-core/src/ipc.rs
    title: "IPC frame flags and the reserved PUBSUB_STREAM_ID"
  - id: src-vertebra-http-src-pubsub-rs
    resource: repo:src/rs/vertebra-http/src/pubsub.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/pubsub.rs)"
  - id: src-vertebra-http-src-dispatcher-direct-rs
    resource: repo:src/rs/vertebra-http/src/dispatcher/direct.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/dispatcher/direct.rs)"
  - id: src-vertebra-http-src-webtransport-rs
    resource: repo:src/rs/vertebra-http/src/webtransport.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/webtransport.rs)"
  - id: src-vertebra-core-src-logger-rs
    resource: repo:src/rs/vertebra-core/src/logger.rs
    title: "Rust implementation module (src/rs/vertebra-core/src/logger.rs)"
  - id: src-vertebra-http-src-dispatcher-shm-reader-rs
    resource: repo:src/rs/vertebra-http/src/dispatcher/shm_reader.rs
    title: "Pooled SHM response reader slabs (src/rs/vertebra-http/src/dispatcher/shm_reader.rs)"
  - id: src-vertebra-http-src-zpages-rs
    resource: repo:src/rs/vertebra-http/src/zpages.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/zpages.rs)"
---

# Protocol and Offload Modules in vertebra-http

<!-- truth: start -->
- `vertebra-http` executes health checks, CORS preflight/response headers, `zstd`/`brotli`/`gzip` compression, static mounts, OpenAPI caching, HMR WebSockets, and `.well-known` endpoints directly in Rust without waking Python workers.
- `ResponseStreamRegistry` reports each worker-owned response stream whose client went away to a close sink; the SHM dispatcher writes the request id to that worker's closed-stream ring.
- `SseHub` serves the public `/__vertebra/sse/{topic}` map and a scoped topic map for agent streams; workers drive the scoped map with `FLAG_SSE_PUBLISH` and `FLAG_SSE_ATTACH` stream frames that `ResponseStreamRegistry::route_hub` applies in both topologies.
- Realtime, diagnostic, body-streaming, and framing modules (`body.rs`, `grpc.rs`, `sse.rs`, `ws_mount.rs`, `pubsub.rs`, `multipart.rs`, `mcp_bridge.rs`, `http3.rs`, `zpages.rs`) expose Rust protocol primitives wired into `ServerState`, `server::run_with_listener`, `response::handle_with_peer_shard`, and `response::handle_buffered` (alongside standalone library helpers).
- `vertebra-core/src/multipart.rs` hosts the shared `multer 3.1.0` parser (`parse_multipart_body`, `parse_multipart_body_sync`, `MultipartLimits`, `MultipartPart`, `MultipartPartValue`, `ParsedMultipart`, `MultipartError`); `vertebra-http/src/multipart.rs` re-exports those symbols for HTTP ingress while `vertebra-py` calls `parse_multipart_body_sync` without a Tokio runtime [^src-vertebra-core-src-multipart-rs][^src-vertebra-http-src-multipart-rs].
- `IdleTimeoutStream::poll_write_vectored` forwards scatter/gather writes. The ingress strips untrusted proxy headers in one pass, derives peer identity from TLS DER or trusted XFCC and looks up configured WebSocket mounts on `ServerState` [^ws-state][^client-cert].
- `encode_header_map_compact` sizes the output before writing. Access logging retains reference-counted header values. Precompiled CORS, `Alt-Svc`, and compression offloads run on `ServerState`, reusing thread-local zstd and gzip state through `compress_if_eligible` [^encode-head][^compress-http].
- Unary gRPC responses with trailers deliver inline via `FrameReceiver::from_frames` without spawning a channel task; `shm_reader` reuses pooled response slabs, and `ShmBroadcastRing::read_since` reads under lock guard [^src-vertebra-http-src-body-rs][^src-vertebra-http-src-dispatcher-shm-reader-rs][^src-vertebra-http-src-pubsub-rs].
- `hmr.rs` serves `/__vertebra/hmr-boot.js`, accepts signals at `/__vertebra/hmr/signal` and sends updates over `/__vertebra/hmr` with a 20-second keepalive [^dev-hmr].
<!-- truth: end -->

[`lib.rs`](../../../../../src/rs/vertebra-http/src/lib.rs)[^src-vertebra-http-src-lib-rs] exports every top-level module as `pub mod` (gating `webtransport` behind `#[cfg(feature = "http3")]`, whereas `dispatcher::direct` in [`dispatcher/mod.rs`](../../../../../src/rs/vertebra-http/src/dispatcher/mod.rs) is a private `mod direct;`). The modules in the first table below are wired directly into `main.rs`, `server.rs`, and [`response::handle_with_peer_shard`](../../../../../src/rs/vertebra-http/src/response/mod.rs)[^src-vertebra-http-src-response-rs]. The remaining modules are standalone library components exercised by `src/rs/vertebra-http/tests/`, unit tests, and `benches/server_throughput.rs` (`vertebra-py` does not depend on `vertebra-http`).

## Wired into the server

| Module | Symbols | Use on the request path |
|---|---|---|
| [`hmr.rs`](../../../../../src/rs/vertebra-http/src/hmr.rs)[^src-vertebra-http-src-hmr-rs] | `HmrState`, `HmrEvent`, `HmrEventKind`, `HMR_PATH` (`/__vertebra/hmr`), `HMR_SIGNAL_PATH`, `HMR_EVENT_NAME` (`vertebra:types-changed`), `is_hmr_path`, `handle` | Dev-only WebSocket and signal endpoint, first step of `response::handle_with_peer_shard` |
| [`health.rs`](../../../../../src/rs/vertebra-http/src/health.rs)[^src-vertebra-http-src-health-rs] | `HealthEndpoint`, `HealthState` (`Healthy`, `Draining`, `ShuttingDown`) | Cached once on `ServerState::health_endpoint`; `try_intercept` answers `/healthz`, `/livez`, `/__vertebra/health`, `/readyz` |
| [`cors.rs`](../../../../../src/rs/vertebra-http/src/cors.rs)[^src-vertebra-http-src-cors-rs] | `CorsOffloadConfig`, `CompiledCorsOffload` (`evaluate_preflight`, `apply_response_headers`), `append_vary_token` | Configured via `VERTEBRA_OFFLOAD_CONFIG` / `VertebraPlugin`; intercepts `OPTIONS` preflights and attaches CORS + multi-token `Vary` response headers |
| [`compression.rs`](../../../../../src/rs/vertebra-http/src/compression.rs)[^src-vertebra-http-src-compression-rs] | `CompressionBackend` (`Zstd`, `Brotli`, `Gzip`), `CompressionOffloadConfig` (`compress_if_eligible`) | Configured via `VERTEBRA_OFFLOAD_CONFIG` / `VertebraPlugin`; negotiates `Accept-Encoding`, skips incompressible `Content-Type`s, compresses unary bodies >= `minimum_size`, and delegates `Vary: Accept-Encoding` to `cors::append_vary_token` |
| [`assets/mod.rs`](../../../../../src/rs/vertebra-http/src/assets/mod.rs)[^src-vertebra-http-src-assets-rs] & [`server.rs`](../../../../../src/rs/vertebra-http/src/server.rs)[^src-vertebra-http-src-server-rs] | `AssetManager`, `StaticAssetServeConfig`, `AssetDirectoryMode`, `StaticAssetMount`, `CompiledOpenApiCache` | Configured via `VERTEBRA_OFFLOAD_CONFIG` / `VertebraPlugin`; serves pre-rendered OpenAPI JSON (`ETag`/`304`) and static directories (pre-compressed sidecars, `ETag`/`304`, `Range`/`206`, SPA fallback, startup index, streamed and cached bodies) before backpressure/Python |
| [`h2c.rs`](../../../../../src/rs/vertebra-http/src/h2c.rs)[^src-vertebra-http-src-h2c-rs] | `H2C_PREFACE`, `CleartextProtocol`, `detect_cleartext_protocol` | Gated behind `ServerConfig::enable_h2c_prior_knowledge` (`VERTEBRA_H2C=1`); selects `configure_auto_builder(...).http2_only()` on `CleartextProtocol::H2cPriorKnowledge`, skipped on the default zero-peek `http1::Builder` fastpath |
| [`http3.rs`](../../../../../src/rs/vertebra-http/src/http3.rs)[^src-vertebra-http-src-http3-rs] & [`webtransport.rs`](../../../../../src/rs/vertebra-http/src/webtransport.rs)[^src-vertebra-http-src-webtransport-rs] | `Http3Config` (`enabled: false`, `alt_svc_max_age: 86_400`, `max_concurrent_bidi_streams: 256`, `keep_alive_interval_ms: 15_000`, `enable_webtransport: true`, `max_webtransport_sessions: 64`), `Http3Error`, `format_alt_svc_header`, `strip_hop_by_hop_headers`, `build_quic_server_config`, `serve_http3_with_bridge`, `inject_alt_svc_header`, `WebTransportSession`, `WebTransportStream`, `WebTransportRecvStream`, `WebTransportSendStream`, `WebTransportRegistry`, `WebTransportError` | Feature `http3`; `server::run_with_listener` validates TLS + feature flags (`validate_http3`), binds the UDP `quinn::Endpoint` (`bind_udp_listener`), enforces `max_body_size` pre-buffering, strips RFC 9114 hop-by-hop response headers, dispatches HTTP/3 requests via `response::handle_buffered`, routes extended `CONNECT` WebTransport sessions, bidi/uni streams, and datagrams through `BatchBridge::submit_webtransport_session` (`Topology::Embedded`) or `ShmDispatcher` (`Topology::Shm` via [`wt_shm.rs`](../../../../../src/rs/vertebra-http/src/wt_shm.rs)), and gates `Alt-Svc` on `ServerState::http3_port` |
| [`tls.rs`](../../../../../src/rs/vertebra-http/src/tls.rs)[^src-vertebra-http-src-tls-rs] | `TlsAcceptor` (`from_config`, `accept`, `rustls_config`, `peer_identity`), `MtlsConfig`, `ClientAuthMode` | Acceptor used by `serve_tls` (feature `tls`) |
| [`profile.rs`](../../../../../src/rs/vertebra-http/src/profile.rs)[^src-vertebra-http-src-profile-rs] | `ProfileConfig`, `ProfileEndpoint` (`try_handle_async`) | Cached on `ServerState::profile_endpoint` (`VERTEBRA_PPROF_ENABLED` / `VERTEBRA_PPROF_TOKEN`); `response/mod.rs` calls `try_handle_async` to serve `/debug/pprof/profile` (`tokio::task::spawn_blocking` CPU sampling with `pprof` under feature `profiling`) and `/debug/pprof/heap` (`404`) with constant-time Bearer token validation |
| [`zpages.rs`](../../../../../src/rs/vertebra-http/src/zpages.rs)[^src-vertebra-http-src-zpages-rs] | `ZPagesConfig`, `ZPagesEndpoint` (`preflight`, `is_authorized`), `ZPagesRequest`, `WorkerZPageOutcome`, `ZPAGES_PATHS`, `ZPAGES_REQUEST_TIMEOUT` (`2 s`), `merge_shm_zpages_responses` | Cached on `ServerState::zpages_endpoint` (`VERTEBRA_ZPAGES_ENABLED` / `VERTEBRA_ZPAGES_TOKEN`); intercepts `/taskz`, `/debug/zpages/tasks`, `/statusz`, `/varz`, `/rpcz`, `/brokerz`, and `/debug/zpages/broker` with Bearer/loopback auth and fans out via `ZPAGES_HANDLER_ID` (`BridgeCorrelation::dispatch_single` or `ShmDispatcher::dispatch_to_worker`) |
| [`discovery.rs`](../../../../../src/rs/vertebra-http/src/discovery.rs)[^src-vertebra-http-src-discovery-rs] | `WellKnownDiscoveryCache`, `DiscoveryDocument`, `DiscoveryDocumentConfig`, `DiscoveryError`, `DiscoveryResponse` | `Arc` on `ServerState::discovery_cache`; `may_serve` gates the request path with one atomic load, and `serve` answers `GET`, `HEAD`, conditional `304`, and preflight `OPTIONS` for any registered path before backpressure |
| [`payload.rs`](../../../../../src/rs/vertebra-http/src/payload.rs)[^src-vertebra-http-src-payload-rs] | `PayloadLimits`, `PayloadError`, `collect_bounded_body`, `decode_buffered_body`, `decode_request_payload` | Configured via `ServerConfig::payload_limits`; enforces streaming (`handle`) and pre-buffered (`handle_buffered`) byte caps (`413 Payload Too Large`) plus bounded `Content-Encoding` decompression |
| [`multipart.rs`](../../../../../src/rs/vertebra-http/src/multipart.rs)[^src-vertebra-http-src-multipart-rs] & [`vertebra-core/src/multipart.rs`](../../../../../src/rs/vertebra-core/src/multipart.rs)[^src-vertebra-core-src-multipart-rs] | `MultipartLimits`, `MultipartPart`, `MultipartPartValue`, `ParsedMultipart`, `MultipartError`, `parse_multipart_body`, `parse_multipart_body_sync` | Core `multer 3.1.0` implementation lives in `vertebra-core::multipart` (using `futures::executor::block_on` over single-chunk `stream::once` for runtime-free sync parsing) and is re-exported by `vertebra-http::multipart`; `response/encode.rs::validate_multipart_request` invokes `parse_multipart_body` with `ServerConfig::multipart_limits`, returning `413` (`TooManyFields`, `FileTooLarge`, `TotalSizeTooLarge`) or `400` (`MissingBoundary`, `Malformed`) |
| [`grpc.rs`](../../../../../src/rs/vertebra-http/src/grpc.rs)[^src-vertebra-http-src-grpc-rs] | `parse_grpc_timeout`, `GRPC_HEADER_LEN`, `GrpcWireFormat`, `GrpcError`, `GrpcStatus`, `build_grpc_trailers_only_response` | Configured via `ServerConfig::max_grpc_message_size`; validates `application/grpc` request framing in `response/mod.rs` (`is_grpc_request`, `decode_grpc_frames`, `encode_grpc_frame`, and `build_grpc_response_with_trailers` are library helpers) |
| [`access_log.rs`](../../../../../src/rs/vertebra-http/src/access_log.rs)[^src-vertebra-http-src-access-log-rs] | `AccessLogger`, `AccessLogFormat`, `AccessLogEntry`, `format_utc_clf_timestamp` | Cached on `ServerState::access_logger` (`VERTEBRA_ACCESS_LOG`); formats CLF or JSON entries (including live `peer_ip` from `handle_with_peer_shard`) directly into a bounded non-blocking [`AsyncLogCore`](../../../../../src/rs/vertebra-core/src/logger.rs)[^src-vertebra-core-src-logger-rs] stream (`OverflowPolicy::DropOldest`) and flushes on server shutdown |
| [`body.rs`](../../../../../src/rs/vertebra-http/src/body.rs)[^src-vertebra-http-src-body-rs] | `FrameReceiver` (`from_frames`), `ResponseBody` (`Either<Full<Bytes>, FrameReceiver>`), `HttpResponse`, `PendingResponse` (`unary`, `streaming`), `full_body`, `stream_body` | Re-exported by `response/mod.rs`; carries unary `Full<Bytes>`, inline trailer frames via `FrameReceiver::from_frames` (used by unary gRPC), and progressive chunk/SSE/gRPC trailer streams through `batcher.rs` and `response::handle_with_peer_shard` |
| [`mcp_bridge.rs`](../../../../../src/rs/vertebra-http/src/mcp_bridge.rs)[^src-vertebra-http-src-mcp-bridge-rs] | `extract_mcp_observability_headers`, `McpObservabilityHeaders` | Wired into `response/mod.rs` to inspect JSON-RPC 2.0 `method` and `params.name` fields on MCP requests |
| [`sse.rs`](../../../../../src/rs/vertebra-http/src/sse.rs)[^src-vertebra-http-src-sse-rs], [`pubsub.rs`](../../../../../src/rs/vertebra-http/src/pubsub.rs)[^src-vertebra-http-src-pubsub-rs], [`ws_mount.rs`](../../../../../src/rs/vertebra-http/src/ws_mount.rs)[^src-vertebra-http-src-ws-mount-rs] | `SseHub`, `PubSubBroker`, `ShmBroadcastRing::read_since`, `WsConnectionRegistry`, `WsMount`, `is_websocket_upgrade_parts` | Wired on `ServerState` and `response/mod.rs`: `/__vertebra/sse/{topic}` subscribes to `sse_hub`, `/__vertebra/ws/{topic}` and `ws_mounts` upgrade RFC 6455 connections via `ws_mount` (`handle_ws_upgrade`), `PubSubBroker::pubsub_publish` receives events from `BatchBridge` (`Embedded`) or `spawn_shm_channel_forwarder` (`Shm`, reading lock-guarded `ShmBroadcastRing::read_since`), and `ws_registry.close_all(1001, "Server shutting down")` drains WebSockets on shutdown |
| [`realtime.rs`](../../../../../src/rs/vertebra-http/src/realtime.rs)[^src-vertebra-http-src-realtime-rs] | `RealtimeIngress`, `RealtimeMount`, `GrantStore` (`Local`, `Shared`), `LocalGrantTable`, `RealtimeOp`, `ReplyRecord`, `handle_realtime_upgrade`, `parse_offer`, `ticket_digest`, `home_worker`; `config::RealtimeMountConfig`; `routing::REALTIME_HANDLER_ID` (`0xFFFE_0000_0000_0002`) | The `realtime_mounts` offload key builds `ServerState::realtime` (`None` without a mount). Inside the `Upgrade` branch `response/mod.rs` matches `{path_prefix}/{topic}` before `match_ws_mount`, authorizes the ticket or socket credentials, sends `open`/`frame`/`recheck`/`close` to Python under `REALTIME_HANDLER_ID`, and fans room publications out with `WsOutgoing::BinaryShared`. `pubsub::PRIVATE_TOPIC_PREFIX` (`"\0rt:"`) topics skip pattern and SSE fan-out and are refused by `/__vertebra/ws/` and `/__vertebra/sse/`. SHM workers publish payloads above one channel slot as stream frames on `ipc::PUBSUB_STREAM_ID` (`u64::MAX - 1`)[^src-vertebra-core-src-ipc-rs], which `shm_reader` reassembles for `ShmDispatcher::set_pubsub_sink` |

## Response stream close notice

[`ResponseStreamRegistry::set_close_sink`](../../../../../src/rs/vertebra-http/src/dispatcher/streams.rs)[^src-vertebra-http-src-dispatcher-streams-rs] receives `(worker, request_id)` when the registry removes a stream with a known worker because its receiver dropped: on delivery to a closed sender, on a failed delivery, and in the periodic `sweep_closed`. It stays silent for `close_worker` and for a terminal frame.

| Topology | Path to the producer |
| --- | --- |
| SHM | `ShmDispatcher` installs the sink at construction. It pushes the id onto the worker's [`ClosedStreamRing`](../../../../../src/rs/vertebra-core/src/transport/ring_pair/control.rs)[^src-vertebra-core-src-transport-ring-pair-rs] (`RingPair::push_closed_stream`), a single-producer single-consumer ring of `1,024` ids placed after the request ring layout in the request region, so it needs no extra descriptor. A full ring keeps the id in a backlog of at most `CLOSED_STREAM_PENDING_LIMIT` (`4,096`, oldest dropped) that `sweep_expired` retries every second. `reclaim` resets the ring when a worker exits. |
| Embedded | No sink. The worker submits a zero-body `STREAMING` frame, which `deliver_blocking` answers with `Closed` once the receiver is gone and otherwise ignores. |

Workers read the notice through `vertebra-py/src/transport/mod.rs::closed_streams`: SHM `stream_closed` drains the ring under one mutex into a set of ids that `GrpcResponseStream` registered and discards the rest; `submit_stream_frames_inner` refuses a reported id. A route that never creates a `GrpcResponseStream` touches no ring or lock, because a live-stream counter is checked first.

## Ingress SSE hub for agent streams

[`sse.rs`](../../../../../src/rs/vertebra-http/src/sse.rs)[^src-vertebra-http-src-sse-rs] keeps a second, scoped topic map beside the public one. A worker publishes with `_vertebra.sse_publish` and hands a connection over by returning a `TopicSubscription`; both cross the existing `VRE2` stream path, so one worker's frames stay ordered.

| Piece | Contract |
| --- | --- |
| Wire ([`sse_control.rs`](../../../../../src/rs/vertebra-core/src/sse_control.rs)) | `FLAG_SSE_PUBLISH` (`1 << 6`): `headers_raw` holds a `TopicOp` (`Event`, `Terminal`, `End`, `Close`, `Configure`; `pause`, `assign_id`, caller `seq`), the body holds the event data. `FLAG_SSE_ATTACH` (`1 << 7`) on a first-and-final frame: the body holds an `AttachRequest` (replay `Live`/`Cursor`/`Retained`, `resume_seq`, owner and limit, rejection, exceeded frame, prelude, data envelope, detach channel, `evict_on_detach`, `end_on_pause`). Version byte `1`, little-endian lengths, topics up to 200 bytes. |
| Routing | `ResponseStreamRegistry::route_hub` runs before the first-frame branch of `deliver` and `deliver_blocking`; `StreamPumpTable::dispatch` forwards publish frames before its first-frame check. `Dispatcher::bind_sse_hub` binds `ServerState::sse_hub`; without a hub, publishes drop and attaches answer 503. |
| Hub | `encode_frame` matches the Python `SseFrame.encode()` bytes (LF line endings, `memchr` line split). Each entry is encoded once and shared by subscribers; a data envelope builds a per-subscriber frame. Lag re-reads the ring above the last sent sequence; a gap, missing cursor, or evicted start sends the exceeded frame (default `event: resync`) and ends. `Terminal` ends subscribers and keeps the ring; a `pause` entry ends only `end_on_pause` subscribers. |
| Limits | Owner stream limit answers with the caller's status and body; a sweeper (30 s) drops scoped topics idle past their TTL and idle public topics; at `max_scoped_topics` (100,000) the longest-idle unsubscribed topic is evicted, else the op is dropped and counted. |
| Detach notices | Embedded: `BatchBridge::push_sse_detached`, drained by `sse_drain_detached`. SHM: the lease-table channel `__vtb_sse_detach__<pid>`; a refused notice retries on the next sweep. |

Measured with `cargo bench -p vertebra-http --bench sse_hub` (load average 8–9): a scoped publish costs 188 ns at 200 B and 1.03 µs at 20 KiB, flat from 1 to 100 subscribers on the publishing thread.

## Library only (no production caller in `response::handle_with_peer_shard`)

| Module | Symbols | Notes |
|---|---|---|
| [`dispatcher/direct.rs`](../../../../../src/rs/vertebra-http/src/dispatcher/direct.rs)[^src-vertebra-http-src-dispatcher-direct-rs] & `benches/support/mod.rs` | `dispatch_direct_vec` (`dispatcher/direct.rs`); `DirectWorkerPool`, `AdaptiveWorkerConfig`, `run_adaptive_worker`, `BatchHandler` (`benches/support/mod.rs`, uncompiled sketch) | Direct-mode channel producer for `DispatchBackend::Direct` |

## Discovery registration

`run_server` imports the app in the ingress process in both topologies and appends `App.discovery_documents` (read by `main.rs::collect_discovery_documents`) to `ServerConfig.discovery`; `ServerState::new` registers them. A path is valid when it is absolute, holds no `?` or `#`, is at most 180 bytes, and is outside `/__vertebra/`. The full `HeaderMap` is built at registration; an empty content type means `application/json`, and without a `cache-control` header the cache sends `public, max-age=60, must-revalidate`.

`_vertebra.discovery_publish` sends updates to the embedded discovery sink or to `__vtb_discovery__`. SHM distinguishes withdrawals, inline documents and overflow documents. The ingress applies each update to its cache [^wire-events][^cache-discovery].

## Static asset modes

`AssetDirectoryMode` selects live resolution or a startup index. Outside dev mode `frontend_assets` is `Indexed`, and a static mount is `IndexedWhenManifest`: indexed when a Vite manifest parses, live otherwise so upload directories keep working. Dev mode and a dev proxy are always live. Live mode canonicalizes the root once and resolves the target, metadata, and sidecar in one `spawn_blocking` hop.

`AssetIndex::build` walks the canonical root once, drops symlinks that resolve outside it, skips protected build metadata, and records per file the path, length, mtime, MIME, `Cache-Control`, ETags, and sidecars. A directory above 50,000 files stays live. Misses, `304`, and `HEAD` perform no filesystem call; a file added after startup is a miss until restart. A full or range read compares `fstat` with the entry and refreshes it on a difference. Fingerprint status comes from the manifest (`file`, `css`, `assets`) when one exists, otherwise from the filename heuristic with its digit rule.

`AssetManager::serve_static_representation` checks the cleaned path before any filesystem work. A path with a `..` segment returns `None`, so routing answers it. A path that `is_protected_build_metadata` rejects (protected metadata names, `.vertebra/` segments, `:` segments, and Windows reserved device names) returns an empty `404`. `mime_for_path` maps extensions case-insensitively through the [Static Extension Table](../../domains/framework/routing-and-app.md#static-extension-table) that the Python fallback also uses. Sidecar responses keep the logical file's MIME.

Bodies above 256 KiB (`STREAM_THRESHOLD_BYTES`) stream through `stream_file` in frames of up to 128 KiB (`STREAM_FRAME_BYTES`). A blocking hop queues at most 32 frames (`STREAM_HOP_FRAMES`, 4 MiB) before it yields its reader slot, the connection queue holds two frames (`STREAM_QUEUE_FRAMES`), and at most two streams (`STREAM_READ_CONCURRENCY`) read from disk at once. Fingerprinted files up to `body_cache_file_bytes` (1 MiB) are cached in `OnceLock<Bytes>` slots within `body_cache_bytes` (64 MiB) per manager; `index.html` is read per request so an in-place replacement is seen. Every response sets `Content-Length`.

Additional domain-specific modules:

- `discovery.rs`: [Litestar Integration](../../domains/extensions/litestar.md) and [MCP & A2A Protocol Harness](../../domains/agent/mcp-and-a2a-protocol-harness.md).
- `grpc.rs`: [gRPC Services](../../domains/extensions/grpc.md).

## Rules for changes

- Wiring a library module means caching compiled configuration on `ServerState` (`0` per-request overhead when unconfigured), invoking it in `response::handle_with_peer_shard` (request interceptors before admission/routing, response filters in `build_response_with_offloads`), and exposing configuration in `ServerConfig::from_env` or `apply_offload_json`.
- Verify live call sites with `rg 'crate::<module>' src/rs/vertebra-http/src` before documenting a module as active on the `vertebra-server` hot path.

[^src-vertebra-http-src-lib-rs]: `src/rs/vertebra-http/src/lib.rs` — Rust implementation module (src/rs/vertebra-http/src/lib.rs).
[^src-vertebra-http-src-body-rs]: `src/rs/vertebra-http/src/body.rs` — Rust implementation module (src/rs/vertebra-http/src/body.rs).
[^src-vertebra-http-src-mcp-bridge-rs]: `src/rs/vertebra-http/src/mcp_bridge.rs` — Rust implementation module (src/rs/vertebra-http/src/mcp_bridge.rs).
[^src-vertebra-http-src-response-rs]: `src/rs/vertebra-http/src/response/mod.rs` — Rust implementation module (src/rs/vertebra-http/src/response/mod.rs).
[^src-vertebra-http-src-server-rs]: `src/rs/vertebra-http/src/server.rs` — Rust implementation module (src/rs/vertebra-http/src/server.rs).
[^src-vertebra-http-src-cors-rs]: `src/rs/vertebra-http/src/cors.rs` — Rust implementation module (src/rs/vertebra-http/src/cors.rs).
[^src-vertebra-http-src-compression-rs]: `src/rs/vertebra-http/src/compression.rs` — Rust implementation module (src/rs/vertebra-http/src/compression.rs).
[^src-vertebra-http-src-assets-rs]: `src/rs/vertebra-http/src/assets/mod.rs` — Rust implementation module (src/rs/vertebra-http/src/assets/mod.rs).
[^src-vertebra-http-src-h2c-rs]: `src/rs/vertebra-http/src/h2c.rs` — Rust implementation module (src/rs/vertebra-http/src/h2c.rs).
[^src-vertebra-http-src-http3-rs]: `src/rs/vertebra-http/src/http3.rs` — Rust implementation module (src/rs/vertebra-http/src/http3.rs).
[^src-vertebra-http-src-tls-rs]: `src/rs/vertebra-http/src/tls.rs` — Rust implementation module (src/rs/vertebra-http/src/tls.rs).
[^src-vertebra-http-src-health-rs]: `src/rs/vertebra-http/src/health.rs` — Rust implementation module (src/rs/vertebra-http/src/health.rs).
[^src-vertebra-http-src-hmr-rs]: `src/rs/vertebra-http/src/hmr.rs` — Rust implementation module (src/rs/vertebra-http/src/hmr.rs).
[^src-vertebra-http-src-payload-rs]: `src/rs/vertebra-http/src/payload.rs` — Rust implementation module (src/rs/vertebra-http/src/payload.rs).
[^src-vertebra-http-src-multipart-rs]: `src/rs/vertebra-http/src/multipart.rs` — Rust re-export module (`src/rs/vertebra-http/src/multipart.rs`).
[^src-vertebra-core-src-multipart-rs]: `src/rs/vertebra-core/src/multipart.rs::parse_multipart_body_sync` — Shared `multer 3.1.0` multipart parser in `vertebra-core`.
[^src-vertebra-http-src-access-log-rs]: `src/rs/vertebra-http/src/access_log.rs` — Rust implementation module (src/rs/vertebra-http/src/access_log.rs).
[^src-vertebra-http-src-profile-rs]: `src/rs/vertebra-http/src/profile.rs` — Rust implementation module (src/rs/vertebra-http/src/profile.rs).
[^src-vertebra-http-src-discovery-rs]: `src/rs/vertebra-http/src/discovery.rs` — Rust implementation module (src/rs/vertebra-http/src/discovery.rs).
[^src-vertebra-http-src-grpc-rs]: `src/rs/vertebra-http/src/grpc.rs` — Rust implementation module (src/rs/vertebra-http/src/grpc.rs).
[^src-vertebra-http-src-sse-rs]: `src/rs/vertebra-http/src/sse.rs` — Rust implementation module (src/rs/vertebra-http/src/sse.rs).
[^src-vertebra-http-src-ws-mount-rs]: `src/rs/vertebra-http/src/ws_mount.rs` — Rust implementation module (src/rs/vertebra-http/src/ws_mount.rs).
[^src-vertebra-http-src-realtime-rs]: `src/rs/vertebra-http/src/realtime.rs` and `src/rs/vertebra-http/tests/it/realtime.rs` — authorized realtime ingress.
[^src-vertebra-core-src-ipc-rs]: `src/rs/vertebra-core/src/ipc.rs` — `PUBSUB_STREAM_ID` and `encode_pubsub_message`.
[^src-vertebra-http-src-pubsub-rs]: `src/rs/vertebra-http/src/pubsub.rs` — Rust implementation module (src/rs/vertebra-http/src/pubsub.rs).
[^src-vertebra-http-src-dispatcher-direct-rs]: `src/rs/vertebra-http/src/dispatcher/direct.rs` — Rust implementation module (src/rs/vertebra-http/src/dispatcher/direct.rs).
[^src-vertebra-http-src-webtransport-rs]: `src/rs/vertebra-http/src/webtransport.rs` — Rust implementation module (src/rs/vertebra-http/src/webtransport.rs).
[^src-vertebra-core-src-logger-rs]: `src/rs/vertebra-core/src/logger.rs` — Rust implementation module (src/rs/vertebra-core/src/logger.rs).
[^src-vertebra-http-src-dispatcher-streams-rs]: `src/rs/vertebra-http/src/dispatcher/streams.rs::ResponseStreamRegistry` — response stream registry and close sink.
[^src-vertebra-core-src-transport-ring-pair-rs]: `src/rs/vertebra-core/src/transport/ring_pair/control.rs::ClosedStreamRing` — per-worker closed-stream ring.
[^src-vertebra-http-src-dispatcher-shm-reader-rs]: `src/rs/vertebra-http/src/dispatcher/shm_reader.rs` — Pooled SHM response reader slabs.
[^src-vertebra-http-src-zpages-rs]: `src/rs/vertebra-http/src/zpages.rs` — Rust implementation module (src/rs/vertebra-http/src/zpages.rs).
[^ws-state]: `src/rs/vertebra-http/src/server.rs::ServerState` — Native WebSocket mount table.
[^client-cert]: `src/rs/vertebra-http/src/tls.rs` — Peer certificates and trusted forwarding.
[^dev-hmr]: `src/rs/vertebra-http/src/hmr.rs::HMR_BOOT_PATH` — Development assets and socket keepalive.
[^wire-events]: `src/rs/vertebra-core/src/bridge/mod.rs::BatchBridge` — Embedded sinks and SHM discovery events.
[^cache-discovery]: `src/rs/vertebra-http/src/discovery.rs::WellKnownDiscoveryCache` — Ingress discovery cache.
[^encode-head]: `src/rs/vertebra-http/src/response/encode.rs::encode_header_map_compact` — Compact headers and access logging.
[^compress-http]: `src/rs/vertebra-http/src/compression.rs::compress_if_eligible` — Reusable compressors.
