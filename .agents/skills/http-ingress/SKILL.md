---
name: http-ingress
description: Use when implementing or debugging HTTP/1.1, HTTP/2, HTTP/3, or gRPC ingress pipelines, dispatchers, radix routing, security middleware, or WebSocket/SSE/PubSub streams in vertebra-http. Don't use for Python framework code or reviews (use review-http-ingress).
---

<!-- truth: start -->
- **Crate**: `src/rs/vertebra-http` (`main.rs`, `server.rs`, `response/`, `batcher.rs`, `dispatcher/{mod,bridge,shm,shm_reader,streams}.rs`, `http3.rs`, `grpc.rs`, `sse.rs`, `pubsub.rs`, `ws_mount.rs`, `cors.rs`, `compression.rs`, `assets/`, `payload.rs`; re-exports `router` and `multipart` from `vertebra-core`).
- **Stream Delivery**: `ResponseStreamRegistry` (`dispatcher/streams.rs`) unifies progressive `PendingResponse::streaming` backpressure across `BridgeCorrelation` (`deliver_blocking`) and `shm_reader::drain_worker` (`deliver`).
- **Payload Bounds**: Enforce `payload_limits`, `multipart_limits`, and `max_grpc_message_size` via `collect_bounded_body` before buffering into memory or SHM (`HTTP-01`).
- **Backpressure**: `BackpressureController` sheds excess load with `503 Service Unavailable` and `Retry-After`; priority routes bypass admission shedding (`HTTP-02`).
- **Protocol Framing**: Prior-knowledge h2c matches the exact 24-byte preface; gRPC validates the 5-byte length-prefixed header and `application/grpc` content type (`HTTP-04`, `HTTP-05`).
- **Router Parity**: `normalize_typed_path` and FNV-1a `handler_id` match Python route table compilation across all 7 HTTP methods (`HTTP-10`).
- **Verify**: `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression`
<!-- truth: end -->

# HTTP Ingress & Protocol Dispatch (`http-ingress`)

Implementation guide for the Rust Hyper/Tokio/Quinn ingress engine, `response::handle_with_peer_shard` pipeline, `RouteTable`, `RequestBatcher`, `ShmDispatcher`, offload modules, and realtime streams in `src/rs/vertebra-http`.

## Architecture & Domain References

- [Ingress and routing](../../bundles/knowledge/architecture/http/ingress-and-routing.md)
- [Batching dispatch and backpressure](../../bundles/knowledge/architecture/http/batching-dispatch-and-backpressure.md)
- [Protocol and offload modules](../../bundles/knowledge/architecture/http/protocol-and-offload-modules.md)
- [Server and dispatch](../../bundles/knowledge/domains/http/server-and-dispatch.md)
- [Logging, tracing, and GenAI telemetry](../../bundles/knowledge/domains/telemetry/logging-tracing-and-genai.md)
- Ingress protocol reference: [`references/ingress-and-protocols.md`](references/ingress-and-protocols.md)
- Review checklist & suppressions: [`review-http-ingress`](../review-http-ingress/SKILL.md)

## Core Implementation Rules

1. **Bounded Ingress & Adaptive Batching (`HTTP-01`, `HTTP-02`)**:
   - Reject oversized bodies (`413 Payload Too Large`) via `collect_bounded_body` (`payload.rs`) before allocating SHM slots, and use the zero-length fast path when `body.size_hint().exact() == Some(0)`.
   - Maintain 1:1 batcher-to-worker shard affinity in `RequestBatcher` (`batcher.rs`) and `ShmDispatcher` (`dispatcher/shm.rs`), releasing shard mutexes before `oneshot::send`.

2. **Header Sanitization & Security (`HTTP-06`, `HTTP-07`)**:
   - Strip untrusted inbound proxy identity headers (`x-goog-iap-jwt-assertion` and `x-forwarded-client-cert` via `apply_ingress_proxy_headers` when the peer IP is outside `TrustedProxyConfig.trusted_cidrs`) before injecting verified mTLS (`tls.rs` `WebPkiClientVerifier` + `extract_client_identity_from_der`) or proxy auth metadata.
   - Native HS256 JWT validation (`JWTGuard`) lives in `src/rs/vertebra-py/src/telemetry.rs` rather than `vertebra-http`; enforce constant-time token comparisons (`profile.rs`) and header redaction (`access_log.rs`) in ingress.

3. **Radix Router & Offload Paths (`HTTP-08`, `HTTP-10`)**:
   - Keep `RouteTable` (`vertebra-core/src/router.rs`) path normalization (`normalize_typed_path`) and FNV-1a handler hashes identical between Rust and Python (`vertebra.framework.routing.router`).
   - Keep mounted sub-apps (`MOUNT_HANDLER_BASE | mount_idx`) out of matchit: `Router` resolves them by longest prefix for every HTTP method, after a parent miss or a parent catch-all no deeper than the prefix, and builds only through `Router::from_table`.
   - Canonicalize static asset offload paths (`assets/`) and verify the resolved path remains inside the configured root directory.

4. **Graceful Connection Draining & Feature Gates (`HTTP-03`, `HTTP-09`, `HTTP-12`)**:
   - Propagate `CancellationToken` shutdown across HTTP/1.1 keep-alive loops, HTTP/2 `GOAWAY` frames, HTTP/3 Quinn endpoints (`http3.rs`, gated behind `--features http3`), and active WebSocket/SSE registries (`ws_registry.close_all`).

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-http --all-targets --features tls,compression
```
