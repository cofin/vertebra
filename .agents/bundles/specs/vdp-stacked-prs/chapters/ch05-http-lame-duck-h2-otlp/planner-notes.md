# Planner Notes — `ch05-http-lame-duck-h2-otlp`

## Files Written

- `spec.md`
- `tasks/t01-lame-duck-and-alpn.md`
- `tasks/t02-h2-streaming-passthrough.md`
- `tasks/t03-rust-otlp-tracing-and-docs.md`
- `planner-notes.md`

## Task Summaries

- `ch05:t01` — Adds `ServerConfig.lame_duck_duration` (`VERTEBRA_LAME_DUCK_DURATION_MS`), wires `HealthState::Draining` + `SIGINT`/worker-crash fast-abort in `server.rs`/`main.rs` (preserving repeated-`SIGTERM` ignore and `EmbeddedSupervisor::run`), and adds configurable `alpn_protocols` to `TlsConfig`/`TlsAcceptor` plus `ServerState::with_tls_acceptor`.
- `ch05:t02` — Converts `ResponseBody` to a 3-variant enum (`Full`, `Stream`, `Boxed` over `UnsyncBoxBody`), adds `OwnedAdmissionPermit` and `PermitGuardBody`, threads `peer_identity` into `StreamingRequestContext`, and mounts Rust streaming HTTP/2 pass-through services matched before `BackpressureController` admission.
- `ch05:t03` — Adds feature-gated `otel-otlp` (`opentelemetry-otlp` `grpc-tonic`, zero `openssl`) with `otlp.rs` wired to `W3cTraceContext`, `main.rs`, and `Makefile` `lint-rs`/`rs-test`, verified by a zero-new-dev-dep Hyper HTTP/2 mock collector test, and updates OKF + usage docs.

## Root Spec Issues

None.

## Open Questions

None.
