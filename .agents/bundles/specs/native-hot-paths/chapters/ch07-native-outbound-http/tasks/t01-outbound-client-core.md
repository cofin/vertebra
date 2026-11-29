---
type: Task
id: native-hot-paths:ch07:t01
chapter_id: ch07-native-outbound-http
title: Outbound client core in vertebra-core
description: Add vertebra_core::outbound with a pooled reqwest client, in-flight permits, timeouts, address policy, buffered and streaming responses, and a typed error enum.
status: draft
state: completed
priority: high
verification_strategy: Rust unit tests against a loopback tokio server
worksheet_format: full
depends_on: []
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch07-native-outbound-http/spec.md
  - src/rs/Cargo.toml
  - src/rs/vertebra-core/Cargo.toml
  - src/rs/vertebra-core/src/lib.rs
  - src/rs/vertebra-core/src/gcp_auth.rs
  - src/rs/vertebra-bigquery/src/client.rs
  - src/rs/vertebra-storage/src/store.rs
files:
  - src/rs/Cargo.toml
  - src/rs/Cargo.lock
  - src/rs/vertebra-core/Cargo.toml
  - src/rs/vertebra-core/src/lib.rs
  - src/rs/vertebra-core/src/outbound/mod.rs
  - src/rs/vertebra-core/src/outbound/client.rs
  - src/rs/vertebra-core/src/outbound/resolve.rs
tests:
  - src/rs/vertebra-core/src/outbound/client.rs
  - src/rs/vertebra-core/src/outbound/resolve.rs
  - src/rs/vertebra-core/src/outbound/testing.rs
estimated_loc: 520
plan_revision: 1
plan_commit: null
commit: f77a6fe2
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch07-native-outbound-http/spec.md
    title: Chapter spec sections 2.2, 2.4, 2.7
tags: [rust, http-client, reqwest]
---
# t01 — Outbound client core in vertebra-core

## Objective & Scope Boundary

Create `vertebra_core::outbound` with `OutboundClient`, `OutboundClientConfig`, `OutboundRequest`, `BufferedResponse`, `StreamingResponse`, `AddressPolicy`, and `OutboundError` as defined in chapter spec section 2.2. [^chapter-spec] This task has no PyO3 code. Framing, SigV4, and provider streams are t02, t03, and t05; `OutboundRequest.sigv4` is declared as `Option<SigV4Credentials>` in t03, so this task omits that field and t03 adds it.

## Bounded Read Manifest

- `gcp_auth.rs`: `shared_gcp_http_client`, `send_request_with_client`, `gcp_http2_request` for the existing builder options and header lowercasing.
- `vertebra-bigquery/src/client.rs`: `reqwest::Client::builder()` with `Certificate::from_pem_bundle` for extra roots.
- `vertebra-storage/src/store.rs`: loopback client with `no_proxy`.
- `src/rs/Cargo.toml`: workspace `reqwest` features (`json`, `stream`, `rustls`, `http2`).

## Symbol & Signature Contracts

- Cargo: add feature `outbound-http = ["dep:reqwest", "dep:url", "dep:chrono", "tokio/time", "tokio/net", "tokio/rt"]` to `vertebra-core`. Later tasks extend the list. Add `pub mod outbound;` under `#[cfg(feature = "outbound-http")]` in `lib.rs`.
- Workspace: add `serde_json` feature `raw_value` and workspace dependency `crc32fast = "1"` (already in `Cargo.lock`). Dev-dependencies for `vertebra-core`: `hyper`, `hyper-util`, `http-body-util`, `rcgen`, `tokio-rustls`, `rustls` from the workspace.
- `OutboundClient::new` builds one `reqwest::Client`: `tcp_nodelay(true)`, `pool_idle_timeout`, `pool_max_idle_per_host`, `connect_timeout`, `read_timeout`, `http2_keep_alive_interval` with `http2_keep_alive_while_idle(true)`, `redirect::Policy::none()` or `limited(max_redirects)`, `no_proxy()` when `trust_env` is false, `http1_only()` when `http2` is false, `http2_prior_knowledge()` when set, `add_root_certificate` for each PEM root, `default_headers`, `user_agent` defaulting to `vertebra/<CARGO_PKG_VERSION>`, and `dns_resolver(Arc<PolicyResolver>)`.
- `resolve.rs`: `pub struct PolicyResolver { policy: AddressPolicy }` implementing `reqwest::dns::Resolve` with `tokio::net::lookup_host`. `pub fn is_public(addr: IpAddr) -> bool` rejects loopback, private, link-local, CGNAT `100.64.0.0/10`, unspecified, multicast, broadcast, documentation ranges, IPv6 unique-local and link-local, and IPv4-mapped forms of those.
- `request` and `open` validate the method and URL, check `closed`, reject a literal-IP host that fails the policy, then acquire a `tokio::sync::Semaphore` permit within `pool_timeout`.
- `request` reads the body with `chunk()` and stops at `max_response_bytes`.
- `StreamingResponse { status, http_version, headers, response: reqwest::Response, _permit: OwnedSemaphorePermit }`.
- `fn classify(err: reqwest::Error) -> OutboundError`: `is_timeout()` → `Timeout`, `is_connect()` → `Connect`, `is_redirect()` or `is_decode()` → `Protocol`, other request and body errors → `Connect`.
- `testing.rs` under `#[cfg(test)]`: `pub(crate) async fn serve(script: Vec<Step>) -> SocketAddr` over `TcpListener`, where `Step` writes raw HTTP/1.1 bytes, sleeps, or closes. `pub(crate) async fn serve_h2(handler) -> SocketAddr` uses `hyper` for cleartext HTTP/2. `pub(crate) async fn serve_tls(handler) -> (SocketAddr, Vec<u8>)` returns a self-signed root PEM from `rcgen`.

## Edge Cases & Error Semantics

| Case | Result |
| --- | --- |
| Unsupported method string | `InvalidRequest` |
| URL scheme other than `http` or `https` | `InvalidRequest` |
| `close()` then `request` | `Closed` |
| All permits held past `pool_timeout` | `PoolTimeout`, no connection attempt |
| Server accepts and never answers | `Timeout(Read)` after `read_timeout` |
| Unroutable connect | `Timeout(Connect)` or `Connect` |
| `address_policy = Public`, host resolves to `127.0.0.1` | `AddressDenied` |
| `address_policy = Public`, URL host `10.0.0.5` | `AddressDenied` before any I/O |
| Body larger than `max_response_bytes` | `TooLarge { limit }`, connection dropped |
| Redirect with `follow_redirects = false` | 3xx returned as a normal response |
| Streaming response dropped half-read | Permit released |

## Public-Seam Test Blueprint

In-module `#[tokio::test]` functions in `client.rs` and `resolve.rs`:

- `request_round_trips_method_headers_and_body` — server echoes; assert status, lowercase header names, body bytes.
- `keep_alive_reuses_one_connection` — two requests, server counts accepts, expect 1.
- `http2_prior_knowledge_negotiates_h2` — `serve_h2`; `http_version == "HTTP/2.0"`.
- `tls_alpn_selects_h2_with_extra_root` — `serve_tls`; rustls handshake succeeds with `ca_certificates`.
- `pool_exhaustion_is_pool_timeout` — `max_connections = 1`, first response held open, second request fails with `PoolTimeout`.
- `read_timeout_is_timeout_not_pool` — stalled body.
- `oversize_body_is_too_large`.
- `open_streams_chunks_and_releases_permit_on_drop`.
- `public_policy_rejects_loopback_literal_and_resolved` and `is_public_table` over a fixed address table.
- `closed_client_rejects_requests`.

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-core --features outbound-http --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --features outbound-http outbound::
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-core --no-default-features
```

## Acceptance Criteria

- The ten tests pass and the module compiles only with `outbound-http`.
- `cargo check` without default features still succeeds.
- No `unwrap` or `expect` on request paths.
- `Cargo.lock` gains no new crate versions beyond dev-dependencies already in the workspace.

## Notes & Discoveries

- Implemented `vertebra_core::outbound::{client,resolve,testing}` as specified, plus `BodyChunks` (bounded background body reader) in `client.rs`, which `HttpResponseStream` uses. `OutboundRequest::new`/`get` constructors and `OutboundClient::{address_policy,max_response_bytes,follow_redirects,is_closed}` accessors added.
- Public policy also checks literal-IP redirect targets through a custom redirect policy; resolver failures surface as `AddressDenied` by walking the error source chain.
- `testing::serve` returns a `TestServer` (addr, accepts, disconnects, requests) instead of a bare `SocketAddr`; steps are shared across connections.
- reqwest 0.13 `dns_resolver`, `read_timeout`, `http2_keep_alive_*` used as planned; `ca_certificates` reject an empty PEM bundle.
- Verification: rustfmt `--check` on the outbound files passes (workspace `cargo fmt --all --check` is not run because other workers' files are mid-edit); `cargo clippy -p vertebra-core --features outbound-http --all-targets -D warnings` clean; `cargo test ... outbound::` 76 passed; `cargo check -p vertebra-core --no-default-features` clean.

[^chapter-spec]: [Chapter spec](../spec.md), sections 2.2, 2.4, and 2.7.
