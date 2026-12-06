---
type: Task
id: "ch08-rust-runtime:t09"
chapter_id: ch08-rust-runtime
title: "Decompose dispatch_request_inner with one route lookup"
description: "Split response.rs dispatch_request_inner into ordered interceptors (keeping sync interceptors non-async and boxing cold async ones), resolve the route once, strip untrusted proxy headers without allocating ProxyAuthMetadata, and precompute OpenApiCache content_length."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch08-rust-runtime:t05"
read_set:
  - "src/rs/vertebra-http/src/response.rs::dispatch_request_inner"
  - "src/rs/vertebra-http/src/response.rs::dispatch_request"
  - "src/rs/vertebra-http/src/response.rs::static_asset_response"
  - "src/rs/vertebra-http/src/response.rs::accepts_spa_fallback"
  - "src/rs/vertebra-http/src/tls.rs::normalize_trusted_proxy_headers"
files:
  - src/rs/vertebra-http/src/response.rs
  - src/rs/vertebra-http/src/tls.rs
tests:
  - src/rs/vertebra-http/tests/it/server.rs
  - src/rs/vertebra-http/tests/it/assets_and_observability.rs
  - src/rs/vertebra-http/tests/it/mcp_discovery_bridge.rs
  - src/rs/vertebra-http/tests/it/router.rs
estimated_loc: 340
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
last_verified_at: "2026-12-06T09:25:00Z"
last_verified_commit: f388b45b
verification_evidence: "dispatch_request_inner 101 LOC, single resolve_method call, 22 lib + 58 IT passed, clippy -D warnings pass"
updated_at: "2026-12-06T09:25:00Z"
commit: f388b45b
sources:
  - id: scout-rust-runtime
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md
    title: "Scout audit: Rust Runtime Crates (finding 7, file organization)"
tags:
  - rust
  - hot-path
  - vertebra-http
  - readability
---

# Decompose dispatch_request_inner with one route lookup

## Objective & Scope Boundary

Restructure `response.rs::dispatch_request_inner` into named interceptors and remove repeated work on the per-request path [^scout-rust-runtime]. Class: `equivalent`. Response bytes, status codes, and interceptor order stay the same.

## Bounded Read Manifest

- `dispatch_request_inner` in full: proxy-header stripping (`response.rs:289`), health (`:298-307`), pprof, zpages, discovery (`:338-353`), SSE, upgrade, CORS preflight (`:449-472`), OpenAPI (`:475-517`, `content_length` at `:504`), and static-mount blocks, then route lookup and dispatch.
- `src/rs/vertebra-http/src/tls.rs::normalize_trusted_proxy_headers` and `TrustedProxyConfig`.
- Repeated work: `state.router.resolve_method` runs inside the `/` static-mount SPA check and again at the route lookup; `starts_with("/mcp")` is tested twice; `state.dispatcher.backpressure()` is fetched four times; `method` is rebound twice; `response.rs:289` calls `normalize_trusted_proxy_headers` and discards its heap-allocated `ProxyAuthMetadata`; `response.rs:504` formats `openapi.body.len().to_string()` on every cache hit.

## Contracts & Edge Cases

- **Perf guard (Future size):** keep the 4 synchronous interceptors (`health` `:298-307`, `discovery` `:338-353`, `cors preflight` `:449-472`, `openapi` `:475-517`) as plain `fn` (NOT `async fn`, which bloats `dispatch_request_inner`'s per-request Future state machine). `Box::pin` cold async interceptors (`pprof`, `zpages`, `sse`). Call interceptors in the existing order; the first `Some` returns.
- **P0 optimization (`tls.rs` + `response.rs:289`):** add `pub fn strip_untrusted_proxy_headers(headers: &mut HeaderMap, peer: SocketAddr, proxy_config: &TrustedProxyConfig)` in `src/rs/vertebra-http/src/tls.rs` using 5 `const HeaderName::from_static(...)` constants (no-op when peer is trusted, zero allocations when untrusted) and call it from `response.rs:289` instead of calling `normalize_trusted_proxy_headers` and discarding its heap-allocated `ProxyAuthMetadata` (`String` + XFCC `Vec`/`String`) on every HTTP request.
- **P2 optimization (`response.rs:504`):** store a precomputed `content_length: HeaderValue` field on `OpenApiCache` instead of allocating `openapi.body.len().to_string()` + `HeaderValue::from_str` on every cache hit.
- Compute the `RouteResolution` once for GET and HEAD when a `/` static mount exists, and pass it to both the SPA fallback check and the route lookup.
- Bind `let bp = state.dispatcher.backpressure();` once and pass it down.
- Test the `/mcp` prefix once and pass the boolean.
- Keep list: body-limit, multipart, and gRPC frame checks stay in place with the same order and error responses.
- No new heap allocation per request. Helpers take `&Parts`, `&str`, and `&Arc<ServerState>` by reference.
- Hot path: run `make bench-micro` and `cargo bench --manifest-path src/rs/Cargo.toml -p vertebra-http --bench server_throughput` before and after. Revert on regression beyond the `make bench-check` threshold.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Server behavior | `cargo test -p vertebra-http --test it server` | Pass. |
| Static and SPA fallback | `cargo test -p vertebra-http --test it assets_and_observability` | Pass. |
| MCP discovery | `cargo test -p vertebra-http --test it mcp_discovery_bridge` | Pass. |
| Router | `cargo test -p vertebra-http --test it router` | Pass. |
| Single route lookup | `grep -c 'resolve_method' src/rs/vertebra-http/src/response.rs` | One call on the dispatch path. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --test it --quiet -- server assets_and_observability
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --test it --quiet -- mcp_discovery_bridge router
```

## Acceptance Criteria

- `dispatch_request_inner` reads as an ordered list of interceptor calls (plain `fn` for `health`, `discovery`, `cors preflight`, `openapi`; `Box::pin` for cold async `pprof`, `zpages`, `sse`) plus route and dispatch, under 120 lines.
- `response.rs:289` calls `strip_untrusted_proxy_headers` with zero allocations on untrusted peers and zero-op on trusted peers; `OpenApiCache` stores precomputed `content_length: HeaderValue`.
- The route resolves once per request, and bench numbers are recorded in the commit message.

[^scout-rust-runtime]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md` — Scout audit: Rust Runtime Crates (finding 7, file organization).
