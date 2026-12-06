---
type: Task
id: "ch08-rust-runtime:t09"
chapter_id: ch08-rust-runtime
title: "Decompose dispatch_request_inner with one route lookup"
description: "Split the 628-line response.rs dispatch_request_inner into ordered try_* interceptors plus route-and-dispatch, resolve the route once, test the /mcp prefix once, and fetch backpressure once."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on:
  - "ch08-rust-runtime:t05"
read_set:
  - "src/rs/vertebra-http/src/response.rs::dispatch_request_inner"
  - "src/rs/vertebra-http/src/response.rs::dispatch_request"
  - "src/rs/vertebra-http/src/response.rs::static_asset_response"
  - "src/rs/vertebra-http/src/response.rs::accepts_spa_fallback"
files:
  - src/rs/vertebra-http/src/response.rs
tests:
  - src/rs/vertebra-http/tests/it/server.rs
  - src/rs/vertebra-http/tests/it/assets_and_observability.rs
  - src/rs/vertebra-http/tests/it/mcp_discovery_bridge.rs
  - src/rs/vertebra-http/tests/it/router.rs
estimated_loc: 300
plan_revision: 1
plan_commit: 83450587
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
commit: null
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

- `dispatch_request_inner` in full: health, pprof, zpages, discovery, SSE, upgrade, CORS, OpenAPI, and static-mount blocks, then route lookup and dispatch.
- Repeated work: `state.router.resolve_method` runs inside the `/` static-mount SPA check and again at the route lookup; `starts_with("/mcp")` is tested twice; `state.dispatcher.backpressure()` is fetched four times; `method` is rebound twice.

## Contracts & Edge Cases

- Each interceptor becomes `async fn try_<name>(..) -> Option<HttpResponse>` (or the current `Either` result type), called in the existing order. The first `Some` returns.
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

- `dispatch_request_inner` reads as an ordered list of interceptor calls plus route and dispatch, under 120 lines.
- The route resolves once per request, and bench numbers are recorded in the commit message.

[^scout-rust-runtime]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md` — Scout audit: Rust Runtime Crates (finding 7, file organization).
