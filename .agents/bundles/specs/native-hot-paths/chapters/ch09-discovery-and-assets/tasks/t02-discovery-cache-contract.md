---
type: Task
id: native-hot-paths:ch09:t02
chapter_id: ch09-discovery-and-assets
title: Discovery cache document contract
description: Extend WellKnownDiscoveryCache with typed documents that carry their own headers, ETag, preflight reply, and any absolute path.
status: draft
state: completed
priority: high
verification_strategy: unit-test
worksheet_format: full
depends_on: ["native-hot-paths:ch09:t01"]
read_set:
  - src/rs/vertebra-http/src/discovery.rs
  - src/rs/vertebra-http/src/config.rs
  - src/rs/vertebra-http/src/server.rs
  - src/rs/vertebra-http/src/response.rs
  - src/rs/vertebra-http/tests/it/mcp_discovery_bridge.rs
  - src/rs/vertebra-http/tests/mcp_discovery_bridge_tests.rs
  - src/py/vertebra/agent/mcp/server_card.py
files:
  - src/rs/vertebra-http/src/discovery.rs
  - src/rs/vertebra-http/src/config.rs
  - src/rs/vertebra-http/src/server.rs
  - src/rs/vertebra-http/src/response.rs
  - src/rs/vertebra-http/benches/static_serving.rs
tests:
  - src/rs/vertebra-http/src/discovery.rs
  - src/rs/vertebra-http/src/config.rs
  - src/rs/vertebra-http/src/response.rs
  - src/rs/vertebra-http/tests/it/mcp_discovery_bridge.rs
  - src/rs/vertebra-http/tests/mcp_discovery_bridge_tests.rs
estimated_loc: 300
plan_revision: 1
plan_commit: null
commit: bd076ef6
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Branch hot-path and naming review, section 10 items 1 and 2
tags: [discovery, rust-boundary, http-ingress]
---
# t02 — Discovery cache document contract

## Objective & Scope Boundary

The cache today accepts a `&'static str` content type, one optional protocol header, and serves only `/.well-known/` paths. [^research] After this task it serves any registered document with caller-supplied headers. The task covers the cache, its config type, startup registration, and the dispatch branch. It does not add the Python binding (t03) or the startup read from the app (t04).

## Bounded Read Manifest

- `discovery.rs`: whole file.
- `config.rs`: `OffloadPlanPayload`, `ServerConfig.discovery`, `apply_offload_json`.
- `server.rs`: `ServerState.discovery_cache` and the registration loop in `ServerState::new`.
- `response.rs`: the discovery branch in `dispatch_request_inner`.
- `server_card.py::_DiscoveryDocument.response`: the Python behavior the cache must match.

## Symbol & Signature Contracts

The chapter spec section 2.2 defines `DiscoveryDocumentConfig`, `DiscoveryDocument`, `DiscoveryError`, and the four `WellKnownDiscoveryCache` methods. Implement them as written there.

Additional items in `discovery.rs`:

```rust
impl From<DiscoveryDocumentConfig> for DiscoveryDocument;
pub(crate) fn etag_matches(if_none_match: &str, etag: &str) -> bool;
```

Internal layout: `CachedDiscoveryDoc` holds `etag: String`, `headers: HeaderMap`, `preflight: Option<HeaderMap>`, and `body: Bytes`. The cache holds `entries: DashMap<String, CachedDiscoveryDoc>` and `other_paths: AtomicUsize`, the count of entries outside `/.well-known/`.

Removed: `register_agent_card`, `register_mcp_manifest`, `register_mcp_manifest_with_version`, `register_oauth_protected_resource`, and the `protocol_header` field. `DEFAULT_SPA_EXCLUDED_PREFIXES` and both `is_excluded_from_spa_fallback` functions stay.

`config.rs`: `OffloadPlanPayload.discovery` and `ServerConfig.discovery` are `Vec<DiscoveryDocumentConfig>`. `apply_offload_json` extends the vector.

`server.rs`: `discovery_cache: Arc<WellKnownDiscoveryCache>`. `ServerState::new` converts each config entry and calls `register_document`. A rejected entry logs `warn!` with the path and is skipped.

`response.rs` branch, replacing the `/.well-known/` prefix test:

```rust
if state.discovery_cache.may_serve(req_path)
    && matches!(parts.method, Method::GET | Method::HEAD | Method::OPTIONS)
    && let Some(disc) = state.discovery_cache.serve(&parts.method, req_path, inm)
{ /* build the response; HEAD and 304 and 204 carry an empty body */ }
```

Read `If-None-Match` only after `may_serve` returns true.

## Edge Cases & Error Semantics

| Case | Result |
| --- | --- |
| Path without leading `/`, with `?` or `#`, longer than 180 bytes, or under `/__vertebra/` | `Err(InvalidPath)` |
| Header name or value that `http` rejects, including the content type and ETag | `Err(InvalidHeader(name))` |
| Empty `content_type` | `application/json` |
| Empty `etag` | Quoted 16-hex FNV-1a of the body |
| `headers` without `cache-control` | `public, max-age=60, must-revalidate` |
| `headers` naming `content-type` or `etag` | The dedicated fields win; the duplicate is dropped |
| Repeated header name such as `vary` | Appended, not replaced |
| `If-None-Match: "x", W/"<etag>"` | 304 |
| `If-None-Match: *` | 304 |
| `OPTIONS` with empty `preflight_headers` | `None`; the request continues to CORS and routing |
| `OPTIONS` with `preflight_headers` | 204 with exactly those headers |
| `POST` to a registered path | `None` |
| Second registration of one path | Replaces the entry; `other_paths` is unchanged |
| `withdraw_unless_etag` with the stored ETag | Returns false; the entry stays |
| `withdraw_unless_etag` with another ETag | Removes the entry, updates `other_paths`, returns true |
| Empty cache | `may_serve` returns false after one atomic load and one `DashMap::is_empty` |

## Public-Seam Test Blueprint

Unit tests in `discovery.rs`:

- `register_and_serve_custom_headers`: a document with `content_type: "application/mcp-server-card+json"`, `cache-control: public, max-age=120`, and `access-control-allow-origin: *` returns those three headers on 200 and on 304.
- `conditional_matches_weak_list_and_star`.
- `options_requires_preflight_headers`.
- `non_well_known_path_is_gated`: `may_serve("/mcp/server-card")` is false before registration and true after.
- `withdraw_unless_etag_keeps_matching_entry`.
- `rejects_invalid_path_and_header`.

Unit test in `config.rs`: `apply_offload_json` parses a `discovery` array with one full entry.

Dispatch test in `response.rs` beside `isolation_state`: a `ServerConfig` with one `/mcp/server-card` document and one `/.well-known/ai-catalog.json` document answers `GET`, `HEAD` with an empty body, `OPTIONS` with 204, and a conditional `GET` with 304 through `handle_buffered`.

Update both copies of `test_well_known_discovery_cache_etag_and_304` to register through `register_document` with `("a2a-version", "1.0")` and `("mcp-protocol-version", "2026-07-28")` in `headers`.

Update `benches/static_serving.rs` to build the `discovery` vector.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --lib -- discovery config::tests response::tests::discovery
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --test mcp_discovery_bridge_tests
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --test it mcp_discovery_bridge
cargo bench --manifest-path src/rs/Cargo.toml -p vertebra-http --bench static_serving -- --test
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings)
```

## Acceptance Criteria

- All listed tests pass.
- No caller of the four removed methods remains in `src/rs`.
- `discovery_get` and `discovery_not_modified` medians stay within 15 percent of the t01 baseline.
- `isolation_off_route_miss` stays within 5 percent of the t01 baseline.

| Scenario id | t01 baseline | After t02 |
| --- | --- | --- |
| `discovery_get` | from t01 | recorded at execution |
| `discovery_not_modified` | from t01 | recorded at execution |
| `isolation_off_route_miss` | from t01 | recorded at execution |

## Notes & Discoveries

- `tests/mcp_discovery_bridge_tests.rs` and `tests/it/mcp_discovery_bridge.rs` hold the same test twice. Both compile against the removed methods, so both change.
- ch06 and ch08 also edit `response.rs` and `server.rs`. This task touches only the discovery branch and the discovery field.
- Done: the `discovery.rs` contract and its seven unit tests, the `config.rs` field type and `apply_offload_json_parses_discovery_documents`, the `server.rs` registration loop with `Arc<WellKnownDiscoveryCache>`, the `response.rs` branch and `discovery_documents_answer_get_head_options_and_conditional_requests`, both `test_well_known_discovery_cache_*` copies, and `benches/static_serving.rs`.
- `may_serve` returns true for every path once one document outside `/.well-known/` is registered; `serve` then performs the single map lookup. `serve` returns an empty body for `HEAD`, so the dispatch branch uses the returned body as is.
- Passing: verification commands 1, 2, and 4 (15 lib tests, 3 standalone tests, nine bench scenarios in `--test` mode), `cargo fmt --all -- --check`, and clippy with `--lib --bins --benches --test mcp_discovery_bridge_tests --features tls,http3,compression -- -D warnings`.

- `tests/it/server.rs` builds `discovery` as `Vec<DiscoveryDocumentConfig>`. `cargo test -p vertebra-http --features tls,http3,compression --test it -- mcp_discovery_bridge assets_and_observability streaming_body` passes (30 passed, 0 failed), so verification command 3 passes.
- Quiet-host comparison (release-derived bench profile, `--warm-up-time 1 --measurement-time 3`, `dd43135e` worktree and current tree interleaved twice, macOS arm64 M1 Max, 2026-11-29, load average 1.9 at start, no other work running). The t01 baseline is the `dd43135e` run recorded in t01; it registers the document without the `mcp-protocol-version` header the current bench adds.

  | Scenario id | t01 baseline (run 1 / run 2) | Current tree (run 1 / run 2) | Change |
  | --- | --- | --- | --- |
  | `discovery_get` | 351.34 / 347.28 ns | 485.88 / 483.53 ns | +38 percent |
  | `discovery_not_modified` | 385.53 / 376.76 ns | 524.32 / 524.90 ns | +37 percent |
  | `isolation_off_route_miss` | 226.23 / 227.21 ns | 246.44 / 247.68 ns | +9 percent |

  All three are outside their bounds (15, 15, and 5 percent), and the rise holds on a quiet host. A `sample` of the `discovery_get` bench shows `HeaderMap::clone` from `WellKnownDiscoveryCache::serve` (`headers: doc.headers.clone()`) plus the matching `HeaderMap` bucket drops at about 11 percent of busy samples, `serve` itself at 3 percent, and SipHash for the entry lookup at 1 percent; the rest is inlined `dispatch_request_inner`, which also writes the registered headers that the baseline document does not carry. The inlined `dispatch_request_inner` share is the `DashMap::is_empty` shard scan inside `may_serve`, fixed below.
- `cargo clippy -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings` stops in `vertebra-core/src/bridge.rs::put_realtime_grant` (`clippy::result_large_err`, ch08 code). Without `-D warnings`, the only `vertebra-http` warning is `clippy::type_complexity` in `tests/it/realtime.rs` (ch08). No ch09 file warns.

- Cause and fix of the discovery rise: `may_serve` called `DashMap::is_empty`, which read-locks every shard (64 on a 10-core M1 Max) on each `/.well-known/` request. A `well_known_paths: AtomicUsize` counter beside `other_paths` replaces it, so the gate is two relaxed loads and a prefix test with no shard lock. The entry map hashes paths with FNV (`BuildHasherDefault<FnvHasher>`) instead of SipHash. `serve` still clones the `HeaderMap` built once at registration; the clone is the two allocations any owned response header block needs, and the bound holds without removing it. Response bytes (status, `Content-Type`, `ETag`, `Cache-Control`, registered headers, preflight headers, body) are unchanged; the seven `discovery.rs` unit tests and `discovery_documents_answer_get_head_options_and_conditional_requests` pass.
- Cause and fix of the miss rise: the miss path differs from `dd43135e` only by the `may_serve` atomic load; `sample` profiles of both trees show the same call tree, and boxing the realtime upgrade future (`Box::pin(handle_realtime_upgrade(..))`, future 3,056 to 2,624 bytes) did not move the figure. The miss path now skips the two `RouterError::NotFound` strings (method and path) that every 404 allocated and dropped: `Router::resolve_method` returns `RouteResolution::{Matched, NotFound, MethodNotAllowed}` without allocating, `dispatch_request_inner` matches on it, and `lookup_method` keeps its `RouterError` contract by delegating. `resolve_method_distinguishes_miss_and_wrong_method` covers the three outcomes.
- After the fix (release-derived bench profile, `--features tls,http3,compression`, `--warm-up-time 1 --measurement-time 3`, a `dd43135e` export (`git archive`) in a scratch directory with its own target directory carrying the t01 bench, and the working tree, interleaved twice, macOS arm64 M1 Max, 2026-11-29, load average 4 to 16 from other work on the host). The baseline column is the `dd43135e` export measured in the same session; it reproduces the t01 figures.

  | Scenario id | `dd43135e` (run 1 / run 2) | Working tree (run 1 / run 2) | Change | Bound |
  | --- | --- | --- | --- | --- |
  | `discovery_get` | 342.12 / 344.56 ns | 347.76 / 349.86 ns | +1.6 percent | 15 percent, met |
  | `discovery_not_modified` | 364.97 / 371.55 ns | 392.64 / 388.90 ns | +6.1 percent | 15 percent, met |
  | `isolation_off_route_miss` | 226.95 / 229.50 ns | 225.28 / 219.89 ns | -2.5 percent | 5 percent, met |

  A run between edits, before the t10 streaming change landed in the same build, read 315 / 354 / 185 ns against 344 / 390 / 227 ns; the spread between builds is code layout, and every build since the fix stays inside the bounds.
- Remaining: none.

[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 10.
