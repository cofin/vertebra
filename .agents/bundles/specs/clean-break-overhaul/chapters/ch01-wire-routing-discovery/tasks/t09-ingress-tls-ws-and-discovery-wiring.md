---
type: Task
id: "ch01:t09"
chapter_id: ch01-wire-routing-discovery
title: "Wire TLS peer identity, XFCC proxy headers, WsMount config, and DISCOVERY_HANDLER_ID into server.rs and response.rs, removing transition discovery shims"
description: "Connect TlsAcceptor::peer_identity and normalize_trusted_proxy_headers (before peer_addr overwrite) into serve_tls and dispatch_request, populate ServerState.ws_mounts: Vec<WsMount> from ServerConfig, pass parameterized mount path_params into PendingRequest, route withdrawn discovery paths to DISCOVERY_HANDLER_ID, and delete temporary discovery shims in discovery.rs and bridge.rs."
worksheet_format: full
status: stable
state: completed
priority: high
verification_strategy: integration_acceptance
depends_on:
  - "ch01:t06"
  - "ch01:t10"
  - "ch01:t11"
read_set:
  - "src/rs/vertebra-http/src/server.rs:210-305"
  - "src/rs/vertebra-http/src/server.rs:355-485"
  - "src/rs/vertebra-http/src/server.rs:1020-1051"
  - "src/rs/vertebra-http/src/response.rs:80-220"
  - "src/rs/vertebra-http/src/response.rs:385-415"
  - "src/rs/vertebra-http/src/response.rs:1175-1246"
  - "src/rs/vertebra-http/src/response.rs:1460-1625"
  - "src/rs/vertebra-http/src/discovery.rs:240-316"
  - "src/rs/vertebra-core/src/bridge.rs:100-125"
  - "src/rs/vertebra-core/src/bridge.rs:185-225"
  - "src/rs/vertebra-core/src/bridge.rs:545-595"
  - "src/rs/vertebra-http/tests/it/server.rs:1-140"
files:
  - src/rs/vertebra-http/src/server.rs
  - src/rs/vertebra-http/src/response.rs
  - src/rs/vertebra-http/src/discovery.rs
  - src/rs/vertebra-core/src/bridge.rs
tests:
  - src/rs/vertebra-http/tests/it/server.rs
  - src/rs/vertebra-http/tests/it/tls.rs
  - src/rs/vertebra-http/tests/it/ws_mount.rs
estimated_loc: 215
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: ea60b4a6
sources:
  - id: http-server
    resource: "repo:src/rs/vertebra-http/src/server.rs::ServerState"
    title: "HTTP server state, TLS accept loop, and WS mount fields"
  - id: http-response
    resource: "repo:src/rs/vertebra-http/src/response.rs::dispatch_request"
    title: "HTTP request dispatch and WebSocket upgrade handling"
  - id: http-tls
    resource: "repo:src/rs/vertebra-http/src/tls.rs::normalize_trusted_proxy_headers"
    title: "TLS proxy header normalization and DER client identity"
  - id: http-discovery
    resource: "repo:src/rs/vertebra-http/src/discovery.rs::WellKnownDiscoveryCache"
    title: "Discovery outcome and worker fallback"
  - id: core-bridge
    resource: "repo:src/rs/vertebra-core/src/bridge.rs::BatchBridge"
    title: "Discovery event sink and SHM discovery codec cleanup"
tags:
  - ingress
  - tls
  - websocket
  - discovery
  - mounts
  - rust
completed_at: 2026-12-12T22:39:54Z
blocked_reason: null
---

# Task ch01:t09 — Wire TLS peer identity, XFCC proxy headers, WsMount config, and DISCOVERY_HANDLER_ID into server.rs and response.rs, removing transition discovery shims

## Objective & Scope Boundary

Wire all four ingress capabilities prepared in `ch01:t02`, `ch01:t04`, `ch01:t06`, and `ch01:t07` into live request handling in `src/rs/vertebra-http/src/server.rs` and `src/rs/vertebra-http/src/response.rs`, and delete the temporary transition shims left in `discovery.rs` and `vertebra-core/src/bridge.rs` now that `t06` and `t11` have migrated all callers:

1. **TLS DER & XFCC Client Identity**: Capture `Option<Arc<ClientIdentity>>` once per TLS connection via `TlsAcceptor::peer_identity` in `serve_tls`, evaluate `normalize_trusted_proxy_headers(&mut parts.headers, raw_tcp_peer, identity_trusted)` BEFORE `proxy_headers.apply` overwrites `peer_addr`, write parsed XFCC fields into `parts.headers` via `inject_xfcc_identity_headers`, and override with verified DER `peer_identity` headers via `inject_verified_client_identity_headers`[^http-tls][^http-server].
2. **WebSocket Mount Config**: Populate `ServerState::{ws_config, ws_allowed_origins, ws_supported_subprotocols, ws_mounts: Vec<WsMount>}` from `ServerConfig` in `ServerState::new` (keeping `ServerState::with_ws_mount`, `match_ws_mount`, `is_blocked_ws_mount_path`, and `handle_ws_upgrade` PubSubBroker upgrade handling intact)[^http-server][^http-response].
3. **Unified Discovery Fallback & Shim Cleanup**: Switch `dispatch_request_inner` to `WellKnownDiscoveryCache::resolve_outcome` so `DiscoveryOutcome::FallbackToWorker` dispatches directly to `DISCOVERY_HANDLER_ID` (`0xFFFE_0000_0000_0004`), wire `BatchBridge::set_discovery_event_sink` in `server.rs`, and delete temporary shims (`WellKnownDiscoveryCache::serve` in `discovery.rs` plus `DiscoverySink`, `BatchBridge::set_discovery_sink`, `encode_shm_discovery_frame`, and `decode_shm_discovery_frame` in `vertebra-core/src/bridge.rs`)[^http-discovery][^core-bridge].
4. **Parameterized Mount `path_params`**: Confirm `RouteResolution::Matched(m)` passes `m.encoded_params()` into `PendingRequest.path_params` for BOTH regular routes and parameterized mounts (`MOUNT_HANDLER_BASE | idx`, `#349`)[^http-response].

Do not modify `tls.rs`, `config.rs`, or `ws_mount.rs` (completed in `ch01:t04`).

## Bounded Read Manifest

- `src/rs/vertebra-http/src/server.rs:210-305`, `355-485`, `1020-1051` — `WsMount`, `ServerState`, `ServerState::new` (`set_discovery_sink` at line 420, empty `ws_*` initializers at lines 451–454), `with_ws_mount` (line 479), `serve_tls` (lines 1022–1050).
- `src/rs/vertebra-http/src/response.rs:80-220` — `handle_with_peer_shard`, `handle_tls_with_peer_shard`, `dispatch_request` (`proxy_headers.apply` overwriting `peer_addr` at lines 180–190).
- `src/rs/vertebra-http/src/response.rs:385-415`, `1175-1246`, `1460-1625` — `try_intercept_discovery` (calling `discovery_cache.serve` at line 398), `dispatch_request_inner` (`RouteResolution::Matched(m) => (m.handler_id, m.encoded_params())` at line 1224), `is_blocked_ws_mount_path`, `match_ws_mount`, `handle_ws_upgrade`.
- `src/rs/vertebra-http/src/discovery.rs:240-316` — temporary `WellKnownDiscoveryCache::serve` shim to delete.
- `src/rs/vertebra-core/src/bridge.rs:100-125`, `185-225`, `545-595` — temporary `DiscoverySink`, `set_discovery_sink`, `encode_shm_discovery_frame`, and `decode_shm_discovery_frame` shims to delete.

## Symbol & Signature Contracts

### `src/rs/vertebra-http/src/server.rs`

- In `ServerState::new(router, dispatcher, config, collector_shards)`:
  - Initialize `ws_config: config.ws_config.clone()`.
  - Initialize `ws_allowed_origins: config.ws_allowed_origins.clone()`.
  - Initialize `ws_supported_subprotocols: config.ws_supported_subprotocols.clone()`.
  - Initialize `ws_mounts: Vec<WsMount>` by converting `config.ws_mounts` via `WsMountConfig::into_ws_mount(&config.ws_config, &config.ws_allowed_origins, &config.ws_supported_subprotocols)` and sorting by `std::cmp::Reverse(mount.path_prefix.len())` so longest mount prefixes match first (preserving `ServerState::with_ws_mount` at line 479).
  - Replace `bridge.set_discovery_sink(...)` (line 420) with `bridge.set_discovery_event_sink(Arc::new(move |event| cache_weak.upgrade().is_some_and(|cache| cache.apply_event(event))))`.
- In `serve_tls` (under `#[cfg(feature = "tls")]`, lines 1022–1050):
  - After TLS handshake succeeds, extract `peer_identity: Option<Arc<ClientIdentity>> = TlsAcceptor::peer_identity(&tls_stream).map(Arc::new)` once per accepted connection.
  - Pass `peer_identity.clone()` into the per-connection `service_fn` calling `handle_tls_with_peer_shard(req, peer, collector_shard, peer_identity, state)`.
  - Plaintext HTTP (`handle_with_peer_shard`) and HTTP/3 (`handle_buffered_with_peer`) pass `peer_identity: None`.

### `src/rs/vertebra-http/src/response.rs`

- Extend `handle_tls_with_peer_shard` (under `#[cfg(feature = "tls")]`), `handle_with_peer_inner`, and `dispatch_request` with `peer_identity: Option<Arc<crate::tls::ClientIdentity>>` (or `Option<&crate::tls::ClientIdentity>` on `dispatch_request`; `ClientIdentity` is always defined outside `#[cfg(feature = "tls")]`).
- In `dispatch_request` (lines 171–191), preserve the exact peer-trust order BEFORE `peer_addr` is overwritten:
  1. Save `let raw_tcp_peer = peer_addr;`.
  2. Resolve `let identity_trusted = state.proxy_headers.as_ref().map_or(&state.config.trusted_proxies, |ph| &ph.identity_trusted);`.
  3. Call `let proxy_auth = crate::tls::normalize_trusted_proxy_headers(&mut parts.headers, raw_tcp_peer, identity_trusted);` (which strips all 6 `PROXY_IDENTITY_HEADERS` including `x-vertebra-mtls-sha256` when `!identity_trusted.is_trusted(raw_tcp_peer)`, or parses XFCC fields when trusted).
  4. If `identity_trusted.is_trusted(raw_tcp_peer)`: call `crate::tls::inject_xfcc_identity_headers(&mut parts.headers, &proxy_auth)` to write parsed `xfcc_subject`, `xfcc_uri`, and `xfcc_hash` into `parts.headers`.
  5. Run existing `if let Some(ref proxy_headers) = state.proxy_headers { let outcome = proxy_headers.apply(&mut parts.headers, peer_addr, secure); peer_addr = outcome.effective_peer; secure = outcome.effective_secure; } else { crate::tls::strip_untrusted_proxy_headers(&mut parts.headers, peer_addr, &state.config.trusted_proxies); }` so forwarding headers (`X-Forwarded-For`/`Proto`/`Host`/`Forwarded`) update `effective_peer` and `effective_secure` as before.
  6. If `let Some(identity) = peer_identity.as_deref()`: call `crate::tls::inject_verified_client_identity_headers(&mut parts.headers, identity)` so verified direct mTLS DER certificates always override any proxy or XFCC headers.
- Discovery check in `dispatch_request_inner` (replacing `try_intercept_discovery` at lines 388–410 and 1179–1181):
  - When `state.discovery_cache.may_serve(req_path) && matches!(parts.method, Method::GET | Method::HEAD | Method::OPTIONS)`:
    - Call `state.discovery_cache.resolve_outcome(&parts.method, req_path, if_none_match)`:
      - `DiscoveryOutcome::Served(disc)` -> construct `HttpResponse` from `disc.status`, `disc.headers`, `disc.body` and return immediately (zero worker hop).
      - `DiscoveryOutcome::FallbackToWorker` -> acquire backpressure permit if configured and dispatch directly to worker via `dispatch_routed_request` with `RoutedMeta { handler_id: vertebra_core::router::DISCOVERY_HANDLER_ID, path_params: Bytes::new(), is_grpc: false, is_mcp: false, peer_addr, collector_shard, secure }`.
      - `DiscoveryOutcome::Miss` -> proceed to SSE/upgrade/CORS/routing as before.
- Parameterized mount `path_params`:
  - `RouteResolution::Matched(m) => (m.handler_id, m.encoded_params())` at line 1224 automatically serializes parameterized mount parameters (`MatchedParams`) into `PendingRequest.path_params` in canonical `[name_len: u8][name][value_len: u16 LE][value]` format (`#349`).
- WebSocket mounts:
  - Keep existing `match_ws_mount`, `is_blocked_ws_mount_path`, and `handle_ws_upgrade` working directly against `state.ws_mounts: Vec<WsMount>` (`handle_ws_upgrade` already serves PubSubBroker mounts directly with immediate `101 Switching Protocols`; worker `websocket.accept` lives in `asgi_ws.rs`, which is untouched here).

### Shim Deletions (`src/rs/vertebra-http/src/discovery.rs` and `src/rs/vertebra-core/src/bridge.rs`)

- Delete the temporary `WellKnownDiscoveryCache::serve` wrapper from `src/rs/vertebra-http/src/discovery.rs`.
- Delete temporary `DiscoverySink`, `BatchBridge::set_discovery_sink`, `encode_shm_discovery_frame`, and `decode_shm_discovery_frame` from `src/rs/vertebra-core/src/bridge.rs`, updating `bridge.rs` unit tests to use `set_discovery_event_sink`, `DiscoveryEvent`, `encode_shm_discovery_withdraw`, and `decode_shm_discovery_event`.

## Edge Cases & Error Semantics

- Untrusted plaintext HTTP clients sending `x-vertebra-mtls-subject: CN=admin`, `x-client-ssl-san-uri: spiffe://spoof`, or `x-vertebra-mtls-sha256: deadbeef` have all three headers stripped before the request reaches the worker, even when `proxy_headers` configures `trusted_hosts = ["*"]` (because `identity_trusted` comes strictly from `ServerConfig.trusted_proxies`).
- Trusted proxy requests whose `X-Forwarded-For` rewrites `peer_addr` to an external client IP still pass XFCC verification because `normalize_trusted_proxy_headers` checks `raw_tcp_peer` before `proxy_headers.apply` overwrites `peer_addr`, and `inject_xfcc_identity_headers` writes canonical `x-vertebra-mtls-subject`, `x-client-ssl-san-uri`, and `x-vertebra-mtls-sha256` into `parts.headers`.
- Direct mTLS connections always override any client-supplied XFCC or mTLS headers with the verified DER certificate's subject CN, URI SAN, and SHA-256 fingerprint.
- Disallowed `Origin` headers on a configured `WsMount` return `403 Forbidden` before upgrading.
- Withdrawn discovery paths pass `may_serve` and dispatch to `DISCOVERY_HANDLER_ID` even when `entries` is empty and no regular route matches `/.well-known/...`.

## Public-Seam Test Blueprint

- Add integration tests across `src/rs/vertebra-http/tests/it/{server,tls,ws_mount}.rs`:
  - **mTLS & XFCC live ingress**:
    - Plaintext request from untrusted peer with forged `x-vertebra-mtls-subject` and `x-vertebra-mtls-sha256` arrives at worker without those headers.
    - Trusted-proxy request carrying both `X-Forwarded-For: 203.0.113.5` and `X-Forwarded-Client-Cert: By=...;Subject="CN=svc";URI=spiffe://cluster/ns/a/sa/b;Hash=abcd` arrives at worker with `effective_peer = 203.0.113.5` AND canonical `x-vertebra-mtls-subject`, `x-client-ssl-san-uri`, and `x-vertebra-mtls-sha256`.
    - Live mTLS loopback connection (`ClientAuthMode::Required`) delivers verified DER `x-vertebra-mtls-subject` and `x-vertebra-mtls-sha256` to the worker.
  - **WS mount ingress**:
    - `ServerConfig` with `ws_mounts` populates `ServerState.ws_mounts` (preserving `topic` and longest-prefix order), rejects disallowed origin with `403`, and negotiates configured subprotocol.
  - **Discovery fallback & parameterized mount**:
    - Embedded `bridge.withdraw_discovery("/.well-known/a.json", "")` causes `GET /.well-known/a.json` to arrive at worker with `handler_id == DISCOVERY_HANDLER_ID`.
    - Request `GET /tenants/42/orders` against parameterized mount `/tenants/{tenant_id:int}` delivers `path_params` containing `("tenant_id", "42")` to the worker.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --lib bridge -q
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --test it server tls ws_mount mcp_discovery_bridge -q
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features compression --lib config::tests -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-core -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings
```

## Acceptance Criteria

- `TlsAcceptor::peer_identity`, `extract_client_identity_from_der`, `normalize_trusted_proxy_headers`, `inject_xfcc_identity_headers`, and `inject_verified_client_identity_headers` are wired into live request dispatch in the right order (before `peer_addr` rewrite) with zero dead-code annotations.
- `ServerState` populates `ws_config`, `ws_allowed_origins`, `ws_supported_subprotocols`, and `ws_mounts: Vec<WsMount>` from `ServerConfig`.
- Withdrawn discovery paths dispatch to `DISCOVERY_HANDLER_ID`, and all temporary transition shims (`WellKnownDiscoveryCache::serve`, `DiscoverySink`, `set_discovery_sink`, `encode_shm_discovery_frame`, `decode_shm_discovery_frame`) are deleted.
- Parameterized mount `path_params` are written into `PendingRequest.path_params`.
- All `vertebra-core` and `vertebra-http` tests (including non-TLS / non-HTTP/3 builds) and Clippy checks pass cleanly.

## Notes & Discoveries

- Keep `#[cfg(feature = "tls")]` guards scoped to `serve_tls` and `handle_tls_with_peer_shard` so `--features compression` (without `tls` or `http3`) builds and passes `make rs-test` non-http3 checks.
