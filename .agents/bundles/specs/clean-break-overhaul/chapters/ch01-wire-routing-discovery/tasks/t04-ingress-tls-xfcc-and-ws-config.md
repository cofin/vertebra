---
type: Task
id: "ch01:t04"
chapter_id: ch01-wire-routing-discovery
title: "Prepare TLS XFCC/DER identity helpers and WebSocket mount config parsing in vertebra-http"
description: "Add verified mTLS and XFCC header injection plus anti-spoofing protection in tls.rs matching live ClientIdentity fields, and wire VERTEBRA_TLS_CLIENT_AUTH/CA, WsMountConfig (matching live server::WsMount and ws_mount::WsConfig), and VERTEBRA_WS_* parsing into config.rs and OffloadPlanPayload."
worksheet_format: full
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-http/src/tls.rs:1-35"
  - "src/rs/vertebra-http/src/tls.rs:330-400"
  - "src/rs/vertebra-http/src/tls.rs:540-615"
  - "src/rs/vertebra-http/src/tls.rs:935-1022"
  - "src/rs/vertebra-http/src/config.rs:400-515"
  - "src/rs/vertebra-http/src/config.rs:628-740"
  - "src/rs/vertebra-http/src/config.rs:955-970"
  - "src/rs/vertebra-http/src/ws_mount.rs:1-60"
  - "src/rs/vertebra-http/tests/it/tls.rs:1-120"
  - "src/rs/vertebra-http/tests/it/ws_mount.rs:1-120"
files:
  - src/rs/vertebra-http/src/tls.rs
  - src/rs/vertebra-http/src/config.rs
  - src/rs/vertebra-http/src/ws_mount.rs
tests:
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
  - id: http-tls
    resource: "repo:src/rs/vertebra-http/src/tls.rs::extract_client_identity_from_der"
    title: "TLS client identity DER and XFCC parsers"
  - id: http-config
    resource: "repo:src/rs/vertebra-http/src/config.rs::ServerConfig"
    title: "Server configuration and offload payload parsing"
  - id: http-ws-mount
    resource: "repo:src/rs/vertebra-http/src/ws_mount.rs::WsConfig"
    title: "WebSocket upgrade configuration"
tags:
  - tls
  - mtls
  - websocket
  - config
  - rust
completed_at: 2026-12-12T22:06:21Z
blocked_reason: null
---

# Task ch01:t04 — Prepare TLS XFCC/DER identity helpers and WebSocket mount config parsing in vertebra-http

## Objective & Scope Boundary

Prepare the configuration and helper primitives needed so `ch01:t09` wires dormant TLS client-identity DER/XFCC parsers and WebSocket mount fields into `server.rs` and `response.rs`:

1. Harden `src/rs/vertebra-http/src/tls.rs` by adding `x-vertebra-mtls-sha256` to `PROXY_IDENTITY_HEADERS`, deriving serde on `ClientAuthMode` / `MtlsConfig`, and exposing canonical header-injection helpers for verified `ClientIdentity` (using live `subject_cn`, `subject_alt_names`, `sha256_fingerprint`) and trusted `ProxyAuthMetadata` XFCC fields[^http-tls].
2. Wire mTLS configuration (`VERTEBRA_TLS_CLIENT_AUTH`, `VERTEBRA_TLS_CLIENT_CA`, and `OffloadPlanPayload.mtls`) and WebSocket mount/upgrade configuration (`WsMountConfig` matching live `server::WsMount` and `ws_mount::WsConfig`, `VERTEBRA_WS_ALLOWED_ORIGINS`, `VERTEBRA_WS_SUPPORTED_SUBPROTOCOLS`, `OffloadPlanPayload.ws_*`) into `src/rs/vertebra-http/src/config.rs`[^http-config].
3. Keep `src/rs/vertebra-http/src/ws_mount.rs::WsConfig` live field names (`max_frame_size`, `max_message_size`, `ping_interval`, `idle_timeout`, `enable_permessage_deflate`, `fast_connect`) intact and add any needed helper constructors without inventing a parallel `WsMountTable` or unenforced `max_connections` knob[^http-ws-mount].

Do not edit `server.rs` or `response.rs` in this task (owned by `ch01:t09`).

## Bounded Read Manifest

- `src/rs/vertebra-http/src/tls.rs:1-35` — `ClientAuthMode`, `MtlsConfig`.
- `src/rs/vertebra-http/src/tls.rs:330-400` — `ClientIdentity` (`subject_cn`, `subject_alt_names`, `sha256_fingerprint`), `ProxyAuthMetadata`, `PROXY_IDENTITY_HEADERS`.
- `src/rs/vertebra-http/src/tls.rs:540-615` — `strip_untrusted_proxy_headers`, `normalize_trusted_proxy_headers(headers, peer, proxy_config) -> ProxyAuthMetadata`.
- `src/rs/vertebra-http/src/tls.rs:935-1022` — `TlsAcceptor::from_config`, `TlsAcceptor::peer_identity`.
- `src/rs/vertebra-http/src/config.rs:400-515`, `628-740`, `955-970` — `OffloadPlanPayload`, `ServerConfig`, `apply_offload_json`, `apply_tls_env` (hardcoding `MtlsConfig::default()` at line 718), `from_env`.
- `src/rs/vertebra-http/src/ws_mount.rs:1-60` — `WsConfig` (`max_frame_size`, `max_message_size`, `ping_interval`, `idle_timeout`, `enable_permessage_deflate`, `fast_connect`).

## Symbol & Signature Contracts

### `src/rs/vertebra-http/src/tls.rs`

- Derive `Serialize, Deserialize` on `ClientAuthMode` (`#[serde(rename_all = "lowercase")]`) and `Serialize, Deserialize` on `MtlsConfig` (`#[serde(default)]`) so `OffloadPlanPayload.mtls` deserializes directly.
- Add `const PROXY_HDR_MTLS_SHA256: HeaderName = HeaderName::from_static("x-vertebra-mtls-sha256");` and include it in `PROXY_IDENTITY_HEADERS` (expanding `[HeaderName; 5]` -> `[HeaderName; 6]`) so both `strip_untrusted_proxy_headers` and `normalize_trusted_proxy_headers` strip forged mTLS digest headers on untrusted peers.
- Export `pub fn inject_verified_client_identity_headers(headers: &mut HeaderMap, identity: &ClientIdentity)`:
  - Removes any existing `PROXY_HDR_MTLS_SUBJECT`, `PROXY_HDR_SAN_URI`, and `PROXY_HDR_MTLS_SHA256` headers first so verified TLS peer identity always overrides client-supplied headers.
  - Inserts `"x-vertebra-mtls-subject"` from `identity.subject_cn`: when `Some(cn)` and `!cn.is_empty()`, formats as `CN={cn}` unless `cn.contains('=')` (matching `agent/core/identity.py` `"CN=svc"` conventions), skipping if `HeaderValue::from_str` fails.
  - Inserts `"x-client-ssl-san-uri"` by filtering URI SANs from `identity.subject_alt_names` (`san.contains("://")`, excluding bare `dNSName` entries): when non-empty, joins matching URI SANs with `","` (single URI stays bare) and inserts when valid `HeaderValue`.
  - Inserts `"x-vertebra-mtls-sha256"` from `identity.sha256_fingerprint` when non-empty and valid `HeaderValue`.
- Export `pub fn inject_xfcc_identity_headers(headers: &mut HeaderMap, auth: &ProxyAuthMetadata)`:
  - Writes parsed XFCC fields from `normalize_trusted_proxy_headers` into canonical lowercase headers:
    - `auth.xfcc_subject` -> `"x-vertebra-mtls-subject"` (when non-empty and valid `HeaderValue`).
    - `auth.xfcc_uri` -> `"x-client-ssl-san-uri"` (when non-empty and valid `HeaderValue`).
    - `auth.xfcc_hash` -> `"x-vertebra-mtls-sha256"` (when non-empty and valid `HeaderValue`).
- Ensure `TlsAcceptor::peer_identity`, `extract_client_identity_from_der`, `normalize_trusted_proxy_headers`, `inject_verified_client_identity_headers`, and `inject_xfcc_identity_headers` carry zero `#[allow(dead_code)]` attributes.

### `src/rs/vertebra-http/src/ws_mount.rs`

- Keep `WsConfig` live field names (`max_frame_size`, `max_message_size`, `ping_interval: Duration`, `idle_timeout: Duration`, `enable_permessage_deflate: bool`, `fast_connect: bool`) unchanged.
- Add `WsConfig::with_overrides(&self, max_frame_size: Option<usize>, max_message_size: Option<usize>, ping_interval_secs: Option<u64>, idle_timeout_secs: Option<u64>, enable_permessage_deflate: Option<bool>, fast_connect: Option<bool>) -> Self` so `WsMountConfig` inherits defaults cleanly from `ServerConfig.ws_config`.

### `src/rs/vertebra-http/src/config.rs`

- Add serde config struct `WsMountConfig` matching live `crate::server::WsMount`:
  - `#[derive(Debug, Clone, Default, Serialize, Deserialize)] #[serde(default)] pub struct WsMountConfig`
  - `pub path_prefix: String`
  - `pub topic: Option<String>`
  - `pub allowed_origins: Vec<String>`
  - `pub supported_subprotocols: Vec<String>`
  - `pub max_frame_size: Option<usize>`
  - `pub max_message_size: Option<usize>`
  - `pub ping_interval_secs: Option<u64>`
  - `pub idle_timeout_secs: Option<u64>`
  - `pub enable_permessage_deflate: Option<bool>`
  - `pub fast_connect: Option<bool>`
  - Add `WsMountConfig::into_ws_mount(&self, base_config: &crate::ws_mount::WsConfig, default_origins: &[String], default_subprotocols: &[String]) -> crate::server::WsMount` (normalizing `path_prefix` via `WsMount::new`, applying `topic`, inheriting `default_origins`/`default_subprotocols` when per-mount lists are empty, and building `config` via `base_config.with_overrides(...)`).
- Add fields to `ServerConfig` (initialized to defaults in `ServerConfig::default()`):
  - `pub ws_config: crate::ws_mount::WsConfig`
  - `pub ws_allowed_origins: Vec<String>`
  - `pub ws_supported_subprotocols: Vec<String>`
  - `pub ws_mounts: Vec<WsMountConfig>`
- In `ServerConfig::apply_tls_env` / `from_env`:
  - Parse `VERTEBRA_TLS_CLIENT_AUTH` (`"none"` / `""` -> `ClientAuthMode::None`, `"optional"` -> `ClientAuthMode::Optional`, `"required"` -> `ClientAuthMode::Required`; unknown values return `Err(...)`) and `VERTEBRA_TLS_CLIENT_CA` (`Option<PathBuf>`) into `TlsConfig.mtls` instead of `MtlsConfig::default()`.
  - Reject `VERTEBRA_TLS_CLIENT_AUTH=optional|required` without `VERTEBRA_TLS_CLIENT_CA` or without `VERTEBRA_TLS_CERT`/`VERTEBRA_TLS_KEY` with a clear error message.
  - Parse comma-separated `VERTEBRA_WS_ALLOWED_ORIGINS` and `VERTEBRA_WS_SUPPORTED_SUBPROTOCOLS` (trimming whitespace and dropping empty items).
- Extend `OffloadPlanPayload` and `ServerConfig::apply_offload_json` with optional `ws_allowed_origins: Vec<String>`, `ws_supported_subprotocols: Vec<String>`, `ws_mounts: Vec<WsMountConfig>`, and `mtls: Option<MtlsConfig>` (applying `mtls` onto `self.tls` when TLS is configured, preserving backward compatibility when omitted from JSON).

## Edge Cases & Error Semantics

- Setting `VERTEBRA_TLS_CLIENT_AUTH=required` or `optional` without `VERTEBRA_TLS_CLIENT_CA` fails loud with a descriptive config error rather than silently downgrading to `None`.
- Invalid `VERTEBRA_TLS_CLIENT_AUTH` values (e.g. `"bogus"`) fail loud rather than defaulting silently.
- Empty or whitespace-only entries in `VERTEBRA_WS_ALLOWED_ORIGINS="https://a.test, ,https://b.test"` are skipped cleanly.
- `inject_verified_client_identity_headers` ignores `dNSName` entries in `subject_alt_names` when building `x-client-ssl-san-uri` and ignores control-character values safely without panicking (`HeaderValue::from_str`).
- `WsMountConfig::into_ws_mount` normalizes trailing slashes via `WsMount::new` (`"/ws/chat/"` -> `"/ws/chat"`) and preserves `topic` when configured.

## Public-Seam Test Blueprint

- Extend `src/rs/vertebra-http/tests/it/tls.rs`:
  - Untrusted peer request carrying spoofed `x-vertebra-mtls-subject` and `x-vertebra-mtls-sha256` has both headers stripped by `normalize_trusted_proxy_headers` and `strip_untrusted_proxy_headers`.
  - `inject_verified_client_identity_headers` overwrites pre-existing headers with `ClientIdentity::{subject_cn, subject_alt_names, sha256_fingerprint}` extracted by `extract_client_identity_from_der`, emitting only URI SANs (excluding dNSNames) in `x-client-ssl-san-uri`.
  - `inject_xfcc_identity_headers` writes `xfcc_subject`, `xfcc_uri`, and `xfcc_hash` from `ProxyAuthMetadata` into `HeaderMap`.
- Extend `src/rs/vertebra-http/tests/it/ws_mount.rs` and `config::tests`:
  - `WsMountConfig::into_ws_mount` preserves `topic`, normalizes `path_prefix`, inherits `ws_config` defaults (`ping_interval`, `idle_timeout`), and applies per-mount overrides.
  - `ServerConfig::apply_offload_json` parses `ws_mounts`, `ws_allowed_origins`, `ws_supported_subprotocols`, and `mtls` fields while still accepting existing minimal offload JSON payloads.
  - `VERTEBRA_TLS_CLIENT_AUTH` (`none`, `optional`, `required`, missing CA, invalid) and `VERTEBRA_WS_ALLOWED_ORIGINS` parsing tests.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --lib config::tests -q
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --test it tls -q
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --test it ws_mount -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings
```

## Acceptance Criteria

- `x-vertebra-mtls-sha256` is included in `PROXY_IDENTITY_HEADERS`, `inject_verified_client_identity_headers` reads live `ClientIdentity` fields, and `inject_xfcc_identity_headers` writes parsed XFCC fields to `HeaderMap`.
- `ServerConfig` parses `VERTEBRA_TLS_CLIENT_AUTH`, `VERTEBRA_TLS_CLIENT_CA`, `VERTEBRA_WS_ALLOWED_ORIGINS`, `VERTEBRA_WS_SUPPORTED_SUBPROTOCOLS`, and `OffloadPlanPayload` WS/mTLS fields using live `ws_mount::WsConfig` and `server::WsMount`.
- All targeted `vertebra-http` tests and Clippy checks pass with zero warnings.

## Notes & Discoveries

- `src/py/vertebra/agent/core/identity.py:114` reads `x-vertebra-mtls-subject` (`CN=...`) and `src/py/vertebra/extensions/litestar/security/ingress.py:42` reads `x-client-ssl-san-uri`; keep header names exact lowercase matches.
- `ServerConfig::from_env` now invokes `apply_tls_env` before `VERTEBRA_OFFLOAD_CONFIG` so `OffloadPlanPayload.mtls` applies onto `self.tls` when TLS environment variables are configured, while `apply_ws_env` runs afterward so explicit `VERTEBRA_WS_ALLOWED_ORIGINS` / `VERTEBRA_WS_SUPPORTED_SUBPROTOCOLS` override offload JSON defaults.
- Full workspace `make lint` was deferred to the chapter verifier because concurrent workers had uncommitted formatting diffs outside `ch01:t04` (`tests/it/router.rs`); `rustfmt --edition 2024 --check` on all 5 owned files, `cargo clippy --all-targets --features tls,http3,compression -- -D warnings`, `cargo check --all-targets --features tls,compression`, and all targeted `config::tests`, `tls::tests`, `it tls`, and `it ws_mount` tests exited 0.
