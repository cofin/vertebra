---
type: Task
id: "ch01:t06"
chapter_id: ch01-wire-routing-discovery
title: "Upgrade WellKnownDiscoveryCache to SHA-256 ETags, DiscoveryOutcome::FallbackToWorker, and SHM publish/withdraw"
description: "Switch WellKnownDiscoveryCache ETag calculation from FNV-1a to SHA-256 (#347), return DiscoveryOutcome::{Served(DiscoveryResponse), FallbackToWorker, Miss}, withdraw on matching or empty ETag while counting withdrawn_paths in may_serve, and handle publish (inline and overflow) and withdraw SHM discovery frames (#348)."
worksheet_format: full
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch01:t07"
read_set:
  - "src/rs/vertebra-http/src/discovery.rs:1-215"
  - "src/rs/vertebra-http/src/discovery.rs:216-360"
  - "src/rs/vertebra-http/tests/it/mcp_discovery_bridge.rs:1-201"
files:
  - src/rs/vertebra-http/src/discovery.rs
tests:
  - src/rs/vertebra-http/tests/it/mcp_discovery_bridge.rs
estimated_loc: 185
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: ea60b4a6
sources:
  - id: http-discovery
    resource: "repo:src/rs/vertebra-http/src/discovery.rs::WellKnownDiscoveryCache"
    title: "Rust discovery cache and SHM update channel"
  - id: core-bridge
    resource: "repo:src/rs/vertebra-core/src/bridge.rs::DiscoveryUpdate"
    title: "SHM discovery frame codec"
tags:
  - discovery
  - sha256
  - shm
  - http
  - rust
completed_at: 2026-12-12T22:29:45Z
blocked_reason: null
---

# Task ch01:t06 — Upgrade WellKnownDiscoveryCache to SHA-256 ETags, DiscoveryOutcome::FallbackToWorker, and SHM publish/withdraw

## Objective & Scope Boundary

Make `src/rs/vertebra-http/src/discovery.rs` the single authoritative discovery cache for both embedded and SHM ingress topologies (`#347`, `#348`, running in Step 4 after `ch01:t07` restores `vertebra-http` compilation)[^http-discovery]:

1. Replace the FNV-1a ETag computation with `vertebra_core::util::sha256_hex` (`"\"<64-char-hex>\""`) so Rust ETags match Python `DiscoveryDocument.__post_init__` byte for byte (`#347`).
2. Add `DiscoveryOutcome::{Served(DiscoveryResponse), FallbackToWorker, Miss}` aligned with live `DiscoveryResponse` (used by `src/rs/vertebra-http/src/response.rs:406-409`) and count `entries ∪ withdrawn_paths` in `may_serve` so withdrawn or worker-served discovery paths always enter `resolve_outcome` and route to `DISCOVERY_HANDLER_ID` in `ch01:t09`.
3. Consume `DiscoveryEvent` (`Publish` and `Withdraw`, withdrawing when `etag.is_empty() || doc.etag == etag`) in embedded mode and `ShmDiscoveryFrame` (`Withdraw`, inline `Publish`, and `"ds"` overflow `PublishOverflow`) via `decode_shm_discovery_event` from `SHM_DISCOVERY_CHANNEL` in SHM mode (`#348`)[^core-bridge].

Do not modify `server.rs` or `response.rs` (owned by `ch01:t09`).

## Bounded Read Manifest

- `src/rs/vertebra-http/src/discovery.rs:1-215` — `DiscoveryDocumentConfig`, `DiscoveryDocument`, `DiscoveryResponse`, `WellKnownDiscoveryCache`, FNV-1a ETag calculation (lines 153–159), `well_known_paths` / `other_paths` atomic counters.
- `src/rs/vertebra-http/src/discovery.rs:216-360` — `withdraw_unless_etag`, `may_serve`, `serve`, `spawn_shm_withdraw_forwarder` calling `decode_shm_discovery_frame`.
- `src/rs/vertebra-http/tests/it/mcp_discovery_bridge.rs:1-201` — existing embedded and SHM discovery integration tests.

## Symbol & Signature Contracts

### `src/rs/vertebra-http/src/discovery.rs`

- Export `#[derive(Debug, Clone)] pub enum DiscoveryOutcome`:
  - `Served(DiscoveryResponse)`
  - `FallbackToWorker`
  - `Miss`
- Replace FNV-1a ETag generation with `fn compute_etag(body: &[u8]) -> String` returning `format!("\"{}\"", vertebra_core::util::sha256_hex(body))` (updating the `defaults_fill_content_type_etag_and_cache_control` unit test assertion from length `18` to `66`).
- Maintain two mutually exclusive sets inside `WellKnownDiscoveryCache`:
  - `entries: DashMap<String, CachedDiscoveryDoc, BuildHasherDefault<FnvHasher>>` (entries served directly by ingress).
  - `withdrawn_paths: DashMap<String, (), BuildHasherDefault<FnvHasher>>` (or `DashSet`, holding paths withdrawn from ingress cache that must fall back to the Python worker via `DISCOVERY_HANDLER_ID`).
  - Keep `well_known_paths: AtomicUsize` and `other_paths: AtomicUsize` tracking the total count across `entries ∪ withdrawn_paths` (so `may_serve(req_path)` remains `true` even when `entries` empties while `withdrawn_paths` is non-empty).
- Update `may_serve(&self, path: &str) -> bool`:
  - Fast path: if `self.other_paths.load(Ordering::Relaxed) != 0`, return `true`.
  - Otherwise check `vertebra_core::router::normalize_request_path(path).starts_with(WELL_KNOWN_PREFIX) && self.well_known_paths.load(Ordering::Relaxed) != 0` (handling repeated slashes like `//.well-known/a.json` with zero allocation on clean paths).
- Update `register_document(&self, document: DiscoveryDocument) -> Result<(), DiscoveryError>`:
  - Normalize `document.path` via `vertebra_core::router::collapse_repeated_slashes` (preserving an intentional trailing slash like `/.well-known/dir/` while collapsing `//`).
  - Compute SHA-256 ETag when `etag.is_empty()`.
  - Remove `path` from `self.withdrawn_paths` (`let was_withdrawn = self.withdrawn_paths.remove(&path).is_some();`), insert into `self.entries` (`let was_present = self.entries.insert(path.clone(), doc).is_some();`), and increment `path_counter(&path)` only when `!was_present && !was_withdrawn`.
- Replace `withdraw_unless_etag` with `pub fn apply_event(&self, event: vertebra_core::bridge::DiscoveryEvent) -> bool`:
  - On `DiscoveryEvent::Publish(update)`: calls `self.register_document(update.into()).is_ok()`.
  - On `DiscoveryEvent::Withdraw { path, etag }`:
    - Normalizes `path` via `collapse_repeated_slashes` (and trims trailing slash if not found verbatim).
    - **Exact-ETag / unconditional withdraw semantics**: withdraws ONLY when `etag.is_empty() || doc.etag == etag` (never `doc.etag != etag`):
      - If `self.entries.remove_if(&norm_path, |_, doc| etag.is_empty() || doc.etag == etag).is_some()`: inserts `norm_path` into `self.withdrawn_paths` (net counter in `path_counter` stays unchanged because the path moved from `entries` to `withdrawn_paths`) and returns `true`.
      - Else if `self.entries.contains_key(&norm_path)` (meaning `etag` was non-empty and differed from the cached ETag): returns `false` without removing the newer cached entry or modifying `withdrawn_paths`.
      - Else if `etag.is_empty()`: inserts `norm_path` into `self.withdrawn_paths`; if newly inserted, increments `path_counter(&norm_path)` and returns `true`.
      - Else: returns `false`.
- Add `pub fn resolve_outcome(&self, method: &Method, path: &str, if_none_match: Option<&str>) -> DiscoveryOutcome`:
  - Collapse repeated slashes via `vertebra_core::router::collapse_repeated_slashes(path)`.
  - Look up `self.entries` using exact collapsed path, then `trailing_slash_forms` (`single`, then `bare`).
    - When found:
      - `GET | HEAD`: build `DiscoveryResponse` (`200` or `304` on `etag_matches`, empty body on `HEAD`/`304`), returning `DiscoveryOutcome::Served(resp)`.
      - `OPTIONS`: if `doc.preflight` is `Some(headers)`, return `DiscoveryOutcome::Served(DiscoveryResponse { status: 204, headers, body: Bytes::new() })`, else `DiscoveryOutcome::Miss`.
      - Any other method: return `DiscoveryOutcome::Miss`.
  - Else if `matches!(*method, Method::GET | Method::HEAD | Method::OPTIONS)` and `self.withdrawn_paths` contains exact collapsed path or `trailing_slash_forms` (`single` or `bare`): return `DiscoveryOutcome::FallbackToWorker`.
  - Else return `DiscoveryOutcome::Miss`.
- Keep a temporary transition wrapper `pub fn serve(&self, method: &Method, path: &str, if_none_match: Option<&str>) -> Option<DiscoveryResponse>` returning `match self.resolve_outcome(method, path, if_none_match) { DiscoveryOutcome::Served(r) => Some(r), _ => None }` ONLY so `src/rs/vertebra-http/src/response.rs:398` continues compiling at Step 4; `ch01:t09` migrates `response.rs` to `resolve_outcome` and deletes `serve`.
- Update `spawn_shm_withdraw_forwarder` (removing `decode_shm_discovery_frame` import):
  - Decode payloads using `vertebra_core::bridge::decode_shm_discovery_event`.
  - `ShmDiscoveryFrame::Withdraw { path, etag }` -> `cache.apply_event(DiscoveryEvent::Withdraw { path, etag })`.
  - `ShmDiscoveryFrame::Publish(update)` -> `cache.apply_event(DiscoveryEvent::Publish(update))`.
  - `ShmDiscoveryFrame::PublishOverflow { shm_name, total_len }` -> validate `total_len <= MAX_OVERFLOW_RESPONSE_SIZE`, open named SHM region via `ShmRegion::open_named(&shm_name, total_len)` and ALWAYS call `shm_unlink_named(&shm_name)` after reading (even on size rejection or parse failure), decode with `decode_shm_discovery_publish_payload`, and call `cache.apply_event(DiscoveryEvent::Publish(update))`.

## Edge Cases & Error Semantics

- Stale withdraw carrying an old ETag (`"AAA"`) after a newer publish (`"BBB"`) leaves `"BBB"` cached in `entries` (`apply_event` returns `false`), whereas a withdraw carrying matching ETag (`"BBB"`) or empty ETag (`""`) removes `"BBB"` from `entries` and inserts the path into `withdrawn_paths`.
- After withdrawing the only document in the cache (so `entries` is empty while `withdrawn_paths` has 1 entry), `may_serve(path)` MUST still return `true` and `resolve_outcome(&Method::GET, path, None)` MUST return `DiscoveryOutcome::FallbackToWorker`.
- Re-publishing a previously withdrawn path removes it from `withdrawn_paths` and restores `DiscoveryOutcome::Served` with the updated SHA-256 ETag without double-counting `well_known_paths` / `other_paths`.
- `PublishOverflow` exceeding `MAX_OVERFLOW_RESPONSE_SIZE` or failing UTF-8 / frame decode must unlink the named SHM region cleanly and log a warning without panicking or dropping other cached documents.
- `If-None-Match: "*"` or a comma-separated list containing the document's SHA-256 ETag returns `304 Not Modified` with empty body and matching `etag` header.
- Paths with repeated slashes (`//.well-known//agent.json/`) normalize before cache lookup and `may_serve` checks.

## Public-Seam Test Blueprint

- Update unit tests in `src/rs/vertebra-http/src/discovery.rs` and `src/rs/vertebra-http/tests/it/mcp_discovery_bridge.rs` to call `resolve_outcome` and `encode_shm_discovery_*` directly (zero `serve` or `encode_shm_discovery_frame` calls left in tests):
  - Assert default ETag equals `format!("\"{}\"", vertebra_core::util::sha256_hex(body))` (66 characters including quotes).
  - Publish -> `resolve_outcome` returns `Served` -> Withdraw (`etag=""`) -> `may_serve` stays `true` and `resolve_outcome` returns `FallbackToWorker` -> Re-publish -> returns `Served` with new SHA-256 ETag and accurate counter.
  - Stale withdraw with old ETag (`"card-old"`) does NOT evict newer `"card-new"`; withdraw with matching `"card-new"` moves path to `FallbackToWorker`.
  - SHM inline `Publish` frame (`0x02`) updates `WellKnownDiscoveryCache` over the broker channel.
  - SHM `PublishOverflow` frame (`0x03`) transfers a >512-byte discovery document across a `"ds"` SHM region, unlinks the region, and serves the full body with matching SHA-256 ETag.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --no-default-features --features tls,http3,compression,mimalloc --lib discovery -q
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --no-default-features --features tls,http3,compression,mimalloc --test it mcp_discovery_bridge -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --all-targets --no-default-features --features tls,http3,compression,mimalloc -- -D warnings
```

## Acceptance Criteria

- `WellKnownDiscoveryCache` computes SHA-256 ETags matching Python's `DiscoveryDocument`.
- `apply_event` withdraws on `etag.is_empty() || doc.etag == etag`, keeping newer publishes safe from stale withdraws.
- `may_serve` counts `withdrawn_paths` so withdrawn paths always reach `resolve_outcome` -> `DiscoveryOutcome::FallbackToWorker`.
- `DiscoveryOutcome::Served` carries `DiscoveryResponse` matching `response.rs`.
- SHM broker frames support withdraw (`0x01`), inline publish (`0x02`), and overflow publish (`0x03`) with guaranteed SHM unlink.
- All targeted `vertebra-http` unit, integration, and Clippy checks pass.

## Notes & Discoveries

- `ch01:t09` wires `resolve_outcome` (`FallbackToWorker` -> `DISCOVERY_HANDLER_ID`) and `BatchBridge::set_discovery_event_sink` into `server.rs` and `response.rs`, then deletes the temporary `WellKnownDiscoveryCache::serve` shim.
