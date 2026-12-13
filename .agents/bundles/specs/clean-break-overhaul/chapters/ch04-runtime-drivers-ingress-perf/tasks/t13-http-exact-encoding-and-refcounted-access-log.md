---
type: Task
id: "ch04:t13"
chapter_id: ch04-runtime-drivers-ingress-perf
title: "Exact-size header/path encoding, ref-counted access log, ASCII fast path, and drop TIER_BIT_SMALL"
description: "Pre-sum exact capacity in encode_header_map_compact and encode_path_params, store ref-counted or Copy fields in CapturedRequestLog, skip multi-byte UTF-8 re-checks on ASCII paths, and remove TIER_BIT_SMALL."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-http/src/response.rs:295-320"
  - "src/rs/vertebra-http/src/response.rs:880-1000"
  - "src/rs/vertebra-http/src/response.rs:1309-1335"
  - "src/rs/vertebra-http/src/routing.rs:195-210"
  - "src/rs/vertebra-core/src/transport/mod.rs:905-955"
  - "src/rs/vertebra-core/src/transport/mod.rs:1445-1505"
  - "src/rs/vertebra-core/src/transport/mod.rs:2015-2045"
  - "src/rs/vertebra-core/src/transport/ring_pair.rs:40-60"
  - "src/rs/vertebra-core/src/transport/ring_pair.rs:555-595"
  - "src/rs/vertebra-core/src/transport/ring_pair.rs:660-845"
files:
  - src/rs/vertebra-http/src/response.rs
  - src/rs/vertebra-core/src/transport/mod.rs
  - src/rs/vertebra-core/src/transport/ring_pair.rs
tests:
  - src/rs/vertebra-http/src/response.rs
estimated_loc: 230
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 8c58f421
sources:
  - id: http-response
    resource: "repo:src/rs/vertebra-http/src/response.rs::encode_header_map_compact"
    title: "Compact header encoding and access log capture"
  - id: core-transport
    resource: "repo:src/rs/vertebra-core/src/transport/mod.rs::encode_path_params"
    title: "Path parameter encoding and BatchSnapshot string views"
  - id: ring-pair
    resource: "repo:src/rs/vertebra-core/src/transport/ring_pair.rs::TieredRingSet"
    title: "SHM response ring bitmap and drain loop"
tags:
  - http-ingress
  - shm
  - performance
---

# ch04:t13 — Exact-Size Header/Path Encoding, Ref-Counted Access Log, ASCII Fast Path, and Drop `TIER_BIT_SMALL`

## Objective & Scope Boundary

Remove four hot-path allocation and atomic bottlenecks across `vertebra-http/src/response.rs`, `vertebra-core/src/transport/mod.rs`, and `vertebra-core/src/transport/ring_pair.rs`[^http-response][^core-transport][^ring-pair]. Pre-compute exact compact wire buffer sizes preserving `bytes::Bytes` returns and non-`Clone` iterator compatibility (`matchit::ParamsIter`), switch access-log capture to ref-counted or `Copy` HTTP primitives, add ASCII UTF-8 fast paths on `BatchSnapshot` and `InProcessPathQuery`, and drop unused `TIER_BIT_SMALL`.

## Bounded Read Manifest

- `src/rs/vertebra-http/src/response.rs:295-320` — `CapturedRequestLog` struct and capture constructor.
- `src/rs/vertebra-http/src/response.rs:880-1000` — access log formatting and emission helpers.
- `src/rs/vertebra-http/src/response.rs:1309-1335` — `encode_header_map_compact` returning `bytes::Bytes` in `[name_len: u8][name][value_len: u16 LE][value]` wire format.
- `src/rs/vertebra-http/src/routing.rs:195-210` — `RouteMatch::encoded_params` calling `encode_path_params(self.params.iter())` with non-`Clone` `matchit::ParamsIter`.
- `src/rs/vertebra-core/src/transport/mod.rs:905-955` — `InProcessPathQuery` string accessors.
- `src/rs/vertebra-core/src/transport/mod.rs:1445-1505` — `BatchSnapshot::path` and `BatchSnapshot::query`.
- `src/rs/vertebra-core/src/transport/mod.rs:2015-2045` — `encode_path_params` returning `bytes::Bytes`.
- `src/rs/vertebra-core/src/transport/ring_pair.rs:40-60` and `555-845` — `TIER_BIT_SMALL` and `ResponseRingSet` push/pop paths.

## Contracts & Edge Cases

- **Exact-size header encoding (`response.rs`)**:
  - Preserve the exact public signature `pub fn encode_header_map_compact(headers: &HeaderMap) -> Bytes`.
  - Return `Bytes::new()` when `headers.is_empty()`.
  - Pre-sum exact compact wire byte length (`[name_len: u8][name][value_len: u16 LE][value]` = `3 + name.as_str().len().min(u8::MAX as usize) + val.as_bytes().len().min(u16::MAX as usize)`) in one pass, allocate `Vec::with_capacity(total)` once (via a private helper `encode_header_map_compact_vec` so unit tests can assert `vec.len() == vec.capacity()` directly), write all entries with zero reallocation, and convert via `Bytes::from(buf)`.
- **Ref-counted / `Copy` access-log capture (`response.rs`)**:
  - Replace the hot-path `String` clones in `CapturedRequestLog` (`src/rs/vertebra-http/src/response.rs:300-314`) with ref-counted or `Copy` HTTP primitives matching the live fields logged today: `method: http::Method`, `uri: http::Uri`, `host: Option<http::HeaderValue>`, `peer_ip: std::net::IpAddr` (or `Option<http::HeaderValue>` for trusted forwarded IP), `referer: Option<http::HeaderValue>`, `user_agent: Option<http::HeaderValue>`, `request_id: Option<http::HeaderValue>`, keeping `started`, `protocol`, `scheme`, `trace_context`, and `request_headers`. Format strings only inside the access-log sink formatter (`emit_access_log` / `format_access_log`).
- **Exact-size path-param encoding (`transport/mod.rs`)**:
  - Preserve the exact public signature `pub fn encode_path_params<'a>(params: impl IntoIterator<Item = (&'a str, &'a str)>) -> bytes::Bytes` with NO `Clone` bound on the iterator (because `src/rs/vertebra-http/src/routing.rs:205` passes non-`Clone` `matchit::ParamsIter`).
  - Collect up to 4 pairs into a tiny stack array `[(&'a str, &'a str); 4]` (covering `matchit`'s 3-entry inline threshold with zero intermediate heap allocation):
    - `0` entries -> return `bytes::Bytes::new()` (zero allocations).
    - `1..=4` entries -> sum exact compact wire length `3 + k.len().min(u8::MAX as usize) + v.len().min(u16::MAX as usize)` across the stack buffer, allocate `Vec::with_capacity(total)` once (via an internal `encode_path_params_vec` testable for `vec.len() == vec.capacity()`), encode, and return `buf.into()`.
    - `> 4` entries -> spill the 4 stack items plus remaining iterator entries into a `Vec<(&'a str, &'a str)>`, sum exact wire length `3 + nlen + vlen`, allocate one exact-capacity `Vec<u8>`, encode, and return `buf.into()`.
- **ASCII UTF-8 fast path (`transport/mod.rs`)**:
  - Add `#[inline] pub fn fast_utf8_str(bytes: &[u8]) -> &str`: if `bytes.is_ascii()`, return `unsafe { std::str::from_utf8_unchecked(bytes) }` (with a `// SAFETY:` comment per `RT-01`); otherwise fall back to `std::str::from_utf8(bytes).unwrap_or("")` (matching existing error behavior). Use `fast_utf8_str` in `BatchSnapshot::path`, `BatchSnapshot::query`, and `InProcessPathQuery` accessors.
- **Drop `TIER_BIT_SMALL` (`ring_pair.rs`)**:
  - Remove `TIER_BIT_SMALL` constant and both `fetch_or(TIER_BIT_SMALL, SeqCst)` / `fetch_and(!TIER_BIT_SMALL, SeqCst)` atomic operations on small response ring writes and drains. Keep medium, large, and overflow bitmask bits intact because those genuinely short-circuit empty ring polls.
- **Edge cases**:
  - Non-ASCII UTF-8 bytes in `fast_utf8_str` (for example percent-decoded international paths) fall through `bytes.is_ascii() == false` to checked `std::str::from_utf8`, preserving safety and invalid-UTF-8 handling.
  - Empty `HeaderMap` or empty path-param iterator returns `Bytes::new()` with zero heap allocations; oversized header names (`> 255`) or values (`> 65535`) clamp identically in both pre-sum and write passes so `buf.len() == buf.capacity()` always holds.
  - Concurrent small + medium/large responses on `ResponseRingSet` continue draining cleanly without losing frames.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Exact capacity header and path-param encoding (`3 + nlen + vlen`) | `response.rs`, `transport/mod.rs` | Internal `Vec<u8>` builders satisfy `vec.len() == vec.capacity()` for empty, 1, 3, 4, 6, and clamped oversized entries; non-`Clone` iterator compiles and round-trips through `iter_raw_headers` into `bytes::Bytes`. |
| Ref-counted `CapturedRequestLog` formatting | `response.rs` | Formatted access log output matches existing format for HTTP/1.1, HTTP/2, IPv4/IPv6 peer, and missing user-agent/referer. |
| ASCII and non-ASCII `fast_utf8_str` | `transport/mod.rs` | ASCII returns exact str; valid UTF-8 returns exact str; invalid UTF-8 returns fallback without UB. |
| Small ring push/pop without `TIER_BIT_SMALL` | `ring_pair.rs` | Small, medium, large, and overflow responses drain cleanly under single and multi-frame tests. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core -p vertebra-http --features tls,http3,compression --locked -q
```

## Acceptance Criteria

- [ ] `encode_header_map_compact` and `encode_path_params` preserve `bytes::Bytes` return types, compute exact `3 + nlen + vlen` compact wire capacity with zero growth reallocations, and keep `encode_path_params` compatible with non-`Clone` `matchit::ParamsIter`.
- [ ] `CapturedRequestLog` stores ref-counted/Copy HTTP values instead of cloning strings on the request hot path.
- [ ] `fast_utf8_str` skips multi-byte UTF-8 scans on ASCII paths/queries.
- [ ] `TIER_BIT_SMALL` is removed from `ring_pair.rs` and all `vertebra-core` and `vertebra-http` tests pass.
