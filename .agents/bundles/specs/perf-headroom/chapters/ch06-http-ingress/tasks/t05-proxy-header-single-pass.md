---
type: Task
id: "perf-headroom:ch06:t05"
chapter_id: ch06-http-ingress
title: Single-pass proxy header stripping
description: Proxy identity and forwarding headers are found with one scan of the header names and removed only when present, still removing every listed name and every duplicate for exactly the peers stripped today.
status: stable
state: pending
priority: P1
verification_strategy: regression_tdd
worksheet_format: full
depends_on: ["perf-headroom:ch06:t01"]
read_set:
  - src/rs/vertebra-http/src/tls.rs
  - src/rs/vertebra-http/src/response.rs
  - src/rs/vertebra-http/tests/it/h2c_and_mtls.rs
files:
  - src/rs/vertebra-http/src/tls.rs
tests:
  - src/rs/vertebra-http/src/tls.rs
  - src/rs/vertebra-http/tests/it/h2c_and_mtls.rs
estimated_loc: 170
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: strip
    resource: repo:src/rs/vertebra-http/src/tls.rs::strip_untrusted_proxy_headers
    title: "Default-config stripping on every request"
  - id: compiled
    resource: repo:src/rs/vertebra-http/src/tls.rs::CompiledProxyHeaders
    title: "Offload-config stripping"
  - id: dispatch
    resource: repo:src/rs/vertebra-http/src/response.rs::dispatch_request
    title: "Calls one of the two strippers per request"
  - id: mtls-it
    resource: repo:src/rs/vertebra-http/tests/it/h2c_and_mtls.rs::test_trusted_proxy_header_normalization_strips_untrusted_peers
    title: "Integration coverage of identity stripping"
  - id: benches
    resource: repo:src/rs/vertebra-http/benches/server_throughput.rs
    title: "proxy_headers group"
tags: [security, http, headers, performance]
---

# ch06:t05 — Single-Pass Proxy Header Stripping

## Objective & Scope Boundary

With no `proxy_headers` offload and no trusted networks, `dispatch_request` calls `strip_untrusted_proxy_headers` on every request, which runs five hashed `HeaderMap::remove` calls (R6.4).[^strip][^dispatch]
Find the listed names with one scan of the names, then remove only those present.
This is security-sensitive (HTTP-06). Which peers are stripped and which names are removed do not change.

## Bounded Read Manifest

- `tls.rs` — `PROXY_IDENTITY_HEADERS`, `PROXY_FORWARDING_HEADERS`, `remove_proxy_identity_headers`, `remove_proxy_forwarding_headers`, `strip_untrusted_proxy_headers`, `CompiledProxyHeaders::apply`, `normalize_trusted_proxy_headers`, and the `tests` module.[^compiled]
- `http` 1.6.0 facts, already verified: `HeaderMap::keys` yields each name once; `HeaderMap::remove` drops every value for the name; `HeaderName::as_str` is lowercase for standard and custom names.

## Symbol & Signature Contracts

- Keep the two statics and their order: five identity names, then `x-forwarded-for`, `x-forwarded-proto`, `x-forwarded-host`, `forwarded`.
- New private `fn remove_listed_headers(headers: &mut HeaderMap, identity: bool, forwarding: bool)`:
  1. Scan `headers.keys()` once. For each key, compare `as_str()` against the selected list, checking length before bytes.
  2. Record matches in a fixed bit set; allocate nothing.
  3. After the scan, call `headers.remove(name)` for each matched static.
- `remove_proxy_identity_headers(h)` becomes `remove_listed_headers(h, true, false)`; `remove_proxy_forwarding_headers(h)` becomes `remove_listed_headers(h, false, true)`.
- `strip_untrusted_proxy_headers` calls `remove_listed_headers(headers, true, !proxy_config.trusted_cidrs.is_empty())` once. Its trust and empty-map checks stay first.
- `CompiledProxyHeaders::apply` and `normalize_trusted_proxy_headers` keep their branch structure and call the two wrappers.

## Edge Cases & Error Semantics

| Case | Behaviour |
| --- | --- |
| Peer trusted | No change to the map |
| Empty map | Returns before scanning, as today |
| Name appended several times | `remove` drops all values |
| Name sent in mixed case | Parsed lowercase by `http`; matched and removed |
| Same-length name that differs (`x-forwarded-client-cerx`) | Kept with every value |
| Untrusted peer, `trusted_cidrs` empty | Identity names removed; forwarding names kept, as today |
| Untrusted peer, `trusted_cidrs` set | Identity and forwarding names removed |

## Public-Seam Test Blueprint

Add these to `tls.rs` `mod tests` and run them before the change; they pass on today's code.

| Test | Assertion |
| --- | --- |
| `strip_untrusted_removes_mixed_case_interleaved_duplicates_and_keeps_decoys` | Names parsed from `X-Goog-IAP-JWT-Assertion`-style bytes, three values each, interleaved with 12 ordinary headers and decoys `x-forwarded-client-cerx` and `x-forwarded-fox`. Empty `trusted_cidrs`: identity names gone, forwarding and decoys intact with all values. With a CIDR set: forwarding names gone too, decoys intact. |
| `strip_untrusted_on_map_of_only_listed_headers_leaves_it_empty` | A map holding only the nine names, two values each, is empty after stripping with a CIDR set |
| `compiled_proxy_headers_strips_identity_for_trusted_forwarder_without_identity_trust` | `trusted_hosts` covers the peer and `extra_trusted` is empty. `apply` removes all identity names and duplicates and still resolves forwarding. |

These existing tests pass unchanged:

- `strip_untrusted_proxy_headers_removes_all_proxy_headers_for_untrusted_peer`
- `strip_untrusted_proxy_headers_preserves_headers_for_trusted_peer`
- `strip_untrusted_proxy_headers_strips_forwarding_headers_when_cidrs_configured`
- `untrusted_peer_strips_all_proxy_identity_headers`
- `compiled_proxy_headers_strips_on_untrusted_peer_when_configured`
- `compiled_proxy_headers_walks_xff_right_to_left_and_normalizes_scheme_and_host`
- `test_trusted_proxy_header_normalization_strips_untrusted_peers` in `tests/it/h2c_and_mtls.rs`[^mtls-it]

## Verification

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
(cd src/rs && cargo clippy -q -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings)
(cd src/rs && cargo test -q -p vertebra-http --features tls,http3,compression --lib -- tls::tests)
(cd src/rs && cargo test -q -p vertebra-http --features tls,http3,compression --test it -- h2c_and_mtls tls)
```

Measure `proxy_headers/` inside the same environment with the chapter's interleaved Criterion protocol.[^benches] Primary id: `default_config_browser_headers`. Guards: `trusted_cidrs_untrusted_peer` and `spoofed_identity_headers` must not regress beyond their spread. If the primary id does not improve by more than its spread, revert and keep the new tests.

## Acceptance Criteria

- All listed tests pass before and after the change.
- The commit body lists before and after values for the three ids and the keep decision.

## Notes & Discoveries

- The chapter review checks this diff against HTTP-06 before any other review item.

[^strip]: repo:src/rs/vertebra-http/src/tls.rs::strip_untrusted_proxy_headers
[^compiled]: repo:src/rs/vertebra-http/src/tls.rs::CompiledProxyHeaders
[^dispatch]: repo:src/rs/vertebra-http/src/response.rs::dispatch_request
[^mtls-it]: repo:src/rs/vertebra-http/tests/it/h2c_and_mtls.rs::test_trusted_proxy_header_normalization_strips_untrusted_peers
[^benches]: repo:src/rs/vertebra-http/benches/server_throughput.rs
