---
type: Task
id: "perf-headroom:ch06:t06"
chapter_id: ch06-http-ingress
title: Exact-size header and path-parameter encoding
description: encode_header_map_compact and encode_path_params size their buffer exactly from clamped lengths so Bytes::from(Vec) does not allocate a second time; encoded bytes are unchanged.
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: ["perf-headroom:ch06:t01"]
read_set:
  - src/rs/vertebra-http/src/response.rs
  - src/rs/vertebra-http/src/routing.rs
  - src/rs/vertebra-core/src/transport/mod.rs
  - src/rs/vertebra-py/src/request.rs
  - src/rs/vertebra-http/tests/it/ingress_fastpath.rs
files:
  - src/rs/vertebra-http/src/response.rs
  - src/rs/vertebra-http/src/routing.rs
  - src/rs/vertebra-core/src/transport/mod.rs
tests:
  - src/rs/vertebra-http/src/response.rs
  - src/rs/vertebra-http/src/routing.rs
  - src/rs/vertebra-core/src/transport/mod.rs
estimated_loc: 110
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: header-encode
    resource: repo:src/rs/vertebra-http/src/response.rs::encode_header_map_compact
    title: "Request header encoder"
  - id: params-encode
    resource: repo:src/rs/vertebra-core/src/transport/mod.rs::encode_path_params
    title: "Path parameter encoder"
  - id: route-match
    resource: repo:src/rs/vertebra-http/src/routing.rs::RouteMatch
    title: "encoded_params caller"
  - id: benches
    resource: repo:src/rs/vertebra-http/benches/server_throughput.rs
    title: "header_encoding group"
tags: [http, encoding, allocation, performance]
---

# ch06:t06 — Exact-Size Header and Path-Parameter Encoding

## Objective & Scope Boundary

`encode_header_map_compact` guesses 32 bytes per header, and `encode_path_params` starts at 32 bytes (R6.5).[^header-encode][^params-encode]
When the guess misses, the `Vec` grows, and `Bytes::from(Vec)` allocates a `Shared` box whenever length and capacity differ (`bytes` 1.12.2).
Size both buffers exactly so the conversion takes the no-copy branch. The encoded bytes do not change.

## Bounded Read Manifest

- `response.rs::encode_header_map_compact` and its test `encode_header_map_compact_single_pass_roundtrips_duplicates_and_long_values`.
- `transport/mod.rs::push_compact_pair`, `encode_path_params`, and its tests.
- `routing.rs::RouteMatch::encoded_params` and `resolve_method_distinguishes_miss_and_wrong_method`.[^route-match] `encoded_params` returns an empty buffer only when `params` is empty: mounts resolve beside the matchit trees and a mount match carries empty `Params`, so no mount-handler check remains.
- Callers of `encode_path_params` that must still compile: `vertebra-py/src/request.rs`, `vertebra-core/src/bridge.rs` tests, `vertebra-http/src/dispatcher/bridge.rs` tests, `vertebra-http/src/dispatcher/tests.rs`.

## Contracts & Edge Cases

- Exact size is the sum over pairs of `3 + min(name_len, 255) + min(value_len, 65535)`, matching `push_compact_pair`'s clamps.
- `encode_header_map_compact`: sum over `headers.iter()` first, then `Vec::with_capacity(sum)` and the existing loop. The empty-map early return stays.
- `encode_path_params` keeps its name and gains the bound `params: impl IntoIterator<Item = (&'a str, &'a str)> + Clone`. It sums over `params.clone()`, then encodes. The no-parameter early return stays and still allocates nothing.
- Arrays, `std::iter::empty()`, and the non-capturing `.map` in `vertebra-py/src/request.rs` are already `Clone`; those callers do not change.
- `matchit::ParamsIter` is not `Clone`. In `routing.rs`, add a private `#[derive(Clone, Copy)]` wrapper over `&matchit::Params` that implements `IntoIterator` by calling `Params::iter`. `encoded_params` passes the wrapper.
- A 255-byte name and a 65,535-byte value clamp exactly as today.

## Test Matrix

| Test | File | Assertion |
| --- | --- | --- |
| New `encode_header_map_compact_sizes_buffer_exactly` | `response.rs` | For empty, browser-sized, duplicate-name, and clamped-value maps, output equals a reference built with `push_compact_pair` |
| `encode_header_map_compact_single_pass_roundtrips_duplicates_and_long_values` | `response.rs` | Passes unchanged |
| `encode_header_map_compact_preserves_duplicates_and_clamps_bounds` | `tests/it/ingress_fastpath.rs` | Passes unchanged |
| New `encode_path_params_matches_pairwise_encoding` | `transport/mod.rs` | For 0, 1, 3, and 5 pairs, including a 300-byte name, output equals pairwise `push_compact_pair` |
| `test_encoded_params_skip_mount_catch_alls` | `tests/it/router.rs` | Passes unchanged: a parent route encodes its captures, and a mount match and a parameterless route encode nothing |
| New `encoded_params_matches_core_encoder` | `routing.rs` | `/users/{id}/posts/{post}` resolved by `resolve_method` encodes to `encode_path_params([("id", "7"), ("post", "a%2Fb")])` |

The new tests compare against `push_compact_pair`, so they pass before and after the change. Write them first.

## Verification

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
(cd src/rs && cargo clippy -q -p vertebra-core -p vertebra-py --all-targets -- -D warnings)
(cd src/rs && cargo clippy -q -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings)
(cd src/rs && cargo test -q -p vertebra-core --lib -- transport::tests)
(cd src/rs && cargo test -q -p vertebra-http --features tls,http3,compression --lib -- response::tests routing::tests dispatcher::)
(cd src/rs && cargo test -q -p vertebra-http --features tls,http3,compression --test it -- ingress_fastpath router)
```

Measure `header_encoding/` inside the same environment with the chapter's interleaved Criterion protocol.[^benches] Keep the header change if `request_headers_browser` improves by more than its spread and `request_headers_small` does not regress beyond its spread. Keep the parameter change if `route_params_two` improves by more than its spread. Decide the two changes separately.

## Acceptance Criteria

- All listed tests pass; the workspace builds with the new bound.
- The commit body lists before and after values for the three ids and both keep decisions.

[^header-encode]: repo:src/rs/vertebra-http/src/response.rs::encode_header_map_compact
[^params-encode]: repo:src/rs/vertebra-core/src/transport/mod.rs::encode_path_params
[^route-match]: repo:src/rs/vertebra-http/src/routing.rs::RouteMatch
[^benches]: repo:src/rs/vertebra-http/benches/server_throughput.rs
