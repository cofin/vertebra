---
type: Task
id: "perf-headroom:ch06:t07"
chapter_id: ch06-http-ingress
title: Shared response header values
description: build_response_with_offloads builds each worker header value as a slice of the worker's header buffer instead of a copy, kept only if response_build improves at four headers without regressing at one.
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: ["perf-headroom:ch06:t06"]
read_set:
  - src/rs/vertebra-http/src/response.rs
  - src/rs/vertebra-http/src/dispatcher/shm_reader.rs
  - src/rs/vertebra-py/src/transport.rs
  - src/rs/vertebra-http/tests/it/streaming_body.rs
files:
  - src/rs/vertebra-http/src/response.rs
tests:
  - src/rs/vertebra-http/src/response.rs
  - src/rs/vertebra-http/tests/it/streaming_body.rs
estimated_loc: 70
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: build
    resource: repo:src/rs/vertebra-http/src/response.rs::build_response_with_offloads
    title: "Worker header decoding into HeaderMap"
  - id: py-submit
    resource: repo:src/rs/vertebra-py/src/transport.rs
    title: "Embedded worker header buffer built with Bytes::copy_from_slice"
  - id: drain
    resource: repo:src/rs/vertebra-http/src/dispatcher/shm_reader.rs::drain_worker
    title: "Shared-memory header buffer built with Bytes::copy_from_slice"
  - id: benches
    resource: repo:src/rs/vertebra-http/benches/server_throughput.rs
    title: "response_build group"
tags: [http, headers, allocation, performance]
---

# ch06:t07 — Shared Response Header Values

## Objective & Scope Boundary

`build_response_with_offloads` copies every worker header value with `HeaderValue::from_bytes` (R6.6).[^build]
Build the value from a slice of `resp.headers_mp` instead, and keep it only if it measures faster.

## Bounded Read Manifest

- `response.rs::build_response_with_offloads` — the `iter_raw_headers(&resp.headers_mp)` loop.
- How the buffer arrives, already traced:
  - The embedded worker submits with `Bytes::copy_from_slice(headers_raw)` in `vertebra-py` `transport.rs`.[^py-submit]
  - The shared-memory reader builds it with `Bytes::copy_from_slice(frame.headers_raw)` in `drain_worker`.[^drain]
  - Both produce an unshared, `Vec`-backed `Bytes` with length equal to capacity, which `bytes` 1.12.2 stores as promotable.
  - The first `slice_ref` on it promotes once (one small `Shared` allocation). Each later slice is a reference-count increment.
- `http` 1.6.0: `HeaderValue::from_maybe_shared` with a `Bytes` calls `from_shared`, which applies the same byte check as `from_bytes` and keeps the `Bytes`.

## Contracts & Edge Cases

- Replace `HeaderValue::from_bytes(value)` with `HeaderValue::from_maybe_shared(resp.headers_mp.slice_ref(value))`. Keep `HeaderName::from_bytes(name)` and the skip on any parse error.
- An empty value slices to an empty `Bytes`; `slice_ref` accepts an empty subslice.
- A value with a byte invalid for a header is skipped, as today.
- Each shared value keeps `headers_mp` alive until the response is dropped.
- Keep threshold: one response with N headers costs N copies today and one promotion plus N reference-count increments after. The change stays only if `headers_4` improves by more than its spread and `headers_1` does not regress beyond its spread.

## Test Matrix

| Test | Assertion |
| --- | --- |
| New `build_response_shares_worker_header_values` in `response.rs` | Headers built with `encode_headers_compact` and `Bytes::copy_from_slice`: names, values, order, and duplicates equal the input. An empty value survives. A value containing `\n` is skipped. |
| Existing `response.rs` tests and `tests/it/streaming_body.rs` | Pass unchanged |

Write the new test first; it passes before and after the change.

## Verification

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
(cd src/rs && cargo clippy -q -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings)
(cd src/rs && cargo test -q -p vertebra-http --features tls,http3,compression --lib -- response::tests)
(cd src/rs && cargo test -q -p vertebra-http --features tls,http3,compression --test it -- streaming_body)
```

Measure `response_build/` inside the same environment with the chapter's interleaved Criterion protocol and apply the keep threshold above.[^benches]

## Acceptance Criteria

- The new test and existing response tests pass.
- The commit body lists before and after values for `headers_1`, `headers_4`, and `headers_12` and the keep decision.

[^build]: repo:src/rs/vertebra-http/src/response.rs::build_response_with_offloads
[^py-submit]: repo:src/rs/vertebra-py/src/transport.rs
[^drain]: repo:src/rs/vertebra-http/src/dispatcher/shm_reader.rs::drain_worker
[^benches]: repo:src/rs/vertebra-http/benches/server_throughput.rs
