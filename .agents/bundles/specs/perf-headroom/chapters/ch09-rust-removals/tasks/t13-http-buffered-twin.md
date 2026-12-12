---
type: Task
id: "perf-headroom:ch09:t13"
chapter_id: ch09-rust-removals
title: Buffered-ingress tests use handle_buffered_with_peer
description: Port every handle_buffered caller in response.rs tests, tests/it/server.rs, and the static_serving benchmark to handle_buffered_with_peer with the unspecified peer, then delete handle_buffered.
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: ["perf-headroom:ch09:t07"]
read_set:
  - src/rs/vertebra-http/src/response.rs
  - src/rs/vertebra-http/src/server.rs
  - src/rs/vertebra-http/tests/it/server.rs
  - src/rs/vertebra-http/benches/static_serving.rs
files:
  - src/rs/vertebra-http/src/response.rs
  - src/rs/vertebra-http/tests/it/server.rs
  - src/rs/vertebra-http/benches/static_serving.rs
tests:
  - src/rs/vertebra-http/src/response.rs
  - src/rs/vertebra-http/tests/it/server.rs
estimated_loc: 120
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: http-response
    resource: repo:src/rs/vertebra-http/src/response.rs::handle_buffered_with_peer
    title: "Buffered ingress handler and its test-only wrapper"
  - id: http-server
    resource: repo:src/rs/vertebra-http/src/server.rs
    title: "HTTP/3 handler that calls handle_buffered_with_peer"
  - id: http-static-bench
    resource: repo:src/rs/vertebra-http/benches/static_serving.rs
    title: "Static serving benchmark"
tags: [cleanup, http, ingress]
---

# ch09:t13 — Buffered-Ingress Tests Use handle_buffered_with_peer

## Objective & Scope Boundary

HTTP/3 calls `response::handle_buffered_with_peer` with the QUIC peer address.[^http-server] `handle_buffered` reads a `SocketAddr` request extension, falls back to `0.0.0.0:0`, and forwards; only tests and the `static_serving` benchmark call it (R9.5).[^http-response][^http-static-bench]

No test or benchmark inserts a `SocketAddr` extension, so every caller reaches `handle_buffered_with_peer` with the unspecified peer today. Passing that peer directly is the same call.

This task runs after ch09:t07, the last earlier edit to `tests/it/server.rs`. ch06 changes other functions in `response.rs`; this task touches only `handle_buffered` and the tests that call it.

## Bounded Read Manifest

- `response.rs`: `handle_buffered`, `handle_buffered_with_peer`, and every `handle_buffered(` call in `mod tests`, including `handle_buffered_with_peer_propagates_real_peer_and_skips_unspecified`.
- `server.rs`: the `h3_handler` closure.
- `tests/it/server.rs`: `test_handle_buffered_worker_dispatch_and_payload_limits`.
- `benches/static_serving.rs`: module doc, `use` line, and the two calls.

## Contracts & Edge Cases

- In `response.rs` `mod tests`, add `const UNSPECIFIED_PEER: SocketAddr = SocketAddr::V4(std::net::SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0));` and replace each `handle_buffered(req, state)` with `handle_buffered_with_peer(req, UNSPECIFIED_PEER, state)`. `tokio::spawn(handle_buffered(...))` becomes `tokio::spawn(handle_buffered_with_peer(...))` the same way.
- In `handle_buffered_with_peer_propagates_real_peer_and_skips_unspecified`, the second request uses `UNSPECIFIED_PEER`, which keeps the "skips unspecified" assertion.
- In `tests/it/server.rs`, add the same constant at the top of the test, import `handle_buffered_with_peer`, and rename the test to `test_buffered_ingress_worker_dispatch_and_payload_limits`.
- In `benches/static_serving.rs`, define the same constant and call `handle_buffered_with_peer(self.request(), UNSPECIFIED_PEER, Arc::clone(&self.state))`. The module doc names `vertebra_http::response::handle_buffered_with_peer`. Benchmark ids stay the same, so ch01's baseline still lines up.
- Delete `handle_buffered`. Remove the `Ipv4Addr` import from non-test `response.rs` code only if nothing else uses it.

Removal search: `grep -rn 'handle_buffered\b' src/rs tools docs .agents/bundles/knowledge .agents/bundles/product`, and the chapter spec pattern for `handle_buffered`. Before the edit, allowed hits are the definition, the test and benchmark callers, and lines in `ingress-and-routing.md`, `protocol-and-offload-modules.md`, and `server-and-dispatch.md` (rewritten in ch09:t20). After the edit, only those knowledge lines remain.

## Test Matrix

| Test | Assertion |
| --- | --- |
| Every `response.rs` test that called `handle_buffered` | All existing assertions unchanged. |
| `handle_buffered_with_peer_propagates_real_peer_and_skips_unspecified` | Real peer reaches the worker; unspecified peer is skipped. |
| `server::test_buffered_ingress_worker_dispatch_and_payload_limits` | Valid dispatch, `Content-Length` overflow, body overflow, gzip and zstd decoding, and decompression-bomb rejection, as today. |

## Verification

```bash
source .tmp/bench-env.sh
(cd src/rs && cargo clippy -q -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings)
(
  py_home="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
  py_site="$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
  py_lib="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')"
  export PYTHONHOME="$py_home" PYTHONPATH="$PWD/src/py:$py_site" LD_LIBRARY_PATH="$py_lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
  cd src/rs \
    && cargo test -q -p vertebra-http --features tls,compression --lib -- response:: \
    && cargo test -q -p vertebra-http --features tls,compression --test it -- server:: \
    && cargo bench -p vertebra-http --bench static_serving -- --test
)
```

No artifact is rebuilt.

## Acceptance Criteria

- Every Verification command passes.
- `handle_buffered_with_peer` is the only buffered ingress entry point.

[^http-response]: repo:src/rs/vertebra-http/src/response.rs::handle_buffered_with_peer
[^http-server]: repo:src/rs/vertebra-http/src/server.rs
[^http-static-bench]: repo:src/rs/vertebra-http/benches/static_serving.rs
