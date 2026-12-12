---
type: Task
id: "perf-headroom:ch06:t09"
chapter_id: ch06-http-ingress
title: One Upgrade lookup per request
description: Requests arriving through hyper reuse the upgrade decision handle_with_peer_inner already made instead of looking up the Upgrade header again in needs_upgrade_interceptor; buffered HTTP/3 requests keep the header check.
status: stable
state: pending
priority: P3
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: ["perf-headroom:ch06:t08"]
read_set:
  - src/rs/vertebra-http/src/response.rs
  - src/rs/vertebra-http/tests/it/ws_mount.rs
  - src/rs/vertebra-http/tests/it/realtime.rs
files:
  - src/rs/vertebra-http/src/response.rs
tests:
  - src/rs/vertebra-http/src/response.rs
  - src/rs/vertebra-http/tests/it/ws_mount.rs
  - src/rs/vertebra-http/tests/it/realtime.rs
estimated_loc: 60
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: interceptor
    resource: repo:src/rs/vertebra-http/src/response.rs::needs_upgrade_interceptor
    title: "Second Upgrade lookup"
  - id: inner
    resource: repo:src/rs/vertebra-http/src/response.rs::handle_with_peer_inner
    title: "First Upgrade lookup and on_upgrade"
  - id: benches
    resource: repo:src/rs/vertebra-http/benches/server_throughput.rs
    title: "direct_dispatch group"
tags: [http, upgrade, performance]
---

# ch06:t09 — One Upgrade Lookup per Request

## Objective & Scope Boundary

Every HTTP/1.1 and HTTP/2 request looks up `Upgrade` twice: `handle_with_peer_inner` to decide `on_upgrade`, then `needs_upgrade_interceptor` (R6.8).[^inner][^interceptor]
For those requests, `on_upgrade.is_some()` is already the answer. Buffered requests (HTTP/3 and tests) have `on_upgrade == None` and keep the header check.

## Bounded Read Manifest

- `response.rs` — `RequestBodySource`, `handle_with_peer_inner`, `handle_buffered_with_peer`, `dispatch_request_inner`, `needs_upgrade_interceptor`, `try_intercept_upgrade`.

## Contracts & Edge Cases

- `handle_with_peer_inner` computes `on_upgrade` from `contains_key(UPGRADE) || is_h2_websocket_connect_parts(..)`. That is exactly the first two terms of `needs_upgrade_interceptor`.
- Change `needs_upgrade_interceptor` to take `upgrade_signalled: bool` in place of those two terms; it keeps the public-realtime path term.
- In `dispatch_request_inner`, before `body` is consumed, `upgrade_signalled` is `on_upgrade.is_some()` for `RequestBodySource::Incoming` and the existing two-term check for `RequestBodySource::Buffered`.
- `try_intercept_upgrade` is unchanged; it runs only on upgrade requests.
- The `426` response for `/__vertebra/ws/{topic}` without `Upgrade` is unchanged.

## Test Matrix

| Test | Assertion |
| --- | --- |
| New `buffered_upgrade_header_still_reaches_interceptor` in `response.rs` | A buffered `GET` with `Upgrade: websocket` on a public realtime or WebSocket-mount path gets the same status as today (record it before the change) |
| `tests/it/ws_mount.rs`, `tests/it/realtime.rs` | Pass unchanged; they drive real HTTP/1.1 upgrades through `handle_with_peer_inner` |

## Verification

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
(cd src/rs && cargo clippy -q -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings)
(cd src/rs && cargo test -q -p vertebra-http --features tls,http3,compression --lib -- response::tests)
(cd src/rs && cargo test -q -p vertebra-http --features tls,http3,compression --test it -- ws_mount realtime)
```

Measure `direct_dispatch/http11_concurrent_1000` inside the same environment with the chapter's interleaved Criterion protocol.[^benches] Keep only if it improves by more than its spread. The expected saving is a few nanoseconds against a socket round trip, so a revert is the likely outcome and completes the task.

## Acceptance Criteria

- The new test and the upgrade integration suites pass.
- The commit body lists before and after values and the keep decision.

[^interceptor]: repo:src/rs/vertebra-http/src/response.rs::needs_upgrade_interceptor
[^inner]: repo:src/rs/vertebra-http/src/response.rs::handle_with_peer_inner
[^benches]: repo:src/rs/vertebra-http/benches/server_throughput.rs
