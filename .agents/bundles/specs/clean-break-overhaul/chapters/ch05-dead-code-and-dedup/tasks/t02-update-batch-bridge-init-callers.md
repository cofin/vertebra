---
type: Task
id: "ch05:t02"
chapter_id: ch05-dead-code-and-dedup
title: "Migrate all BatchBridge::init callers to BatchBridge::init(max_workers)"
description: "Update all production, test, and benchmark callers across vertebra-http and vertebra-py to the 1-argument BatchBridge::init(max_workers) signature introduced in ch05:t01."
worksheet_format: compact
status: stable
state: pending
priority: P0
verification_strategy: characterization
depends_on:
  - "ch05:t01"
read_set:
  - "src/rs/vertebra-http/src/main.rs:825-845"
  - "src/rs/vertebra-http/src/main.rs:985-1045"
  - "src/rs/vertebra-http/src/dispatcher/bridge.rs:530-545"
  - "src/rs/vertebra-py/src/transport.rs:130-155"
  - "src/rs/vertebra-http/benches/server_throughput.rs:175-190"
  - "src/rs/vertebra-http/tests/it/server.rs:20-40"
  - "src/rs/vertebra-http/tests/it/dispatcher.rs:10-25"
  - "src/rs/vertebra-http/tests/it/collector.rs:15-30"
  - "src/rs/vertebra-http/tests/it/streaming_body.rs:315-335"
  - "src/rs/vertebra-http/tests/it/http3_quic.rs:1165-1185"
files:
  - src/rs/vertebra-http/src/main.rs
  - src/rs/vertebra-http/src/dispatcher/bridge.rs
  - src/rs/vertebra-py/src/transport.rs
tests:
  - src/rs/vertebra-http/benches/server_throughput.rs
  - src/rs/vertebra-http/tests/it/collector.rs
  - src/rs/vertebra-http/tests/it/dispatcher.rs
  - src/rs/vertebra-http/tests/it/http3_quic.rs
  - src/rs/vertebra-http/tests/it/server.rs
  - src/rs/vertebra-http/tests/it/streaming_body.rs
estimated_loc: 55
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: http-main
    resource: "repo:src/rs/vertebra-http/src/main.rs"
    title: "Server startup BatchBridge::init call sites"
  - id: http-bridge-disp
    resource: "repo:src/rs/vertebra-http/src/dispatcher/bridge.rs"
    title: "In-process dispatcher test BatchBridge::init site"
  - id: py-transport
    resource: "repo:src/rs/vertebra-py/src/transport.rs::init_transport"
    title: "PyO3 transport initialization BatchBridge::init site"
tags:
  - rust-http
  - pyo3
  - dead-code
---

# ch05:t02 — Migrate All `BatchBridge::init` Callers to `BatchBridge::init(max_workers)`

## Objective & Scope Boundary

Update every remaining 4-argument `BatchBridge::init(arena, slab, depth, max_workers)` call across `vertebra-http` and `vertebra-py` (including integration tests and `server_throughput` benchmark) to `BatchBridge::init(max_workers)` so the entire Rust workspace compiles cleanly after `ch05:t01`[^http-main][^http-bridge-disp][^py-transport].

## Bounded Read Manifest

- `src/rs/vertebra-http/src/main.rs:825-845` and `985-1045` — Three startup `BatchBridge::init` calls.
- `src/rs/vertebra-http/src/dispatcher/bridge.rs:530-545` — Unit test `BatchBridge::init` call.
- `src/rs/vertebra-py/src/transport.rs:130-155` — `init_transport` embedded-mode `BatchBridge::init` call (remove dead local capacity constants if no longer referenced after `ch01`).
- `src/rs/vertebra-http/benches/server_throughput.rs:175-190` — Benchmark `BatchBridge::init` call.
- `src/rs/vertebra-http/tests/it/{collector,dispatcher,http3_quic,server,streaming_body}.rs` — Five integration test `BatchBridge::init` calls.

## Contracts & Edge Cases

- Replace `BatchBridge::init(256, 1_048_576, 16, config.thread_count.max(1))` in `main.rs` with `BatchBridge::init(config.thread_count.max(1))`.
- Replace `BatchBridge::init(..., 1)` in `dispatcher/bridge.rs`, `vertebra-py/src/transport.rs`, `benches/server_throughput.rs`, and all five `tests/it/*.rs` files with `BatchBridge::init(1)`.
- Remove any local variables (`arena_capacity`, `slab_capacity`, `channel_depth`) in `vertebra-py/src/transport.rs` that become unused so Clippy `-D warnings` passes cleanly.
- Verify via `rg "BatchBridge::init" src/rs/` that zero 4-argument calls remain.

## Test Matrix

| Case | Target | Assertion |
| --- | --- | --- |
| Workspace HTTP crate tests | `vertebra-http` | All unit and integration tests compile and pass against 1-arg `BatchBridge::init`. |
| PyO3 transport crate tests | `vertebra-py` | `init_transport` initializes `BatchBridge` with zero slab preallocation and passes all `vertebra-py` tests. |
| Server throughput benchmark compile | `server_throughput` | `cargo check --benches -p vertebra-http` succeeds with zero warnings. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http -p vertebra-py --features tls,http3,compression,gcp --locked -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http -p vertebra-py --all-targets --features tls,http3,compression,gcp -- -D warnings
```

## Acceptance Criteria

- [ ] Every `BatchBridge::init` call site in `src/rs/` passes only `max_workers`.
- [ ] Zero unused capacity variables remain in `vertebra-py/src/transport.rs`.
- [ ] `vertebra-http` and `vertebra-py` tests, benches, and Clippy pass with zero warnings.
