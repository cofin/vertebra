---
type: Task
id: "ch05:t02"
chapter_id: ch05-dead-code-and-dedup
title: "Migrate all BatchBridge::init callers to BatchBridge::init(max_workers)"
description: "Update every production, test, and benchmark caller across vertebra-http and vertebra-py to the one-argument BatchBridge::init(max_workers) signature from ch05:t01 and delete the unused in-process capacity constants."
worksheet_format: compact
status: stable
state: completed
priority: P0
verification_strategy: characterization
depends_on:
  - "ch05:t01"
  - "ch05:t37"
read_set:
  - "src/rs/vertebra-http/src/main.rs:852-858"
  - "src/rs/vertebra-http/src/main.rs:1008-1016"
  - "src/rs/vertebra-http/src/main.rs:1048-1056"
  - "src/rs/vertebra-http/src/dispatcher/bridge.rs::lock_test_bridge"
  - "src/rs/vertebra-py/src/transport.rs::init_transport"
  - "src/rs/vertebra-py/src/transport.rs::DEFAULT_INPROCESS_SLAB_CAPACITY"
  - "src/rs/vertebra-http/benches/server_throughput.rs::setup_bridge_server"
  - "src/rs/vertebra-http/tests/it/server.rs:26-32"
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
estimated_loc: 40
plan_revision: 4
plan_commit: ea74084
state_revision: 1
claimed_by: null
claimed_at: null
commit: 512e6f1d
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

`ch05:t01` leaves `BatchBridge::init(max_workers: usize)` as the only initializer. Eleven call sites in `vertebra-http` and `vertebra-py` still pass four arguments, so both crates fail to compile until this task runs[^http-main][^http-bridge-disp][^py-transport]. This task changes each call to one argument and deletes the three capacity constants that only fed the old call.

No behavior changes: every caller keeps the worker count it passes today.

## Bounded Read Manifest

- `src/rs/vertebra-http/src/main.rs:852-858`, `1008-1016`, and `1048-1056` — three startup calls inside `run_server`.
- `src/rs/vertebra-http/src/dispatcher/bridge.rs::lock_test_bridge` — unit-test helper call (`ch04:t26` edits this file first).
- `src/rs/vertebra-py/src/transport.rs::init_transport` and `::DEFAULT_INPROCESS_SLAB_CAPACITY` — the in-process arm of `init_transport` and the three constants (`ch04:t14` and `ch04:t18` edit this file first).
- `src/rs/vertebra-http/benches/server_throughput.rs::setup_bridge_server` — benchmark call (`ch04:t24` edits this file first).
- `src/rs/vertebra-http/tests/it/server.rs:26-32` — `ensure_bridge`, the pattern the other integration tests repeat.

## Contracts & Edge Cases

Replace each call as listed. Line numbers are for HEAD `ea74084`; find each site with `rg -n "BatchBridge::init" src/rs`.

| File | Site | Call after the task |
| --- | --- | --- |
| `src/rs/vertebra-http/src/main.rs` | `run_server`, three calls (lines 855, 1013, 1053) | `BatchBridge::init(config.thread_count.max(1))` |
| `src/rs/vertebra-http/src/dispatcher/bridge.rs` | `lock_test_bridge` | `BatchBridge::init(1)` |
| `src/rs/vertebra-py/src/transport.rs` | `init_transport`, default arm | `BatchBridge::init(1)` |
| `src/rs/vertebra-http/benches/server_throughput.rs` | `setup_bridge_server` | `BatchBridge::init(1)` |
| `src/rs/vertebra-http/tests/it/collector.rs` | `ensure_bridge` | `BatchBridge::init(1)` |
| `src/rs/vertebra-http/tests/it/dispatcher.rs` | `ensure_bridge` | `BatchBridge::init(1)` |
| `src/rs/vertebra-http/tests/it/server.rs` | `ensure_bridge` | `BatchBridge::init(1)` |
| `src/rs/vertebra-http/tests/it/streaming_body.rs` | `bridge_stream_sink_routes_registered_correlations` | `BatchBridge::init(1)` |
| `src/rs/vertebra-http/tests/it/http3_quic.rs` | `test_server_webtransport_connect_guards_shm_and_bridges_embedded_sink` | `BatchBridge::init(1)` |

Additional edits:

- `src/rs/vertebra-py/src/transport.rs`: delete `DEFAULT_INPROCESS_SLAB_CAPACITY`, `DEFAULT_INPROCESS_ARENA_CAPACITY`, and `DEFAULT_INPROCESS_CHANNEL_DEPTH`. `init_transport` keeps its `match` on the `Result`, including the arm that maps `Err("bridge already initialized")` to `Ok(())`.
- Keep the surrounding `.map_err(...)` and `let _ =` handling at every site unchanged.
- `init_transport(mode="inprocess")` keeps its Python signature. `src/py/vertebra/_vertebra.pyi` does not change.

## Test Matrix

| Case | Target | Assertion |
| --- | --- | --- |
| HTTP crate tests | `vertebra-http` unit and `tests/it` | All tests compile and pass against the one-argument initializer. |
| PyO3 transport tests | `vertebra-py` | `init_transport` initializes the bridge, and a second call still returns `Ok(())`. |
| Benchmark compile | `server_throughput` | `cargo check --benches` succeeds with zero warnings. |
| Call-site sweep | `rg -n "BatchBridge::init\(" src/rs` | Every match passes exactly one argument. |

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http -p vertebra-py --features tls,http3,compression,gcp --locked -q
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-http --benches --features tls,http3,compression --locked
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http -p vertebra-py --all-targets --features tls,http3,compression,gcp --locked -- -D warnings
```

## Acceptance Criteria

- [x] Every `BatchBridge::init` call in `src/rs/` passes only the worker count.
- [x] `rg -n "DEFAULT_INPROCESS_" src/rs` prints nothing.
- [x] `vertebra-http` and `vertebra-py` tests, benches, and Clippy pass with zero warnings.
