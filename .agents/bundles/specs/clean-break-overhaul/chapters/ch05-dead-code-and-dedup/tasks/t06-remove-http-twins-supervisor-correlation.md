---
type: Task
id: "ch05:t06"
chapter_id: ch05-dead-code-and-dedup
title: "Remove test-only Supervisor and InFlightRequests::sweep_for_worker twins"
description: "Delete test-only Supervisor::poll_workers, Supervisor::handle_worker_exit, and InFlightRequests::sweep_for_worker, moving unit and integration tests onto poll_workers_with_readers, handle_worker_exit_with_readers, and take_for_worker."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch05:t05"
read_set:
  - "src/rs/vertebra-http/src/workers/supervisor.rs:80-100"
  - "src/rs/vertebra-http/src/workers/supervisor.rs:192-253"
  - "src/rs/vertebra-http/src/workers/supervisor.rs:334-372"
  - "src/rs/vertebra-http/src/workers/supervisor.rs:393-400"
  - "src/rs/vertebra-http/src/workers/supervisor.rs:441-448"
  - "src/rs/vertebra-http/src/dispatcher/correlation.rs:207-246"
  - "src/rs/vertebra-http/src/dispatcher/correlation.rs:428-447"
  - "src/rs/vertebra-http/tests/it/dispatcher.rs:275-322"
files:
  - src/rs/vertebra-http/src/workers/supervisor.rs
  - src/rs/vertebra-http/src/dispatcher/correlation.rs
tests:
  - src/rs/vertebra-http/tests/it/dispatcher.rs
estimated_loc: 70
plan_revision: 4
plan_commit: ea74084
state_revision: 1
claimed_by: null
claimed_at: null
commit: b25f8745
sources:
  - id: http-supervisor
    resource: "repo:src/rs/vertebra-http/src/workers/supervisor.rs::Supervisor"
    title: "Worker supervisor poll_workers and handle_worker_exit twins"
  - id: http-correlation
    resource: "repo:src/rs/vertebra-http/src/dispatcher/correlation.rs::InFlightRequests"
    title: "InFlightRequests take_for_worker vs sweep_for_worker twin"
tags:
  - rust-http
  - supervisor
  - dead-code
---

# ch05:t06 — Remove Test-Only `Supervisor` and `InFlightRequests::sweep_for_worker` Twins

## Objective & Scope Boundary

The server calls `Supervisor::poll_workers_with_readers`, `Supervisor::handle_worker_exit_with_readers`, and `InFlightRequests::take_for_worker` (from `src/rs/vertebra-http/src/dispatcher/shm.rs:950`). `Supervisor::poll_workers`, `Supervisor::handle_worker_exit`, and `InFlightRequests::sweep_for_worker` are called only by tests[^http-supervisor][^http-correlation]. This task deletes the three twins and moves the tests onto the production functions.

## Bounded Read Manifest

- `src/rs/vertebra-http/src/workers/supervisor.rs:80-100` — `poll_workers` and the `poll_workers_with_readers` signature.
- `src/rs/vertebra-http/src/workers/supervisor.rs:192-253` — `handle_worker_exit` and `handle_worker_exit_with_readers`.
- `src/rs/vertebra-http/src/workers/supervisor.rs:334-372`, `393-400`, and `441-448` — the three unit tests that call the twins.
- `src/rs/vertebra-http/src/dispatcher/correlation.rs:207-246` — `take_for_worker` and `sweep_for_worker`.
- `src/rs/vertebra-http/src/dispatcher/correlation.rs:428-447` — the `sweep_for_worker` unit test.
- `src/rs/vertebra-http/tests/it/dispatcher.rs:275-322` — `shm_worker_crash_sweeps_inflight_with_502_and_reclaims_rings`.

## Contracts & Edge Cases

**`src/rs/vertebra-http/src/workers/supervisor.rs`**

- Delete `pub async fn poll_workers` and `pub fn handle_worker_exit` with their doc comments. Move the doc sentence that explains the `EXIT_STARTUP_FAILURE` return value from `poll_workers` onto `poll_workers_with_readers`.
- Tests:
  - `supervisor_reclaims_broker_leases_on_worker_exit` becomes `#[tokio::test] async fn` and calls `Supervisor::handle_worker_exit_with_readers(&factory, &shm, None, 0).await`.
  - `supervisor_poll_workers_reclaims_broker_leases_on_exit` and `supervisor_treats_exit_78_as_permanent_dead_and_exit_1_as_respawn` call `Supervisor::poll_workers_with_readers(&factory, &shm, None).await`.

**`src/rs/vertebra-http/src/dispatcher/correlation.rs`**

- Delete `pub fn sweep_for_worker` with its doc comment. `take_for_worker` stays as the only dead-worker primitive.
- Rename the unit test `sweep_for_worker` to `take_for_worker_reclaims_only_dead_worker_entries`. It keeps the 15-entry setup, calls `slab.take_for_worker(1)`, and asserts the returned vector has length 5 and `slab.in_flight()` equals 10.

**`src/rs/vertebra-http/tests/it/dispatcher.rs`**

- In `shm_worker_crash_sweeps_inflight_with_502_and_reclaims_rings`, replace `Supervisor::handle_worker_exit(&factory, &shm, 0);` with `Supervisor::handle_worker_exit_with_readers(&factory, &shm, None, 0).await;`. The test is already `#[tokio::test] async fn`.

Edge cases:

- `handle_worker_exit_with_readers` covers the unregistered-lifecycle branch of the deleted twin: it marks the worker unhealthy and calls `shm.sweep_worker`.
- The 502 `Bad Gateway` reply asserted by the integration test comes from `ShmDispatcher::sweep_worker` (`src/rs/vertebra-http/src/dispatcher/shm.rs:945`), which calls `take_for_worker` and sends the reply itself.
- Delete any `use` the compiler then reports as unused. Do not add `#[allow]` attributes.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Worker exit and lease reclaim | `src/rs/vertebra-http/src/workers/supervisor.rs`, `src/rs/vertebra-http/tests/it/dispatcher.rs` | `poll_workers_with_readers(..., None)` and `handle_worker_exit_with_readers(..., None, 0)` reclaim broker leases, apply the exit-78 rule, and deliver the 502 reply. |
| Dead-worker correlation reclaim | `src/rs/vertebra-http/src/dispatcher/correlation.rs` | `take_for_worker(1)` returns five reply senders and leaves ten entries in flight. |

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --locked --lib workers::supervisor::tests -q
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --locked --lib dispatcher::correlation::tests -q
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --locked --test it dispatcher -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --all-targets --features tls,http3,compression --locked -- -D warnings
```

## Acceptance Criteria

- [ ] `rg -n "fn poll_workers\b|fn handle_worker_exit\b|sweep_for_worker" src/rs/vertebra-http` prints nothing.
- [ ] The supervisor, correlation, and dispatcher tests pass through `poll_workers_with_readers`, `handle_worker_exit_with_readers`, and `take_for_worker`.
- [ ] Clippy passes with `--locked`.
