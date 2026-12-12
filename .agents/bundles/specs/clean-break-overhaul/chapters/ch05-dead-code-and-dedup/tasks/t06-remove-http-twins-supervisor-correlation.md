---
type: Task
id: "ch05:t06"
chapter_id: ch05-dead-code-and-dedup
title: "Remove test-only Supervisor and CorrelationSlab::sweep_for_worker twins"
description: "Delete test-only Supervisor::poll_workers, Supervisor::handle_worker_exit, and CorrelationSlab::sweep_for_worker, migrating unit and integration tests to production poll_workers_with_readers, handle_worker_exit_with_readers, and take_for_worker."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: characterization
depends_on:
  - "ch05:t05"
read_set:
  - "src/rs/vertebra-http/src/workers/supervisor.rs:80-125"
  - "src/rs/vertebra-http/src/workers/supervisor.rs:190-235"
  - "src/rs/vertebra-http/src/workers/supervisor.rs:335-460"
  - "src/rs/vertebra-http/src/dispatcher/correlation.rs:205-250"
  - "src/rs/vertebra-http/src/dispatcher/correlation.rs:425-458"
  - "src/rs/vertebra-http/tests/it/dispatcher.rs:300-330"
files:
  - src/rs/vertebra-http/src/workers/supervisor.rs
  - src/rs/vertebra-http/src/dispatcher/correlation.rs
tests:
  - src/rs/vertebra-http/tests/it/dispatcher.rs
estimated_loc: 85
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: http-supervisor
    resource: "repo:src/rs/vertebra-http/src/workers/supervisor.rs::Supervisor"
    title: "Worker supervisor poll_workers and handle_worker_exit twins"
  - id: http-correlation
    resource: "repo:src/rs/vertebra-http/src/dispatcher/correlation.rs::InFlightRequests"
    title: "CorrelationSlab take_for_worker vs sweep_for_worker twin"
tags:
  - rust-http
  - supervisor
  - dead-code
---

# ch05:t06 — Remove Test-Only `Supervisor` and `CorrelationSlab::sweep_for_worker` Twins

## Objective & Scope Boundary

Delete the three test-only twins `Supervisor::poll_workers`, `Supervisor::handle_worker_exit`, and `CorrelationSlab::sweep_for_worker`, migrating all unit and integration tests onto the production functions (`Supervisor::poll_workers_with_readers`, `Supervisor::handle_worker_exit_with_readers`, and `CorrelationSlab::take_for_worker`)[^http-supervisor][^http-correlation].

## Bounded Read Manifest

- `src/rs/vertebra-http/src/workers/supervisor.rs:80-125`, `190-235`, and `335-460` — `poll_workers`, `handle_worker_exit`, `*_with_readers` production implementations, and inline unit tests.
- `src/rs/vertebra-http/src/dispatcher/correlation.rs:205-250` and `425-458` — `take_for_worker`, `sweep_for_worker`, and unit test.
- `src/rs/vertebra-http/tests/it/dispatcher.rs:300-330` — Integration test calling `Supervisor::handle_worker_exit`.

## Contracts & Edge Cases

- **`src/rs/vertebra-http/src/workers/supervisor.rs`**:
  - Delete `pub async fn poll_workers` (lines 85-87) and `pub fn handle_worker_exit` (lines 195-215).
  - Convert `supervisor_reclaims_broker_leases_on_worker_exit` (`src/rs/vertebra-http/src/workers/supervisor.rs:336-337`) from a synchronous `#[test] fn` to `#[tokio::test] async fn`, and update inline unit tests (`lines 366, 397, 445`) to await `Supervisor::handle_worker_exit_with_readers(&factory, &shm, None, 0).await` and `Supervisor::poll_workers_with_readers(&factory, &shm, None).await`.
- **`src/rs/vertebra-http/src/dispatcher/correlation.rs`**:
  - Delete `pub fn sweep_for_worker` (lines 232-244), leaving production `take_for_worker` (called by `ShmDispatcher` at `src/rs/vertebra-http/src/dispatcher/shm.rs:922`) as the sole worker-reap primitive.
  - Update inline unit test `sweep_for_worker` (renamed to `take_for_worker_reclaims_only_dead_worker_entries`) to assert `take_for_worker(1)` returns the exact dead-worker reply senders, returns their entries to the free list, and leaves live worker entries untouched.
- **`src/rs/vertebra-http/tests/it/dispatcher.rs`**:
  - Migrate line 312 from `Supervisor::handle_worker_exit(&factory, &shm, 0)` to `Supervisor::handle_worker_exit_with_readers(&factory, &shm, None, 0).await`.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Worker exit & lease reclaim | `src/rs/vertebra-http/src/workers/supervisor.rs`, `src/rs/vertebra-http/tests/it/dispatcher.rs` | `poll_workers_with_readers(..., None)` and `handle_worker_exit_with_readers(..., None, 0)` reclaim broker leases and respawn cleanly. |
| Dead-worker correlation reclaim | `src/rs/vertebra-http/src/dispatcher/correlation.rs` | `take_for_worker(1)` removes only worker 1's entries, decrements `in_flight()`, and returns their oneshot reply channels. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --lib workers::supervisor::tests --locked -q
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --lib dispatcher::correlation::tests --locked -q
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --test it dispatcher --locked -q
```

## Acceptance Criteria

- [ ] `Supervisor::poll_workers`, `Supervisor::handle_worker_exit`, and `CorrelationSlab::sweep_for_worker` are deleted.
- [ ] All unit and integration tests pass via `poll_workers_with_readers`, `handle_worker_exit_with_readers`, and `take_for_worker`.
