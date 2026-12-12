---
type: Task
id: "perf-headroom:ch06:t11"
chapter_id: ch06-http-ingress
title: One eventfd read per reader wake on Linux
description: On Linux the shared-memory reader reads its eventfd once per wake and clears readiness after a full 8-byte read, saving the read that always fails with EAGAIN; other Unix systems keep draining the pipe.
status: stable
state: pending
priority: P3
verification_strategy: regression_tdd
worksheet_format: compact
depends_on: ["perf-headroom:ch06:t10"]
read_set:
  - src/rs/vertebra-http/src/dispatcher/shm_reader.rs
  - src/rs/vertebra-core/src/notify.rs
  - src/rs/vertebra-http/tests/it/dispatcher.rs
files:
  - src/rs/vertebra-http/src/dispatcher/shm_reader.rs
  - src/rs/vertebra-http/tests/it/dispatcher.rs
tests:
  - src/rs/vertebra-http/tests/it/dispatcher.rs
estimated_loc: 110
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: reader
    resource: repo:src/rs/vertebra-http/src/dispatcher/shm_reader.rs::run_worker_reader_async
    title: "Notifier read loop"
  - id: notifier
    resource: repo:src/rs/vertebra-core/src/notify.rs::Notifier
    title: "eventfd on Linux, pipe on other Unix"
  - id: registry
    resource: repo:src/rs/vertebra-http/src/dispatcher/shm_reader.rs::ResponseReaderRegistry
    title: "Production reader spawn"
tags: [ipc, shm, syscalls, performance]
---

# ch06:t11 — One eventfd Read per Reader Wake on Linux

## Objective & Scope Boundary

After each wake, `run_worker_reader_async` reads the notifier until `EAGAIN` (R6.8).[^reader]
On Linux the notifier is an eventfd created without `EFD_SEMAPHORE`, so the first 8-byte read empties it and the second read always fails.[^notifier]
Read once on Linux. Keep the loop on other Unix systems, where the notifier is a pipe that can hold several bytes.

## Bounded Read Manifest

- `shm_reader.rs::run_worker_reader_async` — the `async_fd.readable()` arm and its `guard.try_io` closure.
- `vertebra-core/src/notify.rs::Notifier::new` — `eventfd(0, EFD_NONBLOCK)` on Linux, a non-blocking pipe elsewhere.
- `tokio` 1.54.1 fact, already verified: `AsyncFdReadyGuard::clear_ready` clears only readiness observed when the guard was created. An edge that arrives later keeps the descriptor ready.

## Contracts & Edge Cases

- Under `#[cfg(target_os = "linux")]`: call `libc::read` once for 8 bytes.
  - On 8 bytes read, call `guard.clear_ready()`.
  - On `EAGAIN`, clear readiness as `try_io` does today.
  - On any other error or a short read, fall back to today's loop.
- Under other Unix targets, the `try_io` loop is unchanged.
- A worker write between the read and `clear_ready` produces a new edge and a new readiness tick, so the reader wakes again; no wake is lost.
- An extra wake is harmless: the loop drains the rings before it sleeps again.
- The `SAFETY` comment on the `libc::read` call stays accurate for the single read.

## Test Matrix

| Test | Assertion |
| --- | --- |
| New `shm_reader_delivers_every_response_across_many_sleep_wake_cycles` in `tests/it/dispatcher.rs` | Spawn the reader with `ResponseReaderRegistry::spawn_all`.[^registry] For 2,000 rounds, dispatch one request, write its response the way `shm_reader_stops_and_joins_before_reclaim_and_drains_after_respawn` does, signal `response_notifier`, and await the reply with a 1-second timeout. Every round completes. |
| `shm_reader_and_sweeper_exit_on_cancellation`, `shm_reader_stops_and_joins_before_reclaim_and_drains_after_respawn`, `test_shm_complete_many_unblocks_multiple_waiters` | Pass unchanged |

Write the new test first; it passes on today's loop.

## Verification

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
(cd src/rs && cargo clippy -q -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings)
(cd src/rs && cargo test -q -p vertebra-http --features tls,http3,compression --test it -- dispatcher)
(cd src/rs && cargo test -q -p vertebra-http --features tls,http3,compression --lib -- dispatcher::)
```

Measure end to end with the chapter's bracketed protocol, rebuilding the server binary for each side:

```bash
VERTEBRA_SERVER_BINARY="$SIDE/vertebra-server" TARGETS=vtb-shm-native-1w,vtb-shm-native-4w \
  SCENARIOS=hello,json make bench-run
```

Keep the change if `hello` on either target improves by more than its spread and nothing regresses beyond its spread. Otherwise revert and keep the new test.

## Acceptance Criteria

- The new test passes 2,000 rounds before and after the change.
- The commit body lists before and after values per target and scenario and the keep decision.

[^reader]: repo:src/rs/vertebra-http/src/dispatcher/shm_reader.rs::run_worker_reader_async
[^notifier]: repo:src/rs/vertebra-core/src/notify.rs::Notifier
[^registry]: repo:src/rs/vertebra-http/src/dispatcher/shm_reader.rs::ResponseReaderRegistry
