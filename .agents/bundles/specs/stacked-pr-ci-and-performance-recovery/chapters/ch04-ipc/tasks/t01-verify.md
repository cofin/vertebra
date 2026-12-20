---
title: "Rust IPC, concurrency and memory safety"
description: "Implement and verify Rust IPC, concurrency and memory safety"
status: stable
type: Task
id: "ch04:t01"
chapter_id: ch04-ipc
state: in_progress
priority: P0
worksheet_format: compact
verification_strategy: integration_acceptance
depends_on: []
files: [src/rs/vertebra-core, src/rs/vertebra-py, src/rs/vertebra-db]
---

# Rust IPC, concurrency and memory safety

- Restore compatible ARM64 ring layouts.
- Fix unsafe borrowing of mutable buffer exporters in vector and hashing operations.
- Prevent queue message loss following spill-read failures.
- Pin spilled record backing across concurrent reads, replacement and cancellation.
- Correct cross-process Arrow fallback behavior.
- Profile the SPSC hybrid wakeup regressions independently of thread creation and operating-system scheduling overhead.
- Optimize wait-word contention, unnecessary atomic operations, cache-line traffic and wakeup frequency while preserving the required memory-ordering guarantees.

Acceptance requires SPSC, MPMC, broker, queue and SHM benchmarks meet or exceed baseline. Fault injection and contention tests pass without missed wakeups, data loss or unsafe borrowing.


## Verification

Run `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --lib` and verify each acceptance condition against the approved release gates.

## Evidence and remaining checks

`b12fc4c25` · Check repeated Criterion measurements for matched SPSC, MPMC, queue, broker and SHM cases. Keep waiter measurements separate from thread startup.

## Open issues at handoff

Only one fresh Criterion reference round completes before the stop, with 80 estimates. No paired Criterion inventory is available for acceptance. Repeat the five alternating rounds, separating waiter costs from thread creation, and match all 78 historical cases by name.
