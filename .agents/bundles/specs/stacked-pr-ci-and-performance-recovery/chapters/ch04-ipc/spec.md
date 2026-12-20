---
title: "Rust IPC, concurrency and memory safety"
description: "Implement and verify Rust IPC, concurrency and memory safety"
status: stable
type: Spec
parent_flow: stacked-pr-ci-and-performance-recovery
chapter_id: ch04-ipc
state: in_progress
planning_status: complete
depends_on_chapters: []
current_task: "ch04:t01"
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

## Open issues at handoff

Only one fresh Criterion reference round completes before the stop, with 80 estimates. No paired Criterion inventory is available for acceptance. Repeat the five alternating rounds, separating waiter costs from thread creation, and match all 78 historical cases by name.

## Tasks

- [x] [b12fc4c] [ch04:t02](tasks/t02-implementation.md) Preserve ARM layouts and pin buffer and spill ownership
- [~] [ch04:t01](tasks/t01-verify.md) Verify chapter acceptance and resolve open findings
