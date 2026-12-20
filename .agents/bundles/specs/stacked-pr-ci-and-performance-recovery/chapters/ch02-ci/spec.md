---
title: "#626 failing CI and test infrastructure"
description: "Implement and verify #626 failing CI and test infrastructure"
status: stable
type: Spec
parent_flow: stacked-pr-ci-and-performance-recovery
chapter_id: ch02-ci
state: in_progress
planning_status: complete
depends_on_chapters: []
current_task: "ch02:t01"
---

# #626 failing CI and test infrastructure

- Fix the PostgreSQL embedded Python `SystemExit` behavior and diagnose the LLVM coverage SIGSEGV.
- Correct Oracle AQ physical queue naming and cleanup.
- Eliminate missed shutdown notifications and unbounded broker cancellation waits.
- Restore exact PostgreSQL cancellation error assertions.
- Enforce zero-skip conformance from every supported pytest invocation.
- Isolate MySQL and MSSQL shared-memory leak assertions by process.
- Ensure SQLSpec benchmarks import checkout sources with matching native binaries.
- Apply coverage requirements to combined measurements.
- Validate benchmark arguments and synchronize testing documentation.

## Open issues at handoff

At `7507c651b`, 21 checks pass. Oracle, Rust and the 3.12 and 3.14t matrix builds are active at handoff. The previous 30-minute limit stopped the LLVM rebuild before covered tests. Confirm completion under the 60-minute limit, including the original SIGSEGV reproducer and 70% coverage in each measured crate.

## Tasks

- [x] [7507c65] [ch02:t02](tasks/t02-implementation.md) Isolate conformance checks and allow the Rust coverage rebuild
- [~] [ch02:t01](tasks/t01-verify.md) Verify chapter acceptance and resolve open findings
