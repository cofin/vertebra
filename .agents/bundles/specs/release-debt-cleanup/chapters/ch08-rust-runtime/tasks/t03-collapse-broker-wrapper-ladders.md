---
type: Task
id: "ch08-rust-runtime:t03"
chapter_id: ch08-rust-runtime
title: "Collapse broker wrapper ladders and stale comments"
description: "Fold delegating constructors and openers in vertebra-core broker.rs into one function per behavior, make test-only pub items private, and delete restating comments and the Task 2.1 banner."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch08-rust-runtime:t01"
read_set:
  - "src/rs/vertebra-core/src/broker.rs::ShmLeaseTable::init_in_region"
  - "src/rs/vertebra-core/src/broker.rs::ShmLeaseTable::open_with_statements"
  - "src/rs/vertebra-core/src/broker.rs::ShmCache::required_size"
  - "src/rs/vertebra-core/src/broker.rs::ShmCache::from_region_at_offset"
  - "src/rs/vertebra-core/src/broker.rs::ShmCache::open_or_create_named"
  - src/rs/vertebra-core/tests/it/broker.rs
  - src/rs/vertebra-core/src/realtime.rs
  - src/rs/vertebra-http/src/workers/factory.rs
  - src/rs/vertebra-mssql/src/broker.rs
files:
  - src/rs/vertebra-core/src/broker.rs
  - src/rs/vertebra-core/src/realtime.rs
  - src/rs/vertebra-core/tests/it/broker.rs
  - src/rs/vertebra-py/src/broker.rs
tests:
  - src/rs/vertebra-core/tests/it/broker.rs
estimated_loc: 250
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
last_verified_at: "2026-12-06T09:25:00Z"
last_verified_commit: 57448eae
verification_evidence: "cargo clippy -D warnings pass, vertebra-core ITs 51/51 passed, 0 Ordering::/SAFETY diff"
updated_at: "2026-12-06T09:25:00Z"
commit: 57448eae
sources:
  - id: scout-rust-runtime
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md
    title: "Scout audit: Rust Runtime Crates (findings 3, 4, 10, 13)"
tags:
  - rust
  - indirection
  - vertebra-core
  - shared-memory
---

# Collapse broker wrapper ladders and stale comments

## Objective & Scope Boundary

Reduce `vertebra-core/src/broker.rs` wrapper ladders to one function per behavior and remove comments that restate code [^scout-rust-runtime]. Class: `equivalent`. The header-v1 branch in `ShmCache::validate_header_layout` belongs to `t22` (PA-23). The file split belongs to `t14`.

## Bounded Read Manifest

- Ladders: `ShmLeaseTable::open_with_statements` -> `open_with_statements_internal`; `ShmCache::from_region_at_offset` -> `from_region_at_offset_with_value_limit`; `open_or_create_named` and its `_with_*` variants; `init_in_region` callers; `required_size` variants.
- `tests/it/broker.rs` and the in-file `mod tests` for callers of the removed forms.
- vertebra-py `broker.rs` callers of the same functions.
- `vertebra-core/src/realtime.rs` (two `ShmCache::open_or_create_named` calls).
- Callers outside this task's files, read only: `vertebra-http/src/workers/factory.rs`, `vertebra-http/tests/it/{mcp_discovery_bridge,pubsub_broker}.rs`, `vertebra-core/tests/it/shm.rs`, and `vertebra-mssql/src/broker.rs` (`ch09-rust-drivers` scope). All of them call `ShmLeaseTable::required_size_with_statements` and `init_in_region_with_statements`.

## Contracts & Edge Cases

- A wrapper that only forwards with default arguments is deleted. Callers call the remaining function with explicit arguments.
- `ShmLeaseTable::required_size_with_statements` and `init_in_region_with_statements` keep their names and signatures, because `vertebra-http`, `vertebra-mssql`, and vertebra-py call them. Their short forms `ShmLeaseTable::required_size` and `init_in_region` have only test callers; delete them and point `tests/it/broker.rs` at the `_with_statements` forms with the statement capacity the short form passed.
- `ShmCache::open_or_create_named` and `open_or_create_named_with_value_limit` collapse to one function; update the two `realtime.rs` calls and the vertebra-py call to it.
- When a wrapper has more than three production callers and the default is the common case, keep the short form and delete the long form's unused variants instead. Record the choice in the commit message.
- A pub item reached only from tests becomes `pub(crate)` or `#[cfg(test)]`, or is deleted with its tests when the test only checks the wrapper.
- Delete restating `//` comments (representative sites near `ShmStatementCache` and `ShmCache` insert paths) and the `// Shared-Memory Prepared Statement Cache (Task 2.1)` banner. Keep every `SAFETY` comment and every comment that states an ordering or layout reason.
- Delete the `(Task 2.1)` banner in vertebra-py `broker.rs` statement-cache bindings.
- Do not change `const _: () = assert!(..)` lines, `Ordering::` arguments, or `#[repr(C)]` structs.
- vertebra-py edits need `make dev-ext EXT=core` and the `_vertebra` stubtest before Python tests.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Lease table open | `cargo test -p vertebra-core broker` | Existing lease, statement cache, and SHM cache tests pass unchanged in assertions. |
| Python bindings | `cargo check -p vertebra-py` and `_vertebra` stubtest | Pass. |
| Orderings untouched | `git diff -U0 -- src/rs/vertebra-core/src/broker.rs \| grep Ordering::` | No added or removed lines. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core broker --quiet
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-py -p vertebra-http -p vertebra-mssql --all-targets --quiet
```

## Acceptance Criteria

- No function in `broker.rs` only forwards to another with default arguments.
- No `Task 2.1` banner remains in either crate.
- Layout asserts, `SAFETY` comments, and orderings are byte-identical.

[^scout-rust-runtime]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md` — Scout audit: Rust Runtime Crates (findings 3, 4, 10, 13).
