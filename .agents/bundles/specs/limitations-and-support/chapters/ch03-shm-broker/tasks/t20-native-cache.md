---
type: Task
id: "t20"
chapter_id: ch03-shm-broker
title: "Evict a dialect or an exact native plan"
description: "Evict a dialect or an exact native plan for the shared-memory broker."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-core/src/broker/statement_cache.rs:214-306"
  - "src/rs/vertebra-core/src/broker/statement_cache.rs:307-373"
  - "src/rs/vertebra-core/src/broker/statement_cache.rs:478-520"
files: ["src/rs/vertebra-core/src/broker/statement_cache.rs"]
tests: ["src/rs/vertebra-core/src/broker/statement_cache.rs"]
estimated_loc: 145
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: d503bf43
sources:
  - id: seam
    resource: "repo:src/rs/vertebra-core/src/broker/statement_cache.rs::ShmStatementCache"
    title: "Evict a dialect or an exact native plan"
tags: [broker, databases]
---
# Evict a dialect or an exact native plan

## Objective & Scope Boundary

Evict a dialect or an exact native plan. Keep changes within the listed implementation and regression paths.[^seam]

## Bounded Read Manifest

- `src/rs/vertebra-core/src/broker/statement_cache.rs:214-306`
- `src/rs/vertebra-core/src/broker/statement_cache.rs:307-373`
- `src/rs/vertebra-core/src/broker/statement_cache.rs:478-520`

## Contracts & Edge Cases

Add pub fn invalidate(&self, dialect_tag: u8, raw_sql: Option<&[u8]>) -> u32. Compute the existing dialect-aware hash when SQL is present. Match only live entries for that dialect and optional hash. Acquire the writer sequence, recheck identity, clear the entry without breaking probe chains and publish with release ordering. Count removals, not misses. Preserve invalidate_all.

CRITICAL CORRECTION: `ShmStatementCache` is 4-way set-associative; advance `slot.seq` monotonically to next non-zero even value and clear `VALID_BIT = 1 << 9` in `dialect_and_clock` (NEVER reset `slot.seq = 0`, which causes seqlock ABA).

## Test Matrix

Use two handles and colliding probe positions. Expire one SQL, a whole dialect, and repeat. Assert unrelated plans remain readable and racing replacement never yields torn values.

## Verification

Run the focused checks from the repository root.

```sh
cargo test -q --manifest-path src/rs/Cargo.toml -p vertebra-core statement_cache
```

## Acceptance Criteria

- [x] Use two handles and colliding probe positions.
- [x] The listed checks pass without skipping the changed behavior.
