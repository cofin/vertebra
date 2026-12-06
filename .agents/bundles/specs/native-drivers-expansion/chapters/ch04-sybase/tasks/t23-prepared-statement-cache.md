---
type: Task
id: "ch04-sybase:t23"
chapter_id: ch04-sybase
title: "Implement the bounded prepared statement cache"
description: "Create stmt_cache.rs with an LRU map from SQL text to generated dynamic statement ids that reports evicted ids for deallocation."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t05"
  - "ch04-sybase:t22"
read_set:
  - "src/rs/vertebra-db/src/py_cursor.rs:14-60"
files:
  - src/rs/vertebra-sybase/src/stmt_cache.rs
  - src/rs/vertebra-sybase/src/lib.rs
tests:
  - src/rs/vertebra-sybase/src/stmt_cache.rs
estimated_loc: 130
plan_revision: 3
plan_commit: ca4b96e4
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-05T22:30:00Z"
commit: null
sources:
  - id: db-py-cursor
    resource: src/rs/vertebra-db/src/py_cursor.rs
    title: "Shared BufferedCursorState and PlanLruCache"
tags:
  - sybase
  - rust
  - cache
---

# Implement the bounded prepared statement cache

## Objective & Scope Boundary

Track prepared dynamic statements per session. Add `mod stmt_cache;` to `lib.rs`. [^db-py-cursor]

## Bounded Read Manifest

- `src/rs/vertebra-db/src/py_cursor.rs:14-60`

## Contracts & Edge Cases

- `pub struct PreparedStmtCache { capacity: usize, next_id: u64, entries }` keyed by `Box<str>` SQL text.
- `lookup(&mut self, sql) -> Option<&str>` promotes the entry.
- `insert(&mut self, sql) -> (String, Option<String>)` returns the new id (`vtb_d1`, `vtb_d2`, ...; at most 30 ASCII bytes) and any evicted id.
- Capacity `0` caches nothing; `insert` returns the id and the caller deallocates after execution.
- `clear(&mut self) -> Vec<String>` returns every cached id.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Eviction | Capacity 2, three inserts | Evicts `vtb_d1` |
| Promotion | Insert A, B, look up A, insert C | Evicts B |
| Zero capacity | Capacity 0 | Every lookup misses |
| Id length | 10,000th insert | `vtb_d10000` |
| Clear | Two cached entries | Returns both ids |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --lib stmt_cache:: --quiet
```

## Acceptance Criteria

- [ ] Evicted and cleared ids are returned for deallocation.
- [ ] `cargo test --lib stmt_cache::` passes with all five matrix rows.

[^db-py-cursor]: `src/rs/vertebra-db/src/py_cursor.rs` — Shared BufferedCursorState and PlanLruCache.
