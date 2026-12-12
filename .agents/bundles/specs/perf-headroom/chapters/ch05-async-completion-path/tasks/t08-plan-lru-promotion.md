---
type: Task
id: "perf-headroom:ch05:t08"
chapter_id: ch05-async-completion-path
title: Constant-time LRU promotion
description: PlanLruCache keeps its API and strict LRU eviction but stores entries in a slab-indexed linked list so a hit promotes in constant time.
status: stable
state: pending
priority: P3
verification_strategy: characterization
worksheet_format: compact
depends_on: ["perf-headroom:ch05:t07"]
read_set:
  - src/rs/vertebra-db/src/py_cursor.rs
  - src/rs/vertebra-db/benches/py_cursor.rs
  - src/rs/vertebra-db2/src/runner.rs
files:
  - src/rs/vertebra-db/src/py_cursor.rs
  - src/rs/vertebra-db/benches/py_cursor.rs
tests:
  - src/rs/vertebra-db/src/py_cursor.rs
estimated_loc: 200
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: plan-lru
    resource: repo:src/rs/vertebra-db/src/py_cursor.rs::PlanLruCache
    title: "Plan LRU cache with linear promotion"
  - id: db2-runner
    resource: repo:src/rs/vertebra-db2/src/runner.rs
    title: "A caller that uses get and insert on a per-connection cache"
tags: [cache, benchmarks, cursor]
---

# ch05:t08 — Constant-Time LRU Promotion

## Objective & Scope Boundary

`PlanLruCache::get` finds a non-MRU key with `rposition` and moves it with `VecDeque::remove`, which is linear in the cache size (R5.6).[^plan-lru] Sybase, Oracle, Spanner, MySQL, MSSQL, and Db2 share it; Db2 keeps one per connection.[^db2-runner]

Replace the internals with a slab-indexed doubly linked list. The public API stays exactly: `new`, `get`, `insert`, `len`, `is_empty`, `clear`, and the `V: Clone` bound.

## Bounded Read Manifest

- `src/rs/vertebra-db/src/py_cursor.rs` — `PlanLruCache`, `DEFAULT_PLAN_CACHE_CAPACITY`, test `plan_lru_cache_mru_hit_promotion_and_eviction`.
- `src/rs/vertebra-db/benches/py_cursor.rs` from t07.
- `src/rs/vertebra-db2/src/runner.rs` — one caller's `get` then `insert` pattern.

## Contracts & Edge Cases

- Fields: `capacity`, `index: HashMap<Box<str>, usize>`, `slots: Vec<LruSlot<V>>`, `head` (least recent), `tail` (most recent), with `usize::MAX` as the empty link. `LruSlot<V>` holds `key: Box<str>`, `value: V`, `prev`, `next`. All private.
- `get`: index lookup; unlink and relink at `tail` unless already `tail`; return a clone.
- `insert`: when the key exists, behave as `get` and return the existing value, as today. Otherwise, at capacity, take the `head` slot, remove its key from `index`, and reuse the slot. Link the new slot at `tail`.
- `clear` empties `index` and `slots` and resets both links.
- Capacity is clamped to at least 1, as today.

## Test Matrix

Write the new test first and confirm it passes on the current code.

| Test | Assertion |
| --- | --- |
| `plan_lru_cache_evicts_in_strict_lru_order` (new) | Capacity 3: insert a, b, c; `get(a)`; insert d evicts b; `get(c)`; insert e evicts a; c, d, e remain; `len()` is 3 |
| `plan_lru_cache_repeat_insert_promotes_and_keeps_value` (new) | Capacity 2: insert a=1, b=2; insert a=9 returns 1; insert c evicts b; `get(a)` is 1 |
| `plan_lru_cache_capacity_one_and_clear` (new) | Capacity 0 behaves as 1; after `clear`, `is_empty()` and new inserts work |
| Existing `plan_lru_cache_mru_hit_promotion_and_eviction` | Passes unchanged |

## Verification

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR"))')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
(cd src/rs && cargo fmt --all -- --check)
(cd src/rs && cargo clippy -q -p vertebra-db --features pyo3 --all-targets -- -D warnings)
(cd src/rs && cargo test -q -p vertebra-db --features pyo3 --lib -- py_cursor)
(cd src/rs && cargo clippy -q -p vertebra-sybase -p vertebra-oracle -p vertebra-spanner -p vertebra-mysql -p vertebra-mssql -p vertebra-db2 --all-targets -- -D warnings)
(cd src/rs && cargo bench -p vertebra-db --features pyo3 --bench py_cursor -- --noplot)
```

Add three cases to `benches/py_cursor.rs` before the change, each on a capacity-512 cache filled with 60-byte SQL keys: `plan_lru_mru_hit` (same key every call), `plan_lru_rotate_64` (cycle 64 keys), `plan_lru_rotate_512` (cycle 512 keys). Record before and after medians from five alternating runs.

Keep rule: keep the change only if both rotation medians improve by more than the spread, the larger of the two sides' maximum minus minimum across the five runs, and `plan_lru_mru_hit` does not regress by more than its spread. Otherwise revert, keep the benchmark and tests, and record the result.

## Acceptance Criteria

- The four tests pass before and after.
- Every crate that uses `PlanLruCache` builds without change.
- The commit body lists five before and after medians per case.

[^plan-lru]: repo:src/rs/vertebra-db/src/py_cursor.rs::PlanLruCache
[^db2-runner]: repo:src/rs/vertebra-db2/src/runner.rs
