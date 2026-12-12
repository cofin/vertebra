---
type: Task
id: "ch04:t05"
chapter_id: ch04-runtime-drivers-ingress-perf
title: "O(1) PlanLruCache and inline PID-lease fast paths"
description: "Replace O(N) VecDeque scans in vertebra-db PlanLruCache with an O(1) index-based doubly-linked arena and inline PID-lease fast checks in db/driver/_common.py."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-db/src/py_cursor.rs:15-85"
  - "src/py/vertebra/db/driver/_common.py:168-315"
  - "src/py/vertebra/db/driver/_common.py:470-492"
  - "src/py/tests/unit/db/driver/test_lease.py:1-140"
files:
  - src/rs/vertebra-db/src/py_cursor.rs
  - src/py/vertebra/db/driver/_common.py
tests:
  - src/py/tests/unit/db/driver/test_lease.py
estimated_loc: 160
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: db-py-cursor
    resource: "repo:src/rs/vertebra-db/src/py_cursor.rs::PlanLruCache"
    title: "Shared database cursor PlanLruCache"
  - id: driver-common
    resource: "repo:src/py/vertebra/db/driver/_common.py::_acquire_pid_lease"
    title: "Python database driver PID-lease helpers"
tags:
  - database
  - data-structures
  - performance
---

# ch04:t05 — O(1) `PlanLruCache` and Inline PID-Lease Fast Paths

## Objective & Scope Boundary

Replace the O(N) `VecDeque::rposition` + `VecDeque::remove` implementation of `PlanLruCache<V>` in `src/rs/vertebra-db/src/py_cursor.rs` with an O(1) index-based doubly-linked arena preserving exact public method signatures and hit semantics across all six dependent driver crates (`vertebra-db2`, `vertebra-mssql`, `vertebra-mysql`, `vertebra-oracle`, `vertebra-spanner`, `vertebra-sybase`)[^db-py-cursor]. Also inline hot fast paths inside `_acquire_pid_lease`, `_acquire_pid_lease_async`, and `_release_pid_lease` in `src/py/vertebra/db/driver/_common.py`[^driver-common].

## Bounded Read Manifest

- `src/rs/vertebra-db/src/py_cursor.rs:15-85` — `PlanLruCache<V>` struct and methods (`new`, `get`, `insert`, `clear`, `len`, `is_empty`).
- `src/py/vertebra/db/driver/_common.py:168-315` and `470-492` — `_acquire_broker_lease`, `_acquire_pid_lease_async`, `_acquire_pid_lease`, `_release_pid_lease`, and `_release_lease`.
- `src/py/tests/unit/db/driver/test_lease.py:1-140` — lease acquisition and release tests.

## Contracts & Edge Cases

- **`PlanLruCache<V>` (`src/rs/vertebra-db/src/py_cursor.rs`)**:
  - Preserve the exact live public signature and semantics:
    - `pub fn new(capacity: usize) -> Self` (clamped to `capacity.max(1)` matching live `src/rs/vertebra-db/src/py_cursor.rs:26`).
    - `pub fn get(&mut self, key: &str) -> Option<V>`
    - `pub fn insert(&mut self, key: Box<str>, value: V) -> V` (when `key` is already present, promote to MRU and return the existing cached value WITHOUT overwriting, matching live `src/rs/vertebra-db/src/py_cursor.rs:48-50`).
    - `pub fn clear(&mut self)`, `pub fn len(&self) -> usize`, `pub fn is_empty(&self) -> bool`.
  - Implement using `capacity: usize`, `index: HashMap<Box<str>, usize>`, `nodes: Vec<Option<LruNode<V>>>` (where `LruNode<V>` holds `key: Box<str>`, `value: V`, `prev: Option<usize>`, `next: Option<usize>`), `free: Vec<usize>`, `head: Option<usize>` (most recently used), and `tail: Option<usize>` (least recently used).
  - `get` looks up `idx` in `index`, calls `move_to_front(idx)` in O(1), and returns `Some(node.value.clone())`.
  - `insert` checks `if let Some(existing) = self.get(key.as_ref()) { return existing; }` first; on capacity overflow, pops `tail` in O(1), removes its key from `index`, and recycles its arena index without shifting elements.
  - Edge cases: `capacity == 0` clamps to `1` (`capacity.max(1)`); `capacity == 1` correctly maintains `head == tail` on both duplicate-key lookup and eviction; `clear()` resets `index`, `nodes`, `free`, `head`, and `tail`.
- **PID-lease helpers (`src/py/vertebra/db/driver/_common.py`)**:
  - Inline the non-broker fast return (`if self._broker is None: return None`) directly in `_acquire_pid_lease` and `_acquire_pid_lease_async` (skipping redundant wrapper frames when no broker is attached).
  - In `_release_pid_lease`, inline the native `LeaseBroker` fast path (`if self._broker_kind == _BROKER_NATIVE: with contextlib.suppress(RuntimeError, OSError): cast("LeaseBroker", broker).release(lease.slot_index, lease.generation); return`) and narrow the fallback release to `with contextlib.suppress(RuntimeError, OSError, InterfaceError): _release_lease(broker, lease)` — never use `try: ... except Exception: pass` or `# noqa` (compliant with `PY-14` and Ruff `SIM105`/`BLE001`/`S110`).
  - Keep PEP 585/604 types and zero inline `#` comments in Python.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| O(1) LRU promotion, no-overwrite hit, and eviction | `src/rs/vertebra-db/src/py_cursor.rs` | Unit tests verify MRU promotion on `get`, `insert` returning existing value without overwriting on hit, LRU eviction at capacity `1` and `3`, `capacity == 0` clamped to `1`, and `clear()` followed by reuse. |
| Workspace driver crate compile parity | `cargo check` | All six sibling crates (`vertebra-db2`, `vertebra-mssql`, `vertebra-mysql`, `vertebra-oracle`, `vertebra-spanner`, `vertebra-sybase`) compile cleanly against `PlanLruCache`. |
| Sync/async PID lease fast paths and narrowed release suppression | `src/py/tests/unit/db/driver/test_lease.py` | No-broker mode returns `None` immediately; native broker acquires and releases leases; `RuntimeError`/`OSError`/`InterfaceError` during release are suppressed cleanly without violating Ruff `SIM105`/`BLE001`/`S110`. |

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-db -p vertebra-db2 -p vertebra-mssql -p vertebra-mysql -p vertebra-oracle -p vertebra-spanner -p vertebra-sybase --locked
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db --locked -q
uv run --no-sync pytest src/py/tests/unit/db/driver/test_lease.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/driver/_common.py src/py/tests/unit/db/driver/test_lease.py
```

## Acceptance Criteria

- [ ] `PlanLruCache<V>` performs `get`, `insert`, and eviction in O(1) while preserving exact live public signatures (`get`, `insert -> V`, `capacity.max(1)`) and compiling across all six dependent driver crates.
- [ ] `_acquire_pid_lease`, `_acquire_pid_lease_async`, and `_release_pid_lease` inline fast checks with narrowed `contextlib.suppress(RuntimeError, OSError, InterfaceError)` passing Ruff (`SIM105`, `BLE001`, `S110`) without `# noqa`.
- [ ] All Rust and Python checks in `## Verification` pass.
