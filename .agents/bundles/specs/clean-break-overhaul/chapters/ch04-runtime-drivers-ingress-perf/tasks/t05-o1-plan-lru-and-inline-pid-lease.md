---
type: Task
id: "ch04:t05"
chapter_id: ch04-runtime-drivers-ingress-perf
title: "O(1) PlanLruCache and inline PID-lease fast paths"
description: "Replace PlanLruCache's O(N) VecDeque scans with an O(1) index-linked arena that keeps the public API, and give the PID-lease helpers direct no-broker and native-broker paths with narrowed exception suppression."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-db/src/py_cursor.rs::PlanLruCache"
  - "src/rs/vertebra-db/src/py_cursor.rs::plan_lru_cache_mru_hit_promotion_and_eviction"
  - "src/py/vertebra/db/driver/_common.py:1-21"
  - "src/py/vertebra/db/driver/_common.py:168-246"
  - "src/py/vertebra/db/driver/_common.py:264-308"
  - "src/py/vertebra/db/driver/_common.py:405-410"
  - "src/py/vertebra/db/driver/_common.py:471-492"
  - "src/py/tests/unit/db/driver/test_lease.py:32-133"
  - "src/py/tests/unit/db/driver/test_lease.py:215-240"
files:
  - src/rs/vertebra-db/src/py_cursor.rs
  - src/py/vertebra/db/driver/_common.py
tests:
  - src/rs/vertebra-db/src/py_cursor.rs
  - src/py/tests/unit/db/driver/test_lease.py
estimated_loc: 170
plan_revision: 4
plan_commit: ea74084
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

`PlanLruCache<V>` in `src/rs/vertebra-db/src/py_cursor.rs` promotes a hit with `VecDeque::rposition` plus `VecDeque::remove`, which is O(N) in the cache size[^db-py-cursor]. This task replaces the storage with an index-linked arena so `get`, `insert`, and eviction are O(1), with no change to the public API used by `vertebra-db2`, `vertebra-mssql`, `vertebra-mysql`, `vertebra-oracle`, `vertebra-spanner`, and `vertebra-sybase`.

`_acquire_pid_lease`, `_acquire_pid_lease_async`, and `_release_pid_lease` in `src/py/vertebra/db/driver/_common.py` each delegate through an extra call and `_release_pid_lease` suppresses every `Exception`[^driver-common]. This task gives them a direct no-broker return, a direct native-broker release, and a narrowed suppression.

Out of scope: `BufferedCursorState` and the rest of `py_cursor.rs`; `_acquire_broker_lease` and `_acquire_broker_lease_async` bodies.

## Bounded Read Manifest

- `src/rs/vertebra-db/src/py_cursor.rs::PlanLruCache` — struct fields (`capacity`, `entries`, `order`) and `new`, `get`, `insert`, `len`, `is_empty`, `clear`.
- `src/rs/vertebra-db/src/py_cursor.rs::plan_lru_cache_mru_hit_promotion_and_eviction` — the existing unit test in `mod tests`.
- `src/py/vertebra/db/driver/_common.py:1-21` — imports (`contextlib`, `cast`, `InterfaceError`, `LeaseBroker`).
- `src/py/vertebra/db/driver/_common.py:168-246` — `_acquire_broker_lease` and `_acquire_broker_lease_async` (both start with `if broker is None: return None`).
- `src/py/vertebra/db/driver/_common.py:264-308` — `_acquire_pid_lease_async`, `_attach_checkout_lease`, `_acquire_pid_lease`, `_lease_timeout_ms`, `_lease_timeout_error`, `_release_pid_lease` (`contextlib.suppress(Exception)` at line 307).
- `src/py/vertebra/db/driver/_common.py:405-410` — `_BROKER_NONE` through `_BROKER_ASYNC_SOURCE`.
- `src/py/vertebra/db/driver/_common.py:471-492` — `_release_lease` and `_lease_releaser`.
- `src/py/tests/unit/db/driver/test_lease.py:32-133` — `_LeaseTestConfig`, `_LeaseTestDriver`, `_SelfReleasingLease`, `_RecordingLeaseSource`, and `test_driver_releases_broker_lease_for_each_broker_shape`.
- `src/py/tests/unit/db/driver/test_lease.py:215-240` — `test_acquire_broker_lease_supports_native_transport_and_custom_source`.

## Contracts & Edge Cases

- **`PlanLruCache<V>` (`py_cursor.rs`)**
  - Public API is unchanged: `pub fn new(capacity: usize) -> Self` (clamped with `capacity.max(1)`), `pub fn get(&mut self, key: &str) -> Option<V>`, `pub fn insert(&mut self, key: Box<str>, value: V) -> V`, `pub fn len(&self) -> usize`, `pub fn is_empty(&self) -> bool`, `pub fn clear(&mut self)`, all under `impl<V: Clone>`.
  - Fields: `capacity: usize`, `index: HashMap<Box<str>, usize>`, `nodes: Vec<Option<LruNode<V>>>`, `free: Vec<usize>`, `head: Option<usize>` (most recently used), `tail: Option<usize>` (least recently used).
  - Private `struct LruNode<V> { key: Box<str>, value: V, prev: Option<usize>, next: Option<usize> }`.
  - Private helpers: `fn detach(&mut self, idx: usize)` (unlink a node and repair `head`/`tail`), `fn push_front(&mut self, idx: usize)`.
  - `get`: look up `idx` in `index`; when `self.head != Some(idx)`, `detach(idx)` then `push_front(idx)`; return a clone of the value.
  - `insert`: return the existing value from `self.get(&key)` on a hit without overwriting it. On a miss, while `self.index.len() >= self.capacity`, take `tail`, `detach` it, remove its key from `index`, set its slot to `None`, and push the slot index onto `free`. Then take a slot from `free` (or push a new one), store the node, insert `key.clone()` into `index`, `push_front`, and return `value`.
  - `clear`: clear `index`, `nodes`, and `free`, and set `head` and `tail` to `None`.
  - Remove the `VecDeque` import when nothing else in the file uses it.
  - Edge cases: `capacity == 0` behaves as `1`; at capacity `1` a second distinct key evicts the first and `head == tail`; a hit on the current head changes nothing.
- **PID-lease helpers (`_common.py`)**
  - `_acquire_pid_lease` body becomes:

    ```python
    if self._broker is None:
        return None
    return self._acquire_broker_lease()
    ```

  - `_acquire_pid_lease_async` body becomes:

    ```python
    if self._broker is None:
        return None
    return await self._acquire_broker_lease_async()
    ```

  - `_release_pid_lease` body becomes:

    ```python
    broker = self._broker
    if lease is None or broker is None:
        return
    if self._broker_kind == _BROKER_NATIVE:
        with contextlib.suppress(RuntimeError, OSError):
            cast("LeaseBroker", broker).release(lease.slot_index, lease.generation)
        return
    with contextlib.suppress(RuntimeError, OSError, InterfaceError):
        _release_lease(broker, lease)
    ```

  - Docstrings stay Google-style; no inline `#` comments and no `# noqa`.
  - Edge case: a lease whose release raises an exception outside `RuntimeError`, `OSError`, and `InterfaceError` (for example `ValueError`) now propagates from `_release_pid_lease`.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Promotion and eviction order | `src/rs/vertebra-db/src/py_cursor.rs` (`mod tests`), extend `plan_lru_cache_mru_hit_promotion_and_eviction` | Capacity 3: insert `a`, `b`, `c`; `get("a")`; insert `d` evicts `b`; `get("b")` is `None`; `a`, `c`, `d` remain; `len() == 3`. |
| No overwrite on hit | `py_cursor.rs`, `plan_lru_cache_insert_returns_existing_value` | `insert("k", 1)` then `insert("k", 2)` returns `1` and `get("k") == Some(1)`. |
| Capacity clamp and capacity 1 | `py_cursor.rs`, `plan_lru_cache_capacity_zero_and_one` | `new(0)` holds one entry; at capacity 1 inserting `b` after `a` evicts `a`; a hit on the only entry returns it. |
| Slot reuse and clear | `py_cursor.rs`, `plan_lru_cache_reuses_slots_and_clears` | 1,000 distinct inserts into capacity 4 keep `len() == 4`; after `clear()`, `is_empty()` holds and new inserts work. |
| Driver crate compile parity | `cargo check` | `vertebra-db2`, `vertebra-mssql`, `vertebra-mysql`, `vertebra-oracle`, `vertebra-spanner`, `vertebra-sybase` compile unchanged. |
| No-broker fast return | `src/py/tests/unit/db/driver/test_lease.py`, `test_pid_lease_helpers_return_none_without_a_broker` | `_LeaseTestDriver(_LeaseTestConfig())._acquire_pid_lease()` is `None`, the awaited `_acquire_pid_lease_async()` is `None`, and `_release_pid_lease(None)` returns `None`. |
| Native release | `test_lease.py`, `test_release_pid_lease_releases_native_broker_slot` | With `LeaseBroker(pool_size=1, max_overflow=0)`: acquire through `_acquire_pid_lease`, `_release_pid_lease(lease)`, `stats().active_leases == 0`; a second `_release_pid_lease(lease)` of the same lease raises nothing. |
| Narrowed suppression | `test_lease.py`, `test_release_pid_lease_suppression_is_narrow`, `@pytest.mark.parametrize(("exc_type", "propagates"), [(RuntimeError, False), (OSError, False), (InterfaceError, False), (ValueError, True)])` | A `_RecordingLeaseSource` lease whose `release()` raises `exc_type` propagates only when `propagates` is true. |

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-db -p vertebra-db2 -p vertebra-mssql -p vertebra-mysql -p vertebra-oracle -p vertebra-spanner -p vertebra-sybase --locked
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db --locked -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-db --all-targets --locked -- -D warnings
uv run --no-sync pytest src/py/tests/unit/db/driver/test_lease.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/driver/_common.py src/py/tests/unit/db/driver/test_lease.py
uv run --no-sync mypy src/py/vertebra/db/driver/_common.py
```

## Acceptance Criteria

- [ ] `PlanLruCache<V>` runs `get`, `insert`, and eviction without scanning, keeps its public signatures and no-overwrite hit semantics, and the six dependent driver crates compile unchanged.
- [ ] `_acquire_pid_lease` and `_acquire_pid_lease_async` return `None` directly without a broker, and `_release_pid_lease` releases a native lease directly and suppresses only `RuntimeError`, `OSError`, and `InterfaceError`.
- [ ] Every command under `## Verification` passes.
