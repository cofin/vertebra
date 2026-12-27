---
type: Task
id: "native-completion-bridge:ch01:t02"
chapter_id: ch01-runtime-footprint
title: "Conditionally cache per-loop CompletionRing lookup for hooked loops"
description: "Implement a weak-ref and closed-flag lookup cache only if t03 shows lookup >= 5% CPU, populating it exclusively for loops where LoopCloseHook installed cleanly."
status: stable
worksheet_format: compact
state: deferred
deferred_by: "user"
deferred_reason: "Approved conditional task: ch01:t03 measured ensure_completion_ring lookup at 91.1 to 95.7 ns (0.4% to 0.9% of sequential await CPU, max 1.6% burst64), below the 5% threshold."
priority: P2
verification_strategy: behavior_tdd
depends_on:
  - "native-completion-bridge:ch01:t01"
read_set:
  - "src/rs/vertebra-core/src/py_async.rs::LoopCloseHook"
  - "src/rs/vertebra-core/src/py_async.rs::ensure_completion_ring"
  - "src/rs/vertebra-core/src/py_async.rs::install_loop_close_finalizer"
  - "src/rs/vertebra-py/src/asgi/finalize.rs:135-165"
files:
  - src/rs/vertebra-core/src/py_async.rs
tests:
  - src/rs/vertebra-core/src/py_async.rs
estimated_loc: 120
plan_revision: 2
plan_commit: dd06fe1
state_revision: 1
claimed_by: null
claimed_at: null
commit: 0951962c6
sources:
  - id: py-async-bridge
    resource: repo:src/rs/vertebra-core/src/py_async.rs::ensure_completion_ring
    title: "Completion ring lookup, LoopCloseHook, and finalizer path"
tags:
  - runtime
  - pyo3
  - tls
---

# Conditionally cache per-loop CompletionRing lookup for hooked loops

## Objective & Scope Boundary
Conditional task: run ONLY if `ch01:t03` shows `ensure_completion_ring` lookup is at least 5% of loop-thread CPU per await; otherwise defer.[^py-async-bridge]
Preserve Windows fallback, cancel hooks, `spawn_rust_task_with_attr_and_future`, unawaited-drop cleanup, non-weakrefable loop support, and standalone Rust tests without `_vertebra`.

## Bounded Read Manifest
- `src/rs/vertebra-core/src/py_async.rs::LoopCloseHook`
- `src/rs/vertebra-core/src/py_async.rs::ensure_completion_ring`
- `src/rs/vertebra-core/src/py_async.rs::install_loop_close_finalizer`
- `src/rs/vertebra-py/src/asgi/finalize.rs:135-165` — `try_with` + `try_borrow` TLS pattern.

## Contracts & Edge Cases
- Add `closed: AtomicBool` on `CompletionRing`.
- Set `ring.closed.store(true, Ordering::Release)` in `CompletionDrainer::unregister` AND in `install_loop_close_finalizer` for every `weak_ring.upgrade()` **outside** `if let Some(lp)` (because `weak_loop.upgrade()` is already `None` when GC fires the finalizer).
- Return `bool` from `install_loop_close_hook` indicating whether `setattr("close", hook)` actually succeeded.
- Populate the TLS cache `(pid, attr_name, Py<PyWeakref>, Weak<CompletionRing>)` **ONLY** when `install_loop_close_hook` returned `true` AND `PyWeakrefReference::new(loop_obj)` returned `Ok(...)` (never `?`, preserving non-weakrefable loops).
  - Note: `uvloop`, `rloop`, and stdlib `asyncio` accept `setattr("close", ...)`; `zuvloop` and `ReadOnlyCloseLoop` reject it (`weakref.finalize` does not run on `loop.close()` while the loop is still referenced) and stay on the existing `getattr` path so a closed loop never hits a stale cache entry.
- Access TLS strictly with `.try_with` + `.try_borrow`/`.try_borrow_mut`, and **drop any evicted `Py<PyWeakref>` after releasing the `RefMut` borrow** to avoid GC re-entrancy `BorrowMutError`.
- A cache hit requires matching `pid`, matching `attr_name`, `weakref` upgrading to `loop_bound.as_ptr()`, `Weak::upgrade()` succeeding, and `ring.closed.load(Acquire) == false`.

## Test Matrix
| Case | Input | Expected |
| --- | --- | --- |
| Close from another thread | Close hooked loop on thread B, await on thread A | `closed` flag rejects stale hit |
| Unhooked `ReadOnlyCloseLoop` / `zuvloop` | Loop rejecting `setattr("close")` | Not placed in TLS cache; `close()` never serves stale ring |
| PID mismatch | Simulated fork PID change | Asserts TLS cache miss and eviction of stale entry |
| Two loops on one thread | Alternate between loop 1 and loop 2 | Misses and evicts outside borrow without corrupting loop 1 hook |

## Verification
- `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --features pyo3 py_async`
- `(cd src/rs && cargo clippy -p vertebra-core --features pyo3 --all-targets -- -D warnings)`

## Acceptance Criteria
- [ ] Either deferred cleanly because `t03` measured lookup < 5% CPU, or implemented with all 4 test cases passing under `--features pyo3`.
- [ ] Unhooked loops (`zuvloop`, `ReadOnlyCloseLoop`) and non-weakrefable loops stay safe.
