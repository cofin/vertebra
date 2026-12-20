---
type: Task
id: "ch01:t03"
chapter_id: ch01-baseline-and-p0-safety
title: "Fix HTTP backpressure cancel safety and vertebra-bundler SSRPool and frozen pyclasses"
description: "Add an RAII Drop guard in Backpressure::try_acquire, detach GIL and enforce full cache-key equality with bounded order pruning in SSRPool, and freeze 12 vertebra-bundler pyclasses."
status: stable
state: completed
priority: P0
verification_strategy: regression_tdd
worksheet_format: compact
depends_on:
  - "ch01:t01"
read_set:
  - src/rs/vertebra-http/src/backpressure.rs
  - src/rs/vertebra-bundler/src/ssr.rs
  - src/rs/vertebra-bundler/src/bundler.rs
  - src/rs/vertebra-bundler/src/config.rs
  - src/rs/vertebra-bundler/src/declarations.rs
  - src/rs/vertebra-bundler/src/hmr.rs
  - src/rs/vertebra-bundler/src/npm.rs
  - src/rs/vertebra-bundler/src/test_runner.rs
  - src/py/vertebra/build/_native.pyi
files:
  - src/rs/vertebra-http/src/backpressure.rs
  - src/rs/vertebra-bundler/src/ssr.rs
  - src/rs/vertebra-bundler/src/bundler.rs
  - src/rs/vertebra-bundler/src/config.rs
  - src/rs/vertebra-bundler/src/declarations.rs
  - src/rs/vertebra-bundler/src/hmr.rs
  - src/rs/vertebra-bundler/src/npm.rs
  - src/rs/vertebra-bundler/src/test_runner.rs
tests:
  - src/py/tests/unit/testing/test_ingress_admission.py
  - src/py/tests/unit/build/test_orchestrator.py
  - src/py/tests/unit/framework/test_ssr.py
estimated_loc: 280
plan_revision: 3
plan_commit: f9db7db3
commit: 1310a8a5
last_verified_at: "2026-12-20T01:31:30Z"
last_verified_commit: 1310a8a5
verification_evidence: "clippy http/bundler clean, cargo test http 291 + bundler 85 passed, stubtest vertebra.build._native clean, ruff clean"
claimed_by: null
claimed_at: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch01-spec
    resource: ../spec.md
    title: "Chapter 01 specification"
  - id: rs-http-bp
    resource: repo:src/rs/vertebra-http/src/backpressure.rs
    title: "Backpressure::try_acquire cancel-safety queue_depth leak"
  - id: rs-bundler-ssr
    resource: repo:src/rs/vertebra-bundler/src/ssr.rs::SSRPool
    title: "SSRPool GIL-held I/O and hash-only BoundedRenderCache"
  - id: rs-bundler-main
    resource: repo:src/rs/vertebra-bundler/src/bundler.rs::Bundler
    title: "Non-frozen Bundler pyclass with &mut self dev methods"
  - id: bundler-pyi
    resource: repo:src/py/vertebra/build/_native.pyi
    title: "Bundler extension stub contract for mutable DTO configs"
tags:
  - rust
  - http
  - bundler
  - ssr
  - freethreaded
  - safety
---

# Fix HTTP backpressure cancel safety and vertebra-bundler SSRPool and frozen pyclasses

## Objective & Scope Boundary

Fix the HTTP admission backpressure cancellation wedge in `vertebra-http` and harden `vertebra-bundler` `SSRPool` GIL discipline, render cache isolation, and free-threaded pyclass freezing[^ch01-spec]. Do not alter Oxc linker or resolver performance paths (reserved for `ch03`). Keep public mutable attributes on config DTOs intact so `build/_native.pyi` and callers remain backward compatible[^bundler-pyi].

## Bounded Read Manifest

- `src/rs/vertebra-http/src/backpressure.rs` — `Backpressure::try_acquire` queue-depth accounting around `tokio::time::timeout`[^rs-http-bp].
- `src/rs/vertebra-bundler/src/ssr.rs` — `BoundedRenderCache` key/order handling and `SSRPool` `#[pymethods]` GIL detachment[^rs-bundler-ssr].
- `src/rs/vertebra-bundler/src/bundler.rs` — `Bundler` dev-mode fields (`watcher`, `rx`, `hmr_port`, `is_dev_mode`) and `&mut self` methods[^rs-bundler-main].
- `src/rs/vertebra-bundler/src/{config,declarations,hmr,npm,test_runner}.rs`, `src/py/vertebra/build/_native.pyi` — Read-only vs `#[pyo3(get, set)]` pyclass audit[^bundler-pyi].

## Contracts & Edge Cases

1. **Backpressure cancel-safety `Drop` guard (`src/rs/vertebra-http/src/backpressure.rs::Backpressure::try_acquire`)**:
   - Define a private `QueueDepthGuard<'a>(&'a AtomicUsize)` whose `Drop` executes `self.0.fetch_sub(1, Ordering::AcqRel)`.
   - Construct `_depth_guard` immediately after `queue_depth.fetch_add(1, Ordering::SeqCst)` succeeds and passes the `depth < max_queue_depth` check.
   - Dropping the `try_acquire()` future mid-wait (client disconnect, `tokio::select!`, or timeout) deterministically decrements `queue_depth` exactly once; remove the manual post-await `fetch_sub`[^rs-http-bp].
2. **`SSRPool` GIL detachment & cache hardening (`ssr.rs`)**:
   - Detach the GIL (`py.detach(...)`) in `SSRPool::py_new`, `SSRPool::py_invalidate`, and `SSRPool::py_shutdown` (`py_render` already detaches) so file I/O and QuickJS teardown never block Python threads[^rs-bundler-ssr].
   - Replace `u64`-only keys in `BoundedRenderCache` with full equality keys (`RenderCacheKey { component: Arc<str>, page_json: Arc<str> }` or `(u64, Arc<str>, Arc<str>)` using `HashMap<RenderCacheKey, CachedRender>`) so 64-bit hash collisions cannot serve another page's HTML.
   - Prune `BoundedRenderCache.order` whenever entries expire in `get()`, overwrite an existing key in `insert()`, or are removed in `retain()`, keeping `order.len() <= capacity` (never unbounded growth under churn).
3. **Freeze 12 `vertebra-bundler` pyclasses (preserving 4 mutable config DTOs)**:
   - Wrap `Bundler`'s `watcher`, `rx`, `hmr_port`, and `is_dev_mode` in `Mutex<BundlerDevState>`, update `start_dev`, `stop_dev`, `poll_events`, and `__exit__` to take `&self`, and mark `#[pyclass(name = "Bundler", frozen, immutable_type)]`[^rs-bundler-main].
   - Mark all 11 read-only / interior-mutable pyclasses `frozen`: `BundleResult`, `BundleOutput` (`config.rs`), `TypeDeclarationGenerator` (`declarations.rs`), `SourceWatcherHandle` (`hmr.rs`), `NpmResolvedPackage`, `NpmInstallResult` (`npm.rs`), `SSRResult`, `SSRPool` (`ssr.rs`), `JsTestCaseResult`, `JsTestFileResult`, and `JsTestReport` (`test_runner.rs`).
   - Keep `BundleEntrySpec`, `BundleConfig`, `BundleDevConfig`, and `NpmInstallConfig` non-frozen because they expose public `#[pyo3(get, set)]` setters verified by `build/_native.pyi` `stubtest`[^bundler-pyi].

## Test Matrix

| Defect / Area | Test Location | Assertion |
|---|---|---|
| Backpressure future cancellation | `backpressure.rs` unit test + `test_ingress_admission.py` | Drop `max_queue_depth * 2` queued `try_acquire()` futures mid-wait; subsequent `try_acquire()` succeeds and `queue_depth` returns to `0`. |
| `SSRPool` full key equality & `order` bound | `ssr.rs` unit tests + `test_ssr.py` | Distinct `(component, page_json)` inputs never collide; repeated overwrite/expiry cycles keep `cache.order.len() <= capacity`; concurrent Python threads calling `render`/`invalidate` do not block the GIL. |
| Frozen `Bundler` & 11 bundler classes | `test_orchestrator.py` | Concurrent threads calling `Bundler.build()`, `transform_file()`, `start_dev()`/`stop_dev()`, and `SSRPool.render()` raise zero `BorrowMutError`; mutable config setters still work. |

## Verification

```bash
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http -p vertebra-bundler --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http -p vertebra-bundler --lib -- --quiet
make dev-ext EXT=bundler
uv run --no-sync pytest src/py/tests/unit/testing/test_ingress_admission.py src/py/tests/unit/build/test_orchestrator.py src/py/tests/unit/framework/test_ssr.py -q --tb=short
```

## Acceptance Criteria

- [ ] Cancelling `Backpressure::try_acquire()` mid-queue never leaks `queue_depth` or wedges admission in HTTP 503.
- [ ] `SSRPool::{py_new, py_invalidate, py_shutdown}` detach the GIL, `BoundedRenderCache` checks full key equality, and `order` stays bounded to `capacity`.
- [ ] All 12 read-only/interior-mutable `vertebra-bundler` pyclasses declare `frozen`, while the 4 mutable config DTOs pass `vertebra.build._native` `stubtest`.

[^ch01-spec]: `../spec.md`
[^rs-http-bp]: `src/rs/vertebra-http/src/backpressure.rs`
[^rs-bundler-ssr]: `src/rs/vertebra-bundler/src/ssr.rs::SSRPool`
[^rs-bundler-main]: `src/rs/vertebra-bundler/src/bundler.rs::Bundler`
[^bundler-pyi]: `src/py/vertebra/build/_native.pyi`
