---
type: Task
id: "perf-headroom:ch12:t03"
chapter_id: ch12-free-threaded-contention
title: Per-batch cached app reference
description: A Request yielded from a bound RequestBatch holds the batch instead of a fresh reference to the shared application object, kept only if the free-threaded A/B run passes the chapter's decision rule.
status: stable
state: pending
priority: P2
verification_strategy: characterization
worksheet_format: full
depends_on: ["perf-headroom:ch12:t02"]
read_set:
  - src/rs/vertebra-py/src/request.rs
  - src/py/vertebra/server/worker.py
  - src/py/tests/unit/ffi/test_request_url_for.py
  - .agents/bundles/specs/perf-headroom/chapters/ch12-free-threaded-contention/spec.md
files:
  - src/rs/vertebra-py/src/request.rs
  - .agents/bundles/specs/perf-headroom/research/free-threaded-contention.md
tests:
  - src/rs/vertebra-py/src/request.rs
  - src/py/tests/unit/ffi/test_request_url_for.py
estimated_loc: 140
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: request
    resource: repo:src/rs/vertebra-py/src/request.rs::Request
    title: "Request, its app slot, the app getter, url_for, and __traverse__"
  - id: request-batch
    resource: repo:src/rs/vertebra-py/src/request.rs::RequestBatch
    title: "RequestBatch __getitem__, __iter__, _bind_app, __traverse__, __clear__"
  - id: batch-iter
    resource: repo:src/rs/vertebra-py/src/request.rs::RequestBatchIterator
    title: "Iterator that clones the application per request"
  - id: worker
    resource: repo:src/py/vertebra/server/worker.py::Worker
    title: "_process_batch binds the application once per batch"
  - id: url-for-tests
    resource: repo:src/py/tests/unit/ffi/test_request_url_for.py
    title: "Python url_for and binding tests"
  - id: chapter
    resource: repo:.agents/bundles/specs/perf-headroom/chapters/ch12-free-threaded-contention/spec.md
    title: "Environments, A/B protocol, and decision rule"
tags: [free-threading, pyo3, request, gc]
---

# ch12:t03 — Per-Batch Cached App Reference

## Objective & Scope Boundary

The per-batch cached app reference of R12.2. Today `RequestBatch.__getitem__`, `RequestBatch.__iter__`, and `RequestBatchIterator.__next__` call `clone_ref` on the bound application for every request.[^request-batch][^batch-iter] `Worker._process_batch` binds the application once per batch, and the application object is owned by the main thread.[^worker] On a free-threaded build, each clone and each release is an atomic update on one cache line that every worker thread writes.

After this task, a request from a bound batch holds a reference to the batch, which the worker thread created and owns. The application is reached through the batch only in `url_for`.

In scope: `request.rs`. Out of scope: `Worker`, `Request.state`, headers, and any other Python file.

Order of work:

1. Annotation rule: `test_request_url_for.py` already has no `from __future__ import annotations`. Confirm with `! rg -n '^from __future__' src/py/tests/unit/ffi/test_request_url_for.py`, then run that file's Mypy and pytest lines from Verification.
2. Write the new Rust test and run it on the unchanged code under E-GIL and E-FT.
3. Before build: run the rebuild set (both B-GIL lines and both B-FT lines) and snapshot `before`.
4. Apply the change, rerun every Verification line, run the rebuild set, and snapshot `after`.
5. Run the A/B and apply the Decision Rule.
6. If the rule fails, restore `request.rs` to the parent commit's code plus the new test, and install the `before` side.
7. Write the note section and `## Notes & Discoveries`, then commit.

## Bounded Read Manifest

- `src/rs/vertebra-py/src/request.rs` — `ensure_gc_tracked`, `Request` (fields, `into_bound_with_app`, `from_parts`, the `app` getter, `_bind_app`, `url_for`, `__traverse__`), `RequestBatch` (`new`, `__getitem__`, `__iter__`, `_bind_app`, `__traverse__`, `__clear__`), `RequestBatchIterator`, and the test `request_batch_bind_app_propagates_to_getitem_and_iter_and_collects_cycles`.
- `src/py/vertebra/server/worker.py` — `Worker._process_batch`, the `batch._bind_app(self._app_obj)` call.
- `src/py/tests/unit/ffi/test_request_url_for.py` — existing `Request.app`, binding, and cycle tests.[^url-for-tests]
- Chapter spec — `Environments`, `Embedded-Interpreter Exports`, `Quiet-Host Rule`, `A/B Protocol`, `Decision Rule`, and `Outcome Recording`.[^chapter]

## Symbol & Signature Contracts

Private to `request.rs`:

```rust
enum AppBinding {
    Direct(Py<PyAny>),
    Batch(Py<RequestBatch>),
}
```

- `Request.app` becomes `OnceLock<AppBinding>`.[^request]
- `Request::into_bound_with_app(py, batch, index, binding: Option<AppBinding>)` sets the slot and calls `ensure_gc_tracked` when a binding is present, as today.
- `Request.from_parts(..., app=...)` passes `app.map(AppBinding::Direct)`. `Request._bind_app(app)` sets `AppBinding::Direct(app)` only when the slot is empty.
- `Request.url_for` resolves `Direct(app)` to `app`, and `Batch(batch)` to `batch.bind(py).borrow().app.get()` cloned before the borrow ends. An empty batch slot raises the same `RuntimeError("Request is not bound to a Vertebra application")`.
- The `Request.app` getter resolves the binding the same way and returns `None` where `url_for` raises. It is the one Python-visible reader besides `url_for`: `_rebuild_request` in `_builtin.py` and the Litestar MCP plugin read it, so a request from a bound batch returns the batch's application object itself (`req.app is app`).
- `Request.__traverse__` visits `state`, then the `Direct` application or the `Batch` handle. `Request` still has no `__clear__`; its doc comment names the batch edge.
- `RequestBatch.__getitem__(slf: &Bound<'py, Self>, index: usize)` and `RequestBatch.__iter__(slf: &Bound<'py, Self>)` take the bound receiver. A binding of `AppBinding::Batch(slf.clone().unbind())` is created only when the batch's own `app` is set at that moment.
- `RequestBatchIterator` replaces `app: Option<Py<PyAny>>` with `batch: Option<Py<RequestBatch>>`, set only when the batch was bound at `__iter__`. `__next__` passes `AppBinding::Batch(batch.clone_ref(py))`. `__traverse__` visits `batch`; `__clear__` sets it to `None`.
- `RequestBatch` keeps its `app: OnceLock<Py<PyAny>>`, `_bind_app`, `__traverse__`, and `__clear__` unchanged.
- No Python-visible signature changes, so `src/py/vertebra/_vertebra.pyi`, which already declares `app` as a `Vertebra | None` property, stays unchanged.

## Edge Cases & Error Semantics

| Case | Behaviour today and after |
| --- | --- |
| Request taken from a batch before `_bind_app` | Unbound; `url_for` raises `RuntimeError`; a later batch bind does not reach it |
| Iterator created before `_bind_app` | Every request it yields is unbound |
| Request outlives every Python name for its batch | `url_for` still resolves; the request keeps the batch alive |
| `_bind_app` called twice on a batch | First application wins |
| `Request._bind_app` on a request from a bound batch | Ignored; the batch's application wins |
| `batch[0] is batch[0]` | `False`; each access builds a new `Request` |
| Cycle: application refers to batch, iterator, and requests, and `request.state` refers to the application | Collected by `gc.collect()` |
| `gc.is_tracked(batch[0])` on a bound batch | `True` on GIL builds with a freelist-recycled instance |

## Public-Seam Test Blueprint

Write these first, run them on the unchanged code, and keep them whether or not the change stays.

In the `request.rs` test module, a new test `request_batch_binding_follows_bind_time_and_outlives_the_batch_name` builds batches with `RequestBatch::new` and runs a Python script, as the existing cycle test does:

| Step | Assertion |
| --- | --- |
| `early = batch[0]; it = iter(batch); batch._bind_app(app)` | `early.url_for("x")` and `next(it).url_for("x")` raise `RuntimeError` matching `not bound`, and `early.app is None` |
| `req = bound[0]` | `req.app is app` |
| `req = bound[0]; req._bind_app(other)` | `req.url_for("health") == "/v1/health"` |
| `req = bound[0]; del bound; gc.collect()` | `req.url_for("health") == "/v1/health"` and `req.app is app` |
| `bound[0] is bound[0]` | `False` |
| `gc.is_tracked(bound[0])` after warming the freelist with 16 requests | `True` |

The existing test `request_batch_bind_app_propagates_to_getitem_and_iter_and_collects_cycles` and every test in `test_request_url_for.py` pass unchanged before and after.

## Verification

Python checks, after `source .tmp/bench-env.sh` and the rebuild set:

```bash
source .tmp/bench-env.sh
uv run --no-sync mypy src/py/tests/unit/ffi/test_request_url_for.py
uv run --no-sync pytest src/py/tests/unit/ffi/test_request_url_for.py src/py/tests/unit/server/test_vertebra_mount.py -q --tb=short
uv run --no-sync python -m mypy.stubtest vertebra._vertebra
sha256sum -c .tmp/bench/shared-venv-pth.sha256
```

Rust checks, in the E-GIL subshell from the chapter spec with these cargo commands:

```bash
cargo test -p vertebra-py --lib -q -- request::tests
cargo clippy -p vertebra-py --all-targets -q -- -D warnings
```

and in the E-FT subshell, with `PY="$PWD/.venv-ft/bin/python"`:

```bash
cargo test -p vertebra-py --lib -q --target-dir target-ft -- request::tests
```

Benchmark, per the chapter's A/B protocol with `<task>` = `t03`:

- Free-threaded targets `vtb-ft-native-4w,vtb-ft-native-8w`; GIL targets `vtb-embedded-native,vtb-shm-native-4w`; scenarios `hello,json`.
- Keep the change only if the Decision Rule passes with `hello` as the primary scenario.

## Acceptance Criteria

- The new and existing tests pass under both interpreters, and stubtest passes.
- `test_request_url_for.py` still has no `from __future__ import annotations`, and Mypy passes on it.
- The note gains a `Per-Batch Cached App Reference` section with the summary rows and the outcome.
- The commit body states the before and after medians, the gain, the spread, and the outcome.
- No knowledge chapter changes.

## Notes & Discoveries

Write `Outcome: applied` or `Outcome: reverted` here, followed by the summary rows, when the task finishes.

[^request]: repo:src/rs/vertebra-py/src/request.rs::Request
[^request-batch]: repo:src/rs/vertebra-py/src/request.rs::RequestBatch
[^batch-iter]: repo:src/rs/vertebra-py/src/request.rs::RequestBatchIterator
[^worker]: repo:src/py/vertebra/server/worker.py::Worker
[^url-for-tests]: repo:src/py/tests/unit/ffi/test_request_url_for.py
[^chapter]: repo:.agents/bundles/specs/perf-headroom/chapters/ch12-free-threaded-contention/spec.md
