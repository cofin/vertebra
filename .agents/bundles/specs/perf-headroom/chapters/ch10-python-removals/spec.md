---
type: Spec
parent_flow: perf-headroom
chapter_id: ch10-python-removals
title: Python Removals
description: Delete five unreferenced Python server helpers and one private method, pin the names Rust resolves on _dispatch, and keep the dispatch_batch submit seam and every documented runner method.
status: stable
state: planned
planning_status: complete
depends_on_chapters: [ch04-python-request-path, ch05-async-completion-path, ch09-rust-removals]
replan_trigger: null
planning_quality: standard
planning_degraded_reason: null
plan_revision: 3
plan_commit: 4bec977f3
current_task: null
last_verified_checkpoint: null
last_reviewed_commit: null
generated: { by: flow/0.40.0, at: "2026-12-11T22:00:00Z" }
verified: [{ by: agent:code-reviewer, at: 2026-12-11T22:13:03Z, commit: 93a3ffab8 }]
sources:
  - id: headroom
    resource: repo:.agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md
    title: "Removal candidates and caller searches"
  - id: dispatch
    resource: repo:src/py/vertebra/server/_dispatch.py::dispatch_batch
    title: "Batch dispatch and its submit seam"
  - id: worker
    resource: repo:src/py/vertebra/server/worker.py::Worker
    title: "Worker._process_batch, the only package caller of dispatch_batch"
  - id: finalize
    resource: repo:src/rs/vertebra-py/src/asgi/finalize.rs
    title: "Rust resolves _dispatch names by string for native special returns"
  - id: responses
    resource: repo:src/py/vertebra/server/_responses.py::_coerce_response
    title: "Response coercion module that holds _guard_native_coro"
  - id: exception-policy
    resource: repo:src/py/vertebra/server/_exception_policy.py::ExceptionDispatchContext
    title: "Exception dispatch context and with_overrides"
  - id: asgi-queues
    resource: repo:src/py/vertebra/server/_asgi/_queues.py::AsgiStreamQueuePair
    title: "ASGI stream-queue classes"
  - id: wsgi-adapter
    resource: repo:src/py/vertebra/server/_wsgi/_adapter.py::WsgiAdapter
    title: "WSGI adapter with run_environ and _run_callable"
  - id: workers-reference
    resource: repo:docs/reference/server/workers.md
    title: "API reference that renders AsgiRunner and WsgiAdapter members"
  - id: mount-pipeline
    resource: repo:src/py/vertebra/server/_mount_pipeline.py
    title: "Mount stream hand-off that drives AsgiStreamQueuePair in production"
  - id: py-skill
    resource: repo:.agents/skills/python-framework/SKILL.md
    title: "Annotation and module layout rules"
tags: [cleanup, dead-code, dispatch, python]
---

# Python Removals

<!-- truth: start -->
- `_guard_native_coro`, `scalar_query_converter`, `parse_lenient_bool_query`, `_try_submit_native_special_return`, `_build_mount_adapters`, and `ExceptionDispatchContext.with_overrides` are deleted.
- `vertebra.server._dispatch` lists `_DIRECT_SUBMIT_TYPES`, `_dispatch_special_return`, `_is_background_response`, and `submit_response` in `__all__`, because Rust resolves them by name.
- `dispatch_batch` keeps its `submit`, `submit_raw`, `app_middleware`, and `contexts_premerged` parameters and the branches behind them.
- `WsgiAdapter.run_environ`, `AsgiRunner.create_stream_queues`, `AsgiRunner.run_stream_session`, the three stream-queue classes, and all their methods stay.
- Each removal task re-checks its symbol against the code that lands after ch04, before deleting.
- Every Python file a task edits ends without `from __future__ import annotations`.
- No public name, wire byte, log line, or configuration key changes.
<!-- truth: end -->

## 1. Specification, Context & Provenance

The Python server carries helpers that nothing calls.[^headroom] This chapter deletes five of them and one private method, pins the four `_dispatch` names that Rust reads by string, and rewrites the knowledge lines that name the deleted symbols.

The `submit=` seam of `dispatch_batch` stays. `Worker._process_batch` is its only package caller and always passes the native submit functions,[^dispatch][^worker] but about fifteen test modules and the micro-benchmarks use the seam.

This chapter is last in the stack. It starts after ch04, ch05, and ch09. ch04 edits `_dispatch.py` and `_responses.py`. At the plan commit both files already lack `from __future__ import annotations`, and the mount stream hand-off lives in `_mount_pipeline.py`. `_mounts.py`, `_fastpath_core.py`, `_exception_policy.py`, and the test files this chapter edits match the audit. At the plan commit every symbol below still exists with the callers listed. Every removal task re-reads its symbol and re-runs its search against the landed code before deleting.

### Verified findings

| Item | Verdict | Evidence |
| --- | --- | --- |
| `_guard_native_coro` | Remove | No caller in `src/`, `tools/`, or `docs/`; three knowledge chapters describe it.[^responses] |
| `scalar_query_converter` | Remove | No caller; `resolve_scalar_query_converter` is the live converter. Its helper `parse_lenient_bool_query` has no other caller and goes too. |
| `_try_submit_native_special_return` | Remove | Two test references; Rust reimplements it.[^finalize] |
| `_build_mount_adapters` | Remove | One-line wrapper over `_instantiate_mount_runners`; three tests in `test_e2e.py` call it. |
| `ExceptionDispatchContext.with_overrides` | Remove | No public module exports the class and no reference page renders it (see R10.3 below); one test calls the method.[^exception-policy] |
| `WsgiAdapter.run_environ`, `_run_callable` | Keep | `docs/reference/server/workers.md` renders `WsgiAdapter` with members, and the usage guide tells embedders to construct it.[^workers-reference][^wsgi-adapter] |
| `AsgiStreamQueuePair`, `AsgiStreamReceive`, `AsgiStreamSend`, and their methods | Keep | The reference renders `AsgiRunner.create_stream_queues` and `run_stream_session`, whose signatures take these classes. `_mount_pipeline.py` drives `AsgiStreamQueuePair` in production.[^asgi-queues][^mount-pipeline] |

### R10.3 decision

`ExceptionDispatchContext` is defined in `vertebra.server._exception_policy` and listed only in that module's `__all__`. `vertebra.server.worker` and `vertebra.testing._client` import it without exporting it, no `__init__.py` names it, and no page under `docs/` outside the changelog renders it. `worker.py::_build_exception_context` constructs it, which is internal use. ch10:t05 re-runs these three searches before deleting `with_overrides`.

## 2. Requirements, Concrete Contracts & Architecture

| ID | Requirement |
| --- | --- |
| R10.1 | `_guard_native_coro`, `scalar_query_converter` with the helper only it calls, `_try_submit_native_special_return`, and `_build_mount_adapters` are removed. |
| R10.2 | `_is_background_response`, `_DIRECT_SUBMIT_TYPES`, `submit_response`, and `_dispatch_special_return` stay importable from `vertebra.server._dispatch`, because Rust looks them up by name. |
| R10.3 | `ExceptionDispatchContext.with_overrides` is removed if no public module exports the class and no reference page renders it. |

### Removal search

Every removal task runs this search for each name before deleting it, and again after.

```bash
rg -n -w '<name>' src/py src/rs tools docs .agents/bundles/knowledge .agents/bundles/product
```

A name is removable when the hits are only: its definition, its `__all__` entry, the tests the worksheet names, knowledge lines that ch10:t06 or ch10:t07 rewrite, and `docs/changelog/index.md`. The changelog is history and is never edited. Any other hit, including a quoted string under `src/rs`, keeps the symbol; the task records the hit in its commit body.

### Names Rust resolves on `_dispatch`

`try_submit_native_special_checked` in `finalize.rs` imports `vertebra.server._dispatch` and reads four attributes by string: `_is_background_response`, `_DIRECT_SUBMIT_TYPES`, `submit_response`, and `_dispatch_special_return`.[^finalize] A missing name fails at request time, not at import.

- `_dispatch.__all__` lists all four. Ruff F401 treats a name in `__all__` as used, so the imports stay lint-clean after `_try_submit_native_special_return` goes.
- The module docstring states that the native runtime resolves these four names.
- `test_drive_native_batch_routes_inertia_struct_special_return` in `test_hotpath_dispatch_and_freethreaded.py` fails if `_DIRECT_SUBMIT_TYPES`, `_is_background_response`, or `submit_response` leaves the module.
- `test_drive_native_batch_routes_background_response_and_subclass` fails if `_is_background_response`, `submit_response`, or `_dispatch_special_return` leaves it.

### Annotation status by file

| File | Task | `from __future__ import annotations` |
| --- | --- | --- |
| `src/py/vertebra/server/_responses.py` | t01 | Already gone at the plan commit; t01 confirms |
| `src/py/vertebra/server/_fastpath_core.py` | t02 | No earlier chapter edits it; t02 drops it (0 annotations need quotes) |
| `src/py/vertebra/server/_mounts.py` | t03 | No earlier chapter edits it; t03 drops it (5 quoted annotations: the 2 that name `Vertebra` and the 3 on the per-batch `_AsgiMountRunner.__call__._run_tracked`) |
| `src/py/tests/unit/server/test_e2e.py` | t03 | Not present today; t03 confirms |
| `src/py/vertebra/server/_dispatch.py` | t04 | Already gone at the plan commit; t04 confirms |
| `src/py/tests/unit/testing/test_background_response_and_direct_submit.py` | t04 | No earlier chapter edits it; t04 drops it (0 quotes) |
| `src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py` | t04 | ch04:t08 drops it; t04 confirms it is gone |
| `src/py/vertebra/server/_exception_policy.py` | t05 | No earlier chapter edits it; t05 drops it (11 `_AsyncErrorStub` annotations plus the two self-references in `merge_route`) |
| `src/py/tests/unit/server/test_exception_policy.py` | t05 | No earlier chapter edits it; t05 drops it (0 quotes) |

A task that finds the import still present where an earlier chapter was to drop it applies the annotation rule itself before its removal. Mypy does not report a class body annotation that raises `NameError` at class creation, so each task also imports the module and runs its tests.

### Architecture

No component gains or loses a responsibility. `dispatch_batch` keeps its signature.

### Non-Goals / Out-of-Scope

| Item | Reason |
| --- | --- |
| The `submit=` seam of `dispatch_batch`, its `submit_raw`, `app_middleware`, and `contexts_premerged` parameters, and the branches behind them | About fifteen test modules and the micro-benchmarks use it.[^dispatch] |
| `feed_chunk_nowait`, `feed_disconnect_nowait`, `AsgiStreamSend.get_event`, `wait_until_send_resumed` | Methods of the stream-queue classes that the documented `AsgiRunner.create_stream_queues` and `run_stream_session` return and accept, and `_mount_pipeline.py` calls `wait_until_send_resumed`.[^asgi-queues][^mount-pipeline] |
| `Worker.cgroup_quota`, `Route.with_prefix`, `LayerParameters.as_tuple`, `RequestParams.bind_consumer_kwargs` | Public surface with no package caller. |
| `DIContext.enter_nested`, `has_solved`, `solve_many`; `DIRegistry.topological_order`, `register_callable`, `check_target`, `is_pure_sync_no_gen` | Public surface. |
| `register_fastpath_provider`, `get_fastpath_providers`, `AsgiRunner.handle_path` | Public surface. |
| `WsgiAdapter.run_environ`, `WsgiAdapter._run_callable`, `WsgiAdapter.__call__` | Rendered API reference and documented embedding use. |
| `AsgiRunner.create_stream_queues`, `run_stream_session`, and the three stream-queue classes | Rendered API reference; `_mount_pipeline.py` uses `AsgiStreamQueuePair`. |
| `RsgiAdapter.run_single` | Rendered API reference; `_mounts.py` and `_dispatch.py` call it. |
| `docs/changelog/index.md` | History. |
| Removing `from __future__ import annotations` from files no task edits | Outside the annotation rule. |

### Failure Modes / Invariants

- A Python name Rust reads by string breaks at request time. Every task searches `src/rs` for each removed name, and the four `_dispatch` names stay in `__all__`.
- A test that called a removed helper either moves to the function production calls, with the same assertions, or is deleted with its worksheet naming the production-path test that covers the behaviour.
- The annotation rule applies to every Python file a task edits, as the table above records.[^py-skill]
- A symbol that gains a caller in ch04 stays; the task records the caller in its commit body.

## 3. Documentation & OKF Knowledge Plan

`[0/5 files documented]`

| File | Change | Task |
| --- | --- | --- |
| `knowledge/domains/server/dispatch-and-runtime-logging-limitations.md` | Drop `_guard_native_coro` | t06 |
| `knowledge/domains/server/worker-and-protocols.md` | Drop `_build_mount_adapters`, `_guard_native_coro`, and `with_overrides`; correct the `drive_native_batch` item shape | t06 |
| `knowledge/patterns/python/hot-path-and-async-dispatch.md` | Drop `_guard_native_coro` (rebases on ch09:t19 and ch04:t15) | t06 |
| `knowledge/architecture/worker/asgi-and-wsgi-runners.md` | Name `_instantiate_mount_runners` alone | t07 |
| `knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md` | Drop `_build_mount_adapters` (rebases on ch05:t12 and ch09:t19) | t07 |

No page under `docs/` changes. The kept runner methods stay rendered, and no removed name appears outside the changelog.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Tasks |
| --- | --- |
| R10.1 | ch10:t01, ch10:t02, ch10:t03, ch10:t04 |
| R10.2 | ch10:t04 |
| R10.3 | ch10:t05 |
| Knowledge | ch10:t06, ch10:t07 |

## 5. Implementation Plan

Removals t01 to t05 own disjoint source files and run in any order. t06 follows t01, t03, and t05; t07 follows t03.

- [ ] **ch10:t01** — Remove `_guard_native_coro`. ([t01-guard-native-coro.md](tasks/t01-guard-native-coro.md))
- [ ] **ch10:t02** — Remove `scalar_query_converter` and its helper. ([t02-scalar-query-converter.md](tasks/t02-scalar-query-converter.md))
- [ ] **ch10:t03** — Remove `_build_mount_adapters`. ([t03-build-mount-adapters.md](tasks/t03-build-mount-adapters.md))
- [ ] **ch10:t04** — Remove `_try_submit_native_special_return` and pin the Rust-resolved names. ([t04-native-special-return.md](tasks/t04-native-special-return.md))
- [ ] **ch10:t05** — Remove `ExceptionDispatchContext.with_overrides`. ([t05-exception-context-overrides.md](tasks/t05-exception-context-overrides.md))
- [ ] **ch10:t06** — Dispatch knowledge chapters. ([t06-dispatch-knowledge.md](tasks/t06-dispatch-knowledge.md))
- [ ] **ch10:t07** — Runner knowledge chapters. ([t07-runner-knowledge.md](tasks/t07-runner-knowledge.md))

Chapter check:

```bash
source .tmp/bench-env.sh
uv run --no-sync ruff check src/py/vertebra/server src/py/tests/unit/server src/py/tests/unit/testing/test_background_response_and_direct_submit.py
uv run --no-sync mypy src/py/vertebra/server
uv run --no-sync pytest src/py/tests/unit/server/test_dispatch.py src/py/tests/unit/server/test_exception_policy.py -q --tb=short
uv run --no-sync pytest src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py -k drive_native_batch_routes -q --tb=short
```

Each worksheet names its own wider test set. `/flow:finish` runs `make lint-all` and `make py-test`.

## 6. Current State & Remaining Plan Snapshot

- State: planned. No task has started.
- Waits for ch04, ch05, and ch09. The mounted-app code it builds on is in the plan commit.

[^headroom]: repo:.agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md
[^dispatch]: repo:src/py/vertebra/server/_dispatch.py::dispatch_batch
[^worker]: repo:src/py/vertebra/server/worker.py::Worker
[^finalize]: repo:src/rs/vertebra-py/src/asgi/finalize.rs
[^responses]: repo:src/py/vertebra/server/_responses.py::_coerce_response
[^exception-policy]: repo:src/py/vertebra/server/_exception_policy.py::ExceptionDispatchContext
[^asgi-queues]: repo:src/py/vertebra/server/_asgi/_queues.py::AsgiStreamQueuePair
[^wsgi-adapter]: repo:src/py/vertebra/server/_wsgi/_adapter.py::WsgiAdapter
[^workers-reference]: repo:docs/reference/server/workers.md
[^mount-pipeline]: repo:src/py/vertebra/server/_mount_pipeline.py
[^py-skill]: repo:.agents/skills/python-framework/SKILL.md
