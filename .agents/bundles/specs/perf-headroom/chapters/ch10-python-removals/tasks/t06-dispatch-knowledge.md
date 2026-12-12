---
type: Task
id: "perf-headroom:ch10:t06"
chapter_id: ch10-python-removals
title: Dispatch knowledge chapters
description: Remove the deleted helpers from three dispatch knowledge chapters and correct the drive_native_batch item shape they describe.
status: stable
state: pending
priority: P2
verification_strategy: docs_only
worksheet_format: compact
depends_on: ["perf-headroom:ch10:t01", "perf-headroom:ch10:t03", "perf-headroom:ch10:t05"]
read_set:
  - .agents/bundles/knowledge/domains/server/dispatch-and-runtime-logging-limitations.md
  - .agents/bundles/knowledge/domains/server/worker-and-protocols.md
  - .agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
  - src/py/vertebra/server/_dispatch.py
files:
  - .agents/bundles/knowledge/domains/server/dispatch-and-runtime-logging-limitations.md
  - .agents/bundles/knowledge/domains/server/worker-and-protocols.md
  - .agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
tests: []
estimated_loc: 40
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: limitations
    resource: repo:.agents/bundles/knowledge/domains/server/dispatch-and-runtime-logging-limitations.md
    title: "Dispatch limitations chapter"
  - id: protocols
    resource: repo:.agents/bundles/knowledge/domains/server/worker-and-protocols.md
    title: "Worker and protocols symbol table"
  - id: hot-path
    resource: repo:.agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
    title: "Hot-path and async dispatch pattern chapter"
  - id: dispatch
    resource: repo:src/py/vertebra/server/_dispatch.py::dispatch_batch
    title: "Native async item shape and the conditions for drive_native_batch"
tags: [docs, knowledge, dispatch]
---

# ch10:t06 — Dispatch Knowledge Chapters

## Objective & Scope Boundary

Bring three knowledge chapters in line with the code after ch10:t01, ch10:t03, and ch10:t05.[^limitations][^protocols][^hot-path] Text is present tense and names symbols, not line numbers. The `submit=` seam and `contexts_premerged` stay in the code, so lines that describe them stay.

`hot-path-and-async-dispatch.md` is also edited earlier in the stack by ch09:t19 and ch04:t15. This task rebases on their text and changes only the lines below. `worker-and-protocols.md` already describes the landed mounted-app code; this task changes only the lines below in it.

## Bounded Read Manifest

- The three chapters, read whole.
- `src/py/vertebra/server/_dispatch.py::dispatch_batch` — the `native_items` tuple and the `use_default_native` condition, to confirm the item shape and the native-path conditions before writing them.[^dispatch]

## Contracts & Edge Cases

Find every line to change:

```bash
rg -n '_guard_native_coro|_build_mount_adapters|with_overrides|scalar_query_converter|parse_lenient_bool_query|_try_submit_native_special_return' .agents/bundles/knowledge/domains/server .agents/bundles/knowledge/patterns/python
```

`dispatch-and-runtime-logging-limitations.md`:

- The `vtb-responses` source title and its `[^vtb-responses]` footnote read "Async response completion and before_send predicate".
- Delete the bullet that says the default `drive_native_batch` path wraps each coroutine in `_guard_native_coro`; no such wrapper exists.
- Delete the bullet on the `RuntimeWarning` from a closed `_guard_native_coro` wrapper.
- The bullet on Rust `drive_native_batch` handling reads: the `Worker` exception tests replace `drive_native_batch` and the submit functions with Python doubles, so `test_worker_exceptions.py` does not exercise the Rust handling of a `Response` returned by an async handler. It keeps its `[^vtb-dispatch-tests]` reference.

`worker-and-protocols.md`:

- The `_mounts` row drops the `_build_mount_adapters` link.
- The `_responses` row drops the `_guard_native_coro` link. Its parenthetical reads: default async routes on a one-shard pool without a custom pipeline or type encoders go to `drive_native_batch` as `(request_id, coro, status, request)`; other async routes use `_await_async_item`.
- The `ExceptionDispatchContext` row reads "with `merge_route(route_ctx)`".

`hot-path-and-async-dispatch.md`:

- Both mentions of `_guard_native_coro` go; the sentences keep the `_AsyncErrorStub` deferral they describe.
- Where the same sentence gives the `drive_native_batch` item as `(coro, req_id, status_code, req_or_none)` and says the request is omitted, it reads `(request_id, coro, status, request)`, matching `dispatch_batch`.

## Test Matrix

| Check | Expected |
| --- | --- |
| The `rg` above | No matches |
| `flow okf validate` | No new findings in the three files |

## Verification

```bash
source .tmp/bench-env.sh
! rg -n '_guard_native_coro|_build_mount_adapters|with_overrides|scalar_query_converter|parse_lenient_bool_query|_try_submit_native_special_return' .agents/bundles/knowledge/domains/server .agents/bundles/knowledge/patterns/python
flow okf validate
```

## Acceptance Criteria

- The search returns nothing.
- The `_responses` row states the item shape `(request_id, coro, status, request)` and all three native-path conditions.
- Each source id still has one footnote, and `flow okf validate` reports no new finding in these files.

[^limitations]: repo:.agents/bundles/knowledge/domains/server/dispatch-and-runtime-logging-limitations.md
[^protocols]: repo:.agents/bundles/knowledge/domains/server/worker-and-protocols.md
[^hot-path]: repo:.agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
[^dispatch]: repo:src/py/vertebra/server/_dispatch.py::dispatch_batch
