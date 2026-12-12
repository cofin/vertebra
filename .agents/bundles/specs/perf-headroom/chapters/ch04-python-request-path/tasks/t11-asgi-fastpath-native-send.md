---
type: Task
id: "perf-headroom:ch04:t11"
chapter_id: ch04-python-request-path
title: Wrapped ASGI fastpath calls the native send directly
description: The native-send branch of wrap_asgi_fastpath calls send_raw_response inline and skips the await when it returns the native EmptyAwaitable, while send_asgi_direct keeps serving other callers.
status: stable
state: pending
priority: P3
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: ["perf-headroom:ch04:t02", "perf-headroom:ch04:t08", "perf-headroom:ch04:t09"]
read_set:
  - src/py/vertebra/server/_fastpath.py
  - src/py/vertebra/_vertebra.pyi
  - src/py/vertebra/extensions/fastapi/plugin.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
files:
  - src/py/vertebra/server/_fastpath.py
tests:
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
estimated_loc: 130
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: wrap
    resource: repo:src/py/vertebra/server/_fastpath.py::wrap_asgi_fastpath
    title: "Wrapped ASGI fastpath"
  - id: direct
    resource: repo:src/py/vertebra/server/_fastpath.py::send_asgi_direct
    title: "Generic direct send helper"
  - id: stubs
    resource: repo:src/py/vertebra/_vertebra.pyi
    title: "AsgiProtocol.send_raw_response returns EmptyAwaitable"
  - id: awaitables
    resource: repo:src/rs/vertebra-py/src/asgi/awaitables.rs
    title: "EmptyAwaitable completes on first step with no side effect"
tags: [asgi, fastpath, performance]
---

# ch04:t11 — Wrapped ASGI Fastpath Calls the Native Send Directly

## Objective & Scope Boundary

A Starlette or FastAPI route served through `wrap_asgi_fastpath` with a native send drops one coroutine frame, two `getattr` calls, `callable`, `isawaitable`, and an await per response (R4.7) [^wrap].
`send_asgi_direct` keeps its signature and behaviour [^direct]; the FastAPI plugin and the 413 paths keep calling it.

## Bounded Read Manifest

- `src/py/vertebra/server/_fastpath.py` — re-read `wrap_asgi_fastpath._fastpath_asgi_app`, its `has_native_send_state and has_prebuffered_body` branch, and `send_asgi_direct`.
- `src/py/vertebra/_vertebra.pyi` — `EmptyAwaitable` and `AsgiProtocol.send_raw_response` [^stubs].
- `src/rs/vertebra-py/src/asgi/awaitables.rs` — `EmptyAwaitable.__next__` raises `StopIteration` with no other effect [^awaitables].

## Contracts & Edge Cases

1. Annotation step, as the chapter spec defines it:
   - Drop `from __future__ import annotations` from `_fastpath.py`; quote `TYPE_CHECKING`-only names, the enclosing class, and names defined later in the module.
   - Quote every annotation on `_buffering_receive`, `_tracked_send`, and `_replay_receive`. They are defined inside `wrap_asgi_fastpath._fastpath_asgi_app`, which runs once per request, so on 3.12 and 3.13 an unquoted annotation is evaluated per request on the buffering branch.
   - Run Mypy on the file, the nested-annotation check with `CHECK_FILE=src/py/vertebra/server/_fastpath.py`, and `uv run --no-sync pytest src/py/tests/unit/server src/py/tests/unit/framework -q -x` once. The nested-annotation check is the proof that the three functions' annotations are quoted.
   - Run `asgi_fastpath_wrapped` five times. The step is done only when its median is not slower than t02's original-tree number by more than the spread. This case takes the native-send, pre-buffered branch and never creates the three functions, so the comparison guards only against a general regression from the edit.
   - Then step 2.
2. In the native branch, after `direct is not None`, resolve `raw_send = getattr(send, "send_raw_response", None)`, falling back to `getattr(send_owner, "send_raw_response", None)` when `send_owner` is set.
3. When `raw_send` is callable, call `res = raw_send(status_code, encoded_headers, raw_body)`. Return without awaiting when `type(res) is EmptyAwaitable`; otherwise await `res` when `inspect.isawaitable(res)`, then return.
4. When no `send_raw_response` exists, call `send_asgi_direct` as today.
5. Skipping the await of an `EmptyAwaitable` is safe: awaiting it runs no code beyond `StopIteration`.

## Test Matrix

In `test_hotpath_dispatch_and_freethreaded.py`, after t09's additions:

| Test | Assertion |
| --- | --- |
| Native protocol send | `wrap_asgi_fastpath` over a Starlette JSON route with `AsgiProtocol(b"", 1)` as `send`: `take_response()` has the route's status, headers, and body |
| Bound-method send | Same with `protocol.send` as `send`, which reaches `send_raw_response` through `__self__` |
| Custom async `send_raw_response` | A send object whose `send_raw_response` is `async def` and sets a flag: the flag is set after the call returns |
| No `send_raw_response` but `started` | Falls back to the two-message ASGI send |

## Verification

```bash
source .tmp/bench-env.sh
uv run --no-sync ruff check src/py/vertebra/server/_fastpath.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
uv run --no-sync mypy src/py/vertebra/server/_fastpath.py
uv run --no-sync pytest src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py -q --tb=short
```

Benchmark: `asgi_fastpath_wrapped` with the chapter's measurement protocol. The keep rule applies.

## Acceptance Criteria

- `_fastpath.py` no longer carries `from __future__ import annotations`, and the nested-annotation check passes for it.
- Every row passes.
- `asgi_fastpath_wrapped` improves by more than the spread, or the inline call is restored with the result recorded. The commit body records the case and the annotation-step run.

[^wrap]: repo:src/py/vertebra/server/_fastpath.py::wrap_asgi_fastpath
[^direct]: repo:src/py/vertebra/server/_fastpath.py::send_asgi_direct
[^stubs]: repo:src/py/vertebra/_vertebra.pyi
[^awaitables]: repo:src/rs/vertebra-py/src/asgi/awaitables.rs
