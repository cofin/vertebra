---
type: Task
id: "perf-headroom:ch10:t01"
chapter_id: ch10-python-removals
title: Remove _guard_native_coro
description: Delete the uncalled async error-wrapping helper from the responses module and its __all__ entry.
status: stable
state: pending
priority: P2
verification_strategy: characterization
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/server/_responses.py
  - src/rs/vertebra-py/src/asgi/finalize.rs
files:
  - src/py/vertebra/server/_responses.py
tests:
  - src/py/tests/unit/server/test_dispatch.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
  - src/py/tests/unit/server/test_worker_exceptions.py
estimated_loc: 20
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: responses
    resource: repo:src/py/vertebra/server/_responses.py::_coerce_response
    title: "Module holding _guard_native_coro and its __all__ entry"
  - id: finalize
    resource: repo:src/rs/vertebra-py/src/asgi/finalize.rs
    title: "Rust module names it resolves on vertebra.server._responses"
tags: [cleanup, dead-code, dispatch]
---

# ch10:t01 — Remove `_guard_native_coro`

## Objective & Scope Boundary

Delete `_guard_native_coro` and its `__all__` entry from `_responses.py` (R10.1).[^responses] Knowledge text that names it is rewritten by ch10:t06.

## Bounded Read Manifest

- `src/py/vertebra/server/_responses.py` — `__all__`, `_guard_native_coro`, and the imports it uses (`handle_exception_async`, `_AsyncErrorStub`).
- `src/rs/vertebra-py/src/asgi/finalize.rs` — the attribute names read from `vertebra.server._responses`: `submit_stream_frame` and `_format_default_native_error`.[^finalize]

## Contracts & Edge Cases

1. Re-read `_responses.py` at HEAD, after ch04 has landed. Confirm `_guard_native_coro` is still defined and still has no caller.
2. Annotation rule: the file has no `from __future__ import annotations` at the plan commit, and ch04:t06 keeps it that way. Confirm with `! rg -n '^from __future__' src/py/vertebra/server/_responses.py`. If the line is still there, delete it, quote each annotation that names a `TYPE_CHECKING` import (`Route`, `BackgroundResponse`, `QueuedBackgroundTask`, `EventLoopPool`) or a class defined later in the file, and run Mypy, `"$PYO3_PYTHON" -c 'import vertebra.server._responses'`, and the tests below before the removal.
3. Run the search before and after the edit:

   ```bash
   rg -n -w '_guard_native_coro' src/py src/rs tools docs .agents/bundles/knowledge .agents/bundles/product
   ```

   Removal is allowed when the hits are only the definition, the `__all__` entry, and lines in `dispatch-and-runtime-logging-limitations.md`, `worker-and-protocols.md`, and `hot-path-and-async-dispatch.md`. After the edit only the three knowledge files match.
4. Delete the function and the `"_guard_native_coro"` entry in `__all__`. Keep `handle_exception_async` and `_AsyncErrorStub`; other functions in the module use them.

## Test Matrix

| Test | Assertion |
| --- | --- |
| `test_dispatch.py` | Passes unchanged |
| `test_hotpath_dispatch_and_freethreaded.py -k drive_native_batch` | Passes unchanged; the Rust path never called the helper |
| `test_worker_exceptions.py` | Passes unchanged |

## Verification

```bash
source .tmp/bench-env.sh
! rg -n '^from __future__' src/py/vertebra/server/_responses.py
uv run --no-sync ruff check src/py/vertebra/server/_responses.py
uv run --no-sync mypy src/py/vertebra/server/_responses.py
uv run --no-sync pytest src/py/tests/unit/server/test_dispatch.py src/py/tests/unit/server/test_worker_exceptions.py -q --tb=short
uv run --no-sync pytest src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py -k drive_native_batch -q --tb=short
```

## Acceptance Criteria

- The search finds the name only in the three knowledge files.
- `_responses.py` has no `from __future__ import annotations`.
- Ruff, Mypy, and the listed tests pass.

[^responses]: repo:src/py/vertebra/server/_responses.py::_coerce_response
[^finalize]: repo:src/rs/vertebra-py/src/asgi/finalize.rs
