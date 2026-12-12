---
type: Task
id: "perf-headroom:ch10:t05"
chapter_id: ch10-python-removals
title: Remove ExceptionDispatchContext.with_overrides
description: Delete the uncalled override method from the private exception dispatch context and build the test context with the constructor.
status: stable
state: pending
priority: P2
verification_strategy: characterization
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/server/_exception_policy.py
  - src/py/tests/unit/server/test_exception_policy.py
files:
  - src/py/vertebra/server/_exception_policy.py
  - src/py/tests/unit/server/test_exception_policy.py
tests:
  - src/py/tests/unit/server/test_exception_policy.py
  - src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py
estimated_loc: 85
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: context
    resource: repo:src/py/vertebra/server/_exception_policy.py::ExceptionDispatchContext
    title: "Private exception dispatch context with with_overrides and merge_route"
  - id: worker-all
    resource: repo:src/py/vertebra/server/worker.py
    title: "Public worker module whose __all__ omits ExceptionDispatchContext"
tags: [cleanup, dead-code, exceptions]
---

# ch10:t05 — Remove `ExceptionDispatchContext.with_overrides`

## Objective & Scope Boundary

Delete `ExceptionDispatchContext.with_overrides` (R10.3).[^context] No public module exports the class and no reference page renders it: it is listed only in the `__all__` of `vertebra.server._exception_policy`, and `vertebra.server.worker` imports it without listing it.[^worker-all] `merge_route` is the production merge and stays.

## Bounded Read Manifest

- `src/py/vertebra/server/_exception_policy.py` — `ExceptionDispatchContext`, `with_overrides`, `merge_route`, and the `Sequence` import.
- `src/py/tests/unit/server/test_exception_policy.py` — the test that builds `with_error_handler` through `ctx.with_overrides(...)`.

## Contracts & Edge Cases

1. Re-read both files at HEAD, after ch04 has landed. The class is public only if one of these searches finds a hit:

   ```bash
   rg -n '"ExceptionDispatchContext"' src/py/vertebra
   rg -n ExceptionDispatchContext src/py/vertebra -g '__init__.py'
   rg -n ExceptionDispatchContext docs -g '!docs/changelog/**'
   ```

   The first search counts only an `__all__` entry outside `_exception_policy.py`; its own `__all__` entry is expected. The second and third must return nothing. At planning time none of them hits. Construction and annotations in `worker.py` (`_build_exception_context` builds the class) and imports elsewhere are internal use and do not count. If a search hits, keep the method and record the hit in the commit body.
2. Annotation rule: no earlier chapter edits either file, so this task drops `from __future__ import annotations` from both before the removal.
   - `_exception_policy.py`: quote the 11 annotations that name `_AsyncErrorStub` (a `TYPE_CHECKING` import), and quote the two self-references in `merge_route`: `route_ctx: "ExceptionDispatchContext | None"` and `-> "ExceptionDispatchContext"`. Without those quotes the class body raises `NameError` at class creation, which Mypy does not report. `with_overrides` returns the class too; quote its `-> "ExceptionDispatchContext"` until step 6 deletes the method.
   - `test_exception_policy.py`: an AST scan of the planning snapshot finds no annotation that needs quotes.
   - Quote any further name the import or test run reports. Run Mypy, `"$PYO3_PYTHON" -c 'import vertebra.server._exception_policy'`, and the tests below before step 3.
3. Search before and after:

   ```bash
   rg -n -w 'with_overrides' src/py src/rs tools docs .agents/bundles/knowledge .agents/bundles/product
   ```

   Removal is allowed when the hits are only the method, the two calls in `test_exception_policy.py`, and one line in `worker-and-protocols.md`. `-w` excludes `test_from_url_parses_db2_and_db2s_with_overrides`. After the edit only the knowledge line matches; ch10:t06 rewrites it.
4. In the test, replace `ctx.with_overrides(error_handler=_worker_error_handler)` with `ExceptionDispatchContext(exception_handlers={500: _async_handler}, before_send=(_sync_before_send,), error_handler=_worker_error_handler)`. Keep the `error_handler` assertion and every `merge_route` assertion.
5. Delete the assertion `with_error_handler.with_overrides(error_handler=None) is with_error_handler`; it tests only the removed method.
6. Delete the method. Keep the `Sequence` import; `apply_before_send_sync` and `apply_before_send_async` use it.

## Test Matrix

| Test | Assertion |
| --- | --- |
| The context-flags test in `test_exception_policy.py` | `with_error_handler.error_handler is _worker_error_handler`; `merge_route(None)` returns the same object; the merged context keeps 500 and 404 handlers, the route `before_send`, `debug=True`, and the error handler |
| `test_dispatch_exceptions_and_guards.py` | Passes unchanged |

## Verification

```bash
source .tmp/bench-env.sh
! rg -n '^from __future__' src/py/vertebra/server/_exception_policy.py src/py/tests/unit/server/test_exception_policy.py
"$PYO3_PYTHON" -c 'import vertebra.server._exception_policy'
uv run --no-sync ruff check src/py/vertebra/server/_exception_policy.py src/py/tests/unit/server/test_exception_policy.py
uv run --no-sync mypy src/py/vertebra/server/_exception_policy.py
uv run --no-sync pytest src/py/tests/unit/server/test_exception_policy.py src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py -q --tb=short
```

## Acceptance Criteria

- The search finds `with_overrides` only in `worker-and-protocols.md`.
- Neither file has `from __future__ import annotations`, and the module imports.
- The listed tests pass with the `merge_route` assertions intact.

[^context]: repo:src/py/vertebra/server/_exception_policy.py::ExceptionDispatchContext
[^worker-all]: repo:src/py/vertebra/server/worker.py
