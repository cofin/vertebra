---
type: Task
id: "perf-headroom:ch10:t04"
chapter_id: ch10-python-removals
title: Remove _try_submit_native_special_return and pin Rust-resolved names
description: Delete the Python copy of the native special-return check, list the four names Rust resolves on _dispatch in __all__, and drop the test that called the copy directly.
status: stable
state: pending
priority: P1
verification_strategy: characterization
worksheet_format: full
depends_on: []
read_set:
  - src/py/vertebra/server/_dispatch.py
  - src/rs/vertebra-py/src/asgi/finalize.rs
  - src/py/tests/unit/testing/test_background_response_and_direct_submit.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
files:
  - src/py/vertebra/server/_dispatch.py
  - src/py/tests/unit/testing/test_background_response_and_direct_submit.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
tests:
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
  - src/py/tests/unit/testing/test_background_response_and_direct_submit.py
  - src/py/tests/unit/server/test_dispatch.py
estimated_loc: 85
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: dispatch-module
    resource: repo:src/py/vertebra/server/_dispatch.py::_try_submit_native_special_return
    title: "Python copy of the native special-return check"
  - id: finalize
    resource: repo:src/rs/vertebra-py/src/asgi/finalize.rs
    title: "try_submit_native_special_checked reads four _dispatch names by string"
  - id: bg-test
    resource: repo:src/py/tests/unit/testing/test_background_response_and_direct_submit.py::test_background_response_native_special_return_fastpath
    title: "Test that calls the Python copy directly"
  - id: hotpath-test
    resource: repo:src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py::test_drive_native_batch_routes_background_response_and_subclass
    title: "Production-path test of the same background-response behaviour"
tags: [cleanup, dead-code, dispatch, ffi]
---

# ch10:t04 — Remove `_try_submit_native_special_return` and Pin Rust-Resolved Names

## Objective & Scope Boundary

Delete `_try_submit_native_special_return` (R10.1) and keep every name Rust reads from `vertebra.server._dispatch` importable and lint-clean (R10.2).[^dispatch-module][^finalize]

## Bounded Read Manifest

- `src/py/vertebra/server/_dispatch.py` — module docstring, the `_responses` import block, `__all__`, `_try_submit_native_special_return`, and the `dataclasses` import.
- `src/rs/vertebra-py/src/asgi/finalize.rs` — `try_submit_native_special_checked`: the `DISPATCH_MODULE` import and its `getattr` calls.
- `test_background_response_and_direct_submit.py` — the `_dispatch` import block and `test_background_response_native_special_return_fastpath`.[^bg-test]
- `test_hotpath_dispatch_and_freethreaded.py` — `test_drive_native_batch_routes_inertia_struct_special_return` and `test_drive_native_batch_routes_background_response_and_subclass`.[^hotpath-test]

## Symbol & Signature Contracts

- Rust reads exactly these attributes of `vertebra.server._dispatch`: `_is_background_response`, `_DIRECT_SUBMIT_TYPES`, `submit_response`, `_dispatch_special_return`. Confirm the list with:

  ```bash
  rg -n 'intern!\(py, "' src/rs/vertebra-py/src/asgi/finalize.rs
  rg -n -w 'vertebra.server._dispatch' src/rs
  ```

  Any extra name that `rg` shows on the `_dispatch` module joins the list below.
- `__all__` gains `"_DIRECT_SUBMIT_TYPES"`, `"_dispatch_special_return"`, `"_is_background_response"`, and `"submit_response"`, and loses `"_try_submit_native_special_return"`. Run `uv run --no-sync ruff check --fix` on the file so RUF022 sets the order.
- The module docstring gains one sentence: "The native runtime resolves `_is_background_response`, `_DIRECT_SUBMIT_TYPES`, `_dispatch_special_return`, and `submit_response` on this module by name."
- The `import dataclasses` line goes; the deleted function was its only user. `msgspec` stays for `BatchDispatchPlan`.

## Edge Cases & Error Semantics

| Case | Handling |
| --- | --- |
| Start of the task | Re-read the three files at HEAD, after ch04 has landed, and re-run the searches below before editing |
| ch04 changed `__all__` | Merge the four names into the current tuple. At the plan commit it already lists `_discovery_response` beside `_try_submit_native_special_return` |
| `_dispatch.py` annotation status | The file has no `from __future__ import annotations` at the plan commit, with `EventLoopPool`, `MiddlewareCallable`, and `NextHandler` quoted. Confirm it is still gone |
| `test_hotpath_dispatch_and_freethreaded.py` annotation status | ch04:t08 drops the import. Confirm it is gone; if not, apply the same rule here |
| `test_background_response_and_direct_submit.py` annotation status | No earlier chapter edits it, so this task drops the import. An AST scan of the planning snapshot finds no annotation that needs quotes; quote any name the test run reports |
| The search finds a caller outside the two tests | Keep the function and record the caller in the commit body |

Search before and after:

```bash
rg -n -w '_try_submit_native_special_return' src/py src/rs tools docs .agents/bundles/knowledge .agents/bundles/product
```

Removal is allowed when the hits are only the definition, its `__all__` entry, the import and the test in `test_background_response_and_direct_submit.py`, and the docstring of `test_drive_native_batch_routes_inertia_struct_special_return`. After the edit the search returns nothing.

## Public-Seam Test Blueprint

- Delete `test_background_response_native_special_return_fastpath` and drop `_try_submit_native_special_return` from that file's import. `test_drive_native_batch_routes_background_response_and_subclass` drives the same `BackgroundResponse` shapes, sync and async tasks, through `drive_native_batch` and asserts the submit-then-task order, status, body, and header.
- Change the docstring of `test_drive_native_batch_routes_inertia_struct_special_return` to: "InertiaHttpResponse routes through the native special-return check via to_fastpath_tuple."
- No new test. The two hot-path tests above are the guard for R10.2: each monkeypatches `_dispatch._is_background_response` and `_dispatch.submit_response`, and the Inertia case makes Rust read `_DIRECT_SUBMIT_TYPES`. If a later change removes any of the four names, one of them fails.

| Test | Assertion |
| --- | --- |
| `test_drive_native_batch_routes_inertia_struct_special_return` | One submit with status 201 and the Inertia headers |
| `test_drive_native_batch_routes_background_response_and_subclass` | Four cases submit before the task runs |
| `test_dispatch.py` | Passes unchanged |

## Verification

```bash
source .tmp/bench-env.sh
! rg -n '^from __future__' src/py/vertebra/server/_dispatch.py src/py/tests/unit/testing/test_background_response_and_direct_submit.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
"$PYO3_PYTHON" -c 'import vertebra.server._dispatch'
uv run --no-sync ruff check src/py/vertebra/server/_dispatch.py src/py/tests/unit/testing/test_background_response_and_direct_submit.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
uv run --no-sync mypy src/py/vertebra/server/_dispatch.py
uv run --no-sync pytest src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py -k "drive_native_batch" -q --tb=short
uv run --no-sync pytest src/py/tests/unit/testing/test_background_response_and_direct_submit.py src/py/tests/unit/server/test_dispatch.py -q --tb=short
```

## Acceptance Criteria

- `_dispatch.__all__` lists the four Rust-resolved names; Ruff reports no unused import.
- The search for `_try_submit_native_special_return` returns nothing.
- None of the three files has `from __future__ import annotations`.
- Every listed test passes.

## Notes & Discoveries

- `_is_background_response`, `_dispatch_special_return`, and `submit_response` are also used inside `_dispatch.py` today. `_DIRECT_SUBMIT_TYPES` is not, which is why `__all__` carries the contract.

[^dispatch-module]: repo:src/py/vertebra/server/_dispatch.py::_try_submit_native_special_return
[^finalize]: repo:src/rs/vertebra-py/src/asgi/finalize.rs
[^bg-test]: repo:src/py/tests/unit/testing/test_background_response_and_direct_submit.py::test_background_response_native_special_return_fastpath
[^hotpath-test]: repo:src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py::test_drive_native_batch_routes_background_response_and_subclass
