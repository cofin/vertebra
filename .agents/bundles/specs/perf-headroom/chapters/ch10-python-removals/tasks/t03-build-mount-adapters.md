---
type: Task
id: "perf-headroom:ch10:t03"
chapter_id: ch10-python-removals
title: Remove _build_mount_adapters
description: Delete the one-line mount adapter wrapper and point its three end-to-end tests at _instantiate_mount_runners, the function the worker calls.
status: stable
state: pending
priority: P2
verification_strategy: characterization
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/server/_mounts.py
  - src/py/tests/unit/server/test_e2e.py
files:
  - src/py/vertebra/server/_mounts.py
  - src/py/tests/unit/server/test_e2e.py
tests:
  - src/py/tests/unit/server/test_e2e.py
  - src/py/tests/unit/server/test_lazy_mounts.py
estimated_loc: 35
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: build-adapters
    resource: repo:src/py/vertebra/server/_mounts.py::_build_mount_adapters
    title: "Wrapper with no package caller"
  - id: instantiate
    resource: repo:src/py/vertebra/server/_mounts.py::_instantiate_mount_runners
    title: "Mount runner factory the worker calls"
tags: [cleanup, dead-code, mounts]
---

# ch10:t03 — Remove `_build_mount_adapters`

## Objective & Scope Boundary

Delete `_build_mount_adapters` and its `__all__` entry (R10.1).[^build-adapters] Its body is `return _instantiate_mount_runners(mounts, loop)`, so its three tests move to that function unchanged in meaning.[^instantiate] Knowledge lines are rewritten by ch10:t06 and ch10:t07.

## Bounded Read Manifest

- `src/py/vertebra/server/_mounts.py` — `__all__`, `_instantiate_mount_runners`, `_build_mount_adapters`.
- `src/py/tests/unit/server/test_e2e.py` — the import block and `test_build_mount_adapters_auto_detection_wsgi`, `test_build_mount_adapters_auto_detection_asgi`, `test_build_mount_adapters_explicit_protocol_preserved`.

## Contracts & Edge Cases

1. Re-read both files at HEAD. At the plan commit `_mounts.py` and `test_e2e.py` match the audit. Confirm the wrapper is unchanged and still uncalled.
2. Annotation rule for `_mounts.py`: no earlier chapter edits it, so this task drops `from __future__ import annotations` and quotes 5 annotations:
   - The 2 that name the `TYPE_CHECKING` import `Vertebra`: the return of `build_mounted_app_from_env` (`-> "Vertebra"`) and the `app` parameter of `_apply_mount_overrides` (`app: "Vertebra"`).
   - The 3 on `_AsgiMountRunner.__call__._run_tracked`, the nested function defined on every batch call, so that 3.12 and 3.13 do not evaluate them per batch: `async def _run_tracked(idx: "int", req: "Any") -> "AsgiResponse":`.

   Annotations on local variables inside function bodies are not evaluated and stay unquoted. Quote any further name Mypy or the import below reports, then run Mypy, `"$PYO3_PYTHON" -c 'import vertebra.server._mounts'`, and the tests below before the removal.
3. Annotation rule for `test_e2e.py`: it has no `from __future__ import annotations` at planning time. Confirm it is still absent.
4. Run the search before and after the edit:

   ```bash
   rg -n -w '_build_mount_adapters' src/py src/rs tools docs .agents/bundles/knowledge .agents/bundles/product
   ```

   Removal is allowed when the hits are only the definition, the `__all__` entry, `test_e2e.py`, `docs/changelog/index.md`, and lines in `asgi-and-wsgi-runners.md`, `pyo3-ffi-and-batch-dispatch.md`, and `worker-and-protocols.md`. After the edit only the changelog and the three knowledge files match.
5. In `test_e2e.py`, import `_instantiate_mount_runners` from `vertebra.server._mounts` in place of `_build_mount_adapters`. Rename the three tests to `test_instantiate_mount_runners_auto_detection_wsgi`, `..._auto_detection_asgi`, and `..._explicit_protocol_preserved`, and call `_instantiate_mount_runners([...])` with the same arguments.
6. Delete the wrapper and its `__all__` entry.

## Test Matrix

| Test | Assertion |
| --- | --- |
| `test_instantiate_mount_runners_auto_detection_wsgi` | A WSGI callable with `"auto"` resolves to `"wsgi"` |
| `test_instantiate_mount_runners_auto_detection_asgi` | An ASGI callable with `"auto"` resolves to `"asgi"` |
| `test_instantiate_mount_runners_explicit_protocol_preserved` | An explicit `"wsgi"` stays `"wsgi"` |
| `test_lazy_mounts.py` | Passes unchanged |

## Verification

```bash
source .tmp/bench-env.sh
! rg -n '^from __future__' src/py/vertebra/server/_mounts.py src/py/tests/unit/server/test_e2e.py
rg -nF 'async def _run_tracked(idx: "int", req: "Any") -> "AsgiResponse":' src/py/vertebra/server/_mounts.py
"$PYO3_PYTHON" -c 'import vertebra.server._mounts'
uv run --no-sync ruff check src/py/vertebra/server/_mounts.py src/py/tests/unit/server/test_e2e.py
uv run --no-sync mypy src/py/vertebra/server/_mounts.py
uv run --no-sync pytest src/py/tests/unit/server/test_e2e.py src/py/tests/unit/server/test_lazy_mounts.py -q --tb=short
```

## Acceptance Criteria

- The search finds the name only in the changelog and the three knowledge files.
- Neither file has `from __future__ import annotations`, and `_mounts.py` quotes the 2 `Vertebra` annotations and the 3 `_run_tracked` annotations.
- The three renamed tests pass with their original assertions.

[^build-adapters]: repo:src/py/vertebra/server/_mounts.py::_build_mount_adapters
[^instantiate]: repo:src/py/vertebra/server/_mounts.py::_instantiate_mount_runners
