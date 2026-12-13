---
type: Task
id: "ch08:t30"
chapter_id: ch08-annotations-docs-verification
title: "Remove remaining test future annotations and verify repo-wide #355 checks"
description: "Remove from __future__ import annotations from all remaining files in src/py/tests/unit and src/py/tests/integration, verify zero occurrences across the entire repository, and pass Ruff, Mypy strict, bare Pyright, check_extras, test_import_boundaries, and 17-extension mypy.stubtest (#355)."
worksheet_format: full
status: stable
state: in_progress
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch08:t28"
  - "ch08:t29"
read_set:
  - "src/py/tests/unit/test_import_boundaries.py:1-60"
  - "src/py/tests/unit/test_freethreaded_gil.py:1-45"
  - "pyproject.toml:353-488"
files:
  - src/py/tests/unit
  - src/py/tests/integration
tests:
  - src/py/tests/unit/test_import_boundaries.py
  - src/py/tests/unit/test_freethreaded_gil.py
estimated_loc: 235
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch08
claimed_at: 2026-12-13T15:33:56Z
commit: null
sources:
  - id: import-boundaries
    resource: "repo:src/py/tests/unit/test_import_boundaries.py"
    title: "Cross-extension and upward import boundary test suite"
  - id: ft-tests
    resource: "repo:src/py/tests/unit/test_freethreaded_gil.py"
    title: "Free-threaded GIL verification test suite"
  - id: pyproject
    resource: "repo:pyproject.toml"
    title: "Ruff, Mypy, and Pyright repository configuration"
tags:
  - annotations
  - tests
  - static-analysis
  - stubtest
---

# ch08:t30 — Remove Remaining Test Future Annotations and Verify Repo-Wide `#355` Checks

## Objective & Scope Boundary

Remove `from __future__ import annotations` from all remaining `.py` files under `src/py/tests/unit/` (`agent/`, `build/`, `cache/`, `cli/`, `db/{root,dbapi,dialer,driver}`, `embeddings/`, `ffi/`, `server/`, `storage/`, `telemetry/`, `testing/`, `tools/`, `utils/`, `test_freethreaded_gil.py`, `test_import_boundaries.py`) and `src/py/tests/integration/` (16 files)[^import-boundaries][^ft-tests]. Confirm zero occurrences remain anywhere in `src/py/vertebra/`, `src/py/tests/`, `tools/`, and `docs/examples/`, and run the full Python static and 17-extension stub verification suite (`#355`)[^pyproject].

## Bounded Read Manifest

- `src/py/tests/unit/test_import_boundaries.py:1-60` — future import and import-isolation boundary checks.
- `src/py/tests/unit/test_freethreaded_gil.py:1-45` — future import and 17-extension list.
- `pyproject.toml:353-488` — Ruff (`UP037`, `TC006`, `F821`, `PLC0415`), Pyright, and Mypy `strict = true` scopes.
- Discover every remaining test file via `rg -l "from __future__ import annotations" src/py/tests`.

## Symbol & Signature Contracts

- Delete `from __future__ import annotations` from every remaining `.py` file under `src/py/tests/unit/` and `src/py/tests/integration/`.
- Quote only genuine forward references and `TYPE_CHECKING`-only names (`UP037` clean, zero `F821` undefined names, zero inline `#` comments).
- Confirm repo-wide invariant:
  - `rg -n "from __future__ import annotations" src/py/vertebra src/py/tests tools docs` returns zero matches.
- Verify full Python lint/type/stub suite passes:
  - `uv run --no-sync ruff check src/py tools docs/examples` and `uv run --no-sync ruff format --check src/py tools docs/examples`.
  - `uv run --no-sync mypy` (all configured paths in `pyproject.toml`: `src/py/vertebra`, `src/py/tests/{unit,integration}`, `tools/{scripts,pgo,docs,benchmarks}`, `docs/examples`).
  - `uv run --no-sync pyright` (bare invocation covering `src/py/vertebra` and `tools`).
  - `uv run --no-sync python tools/scripts/check_extras.py`.
  - `make stubtest` (17-extension fail-loud `mypy.stubtest` including `vertebra._valkey`).

## Edge Cases & Error Semantics

- **Import isolation preserved**: `test_import_boundaries.py` must pass in subprocesses proving no optional dependency (`litestar`, `fastapi`, `django`, `flask`, `starlette`, `alchemy`, `storage`, `agent`, `redis`) was hoisted out of `if TYPE_CHECKING:`.
- **Import startup budget preserved**: `uv run --no-sync python -X importtime -c "from vertebra import Vertebra, get"` must not pull in database drivers, extensions, or optional packages eagerly.
- **Integration tests without live DB containers**: Integration test files must compile, pass `mypy`, and collect cleanly under `pytest --collect-only src/py/tests/integration` without `NameError` at import time.

## Public-Seam Test Blueprint

- Run `pytest -k "not test_real_repo" src/py/tests/unit/test_import_boundaries.py src/py/tests/unit/test_freethreaded_gil.py src/py/tests/unit/agent src/py/tests/unit/cli src/py/tests/unit/server src/py/tests/unit/tools src/py/tests/unit/utils src/py/tests/unit/telemetry src/py/tests/unit/storage src/py/tests/unit/embeddings src/py/tests/unit/testing src/py/tests/unit/build src/py/tests/unit/cache src/py/tests/unit/ffi -q --tb=short` (deferring `test_real_repo_*` to `ch08:t43` once all moved OKF sources are swept).
- Run `pytest --collect-only src/py/tests/integration -q` to guarantee every integration test module evaluates all annotations at import time without error.

## Verification

```bash
rg -n "from __future__ import annotations" src/py/vertebra src/py/tests tools docs && exit 1 || true
uv run --no-sync ruff check src/py tools docs/examples
uv run --no-sync ruff format --check src/py tools docs/examples
uv run --no-sync mypy
uv run --no-sync pyright
uv run --no-sync python tools/scripts/check_extras.py
make stubtest
uv run --no-sync pytest src/py/tests/unit/test_import_boundaries.py src/py/tests/unit/test_freethreaded_gil.py -q --tb=short
uv run --no-sync pytest --collect-only src/py/tests/integration -q
```

## Acceptance Criteria

- [ ] Zero occurrences of `from __future__ import annotations` exist anywhere across `src/py/vertebra/`, `src/py/tests/`, `tools/`, and `docs/`.
- [ ] Full Ruff check + format, Mypy (`strict = true`), bare Pyright, `check_extras.py`, and 17-extension `make stubtest` exit `0`.
- [ ] `test_import_boundaries.py`, `test_freethreaded_gil.py`, remaining unit suites, and `pytest --collect-only src/py/tests/integration` exit `0`.

## Notes & Discoveries

- Note any file created or moved by `ch05`/`ch06` that still carried future annotations and confirm zero remaining hits across the entire repository before marking complete.
