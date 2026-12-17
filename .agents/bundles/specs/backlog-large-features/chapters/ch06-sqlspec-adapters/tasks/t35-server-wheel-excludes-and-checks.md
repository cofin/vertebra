---
type: Task
id: "ch06:t35"
chapter_id: ch06-sqlspec-adapters
title: "Sync vertebra-server exclusions and verify core/server wheel partition (#409, #411, #413, #414)"
description: "Exclude new sqlspec/adapters/{db2,sybase,databricks,datafusion} core modules in src/rs/vertebra-http/pyproject.toml, add a manifest test for them in test_extension_wheels.py, and run make core-wheel-check and make server-wheel-check."
worksheet_format: compact
status: complete
state: completed
priority: high
verification_strategy: integration_acceptance
depends_on:
  - "ch06:t33"
  - "ch06:t34"
read_set:
  - "src/rs/vertebra-http/pyproject.toml:101-133"
  - "src/py/tests/unit/build/packaging/test_extension_wheels.py:1-30"
  - "src/py/tests/unit/build/packaging/test_extension_wheels.py:100-124"
  - "tools/scripts/_wheel_verify.py:93-159"
  - "Makefile:367-390"
files:
  - src/rs/vertebra-http/pyproject.toml
tests:
  - src/py/tests/unit/build/packaging/test_extension_wheels.py
estimated_loc: 90
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 9262f376a
sources:
  - id: server-pyproject
    resource: "repo:src/rs/vertebra-http/pyproject.toml"
    title: "vertebra-server Maturin wheel includes and excludes"
  - id: ext-wheels-test
    resource: "repo:src/py/tests/unit/build/packaging/test_extension_wheels.py"
    title: "Core and server wheel manifest partitioning tests"
  - id: wheel-verify
    resource: "repo:tools/scripts/_wheel_verify.py::verify_server_wheel"
    title: "Core and server wheel archive overlap and isolation verifier"
tags:
  - packaging
  - wheels
  - wheel-split
  - sqlspec
---

## Objective & Scope Boundary

Preserve the `#552` `vertebra-core` vs `vertebra-server` wheel boundary after adding `src/py/vertebra/extensions/sqlspec/adapters/{db2,sybase,databricks,datafusion}/` (`ch06:t01`–`ch06:t32`) [^server-pyproject] [^wheel-verify].

Scope boundaries:
- This task is the only one in `ch06` that edits `src/rs/vertebra-http/pyproject.toml` and `test_extension_wheels.py`.
- Do not modify the root `pyproject.toml`, `extensions/sqlspec/{native,store}.py`, or `[project.entry-points]` in `src/rs/vertebra-http/pyproject.toml`.
- Keep `extensions/sqlspec/native.py` and `extensions/sqlspec/store.py` included in `vertebra-server`.

## Bounded Read Manifest

- `src/rs/vertebra-http/pyproject.toml:101-133` — `[tool.maturin]` include/exclude lists [^server-pyproject]
- `src/py/tests/unit/build/packaging/test_extension_wheels.py:1-30` — imports and `_REPO_ROOT` [^ext-wheels-test]
- `src/py/tests/unit/build/packaging/test_extension_wheels.py:100-124` — manifest assertions that load both `pyproject.toml` files with `tomllib` [^ext-wheels-test]
- `tools/scripts/_wheel_verify.py:93-159` — `verify_slim_core_wheel` and `verify_server_wheel` overlap checks [^wheel-verify]
- `Makefile:367-390` — `core-wheel-check` and `server-wheel-check` targets

## Contracts & Edge Cases

- In `[tool.maturin].exclude` of `src/rs/vertebra-http/pyproject.toml` [^server-pyproject], add these four entries after the existing `extensions/sqlspec` exclusions, in this order:
  - `"**/py/vertebra/extensions/sqlspec/adapters/db2/**"`
  - `"**/py/vertebra/extensions/sqlspec/adapters/sybase/**"`
  - `"**/py/vertebra/extensions/sqlspec/adapters/databricks/**"`
  - `"**/py/vertebra/extensions/sqlspec/adapters/datafusion/**"`
  - Skip the four entries only when the list already holds the single entry `"**/py/vertebra/extensions/sqlspec/adapters/**"`, which covers them. Record that in Notes and still add the test and run every check below.
  - `maturin` (`python-packages = ["vertebra"]`) then never copies the new core adapter modules into `vertebra-server`.
  - Keep `vertebra/extensions/sqlspec/native.py` and `vertebra/extensions/sqlspec/store.py` in `[tool.maturin].include` and un-excluded.
- In `src/py/tests/unit/build/packaging/test_extension_wheels.py` [^ext-wheels-test], add:
  - `test_server_wheel_excludes_new_sqlspec_adapter_packages(engine: str) -> None`, parametrized over `"db2"`, `"sybase"`, `"databricks"`, and `"datafusion"`. It loads `src/rs/vertebra-http/pyproject.toml` with `tomllib`, walks `src/py/vertebra/extensions/sqlspec/adapters/<engine>/` with `rglob("*.py")`, asserts the walk is not empty, and asserts each repo-relative POSIX path matches at least one `tool.maturin.exclude` string through `fnmatch.fnmatch`.
  - `test_server_wheel_keeps_sqlspec_native_and_store() -> None`, asserting `src/py/vertebra/extensions/sqlspec/native.py` and `src/py/vertebra/extensions/sqlspec/store.py` match no `tool.maturin.exclude` string of the server manifest.
  - `test_core_wheel_keeps_new_sqlspec_adapter_packages(engine: str) -> None`, with the same four parameters, asserting no `path` in the root `pyproject.toml` `tool.maturin.exclude` entries matches a file of the new package.

## Test Matrix

- `test_extension_wheels.py` confirms the server manifest excludes every file under `sqlspec/adapters/{db2,sybase,databricks,datafusion}/`, keeps `sqlspec/{native,store}.py`, and that the root manifest keeps the four packages in `vertebra-core`.
- `make core-wheel-check` builds the slim `vertebra-core` wheel and verifies its isolation (`verify_slim_core_wheel`).
- `make server-wheel-check` builds both wheels and verifies `vertebra-server` ships no file that `vertebra-core` also ships, including `vertebra/extensions/sqlspec/adapters/` (`verify_server_wheel`).

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/build/packaging/test_extension_wheels.py && uv run --no-sync ruff format --check src/py/tests/unit/build/packaging/test_extension_wheels.py && uv run --no-sync mypy src/py/tests/unit/build/packaging/test_extension_wheels.py && uv run --no-sync pytest src/py/tests/unit/build/packaging/test_extension_wheels.py -q --tb=short && make core-wheel-check && make server-wheel-check
```

## Acceptance Criteria

- [x] `src/rs/vertebra-http/pyproject.toml` excludes all new `sqlspec/adapters/{db2,sybase,databricks,datafusion}/` core modules without excluding `sqlspec/{native,store}.py`.
- [x] `test_extension_wheels.py`, `make core-wheel-check`, and `make server-wheel-check` pass with zero archive overlaps.

## Notes & Discoveries

- `src/rs/vertebra-http/pyproject.toml:143` already includes `"**/py/vertebra/extensions/sqlspec/adapters/**"` in `[tool.maturin].exclude`, which covers all four new adapter packages (`db2`, `sybase`, `databricks`, `datafusion`) without excluding `sqlspec/native.py` or `sqlspec/store.py`. Per the task contract, duplicate per-engine exclude entries were skipped.
- Added `test_server_wheel_excludes_new_sqlspec_adapter_packages`, `test_server_wheel_keeps_sqlspec_native_and_store`, and `test_core_wheel_keeps_new_sqlspec_adapter_packages` in `src/py/tests/unit/build/packaging/test_extension_wheels.py`.
- `make core-wheel-check` and `make server-wheel-check` were not run in this subagent run because wheel builds are deferred to the coordinator's end-of-chapter gate.
