---
type: Task
id: "ch01:t01"
chapter_id: ch01-fixtures-and-test-doubles
title: "Isolate 22 pytest_databases plugins and scaffold tests/_support root"
description: "Move the 22 pytest_databases plugin registrations from root conftest.py into integration/conftest.py::pytest_configure and create tests/_support/__init__.py with shared settle, enter_context, and protocol verification helpers."
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/py/tests/conftest.py
  - src/py/tests/integration/conftest.py
  - src/py/tests/unit/test_conftest_shm_cleanup.py
  - src/py/tests/unit/db/_doubles.py
  - src/py/tests/unit/extensions/sqlspec/_doubles.py
files:
  - src/py/tests/conftest.py
  - src/py/tests/integration/conftest.py
  - src/py/tests/_support/__init__.py
tests:
  - src/py/tests/unit/test_fixture_isolation.py
estimated_loc: 180
plan_revision: 3
plan_commit: f9db7db3
commit: 736d7997
last_verified_at: "2026-12-20T00:28:00Z"
last_verified_commit: 736d7997
verification_evidence: "ruff check/format, mypy _support/__init__.py, pytest 34 passed, collect-only 657 passed"
claimed_by: null
claimed_at: null
generated:
  by: "flow/0.30.1"
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:35:00Z"
    commit: f9db7db3
sources:
  - id: root-conftest
    resource: repo:src/py/tests/conftest.py
    title: "Root pytest configuration registering 22 pytest_databases plugins"
  - id: int-conftest
    resource: repo:src/py/tests/integration/conftest.py
    title: "Integration conftest receiving lazy database plugin registration"
  - id: shm-conftest-test
    resource: repo:src/py/tests/unit/test_conftest_shm_cleanup.py
    title: "Existing conftest SHM cleanup and asyncio runner tests"
  - id: db-doubles
    resource: repo:src/py/tests/unit/db/_doubles.py
    title: "Source definition of settle helper"
  - id: sqlspec-doubles
    resource: repo:src/py/tests/unit/extensions/sqlspec/_doubles.py
    title: "Source definition of enter_context helper"
tags:
  - pytest
  - fixtures
  - isolation
  - support-package
---

# ch01:t01 — Isolate 22 pytest_databases plugins and scaffold tests/_support root

## Objective & Scope Boundary

Remove all 22 `pytest_databases` plugin entries from `src/py/tests/conftest.py::_CANDIDATE_DB_PLUGINS` and `pytest_plugins`[^root-conftest] so unit test runs load zero Docker database plugins. Register installed `pytest_databases` plugins inside `src/py/tests/integration/conftest.py::pytest_configure`[^int-conftest] so integration and full-tree `pytest src/py/tests` runs load all database fixtures without triggering pytest 9's non-top-level `pytest_plugins` error. Create `src/py/tests/_support/__init__.py` providing canonical `settle(mode, value)`, `enter_context(mode, cm)`, and `assert_conforms_protocol` as defined in `spec.md`.

Do not delete `src/py/tests/unit/conftest.py` or any legacy `*_doubles.py` file in this task.

## Bounded Read Manifest

- `src/py/tests/conftest.py` (`_CANDIDATE_DB_PLUGINS`, `pytest_plugins`, and `importlib.util` import)[^root-conftest]
- `src/py/tests/integration/conftest.py` (`pytest_configure`)[^int-conftest]
- `src/py/tests/unit/test_conftest_shm_cleanup.py` (existing conftest invariants)[^shm-conftest-test]
- `src/py/tests/unit/db/_doubles.py` (`settle`)[^db-doubles]
- `src/py/tests/unit/extensions/sqlspec/_doubles.py` (`enter_context`)[^sqlspec-doubles]

## Contracts & Edge Cases

- **Root `src/py/tests/conftest.py`**: Delete `_CANDIDATE_DB_PLUGINS`, `pytest_plugins`, and the unused `import importlib.util` import[^root-conftest]. Keep all asyncio runner hooks, `_isolate_offload_env`, `shm_name`, and `_cleanup_shm` untouched[^shm-conftest-test].
- **Integration `src/py/tests/integration/conftest.py`**: Define `_CANDIDATE_DB_PLUGINS: Final[tuple[str, ...]]` with all 22 entries moved verbatim from root `conftest.py` and add `_register_database_plugins(config: pytest.Config) -> None` invoked at the start of `pytest_configure(config)`[^int-conftest]. Guard with `importlib.util.find_spec("pytest_databases") is not None` and call `config.pluginmanager.import_plugin(plugin)` for each installed plugin whose `find_spec(plugin)` is not `None` and not already registered.
- **No module-level `pytest_plugins` in `integration/conftest.py`**: Never expose a module attribute named `pytest_plugins` in `integration/conftest.py`, because pytest 9 fails collection whenever `pytest src/py/tests` enters `integration/` after `_do_configure`.
- **Plain import safety**: Importing `tests.integration.conftest` directly from unit tests (such as `test_postgres_zero_skip_gate.py`) must not import or register any `pytest_databases` submodule.
- **`src/py/tests/_support/__init__.py`**: Implement canonical `settle(mode, value)`[^db-doubles], `enter_context(mode, cm)`[^sqlspec-doubles], and `assert_conforms_protocol` per `spec.md`:
  - `settle(mode, value)` asserts `inspect.isawaitable(value)` matches `mode == "async"`, raising `AssertionError` if `mode == "async"` receives a non-awaitable or `mode == "sync"` receives an awaitable.
  - `enter_context(mode, cm)` asserts `__enter__`/`__exit__` for `mode == "sync"` and `__aenter__`/`__aexit__` for `mode == "async"`, raising `AssertionError` on mismatch and propagating body and exit exceptions without swallowing `__notes__`.
  - `assert_conforms_protocol` checks public callable/property presence and coroutine-vs-sync parity on `Protocol` targets without depending on `typing.runtime_checkable` alone.

## Test Matrix

| Case | File | Observable Assertion |
|---|---|---|
| Root conftest registers zero DB plugins | `src/py/tests/unit/test_fixture_isolation.py` | `not hasattr(tests_conftest, "pytest_plugins")` and zero `pytest_databases.docker.*` / `pytest_databases.embedded.*` plugins active in `pytestconfig.pluginmanager` during unit run |
| Integration `pytest_configure` registers plugins safely | `src/py/tests/unit/test_fixture_isolation.py` | `not hasattr(integration_conftest, "pytest_plugins")` and calling `_register_database_plugins(stub_config)` invokes `import_plugin` only for installed candidate plugins without duplicating already-registered plugins |
| `settle(mode, value)` and `enter_context(mode, cm)` sync/async dispatch and protocol checks | `src/py/tests/unit/test_fixture_isolation.py` | `await settle("sync", 42) == 42`, `await settle("async", coro()) == 99`, mismatched awaitable raises `AssertionError` (`settle("async", 42)`, `settle("sync", coro())`), `enter_context` enters matching sync/async managers cleanly, mismatched context manager raises `AssertionError`, and exception `__notes__` propagate intact |
| `assert_conforms_protocol` positive and negative paths | `src/py/tests/unit/test_fixture_isolation.py` | Passes for conforming sync/async double; raises `AssertionError` naming missing attribute or sync/async mismatch |
| Full-tree collection smoke check | CLI verification | `pytest --collect-only src/py/tests/unit/test_fixture_isolation.py src/py/tests/integration/db/test_driver_conformance.py -q` exits 0 without non-top-level `pytest_plugins` failure |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/conftest.py src/py/tests/integration/conftest.py src/py/tests/_support/__init__.py src/py/tests/unit/test_fixture_isolation.py
uv run --no-sync pytest src/py/tests/unit/test_fixture_isolation.py src/py/tests/unit/test_conftest_shm_cleanup.py src/py/tests/unit/db/test_postgres_zero_skip_gate.py -q --tb=short
uv run --no-sync pytest --collect-only src/py/tests/unit/test_fixture_isolation.py src/py/tests/integration/db/test_driver_conformance.py -q
```

## Acceptance Criteria

- [ ] `src/py/tests/conftest.py` has zero references to `pytest_databases` or `pytest_plugins`.
- [ ] `src/py/tests/integration/conftest.py` registers all 22 installed `pytest_databases` plugins inside `pytest_configure(config)` without defining module-level `pytest_plugins`.
- [ ] `src/py/tests/_support/__init__.py` exports canonical `settle(mode, value)`, `enter_context(mode, cm)`, and `assert_conforms_protocol` with strict protocol assertions, clean Ruff, and strict type annotations.
- [ ] All unit and collection checks above pass deterministically.

[^root-conftest]: `src/py/tests/conftest.py`
[^int-conftest]: `src/py/tests/integration/conftest.py`
[^shm-conftest-test]: `src/py/tests/unit/test_conftest_shm_cleanup.py`
[^db-doubles]: `src/py/tests/unit/db/_doubles.py`
[^sqlspec-doubles]: `src/py/tests/unit/extensions/sqlspec/_doubles.py`
