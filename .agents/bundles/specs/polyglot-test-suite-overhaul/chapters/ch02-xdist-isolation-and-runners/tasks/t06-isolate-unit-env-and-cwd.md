---
type: Task
id: "ch02:t06"
chapter_id: ch02-xdist-isolation-and-runners
title: "Replace direct os.environ and os.chdir mutations in unit tests"
description: "Convert 4 direct os.environ mutators and 1 os.chdir caller in unit tests to monkeypatch or patch.dict so worker state never leaks."
status: stable
state: completed
priority: medium
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/py/tests/unit/extensions/broker/test_lease_broker.py
  - src/py/tests/_support/sql_adapters/spanner.py
  - src/py/tests/unit/server/test_runtime_tuning.py
  - src/py/tests/unit/extensions/litestar/test_plugin.py
  - src/py/tests/unit/cli/test_cli_js.py
files:
  - src/py/tests/unit/extensions/broker/test_lease_broker.py
  - src/py/tests/_support/sql_adapters/spanner.py
  - src/py/tests/unit/server/test_runtime_tuning.py
  - src/py/tests/unit/extensions/litestar/test_plugin.py
  - src/py/tests/unit/cli/test_cli_js.py
tests:
  - src/py/tests/unit/test_env_cwd_isolation.py
estimated_loc: 90
plan_revision: 3
plan_commit: f9db7db3
commit: d73cb38c
last_verified_at: "2026-12-20T01:08:30Z"
last_verified_commit: d73cb38c
verification_evidence: "ruff check, pytest -n auto 348 passed + 3x215 broker -n auto passed"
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
  - id: lease-broker
    resource: repo:src/py/tests/unit/extensions/broker/test_lease_broker.py
    title: "Broker unit test popping os.environ without restore"
  - id: spanner-adapter-support
    resource: ../../ch01-fixtures-and-test-doubles/tasks/t07-support-sql-and-adapters.md
    title: "ch01:t07 relocating Spanner wire server double to tests/_support/sql_adapters/spanner.py"
  - id: runtime-tuning
    resource: repo:src/py/tests/unit/server/test_runtime_tuning.py
    title: "Runtime tuning unit test manually mutating os.environ"
  - id: litestar-plugin
    resource: repo:src/py/tests/unit/extensions/litestar/test_plugin.py
    title: "Litestar plugin unit test manually mutating os.environ"
  - id: cli-js
    resource: repo:src/py/tests/unit/cli/test_cli_js.py
    title: "CLI JS unit test invoking os.chdir directly"
tags:
  - pytest
  - xdist
  - environment
  - isolation
---

# ch02:t06 — Replace direct os.environ and os.chdir mutations in unit tests

## Objective & Scope Boundary

Eliminate process-wide `os.environ` and working-directory mutations across the 5 flagged unit and support files (`src/py/tests/unit/extensions/broker/test_lease_broker.py::test_native_lease_broker_from_env_fd_inheritance`[^lease-broker], `src/py/tests/_support/sql_adapters/spanner.py::in_process_spanner_wire_server`[^spanner-adapter-support], `src/py/tests/unit/server/test_runtime_tuning.py::test_gil_audit_quarantines_unsafe_modules_to_single_shard` / `test_cli_loop_option_enforces_loop_backend_choices`[^runtime-tuning], `src/py/tests/unit/extensions/litestar/test_plugin.py::test_litestar_plugin_on_app_init_and_server_lifespan` / `litestar_cli_app`[^litestar-plugin], and `src/py/tests/unit/cli/test_cli_js.py`[^cli-js]) using `pytest.MonkeyPatch` or `unittest.mock.patch.dict`.

Out of scope: Django configuration isolation (owned by `ch02:t05`) and SHM name auditing (owned by `ch02:t02`). Because `ch01:t07` and `ch01:t11` retire `unit/db/adapters/spanner/_doubles.py` into `src/py/tests/_support/sql_adapters/spanner.py`, this task edits `src/py/tests/_support/sql_adapters/spanner.py` directly.

## Bounded Read Manifest

- `src/py/tests/unit/extensions/broker/test_lease_broker.py` — inspect `test_native_lease_broker_from_env_fd_inheritance`[^lease-broker].
- `src/py/tests/_support/sql_adapters/spanner.py` — inspect `in_process_spanner_wire_server` manual `os.environ` restore[^spanner-adapter-support].
- `src/py/tests/unit/server/test_runtime_tuning.py` — inspect manual `os.environ` mutations in `test_gil_audit_quarantines_unsafe_modules_to_single_shard` and `test_cli_loop_option_enforces_loop_backend_choices`[^runtime-tuning].
- `src/py/tests/unit/extensions/litestar/test_plugin.py` — inspect manual `os.environ` mutations in `server_lifespan`, `test_litestar_plugin_on_app_init_and_server_lifespan`, and `litestar_cli_app`[^litestar-plugin].
- `src/py/tests/unit/cli/test_cli_js.py` — inspect `os.chdir` calls in `test_js_add_creates_dependency`, `test_js_remove_removes_dependency`, and `test_js_install_syncs_wheel_client_without_npm_deps`[^cli-js].

## Contracts & Edge Cases

- **`test_lease_broker.py`[^lease-broker]**: Add `monkeypatch: pytest.MonkeyPatch` to `test_native_lease_broker_from_env_fd_inheritance` and replace `os.environ.pop("VERTEBRA_BROKER_SHM_FD", None)` / `os.environ.pop("VERTEBRA_BROKER_SHM_SIZE", None)` with `monkeypatch.delenv(..., raising=False)`.
- **`test_runtime_tuning.py`[^runtime-tuning] and `litestar/test_plugin.py`[^litestar-plugin]**: Replace manual `os.environ` save/restore blocks with `monkeypatch.setenv` / `monkeypatch.delenv`.
- **`src/py/tests/_support/sql_adapters/spanner.py`[^spanner-adapter-support]**: Replace manual `os.environ` save/restore inside `in_process_spanner_wire_server` with `unittest.mock.patch.dict(os.environ, ..., clear=False)` restoring cleanly on exceptions.
- **`test_cli_js.py`[^cli-js]**: Replace every `os.chdir(...)` call with `monkeypatch.chdir(...)`.
- **Edge cases**:
  - Restoring environment variables and `os.getcwd()` must hold even when a test fails mid-execution.
  - Pre-existing values of `VERTEBRA_BROKER_SHM_FD` and `VERTEBRA_BROKER_SHM_SIZE` must remain identical after `test_native_lease_broker_from_env_fd_inheritance` finishes.

## Test Matrix

Add `src/py/tests/unit/test_env_cwd_isolation.py` covering:

| Scenario | Input / Setup | Expected Outcome |
|---|---|---|
| Broker env preservation | Pre-set `VERTEBRA_BROKER_SHM_FD`/`SIZE`, run `test_native_lease_broker_from_env_fd_inheritance` via `MonkeyPatch` | Original env values restored intact on teardown |
| Static AST audit | Parse all 5 target files (`test_lease_broker.py`, `tests/_support/sql_adapters/spanner.py`, `test_runtime_tuning.py`, `litestar/test_plugin.py`, `test_cli_js.py`) | Zero direct `os.environ.pop`, `os.environ[...] =`, `del os.environ[...]`, or `os.chdir(` calls |
| Parallel suite check | Run all target suites (including Spanner adapter unit tests) together under `-n 2` | Zero cwd or env leakage between tests |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/extensions/broker/test_lease_broker.py src/py/tests/_support/sql_adapters/spanner.py src/py/tests/unit/server/test_runtime_tuning.py src/py/tests/unit/extensions/litestar/test_plugin.py src/py/tests/unit/cli/test_cli_js.py src/py/tests/unit/test_env_cwd_isolation.py && uv run --no-sync pytest src/py/tests/unit/test_env_cwd_isolation.py src/py/tests/unit/extensions/broker/test_lease_broker.py src/py/tests/unit/db/adapters/spanner/test_driver.py src/py/tests/unit/server/test_runtime_tuning.py src/py/tests/unit/extensions/litestar/test_plugin.py src/py/tests/unit/cli/test_cli_js.py -n 2 -q --tb=short
```

## Acceptance Criteria

- [ ] `src/py/tests/unit/extensions/broker/test_lease_broker.py::test_native_lease_broker_from_env_fd_inheritance` uses `monkeypatch.delenv(..., raising=False)` and never permanently removes broker env vars.
- [ ] All 4 `os.environ` mutator files (including `src/py/tests/_support/sql_adapters/spanner.py`) and `test_cli_js.py` use `monkeypatch` or `patch.dict`.
- [ ] `test_env_cwd_isolation.py` and all touched suites pass under `-n 2`.

[^lease-broker]: `src/py/tests/unit/extensions/broker/test_lease_broker.py`
[^spanner-adapter-support]: `../../ch01-fixtures-and-test-doubles/tasks/t07-support-sql-and-adapters.md`
[^runtime-tuning]: `src/py/tests/unit/server/test_runtime_tuning.py`
[^litestar-plugin]: `src/py/tests/unit/extensions/litestar/test_plugin.py`
[^cli-js]: `src/py/tests/unit/cli/test_cli_js.py`
