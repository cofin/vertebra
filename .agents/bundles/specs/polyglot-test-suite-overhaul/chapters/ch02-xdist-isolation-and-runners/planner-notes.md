# Planner Notes — ch02-xdist-isolation-and-runners

## Files Written

- `chapters/ch02-xdist-isolation-and-runners/spec.md`
- `chapters/ch02-xdist-isolation-and-runners/tasks/t01-conformance-gate-xdist-and-worker-fixtures.md`
- `chapters/ch02-xdist-isolation-and-runners/tasks/t02-audit-and-uniquify-shm-names.md`
- `chapters/ch02-xdist-isolation-and-runners/tasks/t03-isolate-integration-db-tables-and-queues.md`
- `chapters/ch02-xdist-isolation-and-runners/tasks/t04-isolate-integration-extension-tables-and-django.md`
- `chapters/ch02-xdist-isolation-and-runners/tasks/t05-isolate-unit-django-setup.md`
- `chapters/ch02-xdist-isolation-and-runners/tasks/t06-isolate-unit-env-and-cwd.md`
- `chapters/ch02-xdist-isolation-and-runners/tasks/t07-unify-makefile-and-ci-parallel-runners.md`
- `chapters/ch02-xdist-isolation-and-runners/planner-notes.md`

## Task Summaries

- `ch02:t01`: Move `ConformanceGate` aggregation to controller `pytest_runtest_logreport` via `report.user_properties`, skip worker `pytest_sessionfinish` gating, and add `worker_table_prefix` / `unique_table_name` fixtures.
- `ch02:t02`: Wire `unique_shm_name()` to root worker `_issued_shm_names` teardown and replace hardcoded and ad-hoc real POSIX SHM segment names across 6 unit files.
- `ch02:t03`: Replace hardcoded tables, procs, and Oracle AQ queues with `unique_table_name` across all 6 flagged `integration/db/` files (`test_driver_conformance.py`, `test_{oracle,mssql,mysql,db2,sybase}_native.py`).
- `ch02:t04`: Isolate cached Django tables, `django.setup()`, extension tables, and `bind_key="shared"` across all 4 flagged `integration/extensions/` files.
- `ch02:t05`: Create idempotent `unit/extensions/django/_isolation.py` and migrate all 9 unit files off raw `django.setup()` / `settings.configure()`.
- `ch02:t06`: Replace direct `os.environ` mutations across 4 unit/support files (including unrestored `os.environ.pop` in `test_lease_broker.py::test_native_lease_broker_from_env_fd_inheritance` and `tests/_support/sql_adapters/spanner.py::in_process_spanner_wire_server`) and `os.chdir()` in `test_cli_js.py` with `monkeypatch` / `patch.dict`.
- `ch02:t07`: Mirror CI 2-stage parallel execution in `Makefile` `py-test`, upgrade CI `integration/{db,extensions,embeddings}` to `-n auto --dist loadscope`, and collapse 12 uneven `<engine>-test` targets plus `bigquery`, `spanner`, and `datafusion` into one metadata-driven `%-test` rule.

## Root Spec Issues

- None. Note two minor implementation coordination items already consistent with root `spec.md`:
  1. The research brief groups `test_django_mssql_live.py` and `test_gcp_emulators_live.py` on one bullet (yielding 9 bullets / 10 files); all 10 integration files are explicitly covered across `ch02:t03` (6 files) and `ch02:t04` (4 files).
  2. `src/py/tests/unit/db/adapters/spanner/_doubles.py` is retired by `ch01:t07`/`ch01:t11`; because `ch02` depends on `ch01`, `ch02:t06` targets `src/py/tests/_support/sql_adapters/spanner.py` directly.
  3. `datafusion` has no standalone Rust crate (`src/rs/vertebra-datafusion` does not exist) or stubtest module, so `ch02:t07` makes `ENGINE_RS_ARGS_<e>` and `ENGINE_STUB_<e>` optional in the unified `%-test` rule.

## Open Questions

- None.
