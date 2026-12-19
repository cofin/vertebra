# Planner Notes — ch01-fixtures-and-test-doubles

## Files Written

- `spec.md`
- `tasks/t01-plugin-isolation-and-support-root.md`
- `tasks/t02-support-broker-and-queue-doubles.md`
- `tasks/t03-support-http-and-agent-doubles.md`
- `tasks/t04-support-storage-doubles.md`
- `tasks/t05-support-wasm-doubles.md`
- `tasks/t06-extract-resp3-server.md`
- `tasks/t07-support-sql-and-adapters.md`
- `tasks/t08-migrate-db-and-sqlalchemy-callers.md`
- `tasks/t09-migrate-sqlspec-core-and-fakes.md`
- `tasks/t10-migrate-sqlspec-adapters-and-fakes.md`
- `tasks/t11-retire-sql-doubles-and-hygiene-gate.md`
- `planner-notes.md`

## Task Summaries

- `ch01:t01`: Remove 22 `pytest_databases` plugins from root `src/py/tests/conftest.py`, register them inside `src/py/tests/integration/conftest.py::pytest_configure` via `config.pluginmanager.import_plugin`, and scaffold `src/py/tests/_support/__init__.py` (`settle`, `enter_context`, `assert_conforms_protocol`).
- `ch01:t02`: Build protocol-verified `src/py/tests/_support/broker.py`, delete 3 legacy `unit/framework/_queue_*_doubles.py` files, and migrate 8 queue and broker unit test modules.
- `ch01:t03`: Build `src/py/tests/_support/http.py` (avoiding private `_make_handler_id` imports), delete 8 legacy server/agent/MCP/A2A/SSE/security `*_doubles.py` files, and migrate 50 caller test modules.
- `ch01:t04`: Build `src/py/tests/_support/storage.py` with `MockTokenServer`, `token_server`, and shared upload/native/IAM doubles, delete `unit/storage/_doubles.py`, and migrate 7 storage and DuckDB GCS auth suites.
- `ch01:t05`: Build configurable Wasmtime and Component Model doubles in `src/py/tests/_support/wasm.py` and collapse the 5 duplicated inline fake stacks in `unit/wasm/test_wasm.py`.
- `ch01:t06`: Extract 601-LOC `Resp3FakeServer` and `resp3_server` fixture into opt-in `src/py/tests/_support/resp_server.py`, delete `src/py/tests/unit/conftest.py`, and migrate all 7 caller modules.
- `ch01:t07`: Build protocol-verified `src/py/tests/_support/sql.py` and `src/py/tests/_support/sql_adapters/{bigquery,mssql,mysql,oracle,spanner}.py` consolidating shared SQL/SQLSpec doubles and base classes for 119+ inline SQLSpec fakes, verified by `test_support_sql_contracts.py`.
- `ch01:t08`: Migrate 62 DB adapter, dialer, channel, SQLAlchemy, and integration DB callers (plus `mysql/conftest.py` and `postgres/_doubles/ports.py`) onto `tests._support.*`.
- `ch01:t09`: Migrate 9 SQLSpec core unit test files onto `tests._support.{sql,broker}` and collapse repeated inline session, config, pool, rollback, and broker fakes.
- `ch01:t10`: Migrate 19 SQLSpec adapter unit test files onto `tests._support.{sql,sql_adapters}` and collapse repeated inline cursor, pool, savepoint, rollback, scripted-driver, and dictionary fakes.
- `ch01:t11`: Delete the remaining 8 legacy SQL/DB/SQLSpec `*_doubles.py` files and add `test_support_hygiene.py` enforcing zero `*_doubles.py` regression, clean public `_support` imports, and cross-package protocol checks.

## Root Spec Issues

- **Pytest 9.2 non-top-level `pytest_plugins` restriction**: Under pytest 9.2.0, defining a module-level `pytest_plugins` list inside `src/py/tests/integration/conftest.py` fails collection (`Defining 'pytest_plugins' in a non-top-level conftest is no longer supported`) whenever pytest runs at root (`pytest src/py/tests`, bare `pytest`, `make py-test`, `make coverage`). Verified against pytest 9.2.0 and `pytest_databases`: none of the 22 submodules define `pytest_addoption` (`pytest_databases._service` already registers options via its `pytest11` entrypoint), `docker/spanner.py::pytest_configure` executes via pytest historic hook replay, and `FixtureManager.pytest_plugin_registered` parses fixtures immediately for dynamically registered plugins. `ch01` therefore moves `_CANDIDATE_DB_PLUGINS` from `src/py/tests/conftest.py` and registers the 22 plugins via `config.pluginmanager.import_plugin` inside `integration/conftest.py::pytest_configure`. Downstream `ch02:t06` targets `src/py/tests/_support/sql_adapters/spanner.py::in_process_spanner_wire_server` directly after `ch01` relocates it from `unit/db/adapters/spanner/_doubles.py`.
- **Vendor wire simulators in `sql_adapters/`**: Placing the 5 large vendor wire/client simulators (`oracle` 1,879L, `spanner` 1,501L, `bigquery` 583L, `mssql` 502L, `mysql` 225L) under `src/py/tests/_support/sql_adapters/` (with cross-suite classes re-exported from `tests._support.sql`) avoids turning `tests/_support/sql.py` into a 6,800-LOC monolith while still retiring all 20 legacy `*_doubles.py` modules.
- **PostgreSQL 4-file `_doubles/` directory**: `src/py/tests/unit/db/adapters/postgres/_doubles/` (4,764 LOC across 4 files) is a package directory not counted among the 20 `*_doubles.py` files; `ch01:t08` updates `ports.py`'s `CountingAwaitable` import and leaves the PostgreSQL binary wire harness in place.

## Open Questions

None.
