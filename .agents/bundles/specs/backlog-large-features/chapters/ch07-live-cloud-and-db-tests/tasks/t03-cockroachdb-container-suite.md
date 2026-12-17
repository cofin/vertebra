---
type: Task
id: "ch07:t03"
chapter_id: ch07-live-cloud-and-db-tests
title: "Add CockroachDB container fixture and live integration suite (#415)"
description: "Expose vtb_cockroachdb_config in integration/conftest.py using pytest-databases cockroachdb_service and add src/py/tests/integration/db/test_cockroachdb_live.py covering --cluster routing, SAVEPOINT cockroach_restart retries, and RESET ALL pooling."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: integration_acceptance
depends_on:
  - "ch07:t01"
read_set:
  - "src/py/tests/integration/conftest.py:24-40"
  - "src/py/tests/integration/conftest.py:455-472"
  - "src/py/vertebra/db/adapters/postgres/config.py:100-125"
  - "src/py/tests/integration/db/test_postgres_command_deadlines.py:16-50"
files:
  - src/py/tests/integration/conftest.py
tests:
  - src/py/tests/integration/db/test_cockroachdb_live.py
estimated_loc: 175
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 7d76117f3
sources:
  - id: integration-conftest
    resource: "repo:src/py/tests/integration/conftest.py::pytest_configure"
    title: "Integration test fixtures and pytest-databases wrappers"
  - id: pg-config
    resource: "repo:src/py/vertebra/db/adapters/postgres/config.py::PostgreSQLConfig"
    title: "PostgreSQLConfig with cockroach_cluster routing option"
  - id: pg-conn-tx
    resource: "repo:src/rs/vertebra-postgres/src/session/connection_tx.rs::PostgresConnection.reset_for_pool_return"
    title: "CockroachDB RESET ALL and savepoint connection behavior"
tags:
  - cockroachdb
  - postgres
  - containers
  - conformance
  - issue-415
---

## Objective & Scope Boundary

Wire `vtb_cockroachdb_config` over `pytest-databases` `cockroachdb_service` in `src/py/tests/integration/conftest.py` [^integration-conftest] and add `src/py/tests/integration/db/test_cockroachdb_live.py` (`Refs #415`) exercising real CockroachDB container queries, `--cluster=<id>` startup forwarding, `SAVEPOINT cockroach_restart` retry loops, and `RESET ALL` pool return hygiene [^pg-config] [^pg-conn-tx].

Scope boundaries:
- Edit only `src/py/tests/integration/conftest.py` and `src/py/tests/integration/db/test_cockroachdb_live.py`.
- Ensure offline runs without `VERTEBRA_CONFORMANCE_DOCKER=1`, `VERTEBRA_CONFORMANCE_COCKROACHDB_DSN`, `VERTEBRA_LIVE_COCKROACHDB=1`, or `cockroachdb` in `VERTEBRA_CONFORMANCE_ENGINES` skip cleanly before starting a Docker container.
- Omit `from __future__ import annotations` and inline `#` comments; quote forward references cleanly.

## Bounded Read Manifest

- `src/py/tests/integration/conftest.py:24-40`, `455-472` — `TYPE_CHECKING` imports and tail fixture pattern [^integration-conftest]
- `src/py/vertebra/db/adapters/postgres/config.py:100-125` — `cockroach_cluster` validation and DSN handling [^pg-config]
- `src/py/tests/integration/db/test_postgres_command_deadlines.py:16-50` — `driver_engine` marker and Docker fixture error-handling pattern

## Symbol & Signature Contracts

1. **Fixture (`src/py/tests/integration/conftest.py`)**:
   - Under `if TYPE_CHECKING:`: `from pytest_databases.docker.cockroachdb import CockroachDBService`.
   - `@pytest.fixture def vtb_cockroachdb_config(cockroachdb_service: "CockroachDBService") -> PostgreSQLConfig`: builds `PostgreSQLConfig(dsn=cockroachdb_service.dsn)`.
2. **CockroachDB Integration Suite (`src/py/tests/integration/db/test_cockroachdb_live.py`)**:
   - `pytestmark = [pytest.mark.driver_engine("cockroachdb"), pytest.mark.live_cockroachdb]`.
   - `def _cockroachdb_config(request: pytest.FixtureRequest) -> PostgreSQLConfig`:
     - Checks `ensure_module("vertebra._postgres", package="vertebra-core[postgres]", extra="postgres")`, failing under `VERTEBRA_CONFORMANCE_DOCKER=1` and skipping locally if missing.
     - Resolves `VERTEBRA_CONFORMANCE_COCKROACHDB_DSN` if set, else loads `vtb_cockroachdb_config` when `VERTEBRA_CONFORMANCE_DOCKER == "1"`, `VERTEBRA_LIVE_COCKROACHDB == "1"`, or `"cockroachdb"` is in `VERTEBRA_CONFORMANCE_ENGINES`; skips cleanly otherwise.
   - Tests (`@pytest.mark.anyio`, `@pytest.mark.parametrize("mode", ["sync", "async"])` via `settle`):
     - `test_cockroachdb_crdb_version_and_parameterized_roundtrip`: verifies `SELECT version()` / `SHOW crdb_version` contains `"CockroachDB"`, executes DDL + parameterized `$1, $2` `INSERT` / `SELECT` / `UPDATE` / `DELETE` on a temporary table, and drops it cleanly.
     - `test_cockroachdb_cluster_option_forwarding`: verifies `PostgreSQLConfig(dsn=..., cockroach_cluster=cluster)` sends `--cluster=<id>` during live startup: uses `VERTEBRA_CONFORMANCE_COCKROACHDB_CLUSTER` when set (or `"system"` / an intentionally unknown cluster ID verifying CockroachDB's cluster-routing response rather than client truncation).
     - `test_cockroachdb_savepoint_retry_and_reset_all_pooling`: inside `driver.transaction()` / `async with driver.transaction():`, issues `SAVEPOINT cockroach_restart`, triggers a real retryable `40001` error via `SELECT crdb_internal.force_retry('1ms')` on attempt 1, executes `ROLLBACK TO SAVEPOINT cockroach_restart`, completes the write on attempt 2, issues `RELEASE SAVEPOINT cockroach_restart`, commits, and runs a follow-up pooled query verifying `RESET ALL` returns a clean session.

## Edge Cases & Error Semantics

- Single-node insecure CockroachDB (`start-single-node --insecure`) does not configure multi-tenant virtual clusters unless `VERTEBRA_CONFORMANCE_COCKROACHDB_CLUSTER` is supplied: passing an unknown cluster ID to a live server produces a server startup error (`OperationalError`/`InterfaceError`), confirming `--cluster=` reached the wire; when `VERTEBRA_CONFORMANCE_COCKROACHDB_CLUSTER` is provided, verify connection succeeds and `SELECT 1 == 1`.
- Guard `crdb_internal.force_retry('1ms')` inside an `attempt == 0` branch with `try ... except DatabaseError as exc:` verifying `exc.sqlstate == "40001"` so the retry loop never spins infinitely.
- Avoid top-level `for` loops in test functions if `test_conformance_gate.py` AST checks expand; use helper functions (`_run_cockroach_retry_loop`) for the 2-attempt loop.

## Public-Seam Test Blueprint

- **`src/py/tests/integration/db/test_cockroachdb_live.py`**:
  - Drives `SyncPostgreSQLDriver` and `AsyncPostgreSQLDriver` against a real `cockroachdb/cockroach:latest` container when Docker conformance is active (`make db-conformance ENGINE=cockroachdb`), and skips all items cleanly when offline.

## Verification

- `uv run --no-sync ruff check src/py/tests/integration/conftest.py src/py/tests/integration/db/test_cockroachdb_live.py`
- `uv run --no-sync ruff format --check src/py/tests/integration/conftest.py src/py/tests/integration/db/test_cockroachdb_live.py`
- `uv run --no-sync mypy src/py/tests/integration/conftest.py src/py/tests/integration/db/test_cockroachdb_live.py`
- `uv run --no-sync pytest src/py/tests/integration/db/test_cockroachdb_live.py -q --tb=short -rs`

## Acceptance Criteria

- Running `pytest src/py/tests/integration/db/test_cockroachdb_live.py` offline skips cleanly without starting Docker.
- When `VERTEBRA_CONFORMANCE_DOCKER=1 VERTEBRA_CONFORMANCE_ENGINES=cockroachdb` is run against a Docker daemon, all CockroachDB tests pass with zero skips under `ConformanceGate`.
- Ruff and Mypy pass cleanly on both touched files.

## Notes & Discoveries

- Links to `#415` with `Refs #415`.
