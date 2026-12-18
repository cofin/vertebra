---
type: Task
id: "ch07:t04"
chapter_id: ch07-live-cloud-and-db-tests
title: "Add opt-in Cloud SQL, AlloyDB, BigQuery, and Spanner live integration suite (#415)"
description: "Create src/py/tests/integration/db/test_gcp_cloud_db_live.py behind explicit env vars for Cloud SQL (:3307), AlloyDB (:5433), BigQuery, and Spanner, plus unmarked offline env-config unit tests in the same module."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch07:t01"
read_set:
  - "src/py/vertebra/db/cloud/gcp.py:92-155"
  - "src/py/vertebra/db/adapters/postgres/config.py:72-95"
  - "src/py/vertebra/db/adapters/mysql/config.py:95-118"
  - "src/py/vertebra/db/adapters/mssql/config.py:160-175"
files: []
tests:
  - src/py/tests/integration/db/test_gcp_cloud_db_live.py
estimated_loc: 195
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 7d76117f3
sources:
  - id: gcp-dialers
    resource: "repo:src/py/vertebra/db/cloud/gcp.py::SyncCloudSQLDialer"
    title: "Zero-sidecar Cloud SQL (:3307) and AlloyDB (:5433) mTLS dialers"
  - id: pg-config
    resource: "repo:src/py/vertebra/db/adapters/postgres/config.py::PostgreSQLConfig"
    title: "PostgreSQL Cloud SQL and AlloyDB integration config"
  - id: mysql-config
    resource: "repo:src/py/vertebra/db/adapters/mysql/config.py::MySQLConfig"
    title: "MySQL Cloud SQL integration config"
  - id: mssql-config
    resource: "repo:src/py/vertebra/db/adapters/mssql/config.py::MSSQLConfig"
    title: "MSSQL Cloud SQL integration config"
tags:
  - cloud-sql
  - alloydb
  - bigquery
  - spanner
  - gcp
  - issue-415
---

## Objective & Scope Boundary

Create `src/py/tests/integration/db/test_gcp_cloud_db_live.py` (per-function `@pytest.mark.live_cloud` and `@pytest.mark.live_gcp`, `Refs #415`) providing opt-in live targets for Google Cloud SQL (`:3307`, Postgres/MySQL/MSSQL), AlloyDB (`:5433`, `MetadataExchangeRequest` + IAM), BigQuery (`Refs #403`), and Spanner/Spangres (`Refs #405`), alongside unmarked offline env-resolution unit tests in the same module [^gcp-dialers] [^pg-config] [^mysql-config] [^mssql-config].

Scope boundaries:
- Edit only `src/py/tests/integration/db/test_gcp_cloud_db_live.py` (never import `test_*.py` across test modules).
- Keep all live tests skipped via `pytest.skip(...)` when their opt-in environment variables are absent.
- Omit `from __future__ import annotations` and inline `#` comments.

## Bounded Read Manifest

- `src/py/vertebra/db/cloud/gcp.py:92-155` — `AlloyDBConfig` and dialer entrypoints [^gcp-dialers]
- `src/py/vertebra/db/adapters/postgres/config.py:72-95` — `enable_cloud_sql`, `cloud_sql_instance`, `cloud_sql_ip_type`, `enable_alloydb`, `alloydb_instance_uri`, `enable_iam_auth` [^pg-config]
- `src/py/vertebra/db/adapters/mysql/config.py:95-118` — `cloud_sql_instance`, `cloud_sql_ip_type`, `enable_iam_auth` (no `enable_cloud_sql` field) [^mysql-config]
- `src/py/vertebra/db/adapters/mssql/config.py:160-175` — `cloud_sql_instance`, `cloudsql_ip_type`, `cloudsql_auth_type` (no `enable_cloud_sql` field) [^mssql-config]

## Symbol & Signature Contracts

1. **Env Config Resolvers & Live Tests (`src/py/tests/integration/db/test_gcp_cloud_db_live.py`)**:
   - Do NOT set a module-level `pytestmark`; apply `@pytest.mark.live_cloud` and `@pytest.mark.live_gcp` per live test function so offline env-resolver unit tests in the same module run under `-m "not live_cloud"` without cross-test imports.
   - `def resolve_cloud_sql_live_config(engine: Literal["postgres", "mysql", "mssql"], environ: Mapping[str, str] | None = None) -> PostgreSQLConfig | MySQLConfig | MSSQLConfig | None`:
     - Reads `VERTEBRA_LIVE_CLOUD_SQL_{POSTGRES,MYSQL,MSSQL}_INSTANCE` (returns `None` when unset or empty), `VERTEBRA_LIVE_CLOUD_SQL_USER`, `VERTEBRA_LIVE_CLOUD_SQL_PASSWORD`, `VERTEBRA_LIVE_CLOUD_SQL_DB`, `VERTEBRA_LIVE_CLOUD_SQL_IP_TYPE` (default `"PUBLIC"`), and `VERTEBRA_LIVE_CLOUD_SQL_IAM == "1"`.
     - Constructs each engine's exact struct fields without passing nonexistent keyword arguments:
       - `"postgres"`: `PostgreSQLConfig(dsn=..., enable_cloud_sql=True, cloud_sql_instance=instance, cloud_sql_ip_type=ip_type, enable_iam_auth=use_iam)`.
       - `"mysql"`: `MySQLConfig(user=..., password=..., database=..., cloud_sql_instance=instance, cloud_sql_ip_type=ip_type, enable_iam_auth=use_iam)` (no `enable_cloud_sql`).
       - `"mssql"`: `MSSQLConfig(user=..., password=..., database=..., cloud_sql_instance=instance, cloudsql_ip_type=ip_type, cloudsql_auth_type="IAM" if use_iam else "PASSWORD")` (no `enable_cloud_sql`).
   - `def resolve_alloydb_live_config(environ: Mapping[str, str] | None = None) -> PostgreSQLConfig | None`:
     - Reads `VERTEBRA_LIVE_ALLOYDB_INSTANCE_URI` (returns `None` when unset), `VERTEBRA_LIVE_ALLOYDB_USER`, `VERTEBRA_LIVE_ALLOYDB_PASSWORD`, `VERTEBRA_LIVE_ALLOYDB_DB`, `VERTEBRA_LIVE_ALLOYDB_IP_TYPE` (default `"PUBLIC"`), and `VERTEBRA_LIVE_ALLOYDB_IAM == "1"`.
   - `def resolve_bigquery_live_dsn(environ: Mapping[str, str] | None = None) -> str | None`: returns `VERTEBRA_CONFORMANCE_BIGQUERY_DSN` when `VERTEBRA_LIVE_BIGQUERY == "1"`, else `None`.
   - `def resolve_spanner_live_dsn(environ: Mapping[str, str] | None = None) -> str | None`: returns `VERTEBRA_CONFORMANCE_SPANNER_DSN` (or emulator URI from `SPANNER_EMULATOR_HOST`) when `VERTEBRA_LIVE_SPANNER == "1"`, else `None`.
   - Live tests (`@pytest.mark.anyio`, parametrized sync/async where applicable):
     - `test_live_cloud_sql_mtls_and_select_one`: tests `"postgres"`, `"mysql"`, and `"mssql"` Cloud SQL `:3307` roundtrips (`SELECT 1`).
     - `test_live_alloydb_metadata_exchange_and_select_one`: tests AlloyDB `:5433` mTLS + `MetadataExchangeRequest` + `SELECT 1`.
     - `test_live_bigquery_and_spanner_driver_select_one`: verifies `SyncBigQueryDriver`/`AsyncBigQueryDriver` and `SyncSpannerDriver`/`AsyncSpannerDriver` `SELECT 1` when `VERTEBRA_LIVE_BIGQUERY=1` / `VERTEBRA_LIVE_SPANNER=1` are set.

## Edge Cases & Error Semantics

- Do not construct `SyncCloudSQLDialer` or `AsyncAlloyDBDialer` or call `ensure_module("vertebra._postgres")` before checking that the env resolver returned non-`None`, so minimal dev environments without optional wheels still skip cleanly offline.
- Validate `VERTEBRA_LIVE_CLOUD_SQL_IP_TYPE` / `VERTEBRA_LIVE_ALLOYDB_IP_TYPE` against `"PUBLIC"`, `"PRIVATE"`, `"PSC"` (propagating `ValueError` on invalid strings).

## Public-Seam Test Blueprint

- **`src/py/tests/integration/db/test_gcp_cloud_db_live.py`** (unmarked offline unit tests, running unconditionally without `@pytest.mark.live_cloud` or `@pytest.mark.live_gcp`):
  - Verify `resolve_cloud_sql_live_config` returns `None` for empty environments across `"postgres"`, `"mysql"`, and `"mssql"`, and returns populated `PostgreSQLConfig` (`enable_cloud_sql=True`), `MySQLConfig` (`cloud_sql_instance`, `cloud_sql_ip_type`, `enable_iam_auth`), and `MSSQLConfig` (`cloud_sql_instance`, `cloudsql_ip_type`, `cloudsql_auth_type`) structs when `VERTEBRA_LIVE_CLOUD_SQL_*` vars are supplied.
  - Verify `resolve_alloydb_live_config`, `resolve_bigquery_live_dsn`, and `resolve_spanner_live_dsn` return `None` offline and resolve expected configs/DSNs when opt-in env vars are set.

## Verification

- `uv run --no-sync ruff check src/py/tests/integration/db/test_gcp_cloud_db_live.py`
- `uv run --no-sync ruff format --check src/py/tests/integration/db/test_gcp_cloud_db_live.py`
- `uv run --no-sync mypy src/py/tests/integration/db/test_gcp_cloud_db_live.py`
- `uv run --no-sync pytest src/py/tests/integration/db/test_gcp_cloud_db_live.py -q --tb=short -rs`

## Acceptance Criteria

- Running `pytest src/py/tests/integration/db/test_gcp_cloud_db_live.py` offline passes all offline env-resolution unit tests and skips all `@pytest.mark.live_gcp` live tests cleanly (`0` failures, `0` network calls).
- Running `pytest src/py/tests/integration/db/test_gcp_cloud_db_live.py -m "not live_cloud"` executes only the offline env-resolution unit tests with `0` skips.
- Ruff and Mypy pass cleanly.

## Notes & Discoveries

- Links to `#415` (`Refs #415`), plus `Refs #403` / `Refs #405` for opt-in BigQuery/Spanner live smoke checks.
