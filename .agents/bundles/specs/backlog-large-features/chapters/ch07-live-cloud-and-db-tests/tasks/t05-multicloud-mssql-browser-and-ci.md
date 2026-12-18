---
type: Task
id: "ch07:t05"
chapter_id: ch07-live-cloud-and-db-tests
title: "Add opt-in AWS, Azure Entra, MSSQL named-instance live suite and CI/Makefile targets (#415)"
description: "Create test_multicloud_and_named_instance_live.py covering AWS RDS/Aurora DSQL, Azure Entra/FEDAUTH, and MSSQL [MC-SQLR] named instances, and update Makefile and ci-full.yml with CockroachDB and opt-in live-cloud targets."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch07:t01"
  - "ch07:t03"
read_set:
  - "src/py/vertebra/db/cloud/aws.py:332-417"
  - "src/py/vertebra/db/cloud/azure.py:87-120"
  - "src/py/vertebra/db/adapters/postgres/config.py:46-100"
  - "src/py/vertebra/db/adapters/mysql/config.py:86-118"
  - "src/py/vertebra/db/adapters/mssql/config.py:125-187"
  - "Makefile:257-268"
  - ".github/workflows/ci-full.yml:1-77"
  - ".github/workflows/ci-full.yml:325-395"
files:
  - Makefile
  - .github/workflows/ci-full.yml
tests:
  - src/py/tests/integration/db/test_multicloud_and_named_instance_live.py
estimated_loc: 220
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 7d76117f3
sources:
  - id: aws-dialers
    resource: "repo:src/py/vertebra/db/cloud/aws.py::AWSRDSIAMTokenProvider"
    title: "AWS RDS and Aurora DSQL IAM token providers"
  - id: azure-dialers
    resource: "repo:src/py/vertebra/db/cloud/azure.py::AzureEntraTokenProvider"
    title: "Azure Entra ID token provider"
  - id: mssql-config
    resource: "repo:src/py/vertebra/db/adapters/mssql/config.py::MSSQLConfig"
    title: "SQL Server named-instance [MC-SQLR] and FEDAUTH configuration"
  - id: makefile
    resource: "repo:Makefile"
    title: "Makefile db-conformance and live test targets"
  - id: ci-full
    resource: "repo:.github/workflows/ci-full.yml"
    title: "Full conformance matrix workflow"
tags:
  - aws-rds
  - azure-entra
  - mssql-browser
  - cockroachdb
  - ci
  - issue-415
---

## Objective & Scope Boundary

Create `src/py/tests/integration/db/test_multicloud_and_named_instance_live.py` (`@pytest.mark.live_cloud`, `Refs #415`) for AWS RDS/Aurora DSQL IAM (`aws.py`) [^aws-dialers], Azure Entra (`azure.py`) including SQL Server `FEDAUTH` [^azure-dialers], and SQL Server `[MC-SQLR]` UDP `1434` named-instance resolution (`mssql/config.py`) [^mssql-config]; update `Makefile` [^makefile] and `.github/workflows/ci-full.yml` [^ci-full] to expose `cockroachdb` conformance and opt-in live-cloud triggers.

Scope boundaries:
- Edit only `src/py/tests/integration/db/test_multicloud_and_named_instance_live.py`, `Makefile`, and `.github/workflows/ci-full.yml`.
- Never execute real AWS/Azure/MSSQL network dials without explicit `VERTEBRA_LIVE_*` environment variables.
- Keep `.github/workflows/ci.yml` untouched so PR CI remains 100% free of cloud secrets.

## Bounded Read Manifest

- `src/py/vertebra/db/cloud/aws.py:332-417` — `AWSRDSIAMTokenProvider`, `AWSAuroraDSQLIAMTokenProvider` [^aws-dialers]
- `src/py/vertebra/db/cloud/azure.py:87-120` — `AzureEntraTokenProvider` fields [^azure-dialers]
- `src/py/vertebra/db/adapters/postgres/config.py:46-100` — `PostgreSQLConfig` DSN-based `sslmode` and `token_provider`
- `src/py/vertebra/db/adapters/mysql/config.py:86-118` — `MySQLConfig` `ssl_mode` and `token_provider`
- `src/py/vertebra/db/adapters/mssql/config.py:125-187` — `MSSQLConfig` `instance_name`, `port`, `token_provider` [^mssql-config]
- `Makefile:257-268` — `db-conformance` target [^makefile]
- `.github/workflows/ci-full.yml:1-77`, `325-395` — `workflow_dispatch` inputs, `gate` outputs, and `db-conformance-full` setup/matrix [^ci-full]

## Symbol & Signature Contracts

1. **Multicloud & Named-Instance Live Suite (`src/py/tests/integration/db/test_multicloud_and_named_instance_live.py`)**:
   - Env config resolvers returning `None` when opt-in vars are unset (plus unit tests in the same module exercising offline `None` returns and populated config shapes):
     - `resolve_aws_rds_live_config`: reads `VERTEBRA_LIVE_AWS_RDS_HOST`, `VERTEBRA_LIVE_AWS_RDS_USER`, `VERTEBRA_LIVE_AWS_RDS_DB`, `VERTEBRA_LIVE_AWS_RDS_ENGINE` (`"postgres"` or `"mysql"`), optional `VERTEBRA_LIVE_AWS_RDS_PORT`, and `AWS_REGION`; builds `AWSRDSIAMTokenProvider` + `PostgreSQLConfig(dsn="postgresql://...?sslmode=verify-full", token_provider=...)` (passing `sslmode=verify-full` in the DSN query string because `PostgreSQLConfig` has no `sslmode` keyword field) or `MySQLConfig(..., ssl_mode="verify-full", token_provider=...)` (using `ssl_mode` with an underscore).
     - `resolve_aws_dsql_live_config`: reads `VERTEBRA_LIVE_AWS_DSQL_HOST`, optional `VERTEBRA_LIVE_AWS_DSQL_ADMIN == "1"`, and `AWS_REGION`; builds `AWSAuroraDSQLIAMTokenProvider` + `PostgreSQLConfig(dsn="postgresql://...?sslmode=verify-full", token_provider=...)`.
     - `resolve_azure_entra_live_config`: reads `VERTEBRA_LIVE_AZURE_POSTGRES_HOST`, `VERTEBRA_LIVE_AZURE_MYSQL_HOST`, or `VERTEBRA_LIVE_AZURE_MSSQL_HOST`, plus user/db/tenant/client vars; builds `AzureEntraTokenProvider` + `PostgreSQLConfig` / `MySQLConfig` / `MSSQLConfig`.
     - `resolve_mssql_named_instance_live_config`: reads `VERTEBRA_LIVE_MSSQL_NAMED_INSTANCE` (or `VERTEBRA_LIVE_MSSQL_HOST` + `VERTEBRA_LIVE_MSSQL_INSTANCE`), `VERTEBRA_LIVE_MSSQL_USER`, `VERTEBRA_LIVE_MSSQL_PASSWORD`, `VERTEBRA_LIVE_MSSQL_DB`, and `VERTEBRA_LIVE_MSSQL_TRUST_CERT == "1"`; builds `MSSQLConfig(host=..., instance_name=..., port=None, ...)`.
   - Live tests (`@pytest.mark.live_cloud`, `@pytest.mark.anyio`):
     - `test_live_aws_rds_iam_select_one` & `test_live_aws_dsql_iam_select_one`
     - `test_live_azure_entra_and_mssql_fedauth_select_one`
     - `test_live_mssql_named_instance_browser_resolution_select_one` (keep `@pytest.mark.live_cloud` only without `@pytest.mark.driver_engine("mssql")` so `ConformanceGate` `ENGINE=mssql` Docker runs never select a live named-instance test requiring Windows SQL Browser).
2. **`Makefile`**:
   - Add `cockroachdb` to `db-conformance` `##` help text and empty-`ENGINE` error message.
   - Add `.PHONY: live-cloud-test` target running `uv run --no-sync pytest -m "live_cloud or live_gcp or live_cockroachdb" -rs -v`.
3. **`.github/workflows/ci-full.yml`**:
   - Add `{ engine: cockroachdb, package: postgres, version: "", python-version: "3.12" }` to `db-conformance-full` matrix.
   - Add `workflow_dispatch` input `run_live_cloud` (`type: boolean`, `default: false`) and propagate `run_live_cloud` through `gate` outputs (`should_run="true"` is already set for `workflow_dispatch`, and `"3.12"` is always in `python_matrix`).
   - Add an opt-in `live-cloud-verification` job with `needs: [gate, build-native]` and `if: needs.gate.outputs.should_run == 'true' && needs.gate.outputs.run_live_cloud == 'true'`, mirroring `db-conformance-full`'s environment setup: `actions/checkout@v7`, `$/.github/actions/setup-python-env` (`python-version: "3.12"`), `actions/cache@v6` `.venv` restore (falling back to `uv sync --frozen --no-install-local --extra server --group test`), `actions/download-artifact@v8` for `full-wheels-3.12`, `PYTHONPATH="src/py:." uv run --no-sync python tools/scripts/build_ci_wheels.py install --wheel-dir dist/wheels --packages "core,server,postgres,mysql,mssql,bigquery,spanner"`, and `uv run --no-sync pytest -m live_cloud -rs -v`.

## Edge Cases & Error Semantics

- Keep `@pytest.mark.driver_engine(...)` OFF `test_multicloud_and_named_instance_live.py` so `make db-conformance ENGINE=mssql|postgres|mysql` Docker runs do not fail zero-skip checks when external cloud/named-instance credentials are absent.
- Verify offline env-resolver unit tests inside `test_multicloud_and_named_instance_live.py` do NOT carry `@pytest.mark.live_cloud` (apply `@pytest.mark.live_cloud` per live test function rather than module `pytestmark`, so `-m "not live_cloud"` runs the offline resolver checks cleanly).

## Public-Seam Test Blueprint

- **`src/py/tests/integration/db/test_multicloud_and_named_instance_live.py`**:
  - Offline tests verify all four `resolve_*_live_config` functions return `None` when env vars are unset and populate `AWSRDSIAMTokenProvider`, `AWSAuroraDSQLIAMTokenProvider`, `AzureEntraTokenProvider`, and `MSSQLConfig(port=None, instance_name=...)` when env vars are set.
  - Live tests skip cleanly offline when env vars are absent.

## Verification

- `uv run --no-sync ruff check src/py/tests/integration/db/test_multicloud_and_named_instance_live.py`
- `uv run --no-sync ruff format --check src/py/tests/integration/db/test_multicloud_and_named_instance_live.py`
- `uv run --no-sync mypy src/py/tests/integration/db/test_multicloud_and_named_instance_live.py`
- `uv run --no-sync pytest src/py/tests/integration/db/test_multicloud_and_named_instance_live.py -q --tb=short -rs`

## Acceptance Criteria

- Offline unit resolver tests pass and all live cloud/named-instance tests skip cleanly offline.
- `Makefile` includes `cockroachdb` in `db-conformance` help and defines `live-cloud-test`.
- `.github/workflows/ci-full.yml` adds `cockroachdb` to `db-conformance-full` and an opt-in `run_live_cloud` dispatch input without modifying `ci.yml`.

## Notes & Discoveries

- Links to `#415` with `Refs #415`.
