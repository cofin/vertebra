---
type: Task
id: "ch12:t03"
chapter_id: ch12-snowflake-driver-and-wheel
title: "Add Snowflake Python adapter, registry, DB-API, SQLAlchemy, and SQLSpec"
description: "Implement python/vertebra/db/adapters/snowflake/, register snowflake:// and SNOWFLAKE_DIALECT_TAG = 17, wire DB-API 2.0, SQLAlchemy sync/async dialects with Alembic, SQLSpec adapter, and unit tests."
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: full
depends_on:
  - "ch12:t02"
read_set:
  - .agents/bundles/specs/vdp-stacked-prs/chapters/ch12-snowflake-driver-and-wheel/spec.md
  - python/vertebra/db/adapters/databricks/__init__.py
  - python/vertebra/db/adapters/databricks/_native.pyi
  - python/vertebra/db/adapters/databricks/config.py
  - python/vertebra/db/adapters/databricks/core.py
  - python/vertebra/db/adapters/databricks/auth.py
  - python/vertebra/db/adapters/databricks/driver.py
  - python/vertebra/db/registry.py
  - python/vertebra/db/driver/_common.py
  - python/vertebra/db/dbapi/_sync.py
  - python/vertebra/extensions/sqlalchemy/dialects/__init__.py
  - python/vertebra/extensions/sqlalchemy/dialects/databricks/__init__.py
  - python/vertebra/extensions/sqlalchemy/dialects/databricks/dialect.py
  - python/vertebra/extensions/sqlalchemy/alembic/impl.py
  - python/vertebra/extensions/sqlspec/adapters/__init__.py
  - python/vertebra/extensions/sqlspec/adapters/databricks/__init__.py
  - tests/unit/extensions/alchemy/test_exports.py
  - tests/unit/extensions/sqlalchemy/test_dialects.py
  - tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py
files:
  - python/vertebra/db/adapters/snowflake/__init__.py
  - python/vertebra/db/adapters/snowflake/_native.pyi
  - python/vertebra/db/adapters/snowflake/auth.py
  - python/vertebra/db/adapters/snowflake/config.py
  - python/vertebra/db/adapters/snowflake/core.py
  - python/vertebra/db/adapters/snowflake/driver.py
  - python/vertebra/db/registry.py
  - python/vertebra/db/driver/_common.py
  - python/vertebra/db/dbapi/_sync.py
  - python/vertebra/extensions/sqlalchemy/dialects/__init__.py
  - python/vertebra/extensions/sqlalchemy/dialects/snowflake/__init__.py
  - python/vertebra/extensions/sqlalchemy/dialects/snowflake/compiler.py
  - python/vertebra/extensions/sqlalchemy/dialects/snowflake/dialect.py
  - python/vertebra/extensions/sqlalchemy/dialects/snowflake/types.py
  - python/vertebra/extensions/sqlalchemy/alembic/impl.py
  - python/vertebra/extensions/sqlspec/adapters/__init__.py
  - python/vertebra/extensions/sqlspec/adapters/snowflake/__init__.py
  - python/vertebra/extensions/sqlspec/adapters/snowflake/config.py
  - python/vertebra/extensions/sqlspec/adapters/snowflake/core.py
  - python/vertebra/extensions/sqlspec/adapters/snowflake/data_dictionary.py
  - python/vertebra/extensions/sqlspec/adapters/snowflake/driver.py
  - python/vertebra/extensions/sqlspec/adapters/snowflake/events.py
  - python/vertebra/extensions/sqlspec/adapters/snowflake/litestar.py
  - python/vertebra/extensions/sqlspec/adapters/snowflake/reconcile.py
  - tests/unit/extensions/alchemy/test_exports.py
  - tests/unit/extensions/sqlalchemy/test_dialects.py
  - tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py
tests:
  - tests/unit/db/adapters/snowflake/__init__.py
  - tests/unit/db/adapters/snowflake/test_auth.py
  - tests/unit/db/adapters/snowflake/test_config.py
  - tests/unit/db/adapters/snowflake/test_driver.py
  - tests/unit/db/adapters/snowflake/test_extension.py
  - tests/unit/extensions/alchemy/test_exports.py
  - tests/unit/extensions/sqlalchemy/test_dialects.py
  - tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py
estimated_loc: 1800
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: "agent:executor"
claimed_at: "2027-01-02T04:55:00Z"
commit: "6f2a8d320"
last_verified_commit: "6f2a8d320"
last_verified_at: "2027-01-02T05:14:00Z"
verification_evidence: "ruff, mypy, pyright, mypy.stubtest vertebra.db.adapters.snowflake._native PASS, 860/860 pytest (incl. loopback REST v2, SQLAlchemy/Alembic, SQLSpec), 2/2 XHigh APPROVE"
sources:
  - id: dbx-py-init
    resource: repo:python/vertebra/db/adapters/databricks/__init__.py
    title: "Lazy-export Databricks adapter package layout"
  - id: dbx-py-stub
    resource: repo:python/vertebra/db/adapters/databricks/_native.pyi
    title: "TypedDict and final PyO3 class stubtest contract"
  - id: dbx-py-config
    resource: repo:python/vertebra/db/adapters/databricks/config.py::DatabricksConfig
    title: "FrozenBaseStruct adapter config and URL parsing pattern"
  - id: dbx-py-driver
    resource: repo:python/vertebra/db/adapters/databricks/driver.py::_DatabricksDriverBase
    title: "Per-engine slotted base with sync/async driver and pipeline twins"
  - id: db-registry
    resource: repo:python/vertebra/db/registry.py::DatabaseRegistry
    title: "URL scheme registry and pool deduplication"
  - id: db-common
    resource: repo:python/vertebra/db/driver/_common.py::CommonDriverMixin
    title: "Dialect tag registry and shared driver mixin"
  - id: dbapi-sync
    resource: repo:python/vertebra/db/dbapi/_sync.py::_DBAPI_DIALECTS
    title: "PEP 249 DB-API dialect allowlist and TLS normalization"
  - id: sa-dialects
    resource: repo:python/vertebra/extensions/sqlalchemy/dialects/__init__.py
    title: "SQLAlchemy dialect registration table"
  - id: alembic-impl
    resource: repo:python/vertebra/extensions/sqlalchemy/alembic/impl.py::DatabricksAlembicImpl
    title: "Alembic DefaultImpl dialect registry"
  - id: sqlspec-adapters
    resource: repo:python/vertebra/extensions/sqlspec/adapters/__init__.py
    title: "SQLSpec lazy adapter export table"
tags:
  - snowflake
  - python
  - dbapi
  - sqlalchemy
  - sqlspec
---

# `ch12:t03` — Add Snowflake Python Adapter, Registry, DB-API, SQLAlchemy, and SQLSpec

## Objective & Scope Boundary

Implement the complete Python Snowflake adapter package (`python/vertebra/db/adapters/snowflake/`) modeled on `python/vertebra/db/adapters/databricks/`, register `snowflake://` in `DatabaseRegistry` and `SNOWFLAKE_DIALECT_TAG = 17` in `db/driver/_common.py`, add DB-API 2.0 support, add `snowflake.vertebra` / `snowflake.vertebra_async` SQLAlchemy dialects plus `SnowflakeAlembicImpl`, add the SQLSpec adapter, and write unit tests under `tests/unit/db/adapters/snowflake/` [^dbx-py-init] [^db-registry] [^db-common] [^dbapi-sync].

Leave `pyproject.toml`, `crates/vertebra-http/pyproject.toml`, `Makefile`, `verify_wheels.py`, `release.yaml`, wheel/GIL tests, and OKF docs to `ch12:t04`.

## Bounded Read Manifest

- `python/vertebra/db/adapters/databricks/{__init__.py,_native.pyi,config.py,core.py,auth.py,driver.py}` — exact Python adapter structure and typing conventions [^dbx-py-init] [^dbx-py-stub] [^dbx-py-config] [^dbx-py-driver].
- `python/vertebra/db/registry.py` and `python/vertebra/db/driver/_common.py` — scheme registration and `*_DIALECT_TAG` constants [^db-registry] [^db-common].
- `python/vertebra/db/dbapi/_sync.py` — `_DBAPI_DIALECTS`, `_CA_FIELD_BY_DIALECT`, and `_BEGIN_ROUTED_DIALECTS` [^dbapi-sync].
- `python/vertebra/extensions/sqlalchemy/dialects/{__init__.py,databricks/__init__.py,databricks/dialect.py}` and `python/vertebra/extensions/sqlalchemy/alembic/impl.py` — SQLAlchemy dialect and Alembic registration [^sa-dialects] [^alembic-impl].
- `python/vertebra/extensions/sqlspec/adapters/{__init__.py,databricks/__init__.py}` — SQLSpec lazy export conventions [^sqlspec-adapters].
- `tests/unit/extensions/alchemy/test_exports.py` and `tests/unit/extensions/sqlalchemy/test_dialects.py` — `ALL_DIALECT_SCHEMES` completeness assertions (`len(ALL_DIALECT_SCHEMES)` updates from `24` to `26` in both files, including `test_exports.py:198`) and SQLAlchemy dialect registration tests.
- `tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py` — SQLSpec adapter contract matrix.

## Symbol & Signature Contracts

- **Dialect Tag & Registry (`_common.py`, `registry.py`)**:
  - Add `SNOWFLAKE_DIALECT_TAG: Final[int] = 17` in `python/vertebra/db/driver/_common.py` and include it in `__all__` [^db-common].
  - Register `SnowflakeConfig`, `SyncSnowflakeDriver`, and `AsyncSnowflakeDriver` in `AnyDatabaseConfig`, `AnyDatabaseDriver`, `AnySyncDatabaseDriver`, `_CONFIG_TARGETS`, and `_SCHEME_TARGETS["snowflake"]` in `python/vertebra/db/registry.py` [^db-registry].
- **Python Adapter (`python/vertebra/db/adapters/snowflake/`)**:
  - `__init__.py`: PEP 562 `lazy_exports` exporting `SNOWFLAKE_DIALECT_TAG`, `SnowflakeConfig`, `SnowflakeCore`, `SnowflakeTokenProvider`, `SyncSnowflakeDriver`, `AsyncSnowflakeDriver`, `SyncSnowflakePipeline`, and `AsyncSnowflakePipeline` [^dbx-py-init].
  - `_native.pyi`: `@type_check_only` `TypedDict`s (`SnowflakeColumnSchema`, `SnowflakeQueryMetadata`, `SnowflakeQueryResult`), `@final` classes (`SyncSnowflakeClient`, `AsyncSnowflakeClient`, `SyncSnowflakeCursor`, `AsyncSnowflakeCursor`), `FREE_THREADED`, `GIL_USED`, `__version__`, and `__all__` satisfying fail-loud `mypy.stubtest` [^dbx-py-stub].
  - `config.py`: `SnowflakeConfig(BaseDatabaseConfig, frozen=True)` with `dialect = "snowflake"`, `dialect_tag = SNOWFLAKE_DIALECT_TAG`, `url_schemes = ("snowflake",)`, `requires_statement_autocommit = False`; fields `account`, `user`, `password`, `passcode`, `private_key_pem`, `private_key_passphrase`, `private_key_path`, `token`, `token_type` (`"auto" | "keypair_jwt" | "oauth" | "pat" | "password"`), `token_provider`, `warehouse`, `role`, `database`, `schema`, `host` (optional override for PrivateLink / loopback tests), `wait_timeout_secs`, `query_timeout_ms`, `ca_pem`, `tls_profile`, `user_agent`, `session_parameters`, `acquire_timeout`, `broker`, `dsn`; deterministic `from_url("snowflake://user:pass@account/database/schema?warehouse=...&role=...")` and `pool_key()` [^dbx-py-config].
  - `auth.py`: `SnowflakeTokenProvider` resolving explicit bearer/PAT tokens, OAuth2 client-credentials / external-token / workload-identity token providers (including AWS/GCP/Azure federated token callbacks), and env vars with single-flight TTL caching, redirect refusal, and zero ambient CLI execution unless explicitly requested.
  - `core.py`: `SnowflakeCore.load_native_module()` calling `ensure_module("vertebra.db.adapters.snowflake._native", package="vertebra-core[snowflake]", extra="snowflake")`, client builders `create_sync_rust_client` / `create_async_rust_client`, and Snowflake parameter binding JSON encoder.
  - `driver.py`: `_SnowflakeDriverBase(CommonDriverMixin[SnowflakeConfig])` with `__slots__ = ()`, inherited first by `SyncSnowflakeDriver` and `AsyncSnowflakeDriver` (with `aclose()` delegating to `close()`), exposing full standard driver surface (`cursor`, `execute`, `execute_dml`, `execute_many`, `execute_tuples`, `execute_with_description`, `select`, `select_one`, `select_one_or_none`, `select_value`, `select_to_arrow`, `stream_arrow_batches`, `load_from_arrow`, `pipeline`, `cancel`, `ping`, `close`) plus `SyncSnowflakePipeline` and `AsyncSnowflakePipeline` [^dbx-py-driver].
- **DB-API 2.0 (`python/vertebra/db/dbapi/_sync.py`)**:
  - Add `"snowflake"` to `_DBAPI_DIALECTS`, `_CA_FIELD_BY_DIALECT["snowflake"] = ("ca_pem", "bytes")`, and `_BEGIN_ROUTED_DIALECTS` [^dbapi-sync].
- **SQLAlchemy & Alembic (`python/vertebra/extensions/sqlalchemy/`)**:
  - Create `dialects/snowflake/{__init__.py,compiler.py,dialect.py,types.py}` exporting `SyncSnowflakeDialect` (`snowflake.vertebra`), `AsyncSnowflakeDialect` (`snowflake.vertebra_async`), `SnowflakeCompiler`, `SnowflakeDDLCompiler`, `SnowflakeTypeCompiler`, `SnowflakeIdentifierPreparer`, `SnowflakeExecutionContext`, and Snowflake column types (`VARIANT`, `OBJECT`, `ARRAY`, `TIMESTAMP_NTZ`, `TIMESTAMP_LTZ`, `TIMESTAMP_TZ`, `NUMBER`).
  - Register `("snowflake.vertebra", ...)` and `("snowflake.vertebra_async", ...)` in `dialects/__init__.py` and add `SnowflakeAlembicImpl` (`__dialect__ = "snowflake"`, `transactional_ddl = False`) in `alembic/impl.py` [^sa-dialects] [^alembic-impl].
- **SQLSpec Adapter (`python/vertebra/extensions/sqlspec/adapters/snowflake/`)**:
  - Create `{__init__.py,config.py,core.py,data_dictionary.py,driver.py,events.py,litestar.py,reconcile.py}` mirroring `sqlspec/adapters/databricks/` and register lazy exports in `python/vertebra/extensions/sqlspec/adapters/__init__.py` [^sqlspec-adapters].

## Edge Cases & Error Semantics

- **Secret query-parameter hygiene**: Reject `private_key_pem` / `private_key_passphrase` inside URL query strings (force config kwargs or `private_key_path` / env) to prevent accidental key leakage in logged DSNs; redact secrets in `SnowflakeConfig` reprs and error messages.
- **URL parsing**: Support `snowflake://user@account/db/schema?warehouse=WH&role=ANALYST`, `snowflake+vertebra://...`, `snowflake+vertebra_async://...`, and loopback `host=http://127.0.0.1:<port>` overrides; reject `tls_profile="strict"` with cleartext `http://`.
- **Missing companion wheel**: When `vertebra.db.adapters.snowflake._native` is absent, `SnowflakeCore.load_native_module()` raises `MissingDependencyError` with `install_package="vertebra-core[snowflake]"`.
- **Type & lint discipline**: Keep zero inline `#` comments in Python, use Google-style docstrings and PEP 585/604/695 typing, and ensure `mypy --strict`, `pyright`, and `mypy.stubtest vertebra.db.adapters.snowflake._native` pass cleanly.

## Public-Seam Test Blueprint

Create `tests/unit/db/adapters/snowflake/`:
1. `test_config.py`: `snowflake://` URL parsing (user/password/account/db/schema/warehouse/role/authenticator), `pool_key()` stability, `tls_profile="strict"` validation, secret-in-URL rejection, and `DatabaseRegistry.parse_url` / `get_shared_driver` integration.
2. `test_auth.py`: `SnowflakeTokenProvider` static PAT, OAuth/external-token callback caching & force-refresh, redirect refusal, and error redaction.
3. `test_driver.py`: `SyncSnowflakeDriver` and `AsyncSnowflakeDriver` end-to-end against a loopback mock HTTP Snowflake REST v2 + Arrow IPC server (and injected fake clients): `select`, `select_one`, `select_value`, `execute`, `execute_dml`, `execute_many`, `select_to_arrow`, `stream_arrow_batches`, `pipeline`, `cancel`, `aclose`, and error mapping.
4. `test_extension.py`: DB-API `connect("snowflake://...")` TLS `ca_pem`/`ssl_ca` normalization, SQLAlchemy `snowflake+vertebra://` and `snowflake+vertebra_async://` DDL/SELECT compilation and `SnowflakeAlembicImpl` registration, and SQLSpec `SnowflakeSyncConfig`/`SnowflakeAsyncConfig`/`SnowflakeSyncDriver`/`SnowflakeAsyncDriver` contracts.
5. `tests/unit/extensions/alchemy/test_exports.py`, `tests/unit/extensions/sqlalchemy/test_dialects.py`, and `tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py`: update `assert len(ALL_DIALECT_SCHEMES) == 26` in both `test_exports.py:198` and `test_dialects.py:1601` (accounting for `snowflake.vertebra` and `snowflake.vertebra_async`), add Snowflake SQLAlchemy dialect checks, and register Snowflake in the SQLSpec adapter contract test matrix.

## Verification

```bash
uv run --no-sync pytest tests/unit/db/adapters/snowflake tests/unit/extensions/alchemy/test_exports.py tests/unit/extensions/sqlalchemy/test_dialects.py tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py -q --tb=short && uv run --no-sync ruff check python/vertebra/db/adapters/snowflake python/vertebra/db/registry.py python/vertebra/db/driver/_common.py python/vertebra/db/dbapi/_sync.py python/vertebra/extensions/sqlalchemy/dialects/snowflake python/vertebra/extensions/sqlspec/adapters/snowflake tests/unit/db/adapters/snowflake tests/unit/extensions/alchemy/test_exports.py tests/unit/extensions/sqlalchemy/test_dialects.py tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py && uv run --no-sync python -m mypy python/vertebra/db/adapters/snowflake python/vertebra/extensions/sqlalchemy/dialects/snowflake python/vertebra/extensions/sqlspec/adapters/snowflake tests/unit/db/adapters/snowflake && uv run --no-sync python -m mypy.stubtest vertebra.db.adapters.snowflake._native
```

## Acceptance Criteria

- `DatabaseRegistry.parse_url("snowflake://...")`, `SNOWFLAKE_DIALECT_TAG == 17`, DB-API 2.0, SQLAlchemy sync/async dialects + Alembic, and SQLSpec Snowflake adapters all function and pass unit suites (including `tests/unit/extensions/alchemy/test_exports.py` and `tests/unit/extensions/sqlalchemy/test_dialects.py` with `len(ALL_DIALECT_SCHEMES) == 26` and `tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py`).
- `mypy --strict`, `pyright`, `uv run --no-sync ruff check`, and `mypy.stubtest vertebra.db.adapters.snowflake._native` pass with zero errors.

## Notes & Discoveries

- Build the local extension (`maturin develop -m crates/vertebra-snowflake/Cargo.toml`) before running `mypy.stubtest` and live loopback driver tests in `tests/unit/db/adapters/snowflake/test_driver.py`.

[^dbx-py-init]: `python/vertebra/db/adapters/databricks/__init__.py` — Lazy-export Databricks adapter package layout.
[^dbx-py-stub]: `python/vertebra/db/adapters/databricks/_native.pyi` — TypedDict and final PyO3 class stubtest contract.
[^dbx-py-config]: `python/vertebra/db/adapters/databricks/config.py::DatabricksConfig` — FrozenBaseStruct adapter config and URL parsing pattern.
[^dbx-py-driver]: `python/vertebra/db/adapters/databricks/driver.py::_DatabricksDriverBase` — Per-engine slotted base with sync/async driver and pipeline twins.
[^db-registry]: `python/vertebra/db/registry.py::DatabaseRegistry` — URL scheme registry and pool deduplication.
[^db-common]: `python/vertebra/db/driver/_common.py::CommonDriverMixin` — Dialect tag registry and shared driver mixin.
[^dbapi-sync]: `python/vertebra/db/dbapi/_sync.py::_DBAPI_DIALECTS` — PEP 249 DB-API dialect allowlist and TLS normalization.
[^sa-dialects]: `python/vertebra/extensions/sqlalchemy/dialects/__init__.py` — SQLAlchemy dialect registration table.
[^alembic-impl]: `python/vertebra/extensions/sqlalchemy/alembic/impl.py::DatabricksAlembicImpl` — Alembic DefaultImpl dialect registry.
[^sqlspec-adapters]: `python/vertebra/extensions/sqlspec/adapters/__init__.py` — SQLSpec lazy adapter export table.
