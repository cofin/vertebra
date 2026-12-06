---
type: Task
id: "ch01-databricks:t25"
chapter_id: ch01-databricks
title: "Add dialect tag and DatabricksConfig"
description: "Declare DATABRICKS_DIALECT_TAG = 13 in _common.py and add DatabricksConfig with from_url, pool_key, and effective_host_and_path."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t24"
read_set:
  - "src/py/vertebra/db/driver/_common.py:25-60"
  - "src/py/vertebra/db/adapters/bigquery/config.py:45-100"
  - "src/py/vertebra/db/adapters/databricks/auth.py:1-60"
files:
  - src/py/vertebra/db/driver/_common.py
  - src/py/vertebra/db/adapters/databricks/config.py
tests:
  - src/py/tests/unit/db/test_databricks_config.py
estimated_loc: 290
plan_revision: 3
plan_commit: ca4b96e4
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: driver-common
    resource: src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig
    title: "Dialect tags and BaseDatabaseConfig contract"
  - id: bigquery-config
    resource: src/py/vertebra/db/adapters/bigquery/config.py
    title: "Reference BigQueryConfig"
tags:
  - databricks
  - config
  - python
---

# Add dialect tag and DatabricksConfig

## Objective & Scope Boundary

Add `DATABRICKS_DIALECT_TAG: Final[int] = 13` to `_common.py` and implement `DatabricksConfig` in `config.py` (`REQ-04`, `REQ-13`).

`driver/__init__.py` (`t30`) and `registry.py` (`t29`) stay untouched.

## Bounded Read Manifest

- `src/py/vertebra/db/driver/_common.py:25-60` — `__all__` and the tag constants.
- `src/py/vertebra/db/adapters/bigquery/config.py:45-100` — `BaseDatabaseConfig` subclass layout.
- `src/py/vertebra/db/adapters/databricks/auth.py:1-60` — `DatabricksAuthType`, `DEFAULT_OAUTH_SCOPE`.

## Contracts & Edge Cases

- `_common.py`: add the constant and export it in `__all__` in alphabetical order.
- `DatabricksConfig(BaseDatabaseConfig, frozen=True, gc=False)`:
  - ClassVars: `dialect = "databricks"`, `dialect_tag = DATABRICKS_DIALECT_TAG`, `url_schemes = ("databricks",)`, `driver_module = "vertebra.db.adapters.databricks.driver"`, `sync_driver_name = "SyncDatabricksDriver"`, `async_driver_name = "AsyncDatabricksDriver"`, `requires_statement_autocommit = True`.
  - Fields: `host: str = ""`, `http_path: str = ""`, `warehouse_id`, `catalog`, `schema`, `token`, `client_id`, `client_secret` (all `str | None = None`), `oauth_scope: str = DEFAULT_OAUTH_SCOPE`, `config_file`, `config_profile`, `cli_provider`, `auth_type: DatabricksAuthType = "auto"`, `token_provider: Any = None`, `protocol: Literal["auto", "rest", "thrift"] = "auto"`, `disposition: Literal["external_links", "inline"] = "external_links"`, `wait_timeout_secs: int = 30`, `query_timeout_ms: int | None = None`, `cli_timeout_s: float = 15.0`, `oauth_timeout_s: float = 10.0`, `ca_pem: bytes | None = None`, `user_agent: str | None = None`, `acquire_timeout: float | None = None`, `broker: Any = None`, `dsn: str | None = None`.
  - `from_url(cls, url, **overrides) -> Self` accepts `databricks`, `databricks+vtb`, `databricks+vertebra`, `databricks+vtb_async`, `databricks+vertebra_async`. It parses `databricks://[token@]<host>[:port][/<catalog>[/<schema>]]?http_path=&warehouse_id=&protocol=&disposition=&wait_timeout_secs=&query_timeout_ms=&auth_type=&cli_provider=&config_profile=&scheme=http`. Overrides win.
  - Unsupported schemes and empty hosts raise `ImproperConfigurationError`.
  - `pool_key(self) -> tuple[Any, ...] | None` returns `None` when `token_provider` is set, and otherwise uses SHA-256 hex digests in place of `token` and `client_secret`.
  - `effective_host_and_path(self) -> tuple[str, str]` falls back to `dsn` when `host` is blank, adds a missing leading `/`, and rejects `wait_timeout_secs` in `1..=4` or above `50`.
- `reqwest` HTTPS clients keep library TLS defaults; there is no `tls_profile` field.
- Google-style docstrings and no inline `#` comments.

## Test Matrix

| Case | Expected Result |
| --- | --- |
| `DATABRICKS_DIALECT_TAG` | `13`, listed in `_common.__all__` |
| `from_url` with PAT, warehouse path, catalog, schema, overrides | Normalized fields; overrides win |
| `from_url` with `/sql/protocolv1/o/...` | Cluster `http_path` kept, `protocol == "auto"` |
| Bad scheme or blank host | `ImproperConfigurationError` |
| `pool_key()` | No raw `token` or `client_secret`; `None` with `token_provider` |
| `wait_timeout_secs=3` | `ImproperConfigurationError` from `effective_host_and_path` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_databricks_config.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/driver/_common.py src/py/vertebra/db/adapters/databricks/config.py src/py/tests/unit/db/test_databricks_config.py
uv run --no-sync mypy src/py/vertebra/db/driver/_common.py src/py/vertebra/db/adapters/databricks/config.py
```

## Acceptance Criteria

- `DATABRICKS_DIALECT_TAG == 13` is exported from `_common.py`.
- `from_url()` and `pool_key()` pass every case without exposing secrets.
- `pytest`, `ruff check`, and `mypy` exit `0`.

[^driver-common]: `src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig` — Dialect tag constants and base struct.
[^bigquery-config]: `src/py/vertebra/db/adapters/bigquery/config.py` — Reference config class.
