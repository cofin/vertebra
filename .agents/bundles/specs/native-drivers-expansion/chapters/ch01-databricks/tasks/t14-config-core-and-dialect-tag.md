---
type: Task
id: "ch01-databricks:t14"
chapter_id: ch01-databricks
title: "Add DATABRICKS_DIALECT_TAG, DatabricksConfig, and DatabricksCore"
description: "Declare DATABRICKS_DIALECT_TAG = 13 in _common.py and add DatabricksConfig and DatabricksCore adapter modules with unit tests."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t12"
  - "ch01-databricks:t13"
read_set:
  - "src/py/vertebra/db/driver/_common.py:25-60"
  - "src/py/vertebra/db/adapters/bigquery/config.py:45-100"
  - "src/py/vertebra/db/adapters/bigquery/core.py:51-85"
  - "src/py/vertebra/db/adapters/databricks/auth.py:1-60"
files:
  - src/py/vertebra/db/driver/_common.py
  - src/py/vertebra/db/adapters/databricks/config.py
  - src/py/vertebra/db/adapters/databricks/core.py
tests:
  - src/py/tests/unit/db/test_databricks_config.py
estimated_loc: 240
plan_revision: 2
plan_commit: 1e737c47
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
    title: "Reference BigQueryConfig struct"
  - id: bigquery-core
    resource: src/py/vertebra/db/adapters/bigquery/core.py
    title: "Reference BigQueryCore native client helper"
tags:
  - databricks
  - config
  - python
---

# Add DATABRICKS_DIALECT_TAG, DatabricksConfig, and DatabricksCore

## Objective & Scope Boundary

Add `DATABRICKS_DIALECT_TAG: Final[int] = 13` to `src/py/vertebra/db/driver/_common.py`, implement `DatabricksConfig` (`config.py`) with `from_url()` and `pool_key()`, and implement `DatabricksCore` (`core.py`) for lazy native client construction and parameter JSON encoding (`REQ-04`, `REQ-13`, `REQ-14`).

Do not touch `src/py/vertebra/db/driver/__init__.py` or `src/py/vertebra/db/registry.py` here (`t17` and `t18` handle those).

## Bounded Read Manifest

- `src/py/vertebra/db/driver/_common.py:25-60` — `__all__` and `DATAFUSION_DIALECT_TAG = 12`.
- `src/py/vertebra/db/adapters/bigquery/config.py:45-100` — `BaseDatabaseConfig` subclass fields and `ClassVar` metadata.
- `src/py/vertebra/db/adapters/bigquery/core.py:51-85` — `ensure_module(..., package=..., extra=...)` pattern.
- `src/py/vertebra/db/adapters/databricks/auth.py:1-60` — `DatabricksTokenProvider` types.

## Contracts & Edge Cases

- `src/py/vertebra/db/driver/_common.py`: add `DATABRICKS_DIALECT_TAG: Final[int] = 13` and export it in `__all__`.
- `DatabricksConfig(BaseDatabaseConfig, frozen=True, gc=False)`:
  - ClassVars: `dialect = "databricks"`, `dialect_tag = DATABRICKS_DIALECT_TAG`, `url_schemes = ("databricks",)`, `driver_module = "vertebra.db.adapters.databricks.driver"`, `sync_driver_name = "SyncDatabricksDriver"`, `async_driver_name = "AsyncDatabricksDriver"`, `requires_statement_autocommit = True`.
  - Fields:

```python
host: str = ""
http_path: str = ""
warehouse_id: str | None = None
catalog: str | None = None
schema: str | None = None
token: str | None = None
client_id: str | None = None
client_secret: str | None = None
oauth_scope: str = DEFAULT_OAUTH_SCOPE
config_file: str | None = None
config_profile: str | None = None
cli_provider: DatabricksCliProvider | None = None
auth_type: DatabricksAuthType = "auto"
token_provider: Any = None
protocol: Literal["auto", "rest", "thrift"] = "auto"
disposition: Literal["external_links", "inline"] = "external_links"
wait_timeout_secs: int = 30
query_timeout_ms: int | None = None
cli_timeout_s: float = 15.0
oauth_timeout_s: float = 10.0
ca_pem: bytes | None = None
user_agent: str | None = None
acquire_timeout: float | None = None
broker: Any = None
dsn: str | None = None
```
  - `from_url(cls, url: str, **overrides: Any) -> Self`: accepts `databricks`, `databricks+vtb`, `databricks+vertebra`, `databricks+vtb_async`, `databricks+vertebra_async`. Parses `databricks://[token@]<host>[:port][/<catalog>[/<schema>]]?http_path=...&warehouse_id=...&protocol=...&disposition=...&wait_timeout_secs=...&query_timeout_ms=...&auth_type=...&cli_provider=...&config_profile=...&scheme=http`. Raises `ImproperConfigurationError` for unsupported schemes or empty hosts.
  - `pool_key(self) -> tuple[Any, ...] | None`: returns `None` if `token_provider` is set. Otherwise returns a hashable tuple using a SHA-256 hex digest of `token` / `client_secret` so raw secrets never appear inside pool keys.
  - `effective_host_and_path(self) -> tuple[str, str]`: merges `dsn` if `host` is blank, normalizes missing leading `/` on `http_path`, and rejects invalid `wait_timeout_secs` (`1..=4` or `> 50`).
- `DatabricksCore`:
  - `load_native_module() -> Any`: calls `ensure_module("vertebra._databricks", package="vertebra-core[databricks]", extra="databricks")`.
  - `build_token_provider(config: DatabricksConfig) -> DatabricksTokenProvider`
  - `create_sync_rust_client(config: DatabricksConfig) -> SyncDatabricksClient` and `create_async_rust_client(config: DatabricksConfig) -> AsyncDatabricksClient` (passes `token_provider=provider.make_callback()` whenever auth is not a static PAT, or static `token` for explicit PAT).
  - `encode_parameters_json(parameters) -> str | None`: passes pre-encoded JSON strings through. Maps `Mapping` entries to named `{name, value, type}` objects. Maps `Sequence` items to positional parameter entries (`name: None`, rewritten to `:vtb_p<n>` inside `RestStatementClient` for REST v2.0 or sent natively via `TSparkParameter` on Thrift) for `bool`, `int`, `float`, `Decimal`, `date`, `datetime`, `bytes` (base64), `None`, and `str`.
- Note: outbound `reqwest` HTTPS clients keep library TLS defaults rather than exposing `tls_profile`, matching `database-driver-limitations.md`.
- Zero inline `#` comments in Python code; use Google-style docstrings.

## Test Matrix

| Case | Expected Result |
| --- | --- |
| `DATABRICKS_DIALECT_TAG` value | Equals `13` and appears in `_common.__all__` |
| `from_url` with PAT, warehouse path, catalog/schema, overrides | Populates normalized fields; explicit overrides win |
| `from_url` with cluster `/sql/protocolv1/o/...` path | Preserves cluster `http_path` with `protocol="auto"` |
| `from_url` bad scheme or blank host | Raises `ImproperConfigurationError` |
| `pool_key()` hashing | Excludes raw `token`/`client_secret`; returns `None` for custom callable |
| `encode_parameters_json` | Encodes positional, named, `Decimal`, `date`, `datetime`, `bytes`, `None`, and pre-encoded JSON |
| `load_native_module` when `vertebra._databricks` absent | Raises `MissingDependencyError` naming `vertebra-core[databricks]` |

## Verification

Run targeted pytest, ruff, and mypy on the modified and created files.

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_databricks_config.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/driver/_common.py src/py/vertebra/db/adapters/databricks/config.py src/py/vertebra/db/adapters/databricks/core.py src/py/tests/unit/db/test_databricks_config.py
uv run --no-sync mypy src/py/vertebra/db/driver/_common.py src/py/vertebra/db/adapters/databricks/config.py src/py/vertebra/db/adapters/databricks/core.py
```

## Acceptance Criteria

- `DATABRICKS_DIALECT_TAG == 13` is defined and exported in `_common.py`.
- `DatabricksConfig.from_url()` and `pool_key()` satisfy all cases without exposing secrets.
- `DatabricksCore` passes `pytest`, `ruff check`, and `mypy`.

[^driver-common]: `src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig` — Dialect tag constants and base struct.
[^bigquery-config]: `src/py/vertebra/db/adapters/bigquery/config.py` — Reference config class.
[^bigquery-core]: `src/py/vertebra/db/adapters/bigquery/core.py` — Reference core helper.
