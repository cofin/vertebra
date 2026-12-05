---
type: Task
id: "ch03-db2:t17"
chapter_id: ch03-db2
title: "Add Python Db2Config and config validation unit tests"
description: "Implement frozen msgspec Db2Config with db2/db2s from_url(), pool_key(), IBM security mapping, and fail-closed Kerberos validation."
worksheet_format: full
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t16"
read_set:
  - "src/py/vertebra/db/adapters/mssql/config.py:75-150"
  - "src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig"
files:
  - src/py/vertebra/db/adapters/db2/config.py
tests:
  - src/py/tests/unit/db/test_db2_config.py
estimated_loc: 235
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-05T19:45:00Z"
commit: null
sources:
  - id: mssql-config
    resource: src/py/vertebra/db/adapters/mssql/config.py
    title: "Reference frozen BaseDatabaseConfig struct"
  - id: driver-common
    resource: src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig
    title: "BaseDatabaseConfig class variables and methods"
tags:
  - db2
  - python
  - config
---

# Add Python `Db2Config` and config validation unit tests

## Objective & Scope Boundary

Create `src/py/vertebra/db/adapters/db2/config.py` defining `Db2Config(BaseDatabaseConfig, frozen=True, gc=False)` paired with unit tests in `src/py/tests/unit/db/test_db2_config.py` [^mssql-config] [^driver-common]. Support `db2://` and `db2s://` URLs, IBM-style `security` options, custom CA PEM bundles, `krb_token` / `token_provider` fail-closed validation, and secret-redacted `__repr__`. Use Google docstrings and zero inline `#` comments.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/mssql/config.py:75-150`
- `src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig`

## Symbol & Signature Contracts

```python
class Db2Config(BaseDatabaseConfig, frozen=True, gc=False):
    dialect: ClassVar[str] = "db2"
    dialect_tag: ClassVar[int] = DB2_DIALECT_TAG
    url_schemes: ClassVar[tuple[str, ...]] = ("db2", "db2s")
    driver_module: ClassVar[str] = "vertebra.db.adapters.db2.driver"
    sync_driver_name: ClassVar[str] = "SyncDb2Driver"
    async_driver_name: ClassVar[str] = "AsyncDb2Driver"

    dsn: str = "db2://127.0.0.1:50000/testdb"
    host: str = "127.0.0.1"
    port: int = 50_000
    database: str = "testdb"
    user: str = "db2inst1"
    password: str = ""
    application_name: str = "vertebra-db2"
    current_schema: str | None = None
    security: str | None = None
    secmec: str = "auto"
    tls_enabled: bool = False
    tls_profile: str = "compatible"
    trust_server_certificate: bool = False
    ca_pem: bytes | None = None
    server_name: str | None = None
    krb_token: bytes | None = None
    krb_principal: str | None = None
    token_provider: Callable[[], bytes | Awaitable[bytes]] | None = None
    connect_timeout_ms: int = 10_000
    query_timeout_ms: int = 30_000
    pool_min_size: int = 1
    pool_max_size: int = 10
    acquire_timeout: float = 30.0
    statement_cache_size: int = 256
    fetch_batch_size: int = 1_024
    lob_chunk_size: int = 65_536
    broker: Any = None
```

- `@classmethod def from_url(cls, url: str, **overrides: Any) -> Self`: parses `db2://` and `db2s://`, unquotes credentials, and promotes `db2s://` or `security=SSL` to `tls_enabled=True`. It parses query keys `security`, `ssl`, `tls`, `secmec`, `tls_profile`, `trust_server_certificate`, `server_name`, `current_schema`, `application_name`, `connect_timeout_ms`, and `query_timeout_ms`, then applies `**overrides` with explicit precedence.
- `def pool_key(self) -> tuple[Any, ...]`: returns a stable hashable tuple `(self.dialect, self.host.lower(), self.port, self.database, self.user, normalized_security, self.secmec.lower(), self.effective_tls_enabled, self.tls_profile.lower(), self.trust_server_certificate, self.server_name, self.current_schema, ca_sha256_or_none, self.krb_principal, bool(self.krb_token or self.token_provider))` (never embeds raw password or raw `krb_token` bytes).
- `def resolve_krb_token_sync(self) -> bytes | None` and `async def resolve_krb_token_async(self) -> bytes | None`: returns `self.krb_token` or invokes `self.token_provider()` (off-loop or awaited if awaitable); rejects empty `b""` return with `ImproperConfigurationError`.
- `@property def effective_tls_enabled(self) -> bool`: `True` when `self.tls_enabled`, `self.dsn.lower().startswith("db2s://")`, or normalized `security in {"ssl", "kerberos+ssl"}`.
- `def __repr__(self) -> str`: redacts `password` and `krb_token` (`"[REDACTED]"`).
- `@classmethod def resolve_driver_config(cls, config: Db2Config | str | None, overrides: Mapping[str, Any]) -> Db2Config`.

## Edge Cases & Error Semantics

- Reject `:memory:`, `memory`, `memory://`, empty host, empty database, port outside `1..65535`, and NUL bytes in string fields with `ImproperConfigurationError`.
- Reject `db2s://` combined with `tls=false` or `security=TCP` to prevent silent TLS downgrade.
- Reject `tls_profile="strict"`, `trust_server_certificate=True`, and non-empty `server_name` SNI overrides unconditionally with `ImproperConfigurationError`, because `justybase-db2` `0.1.0-alpha.3` constructs `ClientConfig::builder()` internally with `ServerName::try_from(config.host.clone())` (matching `MySQLCore` and `OracleCore`).
- Reject `security="kerberos"` or `"kerberos+ssl"` when neither `krb_token` nor `token_provider` is provided.
- Reject `krb_token == b""` immediately in `__post_init__`.
- Reject `pool_min_size < 0`, `pool_max_size < 1`, `pool_min_size > pool_max_size`, `fetch_batch_size < 1`, `lob_chunk_size < 1`, `connect_timeout_ms < 1`, `query_timeout_ms < 1`.
- Reject `ca_pem == b""` or bytes lacking `"-----BEGIN CERTIFICATE-----"`.

## Public-Seam Test Blueprint

In `src/py/tests/unit/db/test_db2_config.py` (using `@pytest.mark.parametrize`, no `class Test*`):
- `test_from_url_parses_db2_and_db2s_with_security_and_overrides`.
- `test_from_url_rejects_memory_and_unknown_schemes`.
- `test_db2s_rejects_tls_downgrade_query_params`.
- `test_strict_tls_validation_rules`.
- `test_kerberos_requires_token_or_provider_and_rejects_empty_bytes`.
- `test_resolve_krb_token_sync_and_async_callbacks`.
- `test_pool_key_stability_and_no_raw_secret_leak`.
- `test_repr_redacts_password_and_krb_token`.
- `test_numeric_bounds_and_ca_pem_validation`.

## Verification

Run Ruff and pytest directly (`DB2_DIALECT_TAG = 15` is already exported by `t16`):

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/db2/config.py src/py/tests/unit/db/test_db2_config.py
uv run --no-sync pytest src/py/tests/unit/db/test_db2_config.py -q --tb=short
```

## Acceptance Criteria

- `Db2Config` declares `dialect_tag = DB2_DIALECT_TAG` and `url_schemes = ("db2", "db2s")`.
- IBM-style `security=SSL` and `db2s://` enable TLS and refuse silent downgrade.
- Neither `pool_key()` nor `__repr__()` exposes raw passwords or Kerberos tokens.

## Notes & Discoveries

- `t21` extends `test_db2_config.py` with `DatabaseRegistry.parse_url("db2://...")` and `"db2s://..."` tests after wiring `REGISTERED_CONFIG_TYPES`.

[^mssql-config]: `src/py/vertebra/db/adapters/mssql/config.py` — Reference `BaseDatabaseConfig` layout.
[^driver-common]: `src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig` — Base configuration interface.
