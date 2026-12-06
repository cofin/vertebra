---
type: Task
id: "ch03-db2:t23"
chapter_id: ch03-db2
title: "Add DB2_DIALECT_TAG and Python Db2Config"
description: "Register DB2_DIALECT_TAG = 15 in the driver package and add frozen msgspec Db2Config with typed broker, shared normalize_tls_profile, db2/db2s parsing, and fail-closed token rules."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/mssql/config.py:75-150"
  - "src/py/vertebra/db/adapters/_config.py::normalize_tls_profile"
  - "src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig"
  - "src/py/vertebra/db/driver/__init__.py::_EXPORT_MAP"
files:
  - src/py/vertebra/db/driver/_common.py
  - src/py/vertebra/db/driver/__init__.py
  - src/py/vertebra/db/adapters/db2/config.py
tests:
  - src/py/tests/unit/db/adapters/db2/__init__.py
  - src/py/tests/unit/db/adapters/db2/test_config.py
estimated_loc: 270
plan_revision: 4
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-06T03:45:00Z"
commit: null
sources:
  - id: mssql-config
    resource: src/py/vertebra/db/adapters/mssql/config.py
    title: "Reference frozen BaseDatabaseConfig struct"
  - id: driver-common
    resource: src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig
    title: "Dialect tags and base config contract"
  - id: cleanup-config
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/tasks/t01-shared-tls-and-dialer-builder.md
    title: "Shared vertebra.db.adapters._config.normalize_tls_profile contract"
  - id: cleanup-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "R1 typed broker seam, R5 module layout, and R8 lint rules"
tags:
  - db2
  - python
  - config
---

# Add `DB2_DIALECT_TAG` and Python `Db2Config`

## Objective & Scope Boundary

Add `DB2_DIALECT_TAG: Final[int] = 15` to `src/py/vertebra/db/driver/_common.py` and its lazy re-export in `src/py/vertebra/db/driver/__init__.py` (`TYPE_CHECKING`, sorted `__all__`, `_EXPORT_MAP`). Create `src/py/vertebra/db/adapters/db2/config.py` with `Db2Config(BaseDatabaseConfig, frozen=True, gc=False)`, create `src/py/tests/unit/db/adapters/db2/__init__.py`, and add unit tests in `src/py/tests/unit/db/adapters/db2/test_config.py` [^mssql-config] [^driver-common] [^cleanup-spec]. This task owns the tag and the `adapters/db2` unit test package `__init__.py`; `t28` touches only `registry.py`. `Db2Core` (`t24`) depends on this config.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/mssql/config.py:75-150`
- `src/py/vertebra/db/adapters/_config.py::normalize_tls_profile` [^cleanup-config]
- `_common.py::BaseDatabaseConfig`
- `driver/__init__.py::_EXPORT_MAP`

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
    port: int | None = None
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
    token_provider: Callable[[], bytes] | None = None
    connect_timeout_ms: int = 10_000
    query_timeout_ms: int = 30_000
    pool_min_size: int = 1
    pool_max_size: int = 10
    acquire_timeout: float = 30.0
    statement_cache_size: int = 256
    fetch_batch_size: int = 1_024
    lob_chunk_size: int = 65_536
    broker: SyncBrokerLeaseSource | AsyncBrokerLeaseSource | None = None
```

- `broker` is typed `SyncBrokerLeaseSource | AsyncBrokerLeaseSource | None = None` (never `Any`), matching PA-09 [^cleanup-spec].
- TLS profile validation delegates to `vertebra.db.adapters._config.normalize_tls_profile(self.tls_profile, strict_unsupported_by="Db2")` instead of duplicating profile checks [^cleanup-config].
- `from_url(url, **overrides) -> Self` parses both schemes, unquotes credentials, and reads `security`, `ssl`, `tls`, `secmec`, `tls_profile`, `trust_server_certificate`, `server_name`, `current_schema`, `application_name`, `connect_timeout_ms`, `query_timeout_ms`; overrides win.
- `effective_tls_enabled` is true for `tls_enabled`, `db2s://`, or `security` in `{"ssl", "kerberos+ssl"}`.
- `effective_port` returns `port`, else `50001` with TLS and `50000` without.
- `pool_key()` returns `(dialect, host.lower(), effective_port, database, user, normalized_security, secmec.lower(), effective_tls_enabled, tls_profile.lower(), trust_server_certificate, server_name, current_schema, ca_sha256_or_none, krb_principal, bool(krb_token or token_provider))`.
- `__repr__` shows `[REDACTED]` for `password` and `krb_token`.
- `resolve_driver_config(config, overrides) -> Db2Config`.
- `token_provider` is a sync callable; the native extension calls it on each physical connect.
- Enforce R5 module/class ordering (`__all__` sorted per `RUF022`), zero function-scoped imports (`PLC0415`), zero `BLE001`/`S110`/`S112`, clean Pyright unnecessary rules, and split `__post_init__` into focused private helpers so cyclomatic complexity stays within the R8 ratchet [^cleanup-spec].

## Edge Cases & Error Semantics

All failures raise `ImproperConfigurationError`:
- `:memory:`, `memory`, `memory://`, empty host or database, port outside `1..65535`, NUL bytes.
- `db2s://` with `tls=false` or `security=TCP`.
- TLS with explicit port `50000`, because upstream rewrites it to `50001`.
- `tls_profile="strict"` (via `normalize_tls_profile(..., strict_unsupported_by="Db2")`), `trust_server_certificate=True`, or any `server_name`.
- `security` starting with `kerberos` without `krb_token` or `token_provider`; `krb_token == b""`; both token forms at once; a non-callable `token_provider`.
- Negative or zero sizes and timeouts, and `pool_min_size > pool_max_size`.
- `ca_pem` empty or lacking `-----BEGIN CERTIFICATE-----`.

## Public-Seam Test Blueprint

Parametrized functions in `src/py/tests/unit/db/adapters/db2/test_config.py`:
- `test_dialect_tag_is_15_and_exported_from_driver_package`.
- `test_from_url_parses_db2_and_db2s_with_overrides`.
- `test_from_url_rejects_memory_and_unknown_schemes`.
- `test_db2s_rejects_tls_downgrade`.
- `test_tls_port_defaults_and_50000_rejected`.
- `test_strict_tls_trust_and_sni_rejected`.
- `test_kerberos_token_rules`.
- `test_pool_key_stable_without_raw_secrets`.
- `test_repr_redacts_password_and_token`.
- `test_numeric_bounds_and_ca_pem_validation`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/driver/_common.py src/py/vertebra/db/driver/__init__.py src/py/vertebra/db/adapters/db2/config.py src/py/tests/unit/db/adapters/db2/test_config.py
uv run --no-sync pytest src/py/tests/unit/db/adapters/db2/test_config.py -q --tb=short
```

## Acceptance Criteria

- `DB2_DIALECT_TAG == 15` is importable from `vertebra.db.driver`.
- `Db2Config.broker` is typed `SyncBrokerLeaseSource | AsyncBrokerLeaseSource | None` and `tls_profile` delegates to `vertebra.db.adapters._config.normalize_tls_profile`.
- `db2s://` and `security=SSL` enable TLS and refuse downgrade.
- `pool_key()` and `__repr__()` never expose passwords or tokens.

## Notes & Discoveries

- Creating `src/py/tests/unit/db/adapters/db2/__init__.py` here establishes the package-mode pytest directory shared by `t24`, `t25`, `t26`, and `t28`.

[^mssql-config]: `src/py/vertebra/db/adapters/mssql/config.py` — Reference frozen BaseDatabaseConfig struct.
[^driver-common]: `src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig` — Dialect tags and base config contract.
[^cleanup-config]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/tasks/t01-shared-tls-and-dialer-builder.md` — Shared `vertebra.db.adapters._config.normalize_tls_profile` contract.
[^cleanup-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — R1 typed broker seam, R5 module layout, and R8 lint rules.
