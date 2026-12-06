---
type: Task
id: "ch04-sybase:t37"
chapter_id: ch04-sybase
title: "Register SYBASE_DIALECT_TAG and implement SybaseConfig"
description: "Export SYBASE_DIALECT_TAG = 16 from the driver package and create SybaseConfig with URL parsing, validation, pool_key, and for_database, plus unit tests."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t03"
read_set:
  - "src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig"
  - "src/py/vertebra/db/driver/__init__.py::_EXPORT_MAP"
  - "src/py/vertebra/db/adapters/_config.py::normalize_tls_profile"
  - "src/py/vertebra/db/adapters/mssql/config.py:75-120"
files:
  - src/py/vertebra/db/driver/_common.py
  - src/py/vertebra/db/driver/__init__.py
  - src/py/vertebra/db/adapters/sybase/config.py
  - src/py/tests/unit/db/adapters/sybase/__init__.py
tests:
  - src/py/tests/unit/db/adapters/sybase/test_config.py
estimated_loc: 260
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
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
updated_at: "2026-12-06T03:45:00Z"
commit: null
sources:
  - id: driver-common
    resource: src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig
    title: "Dialect tags and base database configuration"
  - id: mssql-py-config
    resource: src/py/vertebra/db/adapters/mssql/config.py
    title: "Reference BaseDatabaseConfig subclass"
  - id: shared-adapter-config
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/tasks/t01-shared-tls-and-dialer-builder.md
    title: "Shared vertebra.db.adapters._config normalize_tls_profile contract"
tags:
  - sybase
  - python
  - config
---

# Register SYBASE_DIALECT_TAG and implement SybaseConfig

## Objective & Scope Boundary

Add the dialect tag and the frozen config class. Re-anchor `_common.py` on the `DB2_DIALECT_TAG` symbol that `ch03-db2` adds. Follow R5 Python module and class layout (docstring, imports, `TYPE_CHECKING`, `__all__` sorted per `RUF022`, public, private; no function-scoped imports per `PLC0415`; no `BLE001`/`S110`/`S112`; Pyright unnecessary rules and complexity limits clean; PEP 585/604 types, Google docstrings, no inline `#` comments). [^driver-common] [^mssql-py-config] [^shared-adapter-config]

## Bounded Read Manifest

- `src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig`
- `src/py/vertebra/db/driver/__init__.py::_EXPORT_MAP`
- `src/py/vertebra/db/adapters/_config.py::normalize_tls_profile`
- `src/py/vertebra/db/adapters/mssql/config.py:75-120`

## Contracts & Edge Cases

- `_common.py`: `SYBASE_DIALECT_TAG: Final[int] = 16` after `DB2_DIALECT_TAG`, added to `__all__`; `driver/__init__.py` re-exports it lazily (`TYPE_CHECKING`, `__all__`, `_EXPORT_MAP`).
- `class SybaseConfig(BaseDatabaseConfig, frozen=True, gc=False)`:
  - `dialect = "sybase"`, `dialect_tag = SYBASE_DIALECT_TAG`, `url_schemes = ("sybase", "sybases")`, `driver_module = "vertebra.db.adapters.sybase.driver"`, `sync_driver_name = "SyncSybaseDriver"`, `async_driver_name = "AsyncSybaseDriver"`.
  - Fields and defaults match `SybaseClientConfig`: `dsn`, `host`, `port = 5000`, `database = "master"`, `user = "sa"`, `password = ""`, `application_name`, `charset = "utf8"`, `packet_size = 4096`, `tls_mode = "disable"`, `tls_profile = "compatible"`, `password_encryption = "auto"`, `ca_pem`, `client_cert_pem`, `client_key_pem`, `server_name`, `connect_timeout_ms = 10_000`, `query_timeout_ms = 30_000`. If `broker` is declared or overridden on `SybaseConfig`, type it as `SyncBrokerLeaseSource | AsyncBrokerLeaseSource | None = None` (never `Any`).
  - `__post_init__` normalizes `tls_profile` through `vertebra.db.adapters._config::normalize_tls_profile(self.tls_profile)` (allowing `"compatible"` and `"strict"`), validates port, packet size, enum values, a non-empty host, and the mTLS pair, and rejects `tls_profile="strict"` with `tls_mode` in `{"disable", "prefer"}` (`ImproperConfigurationError`).
  - `from_url(url, **overrides)`: `sybases://` defaults `tls_mode="verify-full"`; other schemes raise `ImproperConfigurationError`.
  - `pool_key()` covers dialect, host, port, database, user, TLS settings, password encryption, charset, and packet size.
  - `for_database(database)` validates the name (non-empty, at most 255 bytes, no control characters, `NUL`, or `]`), rebuilds the DSN path, and returns `msgspec.structs.replace(...)`.
- Create `src/py/tests/unit/db/adapters/sybase/__init__.py` (empty package marker) and `src/py/tests/unit/db/adapters/sybase/test_config.py` using `@pytest.mark.parametrize` functions, no `class Test*`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| `sybase://` | `from_url("sybase://sa:pw@db/app")` | `port=5000`, `tls_mode="disable"` |
| `sybases://` | `from_url("sybases://sa:pw@db:5005/app")` | `port=5005`, `tls_mode="verify-full"` |
| Unknown scheme | `from_url("memory://x")` | `ImproperConfigurationError` |
| Strict with disable | `SybaseConfig(tls_profile="strict")` | `ImproperConfigurationError` |
| `for_database` | `cfg.for_database("sales")` | New config, distinct `pool_key()` |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/driver/_common.py src/py/vertebra/db/driver/__init__.py src/py/vertebra/db/adapters/sybase/config.py src/py/tests/unit/db/adapters/sybase/test_config.py
uv run --no-sync pytest src/py/tests/unit/db/adapters/sybase/test_config.py -q --tb=short
```

## Acceptance Criteria

- [ ] `SYBASE_DIALECT_TAG` is `16` and exported from `vertebra.db.driver`.
- [ ] `SybaseConfig` reuses `vertebra.db.adapters._config::normalize_tls_profile` and satisfies R5 layout and strict typing rules.
- [ ] `src/py/tests/unit/db/adapters/sybase/test_config.py` passes with all five matrix rows.

[^driver-common]: `src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig` — Dialect tags and base database configuration.
[^mssql-py-config]: `src/py/vertebra/db/adapters/mssql/config.py` — Reference BaseDatabaseConfig subclass.
[^shared-adapter-config]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/tasks/t01-shared-tls-and-dialer-builder.md` — Shared `vertebra.db.adapters._config` `normalize_tls_profile` contract.
