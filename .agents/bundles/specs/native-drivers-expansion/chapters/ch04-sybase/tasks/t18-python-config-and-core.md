---
type: Task
id: "ch04-sybase:t18"
chapter_id: ch04-sybase
title: "Implement SybaseConfig, SybaseCore, and config unit tests"
description: "Create config.py and core.py under src/py/vertebra/db/adapters/sybase/ with URL parsing, pool_key, for_database helper, ensure_module loader, and unit tests."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t16"
read_set:
  - "src/py/vertebra/db/adapters/mssql/config.py:75-120"
  - "src/py/vertebra/db/adapters/mssql/core.py:25-120"
  - "src/py/vertebra/db/driver/_common.py:25-110"
  - "src/py/vertebra/db/driver/__init__.py:39-105"
files:
  - src/py/vertebra/db/driver/_common.py
  - src/py/vertebra/db/driver/__init__.py
  - src/py/vertebra/db/adapters/sybase/config.py
  - src/py/vertebra/db/adapters/sybase/core.py
tests:
  - src/py/tests/unit/db/test_sybase_config.py
estimated_loc: 245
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
  - id: mssql-py-config
    resource: src/py/vertebra/db/adapters/mssql/config.py
    title: "Reference BaseDatabaseConfig subclass with from_url and pool_key"
  - id: mssql-py-core
    resource: src/py/vertebra/db/adapters/mssql/core.py
    title: "Reference ensure_module native extension loader and client factory"
tags:
  - sybase
  - python
  - config
  - adapter
---

# Implement `SybaseConfig`, `SybaseCore`, and config unit tests

## Objective & Scope Boundary

Create `config.py` and `core.py` in `src/py/vertebra/db/adapters/sybase/` plus unit tests in `src/py/tests/unit/db/test_sybase_config.py`. Follow project Python conventions: PEP 585/604 types, Google docstrings, zero inline `#` comments.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/mssql/config.py:75-120`
- `src/py/vertebra/db/adapters/mssql/core.py:25-120`
- `src/py/vertebra/db/driver/_common.py:55-110`

## Contracts & Edge Cases

- `src/py/vertebra/db/driver/_common.py` & `src/py/vertebra/db/driver/__init__.py`:
  - Define `SYBASE_DIALECT_TAG: Final[int] = 16` after `DB2_DIALECT_TAG = 15`, add `"SYBASE_DIALECT_TAG"` to `_common.__all__`, and lazily re-export `SYBASE_DIALECT_TAG` in `driver/__init__.py` (`TYPE_CHECKING`, `__all__`, `_EXPORT_MAP`) so every Sybase Python adapter task (`t18`–`t20`) executes live `pytest` immediately.
- `src/py/vertebra/db/adapters/sybase/core.py`:
  - Import `SYBASE_DIALECT_TAG` from `vertebra.db.driver._common`.
  - `SybaseCore.require_native_module() -> Any` calls `ensure_module("vertebra._sybase", package="vertebra-core[sybase]", install_package="vertebra-core[sybase]", extra="sybase")`.
  - `SybaseCore.normalize_tls_profile(value: object) -> str` accepts `"compatible"` or `"strict"`, else raises `ImproperConfigurationError`.
  - `SybaseCore.normalize_password_encryption(value: object) -> str` accepts `"auto"`, `"required"`, or `"disabled"`.
  - `SybaseCore.create_sync_rust_client(config: SybaseConfig) -> SyncSybaseClient` and `create_async_rust_client(config: SybaseConfig) -> AsyncSybaseClient`.
  - `rewrite_sybase_placeholders(sql: str) -> tuple[str, int]` delegates to `require_native_module().rewrite_sybase_placeholders(sql)`.
- `src/py/vertebra/db/adapters/sybase/config.py`:
  - `class SybaseConfig(BaseDatabaseConfig, frozen=True, gc=False)`:
    - `dialect: ClassVar[str] = "sybase"`
    - `dialect_tag: ClassVar[int] = SYBASE_DIALECT_TAG`
    - `url_schemes: ClassVar[tuple[str, ...]] = ("sybase", "sybases")`
    - `driver_module: ClassVar[str] = "vertebra.db.adapters.sybase.driver"`
    - `sync_driver_name: ClassVar[str] = "SyncSybaseDriver"`
    - `async_driver_name: ClassVar[str] = "AsyncSybaseDriver"`
    - Fields: `dsn = "sybase://127.0.0.1:5000/master"`, `host = "127.0.0.1"`, `port = 5000`, `database = "master"`, `user = "sa"`, `password = ""`, `application_name = "vertebra-sybase"`, `charset = "utf8"`, `packet_size = 4096`, `tls_mode = "disable"`, `tls_profile = "compatible"`, `password_encryption = "auto"`, `ca_pem: bytes | None = None`, `client_cert_pem: bytes | None = None`, `client_key_pem: bytes | None = None`, `server_name: str | None = None`, `connect_timeout_ms = 10_000`, `query_timeout_ms = 30_000`.
    - `__post_init__`: validate `port` (`1..=65535`), `packet_size` (`>= 512` and multiple of `512`), `tls_mode`, `tls_profile`, `password_encryption`, non-empty `host`, and non-partial mTLS pair. Reject `tls_profile == "strict"` with `tls_mode in {"disable", "prefer", "allow"}`.
    - `@classmethod def from_url(cls, url: str, **overrides: Any) -> Self`: accept `sybase` and `sybases` (default `tls_mode = "verify-full"` on `sybases://`), reject `memory://` or other schemes with `ImproperConfigurationError`.
    - `def pool_key(self) -> tuple[Any, ...]`: stable hashable key including dialect, host, port, database, user, tls_mode, tls_profile, password_encryption, charset, packet_size.
    - `def for_database(self, database: str) -> SybaseConfig`: validate database name (non-empty, `<= 255` bytes per SAP ASE 15.0+ long identifiers, rejecting control chars, `NUL`, and `]`), rebuild `dsn` path preserving scheme/host/port/query, return `msgspec.structs.replace(self, database=database, dsn=rebuilt_dsn)`.
- `src/py/tests/unit/db/test_sybase_config.py`: `@pytest.mark.parametrize` unit tests (no `class Test*`).

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| `sybase://` defaults | `SybaseConfig.from_url("sybase://sa:pw@db/app")` | `port=5000`, `tls_mode="disable"`, `database="app"` |
| `sybases://` defaults | `SybaseConfig.from_url("sybases://sa:pw@db:5005/app")` | `port=5005`, `tls_mode="verify-full"` |
| Reject `memory://` | `SybaseConfig.from_url("memory://x")` | Raises `ImproperConfigurationError` |
| Strict TLS rejection | `SybaseConfig(tls_profile="strict", tls_mode="disable")` | Raises `ImproperConfigurationError` |
| `for_database` clone | `cfg.for_database("sales")` | New frozen `SybaseConfig` with `database="sales"` and distinct `pool_key()` |
| Missing wheel error | `sys.modules["vertebra._sybase"] = None` | Raises `MissingDependencyError` naming `vertebra-core[sybase]` |

## Verification

Run Ruff and live `pytest` directly now that `SYBASE_DIALECT_TAG = 16` is exported:

```bash
uv run --no-sync ruff check src/py/vertebra/db/driver/_common.py src/py/vertebra/db/driver/__init__.py src/py/vertebra/db/adapters/sybase/config.py src/py/vertebra/db/adapters/sybase/core.py src/py/tests/unit/db/test_sybase_config.py
uv run --no-sync pytest src/py/tests/unit/db/test_sybase_config.py -q --tb=short
```

## Acceptance Criteria

- [ ] `SybaseConfig` validates port, packet size, TLS profile/mode, mTLS pairs, and rejects `memory://`.
- [ ] `for_database(database)` rebuilds DSN cleanly and produces a distinct `pool_key()`.
- [ ] `ensure_module` uses `extra="sybase"` and `install_package="vertebra-core[sybase]"`.
- [ ] Zero inline `#` comments and Ruff passes cleanly.
