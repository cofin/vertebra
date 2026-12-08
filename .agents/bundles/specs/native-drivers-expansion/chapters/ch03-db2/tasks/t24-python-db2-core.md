---
type: Task
id: "ch03-db2:t24"
chapter_id: ch03-db2
title: "Add Python Db2Core and _Db2DriverBase"
description: "Add Db2Core (delegating normalize_tls_profile to _config.py) and _Db2DriverBase in _base.py for shared non-I/O sync/async driver members."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t23"
read_set:
  - "src/py/vertebra/db/adapters/mssql/core.py:1-120"
  - "src/py/vertebra/db/adapters/_config.py::normalize_tls_profile"
  - "src/py/vertebra/db/adapters/mssql/_base.py::_MSSQLDriverBase"
  - "src/py/vertebra/utils/module_loader.py::ensure_module"
files:
  - src/py/vertebra/db/adapters/db2/core.py
  - src/py/vertebra/db/adapters/db2/_base.py
tests:
  - src/py/tests/unit/db/adapters/db2/test_core.py
estimated_loc: 220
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
  - id: mssql-core
    resource: src/py/vertebra/db/adapters/mssql/core.py
    title: "Reference core helper and ensure_module extra wiring"
  - id: module-loader
    resource: src/py/vertebra/utils/module_loader.py::ensure_module
    title: "Optional extension loader raising MissingDependencyError"
  - id: cleanup-config
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/tasks/t01-shared-tls-and-dialer-builder.md
    title: "Shared normalize_tls_profile helper contract"
  - id: cleanup-base
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/tasks/t05-mssql-driver-base-and-typed-client.md
    title: "Shared _<Engine>DriverBase(CommonDriverMixin) pattern for sync/async twins"
tags:
  - db2
  - python
  - adapter
---

# Add Python `Db2Core` and `_Db2DriverBase`

## Objective & Scope Boundary

Create `src/py/vertebra/db/adapters/db2/core.py` (exporting `DB2_DIALECT_TAG` and `Db2Core`) and `src/py/vertebra/db/adapters/db2/_base.py` (defining `_Db2DriverBase`), with unit tests in `src/py/tests/unit/db/adapters/db2/test_core.py` [^mssql-core] [^cleanup-base]. Placing `_base.py` in `t24` lets `t25` (`SyncDb2Driver`) and `t26` (`AsyncDb2Driver`) inherit it with zero `files ∩ files` write conflicts.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/mssql/core.py:1-120`
- `src/py/vertebra/db/adapters/_config.py::normalize_tls_profile` [^cleanup-config]
- `src/py/vertebra/db/adapters/mssql/_base.py::_MSSQLDriverBase` [^cleanup-base]
- `module_loader.py::ensure_module` [^module-loader]

## Contracts & Edge Cases

- `core.py`: `__all__ = ("DB2_DIALECT_TAG", "Db2Core")` (sorted per `RUF022`).
- `require_native_module()` calls `ensure_module("vertebra._db2", package="vertebra-core[db2]", install_package="vertebra-core[db2]", extra="db2")`.
- `normalize_security_option(value) -> str` returns `none`, `ssl`, `kerberos`, or `kerberos+ssl`; other input raises `ImproperConfigurationError`.
- `normalize_secmec(value) -> str` accepts `auto`, `3`, `usridpwd`, `7`, `usrencpwd`, `9`, `eusridpwd`.
- `normalize_tls_profile(value) -> str` is a one-line static method calling `vertebra.db.adapters._config.normalize_tls_profile(value, strict_unsupported_by="Db2")` [^cleanup-config].
- `build_rust_kwargs(config: Db2Config) -> dict[str, Any]` maps fields to the native constructor names (`t15`), sets `port` to `config.effective_port`, omits `password` when a token is configured or `security` starts with `kerberos`, and forwards `krb_token` or `token_provider` unchanged.
- Factories: `create_sync_rust_client(config)`, `create_async_rust_client(config)`, `create_sync_rust_pool(config)`, `create_async_rust_pool(config)`.
- `_base.py`: `__all__ = ("_Db2DriverBase",)` defining `class _Db2DriverBase(CommonDriverMixin[Db2Config])` with `__slots__ = ()` holding identical non-I/O members shared by `SyncDb2Driver` and `AsyncDb2Driver` (`dialect = "db2"`, `dialect_tag = DB2_DIALECT_TAG`, `__init__`, `config`, `closed`, `in_transaction`, `cancel_supported`, `lease_stats`, `statement_cache_stats`, pool-metric helpers, and driver state validation helpers). No `await` and no client I/O calls live in `_base.py` [^cleanup-base].
- Follow R5 module/class ordering (`docstring -> imports -> TYPE_CHECKING -> __all__ -> public -> private`), zero function-scoped imports (`PLC0415`), zero `BLE001`/`S110`/`S112`, and clean Pyright unnecessary rules.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Security normalization | `None`, `SSL`, `TCPIP`, `KERBEROS`, `GSSAPI+SSL`, `bogus` | Canonical tokens; `bogus` raises. |
| SECMEC | `auto`, `3`, `7`, `9`, `EUSRIDPWD`, `99` | `99` raises. |
| TLS profile | `compatible`, `STRICT` | Delegates to `_config.normalize_tls_profile(..., strict_unsupported_by="Db2")`; `STRICT` raises. |
| Token kwargs | `krb_token=b"t"` with password | `password` absent, `krb_token` forwarded. |
| Provider kwargs | `token_provider=f` | Same callable forwarded. |
| Missing wheel | `vertebra._db2` set to `None` in `sys.modules` | `MissingDependencyError` matching `vertebra-core\[db2\]`. |
| Base slots | `_Db2DriverBase.__slots__` | Empty tuple `()`, `dialect == "db2"`, `dialect_tag == 15`. |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/db2/core.py src/py/vertebra/db/adapters/db2/_base.py src/py/tests/unit/db/adapters/db2/test_core.py
uv run --no-sync pytest src/py/tests/unit/db/adapters/db2/test_core.py -q --tb=short
```

## Acceptance Criteria

- `require_native_module()` uses the `db2` extra literals that `check_extras.py` validates.
- `normalize_tls_profile` delegates to `vertebra.db.adapters._config.normalize_tls_profile`.
- `_Db2DriverBase` holds all identical non-I/O driver members with `__slots__ = ()`.

[^mssql-core]: `src/py/vertebra/db/adapters/mssql/core.py` — Reference core helper and ensure_module extra wiring.
[^module-loader]: `src/py/vertebra/utils/module_loader.py::ensure_module` — Optional extension loader raising MissingDependencyError.
[^cleanup-config]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/tasks/t01-shared-tls-and-dialer-builder.md` — Shared `normalize_tls_profile` helper contract.
[^cleanup-base]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/tasks/t05-mssql-driver-base-and-typed-client.md` — Shared `_<Engine>DriverBase(CommonDriverMixin)` pattern for sync/async twins.
