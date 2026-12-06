---
type: Task
id: "ch03-db2:t24"
chapter_id: ch03-db2
title: "Add Python Db2Core client factory"
description: "Add Db2Core with optional vertebra._db2 loading, option normalization, build_rust_kwargs(config), and client and pool factories."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t23"
read_set:
  - "src/py/vertebra/db/adapters/mssql/core.py:1-120"
  - "src/py/vertebra/utils/module_loader.py::ensure_module"
files:
  - src/py/vertebra/db/adapters/db2/core.py
tests:
  - src/py/tests/unit/db/test_db2_core.py
estimated_loc: 180
plan_revision: 3
plan_commit: ca4b96e4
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
updated_at: "2026-12-05T23:30:00Z"
commit: null
sources:
  - id: mssql-core
    resource: src/py/vertebra/db/adapters/mssql/core.py
    title: "Reference core helper and ensure_module extra wiring"
  - id: module-loader
    resource: src/py/vertebra/utils/module_loader.py::ensure_module
    title: "Optional extension loader raising MissingDependencyError"
tags:
  - db2
  - python
  - adapter
---

# Add Python `Db2Core` client factory

## Objective & Scope Boundary

Create `src/py/vertebra/db/adapters/db2/core.py` exporting `DB2_DIALECT_TAG` (re-exported from `_common.py`) and `Db2Core`, with tests in `test_db2_core.py` [^mssql-core]. `Db2Config` already exists (`t23`), so `build_rust_kwargs` takes a real config.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/mssql/core.py:1-120`
- `module_loader.py::ensure_module` [^module-loader]

## Contracts & Edge Cases

- `__all__ = ("DB2_DIALECT_TAG", "Db2Core")`.
- `require_native_module()` calls `ensure_module("vertebra._db2", package="vertebra-core[db2]", install_package="vertebra-core[db2]", extra="db2")`.
- `normalize_security_option(value) -> str` returns `none`, `ssl`, `kerberos`, or `kerberos+ssl`; other input raises `ImproperConfigurationError`.
- `normalize_secmec(value) -> str` accepts `auto`, `3`, `usridpwd`, `7`, `usrencpwd`, `9`, `eusridpwd`.
- `normalize_tls_profile(value) -> str` accepts only `compatible`.
- `build_rust_kwargs(config: Db2Config) -> dict[str, Any]` maps fields to the native constructor names (`t15`). It sets `port` to `config.effective_port`, omits `password` when a token is configured or `security` starts with `kerberos`, and forwards `krb_token` or `token_provider` unchanged. The native side forces a one-connection pool for static tokens.
- Factories: `create_sync_rust_client(config)`, `create_async_rust_client(config)`, `create_sync_rust_pool(config)`, `create_async_rust_pool(config)`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Security normalization | `None`, `SSL`, `TCPIP`, `KERBEROS`, `GSSAPI+SSL`, `bogus` | Canonical tokens; `bogus` raises. |
| SECMEC | `auto`, `3`, `7`, `9`, `EUSRIDPWD`, `99` | `99` raises. |
| TLS profile | `compatible`, `STRICT` | `STRICT` raises. |
| Token kwargs | `krb_token=b"t"` with password | `password` absent, `krb_token` forwarded. |
| Provider kwargs | `token_provider=f` | Same callable forwarded. |
| Missing wheel | `vertebra._db2` set to `None` in `sys.modules` | `MissingDependencyError` matching `vertebra-core\[db2\]`. |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/db2/core.py src/py/tests/unit/db/test_db2_core.py
uv run --no-sync pytest src/py/tests/unit/db/test_db2_core.py -q --tb=short
```

## Acceptance Criteria

- `require_native_module()` uses the `db2` extra literals that `check_extras.py` validates.
- `build_rust_kwargs` never forwards a password with token auth.

[^mssql-core]: `src/py/vertebra/db/adapters/mssql/core.py` — Reference core helper and ensure_module extra wiring.
[^module-loader]: `src/py/vertebra/utils/module_loader.py::ensure_module` — Optional extension loader raising MissingDependencyError.
