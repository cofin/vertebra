---
type: Task
id: "ch03-db2:t16"
chapter_id: ch03-db2
title: "Add Python Db2Core client factory and unit tests"
description: "Implement src/py/vertebra/db/adapters/db2/core.py wrapping optional vertebra._db2 loading, security normalization, and client/pool factories."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t14"
read_set:
  - "src/py/vertebra/db/adapters/mssql/core.py:1-120"
  - "src/py/vertebra/utils/module_loader.py::ensure_module"
  - "src/py/vertebra/db/driver/_common.py:25-56"
  - "src/py/vertebra/db/driver/__init__.py:39-105"
files:
  - src/py/vertebra/db/driver/_common.py
  - src/py/vertebra/db/driver/__init__.py
  - src/py/vertebra/db/adapters/db2/core.py
tests:
  - src/py/tests/unit/db/test_db2_core.py
estimated_loc: 185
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

# Add Python `Db2Core` client factory and unit tests

## Objective & Scope Boundary

Create `src/py/vertebra/db/adapters/db2/core.py` exporting `DB2_DIALECT_TAG` (re-exported from `vertebra.db.driver._common`) and `Db2Core`, paired with unit tests in `src/py/tests/unit/db/test_db2_core.py` [^mssql-core]. Keep zero inline `#` comments, use PEP 585/604 annotations, and pass exact `extra="db2"` / `install_package="vertebra-core[db2]"` literals to `ensure_module` so `tools/scripts/check_extras.py` validates parity [^module-loader].

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/mssql/core.py:1-120`
- `src/py/vertebra/utils/module_loader.py::ensure_module`

## Contracts & Edge Cases

- Add `DB2_DIALECT_TAG: Final[int] = 15` to `src/py/vertebra/db/driver/_common.py` (alphabetically in `__all__`) and lazily re-export `DB2_DIALECT_TAG` in `src/py/vertebra/db/driver/__init__.py` (`TYPE_CHECKING`, `__all__`, `_EXPORT_MAP`) so every Python adapter task (`t16`–`t20`) executes live `pytest` immediately.
- Exports: `__all__ = ("DB2_DIALECT_TAG", "Db2Core")`.
- Re-exports `DB2_DIALECT_TAG` from `vertebra.db.driver._common` (single source of truth).
- `Db2Core.require_native_module() -> Any`: calls `ensure_module("vertebra._db2", package="vertebra-core[db2]", install_package="vertebra-core[db2]", extra="db2")`.
- `Db2Core.normalize_security_option(value: object) -> str`:
  - `None` or `""` or `"none"`/`"tcp"`/`"tcpip"` -> `"none"`.
  - `"ssl"`/`"tls"` -> `"ssl"`.
  - `"kerberos"`/`"gssapi"` -> `"kerberos"`.
  - `"kerberos+ssl"`/`"ssl+kerberos"`/`"gssapi+ssl"` -> `"kerberos+ssl"`.
  - Anything else raises `ImproperConfigurationError`.
- `Db2Core.normalize_secmec(value: object) -> str`: accepts `"auto"`, `"3"`, `"usridpwd"`, `"7"`, `"usrencpwd"`, `"9"`, `"eusridpwd"` (case-insensitive), raising `ImproperConfigurationError` otherwise.
- `Db2Core.normalize_tls_profile(value: object) -> str`: accepts `"compatible"` only, rejecting `"strict"` (upstream `justybase-db2` exposes no protocol-version or key-exchange hooks, matching `MySQLCore` and `OracleCore`) and unknown values with `ImproperConfigurationError`.
- `Db2Core.build_rust_kwargs(config: Db2Config, *, krb_token: bytes | None = None) -> dict[str, Any]`: maps config fields onto exact `SyncDb2Client` / `AsyncDb2Client` / pool constructor keyword names. Never forwards `password` when `krb_token` is supplied or `security` starts with `"kerberos"`.
- Factory methods: `create_sync_rust_client(config, *, krb_token=None)`, `create_async_rust_client(config, *, krb_token=None)`, `create_sync_rust_pool(config, *, krb_token=None)`, `create_async_rust_pool(config, *, krb_token=None)`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Security normalization | `None`, `"SSL"`, `"TCPIP"`, `"KERBEROS"`, `"GSSAPI+SSL"` | Maps to canonical lowercase tokens; invalid raises `ImproperConfigurationError`. |
| SECMEC normalization | `"auto"`, `"3"`, `"7"`, `"9"`, `"EUSRIDPWD"`, `"99"` | Accepts valid forms; `"99"` raises `ImproperConfigurationError`. |
| TLS profile check | `"compatible"`, `"STRICT"`, `"legacy"` | Accepts `"compatible"`; `"STRICT"` and `"legacy"` raise `ImproperConfigurationError`. |
| Fail-closed Kerberos kwargs | `krb_token=b"tok"` alongside password | Omits `password` (`password=None`) and forwards `krb_token=b"tok"`. |
| Missing wheel error | `monkeypatch.setitem(sys.modules, "vertebra._db2", None)` | Raises `MissingDependencyError` matching `vertebra-core\[db2\]`. |

## Verification

Run Ruff and pytest directly now that `DB2_DIALECT_TAG = 15` is defined:

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/db2/core.py src/py/tests/unit/db/test_db2_core.py
uv run --no-sync pytest src/py/tests/unit/db/test_db2_core.py -q --tb=short
```

## Acceptance Criteria

- `Db2Core.require_native_module()` uses canonical `extra="db2"` and `vertebra-core[db2]` literals.
- `build_rust_kwargs` strips password whenever Kerberos/GSSAPI token auth is active.
- All unit test cases use `@pytest.mark.parametrize` and contain zero inline `#` comments.

[^mssql-core]: `src/py/vertebra/db/adapters/mssql/core.py` — Reference core helper layout.
[^module-loader]: `src/py/vertebra/utils/module_loader.py::ensure_module` — Optional extension loader contract.
