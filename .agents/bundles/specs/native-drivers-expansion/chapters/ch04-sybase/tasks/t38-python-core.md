---
type: Task
id: "ch04-sybase:t38"
chapter_id: ch04-sybase
title: "Implement SybaseCore, _SybaseDriverBase, and core unit tests"
description: "Create core.py and _base.py with the ensure_module loader, shared normalize_tls_profile delegation, native client factories, _SybaseDriverBase non-I/O members, and unit tests."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t32"
  - "ch04-sybase:t37"
read_set:
  - "src/py/vertebra/db/adapters/_config.py::normalize_tls_profile"
  - "src/py/vertebra/db/adapters/mssql/core.py:25-120"
  - "src/py/vertebra/db/adapters/mssql/_base.py::_MSSQLDriverBase"
  - "src/py/vertebra/_sybase.pyi"
files:
  - src/py/vertebra/db/adapters/sybase/core.py
  - src/py/vertebra/db/adapters/sybase/_base.py
tests:
  - src/py/tests/unit/db/adapters/sybase/test_core.py
estimated_loc: 210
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
  - id: mssql-py-core
    resource: src/py/vertebra/db/adapters/mssql/core.py
    title: "Reference ensure_module loader and client factory"
  - id: shared-adapter-config
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/tasks/t01-shared-tls-and-dialer-builder.md
    title: "Shared normalize_tls_profile contract"
  - id: driver-base-pattern
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/tasks/t05-mssql-driver-base-and-typed-client.md
    title: "Shared _<Engine>DriverBase(CommonDriverMixin) pattern"
  - id: check-extras
    resource: tools/scripts/check_extras.py
    title: "Optional import and extras parity checker"
tags:
  - sybase
  - python
  - adapter
---

# Implement SybaseCore, _SybaseDriverBase, and core unit tests

## Objective & Scope Boundary

Load the native module, build native clients from `SybaseConfig`, and create `_SybaseDriverBase` in `_base.py` so `t39` and `t40` inherit shared non-I/O members without write conflicts. `check_extras.py` stays green because `t03` already declared the `sybase` extra. Enforce R5 module/class ordering (`__all__` sorted per `RUF022`, no `PLC0415` function-scoped imports, no `BLE001`/`S110`/`S112`, Pyright unnecessary rules, complexity limits). [^mssql-py-core] [^shared-adapter-config] [^driver-base-pattern] [^check-extras]

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/_config.py::normalize_tls_profile`
- `src/py/vertebra/db/adapters/mssql/core.py:25-120`
- `src/py/vertebra/db/adapters/mssql/_base.py::_MSSQLDriverBase`
- `src/py/vertebra/_sybase.pyi`

## Contracts & Edge Cases

- `SybaseCore.require_native_module()` calls `ensure_module("vertebra._sybase", package="vertebra-core[sybase]", install_package="vertebra-core[sybase]", extra="sybase")`.
- `SybaseCore.normalize_tls_profile(value)` is a one-line static method calling `vertebra.db.adapters._config::normalize_tls_profile(value)` (accepting `"compatible"` and `"strict"`); `normalize_password_encryption(value)` accepts `"auto"`, `"required"`, or `"disabled"`; others raise `ImproperConfigurationError`.
- `create_sync_rust_client(config) -> SyncSybaseClient` and `create_async_rust_client(config) -> AsyncSybaseClient` pass every single-session `SybaseConfig` field as a keyword (no unused `pool_size`/`max_overflow` kwargs).
- `rewrite_sybase_placeholders(sql) -> tuple[str, int]` delegates to the native module.
- `src/py/vertebra/db/adapters/sybase/_base.py` defines `class _SybaseDriverBase(CommonDriverMixin[SybaseConfig])` with `__slots__ = ()` holding identical non-I/O members shared by `SyncSybaseDriver` and `AsyncSybaseDriver` (`dialect = "sybase"`, `dialect_tag = SYBASE_DIALECT_TAG`, config/broker initialization typed with `SyncBrokerLeaseSource | AsyncBrokerLeaseSource | None = None` rather than `Any`, `closed`, `for_database` config resolution, savepoint identifier validation, and shared non-I/O properties). Keep all I/O and `await`-bearing methods in `_sync.py` and `_async.py`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Missing wheel | `sys.modules["vertebra._sybase"] = None` | `MissingDependencyError` naming `vertebra-core[sybase]` |
| Normalizer | `normalize_password_encryption("bogus")` and `normalize_tls_profile("strict")` | `ImproperConfigurationError` on bogus; `"strict"` accepted |
| Factory keywords | Fake native module | Receives every single-session config field |
| Base class | `_SybaseDriverBase.__slots__` | Empty slots tuple and `CommonDriverMixin` inheritance |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/sybase/core.py src/py/vertebra/db/adapters/sybase/_base.py src/py/tests/unit/db/adapters/sybase/test_core.py
uv run --no-sync pytest src/py/tests/unit/db/adapters/sybase/test_core.py -q --tb=short
uv run --no-sync python tools/scripts/check_extras.py
```

## Acceptance Criteria

- [ ] `ensure_module` uses `extra="sybase"` and `normalize_tls_profile` delegates to `vertebra.db.adapters._config::normalize_tls_profile`.
- [ ] `_base.py` defines `_SybaseDriverBase(CommonDriverMixin[SybaseConfig])` with `__slots__ = ()` and typed broker seam.
- [ ] `src/py/tests/unit/db/adapters/sybase/test_core.py` and `check_extras.py` pass.

[^mssql-py-core]: `src/py/vertebra/db/adapters/mssql/core.py` — Reference ensure_module loader and client factory.
[^shared-adapter-config]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/tasks/t01-shared-tls-and-dialer-builder.md` — Shared `normalize_tls_profile` contract.
[^driver-base-pattern]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/tasks/t05-mssql-driver-base-and-typed-client.md` — Shared `_<Engine>DriverBase(CommonDriverMixin)` pattern.
[^check-extras]: `tools/scripts/check_extras.py` — Optional import and extras parity checker.
