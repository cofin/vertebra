---
type: Task
id: "ch04-sybase:t38"
chapter_id: ch04-sybase
title: "Implement SybaseCore and its unit tests"
description: "Create core.py with the ensure_module loader, option normalizers, native client factories, and placeholder rewrite delegation, plus unit tests."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t32"
  - "ch04-sybase:t37"
read_set:
  - "src/py/vertebra/db/adapters/mssql/core.py:25-120"
  - "src/py/vertebra/_sybase.pyi"
files:
  - src/py/vertebra/db/adapters/sybase/core.py
tests:
  - src/py/tests/unit/db/test_sybase_core.py
estimated_loc: 170
plan_revision: 3
plan_commit: ca4b96e4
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
updated_at: "2026-12-05T22:30:00Z"
commit: null
sources:
  - id: mssql-py-core
    resource: src/py/vertebra/db/adapters/mssql/core.py
    title: "Reference ensure_module loader and client factory"
  - id: check-extras
    resource: tools/scripts/check_extras.py
    title: "Optional import and extras parity checker"
tags:
  - sybase
  - python
  - adapter
---

# Implement SybaseCore and its unit tests

## Objective & Scope Boundary

Load the native module and build native clients from `SybaseConfig`. `check_extras.py` stays green because `t03` already declared the `sybase` extra. [^mssql-py-core] [^check-extras]

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/mssql/core.py:25-120`
- `src/py/vertebra/_sybase.pyi`

## Contracts & Edge Cases

- `SybaseCore.require_native_module()` calls `ensure_module("vertebra._sybase", package="vertebra-core[sybase]", install_package="vertebra-core[sybase]", extra="sybase")`.
- `normalize_tls_profile(value)` accepts `"compatible"` or `"strict"`; `normalize_password_encryption(value)` accepts `"auto"`, `"required"`, or `"disabled"`; others raise `ImproperConfigurationError`.
- `create_sync_rust_client(config) -> SyncSybaseClient` and `create_async_rust_client(config) -> AsyncSybaseClient` pass every config field as a keyword.
- `rewrite_sybase_placeholders(sql) -> tuple[str, int]` delegates to the native module.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Missing wheel | `sys.modules["vertebra._sybase"] = None` | `MissingDependencyError` naming `vertebra-core[sybase]` |
| Normalizer | `normalize_password_encryption("bogus")` | `ImproperConfigurationError` |
| Factory keywords | Fake native module | Receives every config field |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/sybase/core.py src/py/tests/unit/db/test_sybase_core.py
uv run --no-sync pytest src/py/tests/unit/db/test_sybase_core.py -q --tb=short
uv run --no-sync python tools/scripts/check_extras.py
```

## Acceptance Criteria

- [ ] `ensure_module` uses `extra="sybase"`.
- [ ] `test_sybase_core.py` and `check_extras.py` pass.

[^mssql-py-core]: `src/py/vertebra/db/adapters/mssql/core.py` — Reference ensure_module loader and client factory.
[^check-extras]: `tools/scripts/check_extras.py` — Optional import and extras parity checker.
