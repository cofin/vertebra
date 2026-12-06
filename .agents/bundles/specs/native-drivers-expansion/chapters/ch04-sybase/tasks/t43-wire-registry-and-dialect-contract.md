---
type: Task
id: "ch04-sybase:t43"
chapter_id: ch04-sybase
title: "Wire SybaseConfig into registry.py and the dialect tag contract test"
description: "Register SybaseConfig and its driver aliases in registry.py for sybase and sybases URL dispatch and extend the dialect tag contract test to 16 tags."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t41"
read_set:
  - "src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES"
  - "src/py/vertebra/db/registry.py::provide_driver"
  - "src/py/tests/unit/db/driver/test_contracts.py"
  - "src/py/tests/unit/db/test_registry.py"
files:
  - src/py/vertebra/db/registry.py
tests:
  - src/py/tests/unit/db/driver/test_contracts.py
  - src/py/tests/unit/db/test_registry.py
estimated_loc: 35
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
  - id: registry
    resource: src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES
    title: "Registered configuration tuple for URL scheme dispatch"
  - id: driver-common
    resource: src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig
    title: "Dialect tags and base database configuration"
tags:
  - sybase
  - wiring
  - registry
---

# Wire SybaseConfig into registry.py and the dialect tag contract test

## Objective & Scope Boundary

Make `DatabaseRegistry` dispatch `sybase://` and `sybases://`. `SYBASE_DIALECT_TAG` already exists from `t37`. [^registry] [^driver-common]

## Bounded Read Manifest

- `src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES`
- `src/py/vertebra/db/registry.py::provide_driver`
- `src/py/tests/unit/db/driver/test_contracts.py`
- `src/py/tests/unit/db/test_registry.py`

## Contracts & Edge Cases

- `registry.py`: import `SybaseConfig`; under `TYPE_CHECKING` import both drivers; add them to `AnyDatabaseConfig`, `AnyDatabaseDriver`, `AnySyncDatabaseDriver`, and `REGISTERED_CONFIG_TYPES`; add `@overload` entries where `provide_driver` declares per-config overloads.
- `src/py/tests/unit/db/driver/test_contracts.py`: append `SYBASE_DIALECT_TAG` and assert `len(tags) == 16` and `set(tags) == set(range(1, 17))`.
- `src/py/tests/unit/db/test_registry.py`: assert `sybase://` and `sybases://` scheme dispatch to `SybaseConfig` with distinct TLS defaults.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Tag set | All dialect tags | `1` through `16`, distinct |
| Dispatch | `DatabaseRegistry.parse_url("sybase://sa:pw@h/db")` | `SybaseConfig`, `tls_mode="disable"` |
| Secure dispatch | `sybases://sa:pw@h/db` | `SybaseConfig`, `tls_mode="verify-full"` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/adapters/sybase/ src/py/tests/unit/db/driver/test_contracts.py src/py/tests/unit/db/test_registry.py -q --tb=short
uv run --no-sync python -c "from vertebra.db.registry import SCHEME_REGISTRY; from vertebra.db.adapters.sybase import SybaseConfig; assert SCHEME_REGISTRY['sybase'] is SybaseConfig and SCHEME_REGISTRY['sybases'] is SybaseConfig"
uv run --no-sync mypy src/py/vertebra/db/adapters/sybase src/py/vertebra/db/registry.py
```

## Acceptance Criteria

- [ ] `SCHEME_REGISTRY` maps `sybase` and `sybases` to `SybaseConfig`.
- [ ] The dialect contract test and all Sybase unit tests pass; Mypy is clean on touched files.

[^registry]: `src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES` — Registered configuration tuple for URL scheme dispatch.
[^driver-common]: `src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig` — Dialect tags and base database configuration.
