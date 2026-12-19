---
type: Task
id: "t18"
chapter_id: ch02-drivers-and-runtime
title: "Verify PostgreSQL trust against final targets"
description: "Verify PostgreSQL trust against final targets."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set: ["src/py/vertebra/db/adapters/postgres/options.py::_resolve_tls_options","src/py/tests/unit/db/adapters/postgres/test_config_cloud_auth.py:1-35"]
files:
  - "src/py/vertebra/db/dbapi/_sync.py"
tests: ["src/py/tests/unit/db/adapters/postgres/test_config_cloud_auth.py"]
estimated_loc: 65
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: bcca37b7
sources:
  - id: postgres-trust
    resource: "repo:src/py/vertebra/db/adapters/postgres/options.py::_resolve_tls_options"
    title: "Verify PostgreSQL trust against final targets"
tags: [compatibility]
---
# Verify PostgreSQL trust against final targets

## Objective & Scope Boundary

Verify PostgreSQL trust against final targets.[^postgres-trust] Preserve unrelated driver defaults.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/postgres/options.py::_resolve_tls_options`
- `src/py/tests/unit/db/adapters/postgres/test_config_cloud_auth.py:1-35`

## Contracts & Edge Cases

Retain resolution in _resolve_tls_options after target selection. Do not store the derived bundle on PostgreSQLConfig. Preserve explicit, DSN, config and environment precedence before the remote AWS fallback. Change the resolver only if a final-target case fails.

`postgres/options.py` already resolves AWS RDS CA lazily; unify PEP 249 DB-API `ca_pem`/`ssl_ca` (`str | bytes`) across engines in `db/dbapi/_sync.py` and add `aclose()` parity across async DB drivers.

## Test Matrix

Assert remote to loopback and reverse replacements drop and restore the derived bytes. Verify sockets, mixed remote targets, explicit PEM, PGSSLROOTCERT and a non-AWS provider retain existing policy.

## Verification

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/db/adapters/postgres/test_config_cloud_auth.py
uv run --no-sync ruff check src/py/vertebra/db/adapters/postgres/options.py src/py/tests/unit/db/adapters/postgres/test_config_cloud_auth.py
```

## Acceptance Criteria

- [x] Assert remote to loopback and reverse replacements drop and restore the derived bytes.
- [x] Run the listed checks and identify any skipped live cases.
