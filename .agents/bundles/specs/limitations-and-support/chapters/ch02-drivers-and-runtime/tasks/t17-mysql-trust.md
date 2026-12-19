---
type: Task
id: "t17"
chapter_id: ch02-drivers-and-runtime
title: "Resolve MySQL trust after host selection"
description: "Resolve MySQL trust after host selection."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set: ["src/py/vertebra/db/adapters/mysql/config.py::MySQLConfig","src/py/vertebra/db/adapters/mysql/core.py::MySQLCore","src/py/tests/unit/db/adapters/mysql/test_config.py:1-35"]
files: ["src/py/vertebra/db/adapters/mysql/config.py","src/py/vertebra/db/adapters/mysql/core.py"]
tests: ["src/py/tests/unit/db/adapters/mysql/test_config.py"]
estimated_loc: 125
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: bcca37b7
sources:
  - id: mysql-trust
    resource: "repo:src/py/vertebra/db/adapters/mysql/config.py::MySQLConfig"
    title: "Resolve MySQL trust after host selection"
tags: [compatibility]
---
# Resolve MySQL trust after host selection

## Objective & Scope Boundary

Resolve MySQL trust after host selection.[^mysql-trust] Preserve unrelated driver defaults.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/mysql/config.py::MySQLConfig`
- `src/py/vertebra/db/adapters/mysql/core.py::MySQLCore`
- `src/py/tests/unit/db/adapters/mysql/test_config.py:1-35`

## Contracts & Edge Cases

Remove implicit ssl_ca mutation from _validate_auth. Add MySQLConfig.effective_ssl_ca as a read-only str | None property. Preserve explicit and DSN CA precedence. Supply the AWS bundle only for a remote AWSRDSIAMTokenProvider target with neither source. Use the property in build_connect_kwargs and pin it alongside canonical_ssl_mode before detaching the provider in build_mysql_client_kwargs. Keep remote TLS rejection unchanged.

## Test Matrix

Replace remote with loopback and back and assert final kwargs rather than stored defaults. Cover sockets, Cloud SQL, explicit CA equal to bundle contents, DSN CA, Azure and pre-resolved tokens. Update stored-default assertions.

## Verification

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/db/adapters/mysql/test_config.py
uv run --no-sync ruff check src/py/vertebra/db/adapters/mysql/config.py src/py/vertebra/db/adapters/mysql/core.py src/py/tests/unit/db/adapters/mysql/test_config.py
```

## Acceptance Criteria

- [x] Replace remote with loopback and back and assert final kwargs rather than stored defaults.
- [x] Run the listed checks and identify any skipped live cases.
