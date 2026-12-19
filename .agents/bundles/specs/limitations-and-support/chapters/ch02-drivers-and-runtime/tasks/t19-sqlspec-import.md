---
type: Task
id: "t19"
chapter_id: ch02-drivers-and-runtime
title: "Check native SQLSpec isolation before first import"
description: "Check native SQLSpec isolation before first import."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set: ["src/py/vertebra/extensions/sqlspec/native.py::SQLSpecPlugin","src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py:1505-1555","src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py:1-35"]
files: ["src/py/vertebra/extensions/sqlspec/native.py"]
tests: ["src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py"]
estimated_loc: 100
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: sqlspec-import
    resource: "repo:src/py/vertebra/extensions/sqlspec/native.py::SQLSpecPlugin"
    title: "Check native SQLSpec isolation before first import"
tags: [compatibility]
---
# Check native SQLSpec isolation before first import

## Objective & Scope Boundary

Check native SQLSpec isolation before first import.[^sqlspec-import] Preserve unrelated driver defaults.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/native.py::SQLSpecPlugin`
- `src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py:1505-1555`
- `src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py:1-35`

## Contracts & Edge Cases

Start a fresh subprocess with sys.executable and a 30 second timeout. Install a meta-path finder before importing Vertebra or SQLSpec. Record and reject litestar and sqlspec.extensions.litestar including descendants. Import the native class and default factory and construct each with SQLiteSyncConfig. Move offending optional imports into the framework branch. Retain request, CLI and shutdown tests.

## Test Matrix

Require subprocess success and zero attempts even when ImportError is caught. Prove the finder detects a deliberate blocked import in a separate control. Include captured stderr on unexpected failure.

## Verification

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/native.py src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py
```

## Acceptance Criteria

- [ ] Require subprocess success and zero attempts even when ImportError is caught.
- [ ] Run the listed checks and identify any skipped live cases.
