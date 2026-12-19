---
type: Task
id: "t15"
chapter_id: ch07-ts-framework-adapters
title: "Verify engine-specific limits"
description: "Corrected behavior is no longer listed as a defect and untested support remains unclaimed."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: documentation_validation
depends_on: ["t10","t11","t12","t13"]
read_set: ["src/py/vertebra/db/adapters/postgres/config.py::PostgreSQLConfig",".agents/bundles/knowledge/domains/data/postgres-limitations.md:91-124",".agents/bundles/knowledge/domains/data/sqlite-limitations.md:77-99",".agents/bundles/knowledge/domains/data/redis-limitations.md:43-67"]
files: [".agents/bundles/knowledge/domains/data/postgres-limitations.md",".agents/bundles/knowledge/domains/data/sqlite-limitations.md",".agents/bundles/knowledge/domains/data/redis-limitations.md"]
tests: []
estimated_loc: 48
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: seam0
    resource: "repo:src/py/vertebra/db/adapters/postgres/config.py::PostgreSQLConfig"
    title: "PostgreSQLConfig"
tags: [typescript, adapters]
---
# Verify engine-specific limits

## Objective & Scope Boundary

Verify engine-specific limits. Keep changes within the declared paths for the combined release.[^seam0]

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/postgres/config.py::PostgreSQLConfig`
- `.agents/bundles/knowledge/domains/data/postgres-limitations.md:91-124`
- `.agents/bundles/knowledge/domains/data/sqlite-limitations.md:77-99`
- `.agents/bundles/knowledge/domains/data/redis-limitations.md:43-67`

## Contracts & Edge Cases

Separate classifier coverage from vendor execution. Check transactions and replica routing without changing concurrency guarantees. Check each remaining limitation against its cited implementation and corresponding chapter acceptance result. Update only disproved statements and evidence. Preserve source IDs and portable repo resources. Keep skipped live checks explicit. Leave accurate records untouched.

## Test Matrix

Compare one passing behavior and one residual constraint per domain. Confirm every changed claim has a resolving source and passing test.

## Verification

Run from the repository root.

```sh
bb okf validate --strict --json
```

## Acceptance Criteria

- [ ] Corrected behavior is no longer listed as a defect and untested support remains unclaimed.
