---
type: Task
id: "t16"
chapter_id: ch07-ts-framework-adapters
title: "Verify extension limits"
description: "Corrected behavior is no longer listed as a defect and untested support remains unclaimed."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: documentation_validation
depends_on: ["t10","t11","t12","t13"]
read_set: ["src/py/vertebra/extensions/sqlalchemy/alembic/impl.py::BigQueryAlembicImpl",".agents/bundles/knowledge/domains/extensions/alchemy-limitations.md:79-107",".agents/bundles/knowledge/domains/extensions/sqlalchemy-limitations.md:92-122",".agents/bundles/knowledge/domains/extensions/sqlspec-limitations.md:179-211"]
files: [".agents/bundles/knowledge/domains/extensions/alchemy-limitations.md",".agents/bundles/knowledge/domains/extensions/sqlalchemy-limitations.md",".agents/bundles/knowledge/domains/extensions/sqlspec-limitations.md"]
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
    resource: "repo:src/py/vertebra/extensions/sqlalchemy/alembic/impl.py::BigQueryAlembicImpl"
    title: "BigQueryAlembicImpl"
tags: [typescript, adapters]
---
# Verify extension limits

## Objective & Scope Boundary

Verify extension limits. Keep changes within the declared paths for the combined release.[^seam0]

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlalchemy/alembic/impl.py::BigQueryAlembicImpl`
- `.agents/bundles/knowledge/domains/extensions/alchemy-limitations.md:79-107`
- `.agents/bundles/knowledge/domains/extensions/sqlalchemy-limitations.md:92-122`
- `.agents/bundles/knowledge/domains/extensions/sqlspec-limitations.md:179-211`

## Contracts & Edge Cases

Check self-contained registration, native adapter import isolation and Spangres transaction limits. Check each remaining limitation against its cited implementation and corresponding chapter acceptance result. Update only disproved statements and evidence. Preserve source IDs and portable repo resources. Keep skipped live checks explicit. Leave accurate records untouched.

## Test Matrix

Compare one passing behavior and one residual constraint per domain. Confirm every changed claim has a resolving source and passing test.

## Verification

Run from the repository root.

```sh
bb okf validate --strict --json
```

## Acceptance Criteria

- [ ] Corrected behavior is no longer listed as a defect and untested support remains unclaimed.
