---
type: Task
id: "t20"
chapter_id: ch07-ts-framework-adapters
title: "Verify storage and client delivery limits"
description: "Corrected behavior is no longer listed as a defect and untested support remains unclaimed."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: documentation_validation
depends_on: ["t10","t11","t12","t13"]
read_set: ["src/py/vertebra/storage/_common.py::_normalize_key",".agents/bundles/knowledge/domains/storage/object-storage-limitations.md:76-109",".agents/bundles/knowledge/domains/data/valkey-limitations.md:49-77",".agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md:92-127"]
files: [".agents/bundles/knowledge/domains/storage/object-storage-limitations.md",".agents/bundles/knowledge/domains/data/valkey-limitations.md",".agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md"]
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
    resource: "repo:src/py/vertebra/storage/_common.py::_normalize_key"
    title: "_normalize_key"
tags: [typescript, adapters]
---
# Verify storage and client delivery limits

## Objective & Scope Boundary

Verify storage and client delivery limits. Keep changes within the declared paths for the combined release.[^seam0]

## Bounded Read Manifest

- `src/py/vertebra/storage/_common.py::_normalize_key`
- `.agents/bundles/knowledge/domains/storage/object-storage-limitations.md:76-109`
- `.agents/bundles/knowledge/domains/data/valkey-limitations.md:49-77`
- `.agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md:92-127`

## Contracts & Edge Cases

Check normalized keys, Valkey behavior, bundled exports and WASM ownership. Keep runtime requirements. Check each remaining limitation against its cited implementation and corresponding chapter acceptance result. Update only disproved statements and evidence. Preserve source IDs and portable repo resources. Keep skipped live checks explicit. Leave accurate records untouched.

## Test Matrix

Compare one passing behavior and one residual constraint per domain. Confirm every changed claim has a resolving source and passing test.

## Verification

Run from the repository root.

```sh
bb okf validate --strict --json
```

## Acceptance Criteria

- [ ] Corrected behavior is no longer listed as a defect and untested support remains unclaimed.
