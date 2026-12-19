---
type: Task
id: "t01"
chapter_id: ch09-limitation-records-and-release
title: "Verify driver and broker limits"
description: "Corrected behavior is no longer listed as a defect and untested support remains unclaimed."
worksheet_format: compact
status: stable
state: pending
priority: high
verification_strategy: documentation_validation
depends_on: []
read_set: ["src/py/vertebra/extensions/broker/dbrpc.py::DBRPCRequest",".agents/bundles/knowledge/domains/data/database-driver-limitations.md:231-261",".agents/bundles/knowledge/domains/data/rust-driver-crate-limitations.md:365-401",".agents/bundles/knowledge/domains/data/shm-broker-limitations.md:78-110"]
files: [".agents/bundles/knowledge/domains/data/database-driver-limitations.md",".agents/bundles/knowledge/domains/data/rust-driver-crate-limitations.md",".agents/bundles/knowledge/domains/data/shm-broker-limitations.md"]
tests: []
estimated_loc: 101
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: seam0
    resource: "repo:src/py/vertebra/extensions/broker/dbrpc.py::DBRPCRequest"
    title: "DBRPCRequest"
tags: [typescript, adapters]
---
# Verify driver and broker limits

## Objective & Scope Boundary

Verify driver and broker limits. Keep changes within the declared paths for the combined release.[^seam0]

## Bounded Read Manifest

- `src/py/vertebra/extensions/broker/dbrpc.py::DBRPCRequest`
- `.agents/bundles/knowledge/domains/data/database-driver-limitations.md:231-261`
- `.agents/bundles/knowledge/domains/data/rust-driver-crate-limitations.md:365-401`
- `.agents/bundles/knowledge/domains/data/shm-broker-limitations.md:78-110`

## Contracts & Edge Cases

Check conversion fidelity, workspace TLS, catalog reuse, savepoints, result draining and recovery. Check each remaining limitation against its cited implementation and corresponding chapter acceptance result. Update only disproved statements and evidence. Preserve source IDs and portable repo resources. Keep skipped live checks explicit. Leave accurate records untouched.

## Test Matrix

Compare one passing behavior and one residual constraint per domain. Confirm every changed claim has a resolving source and passing test.

## Verification

Run from the repository root.

```sh
flow okf validate --strict --json
```

## Acceptance Criteria

- [ ] Corrected behavior is no longer listed as a defect and untested support remains unclaimed.
