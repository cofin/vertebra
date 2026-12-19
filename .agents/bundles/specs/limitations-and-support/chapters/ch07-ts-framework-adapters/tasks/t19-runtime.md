---
type: Task
id: "t19"
chapter_id: ch07-ts-framework-adapters
title: "Verify runtime limits"
description: "Corrected behavior is no longer listed as a defect and untested support remains unclaimed."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: documentation_validation
depends_on: ["t10","t11","t12","t13"]
read_set: ["src/rs/vertebra-py/src/transport/submit.rs::submit_batch_raw",".agents/bundles/knowledge/domains/server/server-runtime-limitations.md:164-201",".agents/bundles/knowledge/domains/server/dispatch-and-runtime-logging-limitations.md:66-105",".agents/bundles/knowledge/domains/telemetry/logging-limitations.md:56-90"]
files: [".agents/bundles/knowledge/domains/server/server-runtime-limitations.md",".agents/bundles/knowledge/domains/server/dispatch-and-runtime-logging-limitations.md",".agents/bundles/knowledge/domains/telemetry/logging-limitations.md"]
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
    resource: "repo:src/rs/vertebra-py/src/transport/submit.rs::submit_batch_raw"
    title: "submit_batch_raw"
tags: [typescript, adapters]
---
# Verify runtime limits

## Objective & Scope Boundary

Verify runtime limits. Keep changes within the declared paths for the combined release.[^seam0]

## Bounded Read Manifest

- `src/rs/vertebra-py/src/transport/submit.rs::submit_batch_raw`
- `.agents/bundles/knowledge/domains/server/server-runtime-limitations.md:164-201`
- `.agents/bundles/knowledge/domains/server/dispatch-and-runtime-logging-limitations.md:66-105`
- `.agents/bundles/knowledge/domains/telemetry/logging-limitations.md:56-90`

## Contracts & Edge Cases

Compare dispatch callback arity, logging, tracing and platform behavior. Preserve topology differences. Check each remaining limitation against its cited implementation and corresponding chapter acceptance result. Update only disproved statements and evidence. Preserve source IDs and portable repo resources. Keep skipped live checks explicit. Leave accurate records untouched.

## Test Matrix

Compare one passing behavior and one residual constraint per domain. Confirm every changed claim has a resolving source and passing test.

## Verification

Run from the repository root.

```sh
bb okf validate --strict --json
```

## Acceptance Criteria

- [ ] Corrected behavior is no longer listed as a defect and untested support remains unclaimed.
