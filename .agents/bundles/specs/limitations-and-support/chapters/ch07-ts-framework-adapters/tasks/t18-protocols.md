---
type: Task
id: "t18"
chapter_id: ch07-ts-framework-adapters
title: "Verify protocol limits"
description: "Corrected behavior is no longer listed as a defect and untested support remains unclaimed."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: documentation_validation
depends_on: ["t10","t11","t12","t13"]
read_set: ["src/py/vertebra/extensions/grpc/registry.py::GrpcServiceRegistry",".agents/bundles/knowledge/domains/extensions/codegen-grpc-apex-broker-limitations.md:134-168",".agents/bundles/knowledge/domains/framework/framework-extension-limitations.md:81-115",".agents/bundles/knowledge/domains/framework/plugin-limitations.md:111-147"]
files: [".agents/bundles/knowledge/domains/extensions/codegen-grpc-apex-broker-limitations.md",".agents/bundles/knowledge/domains/framework/framework-extension-limitations.md",".agents/bundles/knowledge/domains/framework/plugin-limitations.md"]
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
    resource: "repo:src/py/vertebra/extensions/grpc/registry.py::GrpcServiceRegistry"
    title: "GrpcServiceRegistry"
tags: [typescript, adapters]
---
# Verify protocol limits

## Objective & Scope Boundary

Verify protocol limits. Keep changes within the declared paths for the combined release.[^seam0]

## Bounded Read Manifest

- `src/py/vertebra/extensions/grpc/registry.py::GrpcServiceRegistry`
- `.agents/bundles/knowledge/domains/extensions/codegen-grpc-apex-broker-limitations.md:134-168`
- `.agents/bundles/knowledge/domains/framework/framework-extension-limitations.md:81-115`
- `.agents/bundles/knowledge/domains/framework/plugin-limitations.md:111-147`

## Contracts & Edge Cases

Check procedure activation, generation options, web and native trailers, APEX mutations and broker compatibility. Check each remaining limitation against its cited implementation and corresponding chapter acceptance result. Update only disproved statements and evidence. Preserve source IDs and portable repo resources. Keep skipped live checks explicit. Leave accurate records untouched.

## Test Matrix

Compare one passing behavior and one residual constraint per domain. Confirm every changed claim has a resolving source and passing test.

## Verification

Run from the repository root.

```sh
bb okf validate --strict --json
```

## Acceptance Criteria

- [ ] Corrected behavior is no longer listed as a defect and untested support remains unclaimed.
