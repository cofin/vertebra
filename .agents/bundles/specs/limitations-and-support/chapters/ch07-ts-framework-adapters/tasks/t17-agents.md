---
type: Task
id: "t17"
chapter_id: ch07-ts-framework-adapters
title: "Verify agent limits"
description: "Corrected behavior is no longer listed as a defect and untested support remains unclaimed."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: documentation_validation
depends_on: ["t10","t11","t12","t13"]
read_set: ["src/py/vertebra/agent/providers/_http.py::ProviderTransport",".agents/bundles/knowledge/domains/agent/providers-ui-and-workflow-limitations.md:153-183",".agents/bundles/knowledge/domains/agent/mcp-limitations.md:97-127",".agents/bundles/knowledge/domains/agent/embeddings-limitations.md:64-81"]
files: [".agents/bundles/knowledge/domains/agent/providers-ui-and-workflow-limitations.md",".agents/bundles/knowledge/domains/agent/mcp-limitations.md",".agents/bundles/knowledge/domains/agent/embeddings-limitations.md"]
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
    resource: "repo:src/py/vertebra/agent/providers/_http.py::ProviderTransport"
    title: "ProviderTransport"
tags: [typescript, adapters]
---
# Verify agent limits

## Objective & Scope Boundary

Verify agent limits. Keep changes within the declared paths for the combined release.[^seam0]

## Bounded Read Manifest

- `src/py/vertebra/agent/providers/_http.py::ProviderTransport`
- `.agents/bundles/knowledge/domains/agent/providers-ui-and-workflow-limitations.md:153-183`
- `.agents/bundles/knowledge/domains/agent/mcp-limitations.md:97-127`
- `.agents/bundles/knowledge/domains/agent/embeddings-limitations.md:64-81`

## Contracts & Edge Cases

Check usage, tool IDs, session ownership, A2UI URI acceptance and checkpoint expiry. Retain optional dependency boundaries. Check each remaining limitation against its cited implementation and corresponding chapter acceptance result. Update only disproved statements and evidence. Preserve source IDs and portable repo resources. Keep skipped live checks explicit. Leave accurate records untouched.

## Test Matrix

Compare one passing behavior and one residual constraint per domain. Confirm every changed claim has a resolving source and passing test.

## Verification

Run from the repository root.

```sh
bb okf validate --strict --json
```

## Acceptance Criteria

- [ ] Corrected behavior is no longer listed as a defect and untested support remains unclaimed.
