---
type: Task
id: "t22"
chapter_id: ch07-ts-framework-adapters
title: "Record the upgrade and verify release readiness"
description: "Notes specify upgrade and rollback order and all combined checks pass."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: documentation_validation
depends_on: ["t14","t15","t16","t17","t18","t19","t20","t21"]
read_set: ["src/rs/vertebra-core/src/dbrpc/mod.rs::DbRpcOp","docs/changelog/index.md:1-8",".agents/bundles/knowledge/domains/unreviewed-limitations.md:33-45",".agents/bundles/knowledge/domains/data/shm-broker-limitations.md:78-110",".agents/bundles/knowledge/domains/frontend/typescript-client-limitations.md:255-266"]
files: ["docs/changelog/index.md"]
tests: []
estimated_loc: 65
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: seam0
    resource: "repo:src/rs/vertebra-core/src/dbrpc/mod.rs::DbRpcOp"
    title: "DbRpcOp"
tags: [typescript, adapters]
---
# Record the upgrade and verify release readiness

## Objective & Scope Boundary

Record the upgrade and verify release readiness. Keep changes within the declared paths for the combined release.[^seam0]

## Bounded Read Manifest

- `src/rs/vertebra-core/src/dbrpc/mod.rs::DbRpcOp`
- `docs/changelog/index.md:1-8`
- `.agents/bundles/knowledge/domains/unreviewed-limitations.md:33-45`
- `.agents/bundles/knowledge/domains/data/shm-broker-limitations.md:78-110`
- `.agents/bundles/knowledge/domains/frontend/typescript-client-limitations.md:255-266`

## Contracts & Edge Cases

Under Unreleased summarize tested public changes across all chapters. Include queryCache removal, scoped factory migration, transfer opt-in, realtime cleanup, protocol and driver changes. Mark DBRPC v2 breaking. Drain requests, stop workers and broker, replace broker and all eight capsules together, restart and verify. On failure drain again and restore the complete prior set. No mixed deployment or v1 fallback. Check the domain inventory for omissions. Block publication on unresolved failures.

## Test Matrix

Run combined checks on one revision in an isolated environment. Compare exports, first hydrated reads, incompatible broker rejection and retained limits to chapter results. Report skipped live coverage separately.

## Verification

Run from the repository root.

```sh
(cd src/ts/vertebra-client && bun run typecheck && bun run build) && make dev && make lint-all && make test && make docs && bb okf validate --strict --json && bb validate --okf --workspace . --json
```

## Acceptance Criteria

- [ ] Notes specify upgrade and rollback order and all combined checks pass.
