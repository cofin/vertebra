---
type: Task
id: "testing-and-route-codegen:t04"
flow_id: testing-and-route-codegen
title: "Add createRoutes, catch-all path params, and traversal rejection in @vertebra/client/router (#281)"
description: "Harden interpolateRoutePath against ./.. traversal and missing params, add :path catch-all support, add typed ExtractRouteParams and createRoutes({ baseUrl }), export from index.ts, and add tests/router.test.ts."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/ts/vertebra-client/src/router.ts"
  - "src/ts/vertebra-client/src/index.ts"
files:
  - "src/ts/vertebra-client/src/router.ts"
  - "src/ts/vertebra-client/src/index.ts"
tests:
  - "src/ts/vertebra-client/tests/router.test.ts"
estimated_loc: 220
plan_revision: 1
plan_commit: 85e8cb98
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T15:12:00Z"
last_verified_commit: 36fa1fcc
last_reviewed_commit: 36fa1fcc
verification_evidence: "biome + tsc --noEmit + tsconfig.test.json + 207 vitest tests passed"
created_at: "2026-12-07T14:25:00Z"
updated_at: "2026-12-07T15:12:00Z"
commit: null
sources:
  - id: primary
    resource: src/ts/vertebra-client/src/router.ts
    title: "Primary implementation target"
tags:
  - testing
  - codegen
---

# Add createRoutes, catch-all path params, and traversal rejection in @vertebra/client/router (#281)

## Objective & Scope Boundary

Harden interpolateRoutePath against ./.. traversal and missing params, add :path catch-all support, add typed ExtractRouteParams and createRoutes({ baseUrl }), export from index.ts, and add tests/router.test.ts. [^primary].

## Acceptance Criteria

- Behavior implemented cleanly with targeted unit tests and zero lint, typing, or stubtest regressions.

[^primary]: `src/ts/vertebra-client/src/router.ts` — Primary implementation target.
