---
type: Task
id: "t22"
chapter_id: ch07-ts-sdk-core
title: "Limit projected A2UI trees"
description: "Limit projected A2UI trees through the TypeScript client API."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: ["t21"]
read_set: ["src/ts/vertebra-client/src/agent/a2ui/render.ts:27-89","src/ts/vertebra-client/src/agent/a2ui/render.ts:122-188","src/ts/vertebra-client/src/agent/a2ui/types.ts:20-28","src/ts/vertebra-client/tests/agent/a2ui.test.ts:138-158"]
files: ["src/ts/vertebra-client/src/agent/a2ui/render.ts","src/ts/vertebra-client/src/agent/a2ui/types.ts"]
tests: ["src/ts/vertebra-client/tests/agent/a2ui.test.ts"]
estimated_loc: 128
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 08cea3cd
sources:
  - id: seam
    resource: "repo:src/ts/vertebra-client/src/agent/a2ui/render.ts::projectA2UISurface"
    title: "projectA2UISurface"
tags: [typescript, client]
---
# Limit projected A2UI trees

## Objective & Scope Boundary

Limit projected A2UI trees. Limit edits to the listed modules and their public regression suite.[^seam]

## Bounded Read Manifest

- `src/ts/vertebra-client/src/agent/a2ui/render.ts:27-89`
- `src/ts/vertebra-client/src/agent/a2ui/render.ts:122-188`
- `src/ts/vertebra-client/src/agent/a2ui/types.ts:20-28`
- `src/ts/vertebra-client/tests/agent/a2ui.test.ts:138-158`

## Contracts & Edge Cases

Track a per-projection budget of 4096 node visits and 64 levels including root. Charge repeated references independently. Preserve cycle handling and return null for over-budget projection with empty HTML. Exclude @metadata, @accessibility and @checks from ordinary props without losing source metadata. Never execute embedded expressions.

## Test Matrix

Render a cycle, diamond within the limit and branching graph exceeding it. Check depth boundary, escaped text and absence of structural props.

## Verification

```sh
cd src/ts/vertebra-client
bun run test tests/agent/a2ui.test.ts
bunx biome check src/agent/a2ui/render.ts src/agent/a2ui/types.ts tests/agent/a2ui.test.ts
bun run typecheck
```

## Acceptance Criteria

- [x] Render a cycle, diamond within the limit and branching graph exceeding it. Check depth boundary, escaped text and absence of structural props.
- [x] The focused suite and both TypeScript projects pass without skipped regression cases.
