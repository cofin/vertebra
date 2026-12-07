---
type: Task
id: "ch12-tooling-enforcement:t06"
chapter_id: ch12-tooling-enforcement
title: "Split catch-all adapter tests and flatten tests/unit"
description: "Pure move of react_vue_svelte and angular_htmx_vite tests into one file per adapter and move tests/unit files into tests/ so one directory mirrors src/."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on:
  - "ch12-tooling-enforcement:t03"
read_set:
  - "src/ts/vertebra-client/tests/unit/react_vue_svelte.test.ts"
  - "src/ts/vertebra-client/tests/unit/angular_htmx_vite.test.ts"
files:
  - "src/ts/vertebra-client/tests/unit/react_vue_svelte.test.ts"
  - "src/ts/vertebra-client/tests/unit/angular_htmx_vite.test.ts"
  - "src/ts/vertebra-client/tests/unit/client.test.ts"
  - "src/ts/vertebra-client/tests/unit/store.test.ts"
  - "src/ts/vertebra-client/tests/react.test.tsx"
  - "src/ts/vertebra-client/tests/vue.test.ts"
  - "src/ts/vertebra-client/tests/svelte.test.ts"
  - "src/ts/vertebra-client/tests/angular.test.ts"
  - "src/ts/vertebra-client/tests/htmx.test.ts"
  - "src/ts/vertebra-client/tests/vite.test.ts"
  - "src/ts/vertebra-client/tests/client.test.ts"
  - "src/ts/vertebra-client/tests/store.test.ts"
tests:
  - "src/ts/vertebra-client/tests/react.test.tsx"
  - "src/ts/vertebra-client/tests/vue.test.ts"
  - "src/ts/vertebra-client/tests/svelte.test.ts"
  - "src/ts/vertebra-client/tests/angular.test.ts"
  - "src/ts/vertebra-client/tests/htmx.test.ts"
  - "src/ts/vertebra-client/tests/vite.test.ts"
estimated_loc: 1100
plan_revision: 2
plan_commit: a75234db
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T11:30:14Z"
last_verified_commit: d35f3124
last_reviewed_commit: null
verification_evidence: "tests/unit removed; 50->50 adapter/client/store vitest passed; polyglot-test-matrix.md synced"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T11:30:14Z"
commit: d35f3124
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md
    title: "Scout audit: TypeScript Client, Tools, and Lint Enforcement"
tags:
  - typescript
  - tests
  - layout
---

# Split catch-all adapter tests and flatten tests/unit

## Objective & Scope Boundary

Two catch-all files test six adapters, and tests are split between `tests/` and `tests/unit/` with no rule [^scout]. This pure move puts one test file per source module directly under `tests/`.

## Bounded Read Manifest

- `tests/unit/react_vue_svelte.test.ts` and `tests/unit/angular_htmx_vite.test.ts` describe blocks [^scout]
- `tests/unit/client.test.ts`, `tests/unit/store.test.ts`

## Contracts & Edge Cases

- Rule: `src/<name>/index.ts` or `src/<name>.ts` is tested by `tests/<name>.test.ts`; `src/agent/<x>.ts` by `tests/agent/<x>.test.ts`.
- Shared fixtures used by two or more new files move to `tests/helpers.ts`.
- Use `.test.tsx` only where JSX is present.
- Delete `tests/unit/` when empty. No assertion edits.
- If `t02` or `t03` references `tests/unit/client.test.ts` in a later command, use `tests/client.test.ts`.

## Test Matrix

| Case | Input | Expected |
| --- | --- | --- |
| Test count | `bunx vitest run` before and after | Same count, all pass |
| Directory rule | `ls tests/unit` | Directory absent |

## Verification

```bash
cd src/ts/vertebra-client && bunx biome check . && bun run typecheck && bunx vitest run
```

## Acceptance Criteria

- Each adapter has its own test file under `tests/`.
- `tests/unit/` no longer exists and the total test count is unchanged.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md` — Scout audit: TypeScript Client, Tools, and Lint Enforcement.
