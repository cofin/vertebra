---
type: Task
id: "ch12-tooling-enforcement:t01"
chapter_id: ch12-tooling-enforcement
title: "Enable strict tsc flags and type-check TypeScript tests"
description: "Add five free tsc flags, add tsconfig.test.json covering tests/, run both from the typecheck script, and fix the eight latent test type errors."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/ts/vertebra-client/tsconfig.json"
  - "src/ts/vertebra-client/package.json"
  - "src/ts/vertebra-client/tests/agent.test.ts"
files:
  - "src/ts/vertebra-client/tsconfig.json"
  - "src/ts/vertebra-client/tsconfig.test.json"
  - "src/ts/vertebra-client/package.json"
  - "src/ts/vertebra-client/tests/agent.test.ts"
tests:
  - "src/ts/vertebra-client/tests/agent.test.ts"
estimated_loc: 40
plan_revision: 2
plan_commit: a75234db
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T11:30:14Z"
last_verified_commit: c6367c56
last_reviewed_commit: null
verification_evidence: "tsc --noEmit + tsconfig.test.json 0 errors; biome check 0 errors; 196/196 vitest passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T11:30:14Z"
commit: c6367c56
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md
    title: "Scout audit: TypeScript Client, Tools, and Lint Enforcement"
  - id: tsconfig
    resource: src/ts/vertebra-client/tsconfig.json
    title: "TypeScript compiler options"
  - id: ts-package
    resource: src/ts/vertebra-client/package.json
    title: "Package scripts and subpath exports"
  - id: ts-agent-test
    resource: src/ts/vertebra-client/tests/agent.test.ts
    title: "Agent client tests"
tags:
  - typescript
  - lint
  - enforcement
---

# Enable strict tsc flags and type-check TypeScript tests

## Objective & Scope Boundary

TypeScript tests are never type-checked today, and five strict compiler flags cost nothing to enable [^scout] [^tsconfig]. This task turns both on. Makefile and CI wiring belongs to `t16` and `t18`.

## Bounded Read Manifest

- `src/ts/vertebra-client/tsconfig.json` (`include: ["src/**/*"]`) [^tsconfig]
- `src/ts/vertebra-client/package.json` `scripts.typecheck` [^ts-package]
- `src/ts/vertebra-client/tests/agent.test.ts` around the errors reported by `tsc -p tsconfig.test.json` (scout cites the test near `McpClient` input handling and the block of assertions after it) [^ts-agent-test]

## Contracts & Edge Cases

- Add to `tsconfig.json` `compilerOptions`: `noUnusedLocals`, `noUnusedParameters`, `noImplicitOverride`, `noFallthroughCasesInSwitch`, `noImplicitReturns`, all `true`. `src/` already passes them.
- New `tsconfig.test.json`: `extends: "./tsconfig.json"`, `compilerOptions: { "noEmit": true, "declaration": false, "declarationMap": false }`, `include: ["src/**/*", "tests/**/*"]`.
- `package.json` `typecheck` becomes `tsc --noEmit && tsc -p tsconfig.test.json`.
- Fix each test error at its source: type the fixture or narrow the value. Do not add `as unknown as`, `any`, or `@ts-expect-error`.
- Class `equivalent`: no runtime or published type change.

## Test Matrix

| Case | Input | Expected |
| --- | --- | --- |
| Source passes strict flags | `bunx tsc --noEmit` | Exit 0 |
| Tests type-check | `bunx tsc -p tsconfig.test.json` | Exit 0 |
| Agent tests still pass | `bunx vitest run tests/agent.test.ts` | All pass |

## Verification

```bash
cd src/ts/vertebra-client && bun run typecheck && bunx vitest run tests/agent.test.ts
```

## Acceptance Criteria

- `bun run typecheck` checks `src/` and `tests/` and exits 0.
- No new casts, `any`, or suppression comments in `tests/agent.test.ts`.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md` — Scout audit: TypeScript Client, Tools, and Lint Enforcement.
[^tsconfig]: `src/ts/vertebra-client/tsconfig.json` — TypeScript compiler options.
[^ts-package]: `src/ts/vertebra-client/package.json` — Package scripts and subpath exports.
[^ts-agent-test]: `src/ts/vertebra-client/tests/agent.test.ts` — Agent client tests.
