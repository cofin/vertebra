---
type: Task
id: "ch12-tooling-enforcement:t04"
chapter_id: ch12-tooling-enforcement
title: "Audit and cut unaudited TypeScript modules"
description: "Audit live, hmr, webmcp, apex, and the framework adapter modules for R1-R5 debt the scout did not reach, and apply equivalent cuts."
worksheet_format: compact
status: stable
state: pending
priority: P3
verification_strategy: characterization
depends_on:
  - "ch12-tooling-enforcement:t03"
read_set:
  - "src/ts/vertebra-client/src/live/index.ts"
  - "src/ts/vertebra-client/src/hmr/index.ts"
  - "src/ts/vertebra-client/src/webmcp.ts"
  - "src/ts/vertebra-client/src/apex/index.ts"
files:
  - "src/ts/vertebra-client/src/live/index.ts"
  - "src/ts/vertebra-client/src/hmr/index.ts"
  - "src/ts/vertebra-client/src/webmcp.ts"
  - "src/ts/vertebra-client/src/apex/index.ts"
  - "src/ts/vertebra-client/src/react/index.tsx"
  - "src/ts/vertebra-client/src/vue/index.ts"
  - "src/ts/vertebra-client/src/svelte/index.ts"
  - "src/ts/vertebra-client/src/angular/index.ts"
  - "src/ts/vertebra-client/src/htmx/index.ts"
  - "src/ts/vertebra-client/src/vite/index.ts"
  - "src/ts/vertebra-client/src/store/index.ts"
tests:
  - "src/ts/vertebra-client/tests/live.test.ts"
  - "src/ts/vertebra-client/tests/apex.test.ts"
  - "src/ts/vertebra-client/tests/unit/react_vue_svelte.test.ts"
  - "src/ts/vertebra-client/tests/unit/angular_htmx_vite.test.ts"
estimated_loc: 200
plan_revision: 1
plan_commit: 83450587
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
commit: null
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md
    title: "Scout audit: TypeScript Client, Tools, and Lint Enforcement"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec, requirements, and Owner Approval Register"
tags:
  - typescript
  - cleanup
  - audit
---

# Audit and cut unaudited TypeScript modules

## Objective & Scope Boundary

The scout stopped before reading `live/`, `hmr/`, `webmcp.ts`, `apex/`, and the framework adapters beyond grep [^scout]. This task reads them and applies R1-R5 cuts classed `equivalent` [^root-spec]. Public subpath exports stay unchanged.

## Bounded Read Manifest

- The files in `files:`, one at a time.
- Root spec R1-R5 and the Classification Contract [^root-spec].

## Contracts & Edge Cases

- Look for: `typeof` and `instanceof` checks on values our own code builds (R1); `try`/`catch` that swallows our own errors (R2); copied blocks across adapters (R3); exports with no importer in `src/`, `tests/`, or `package.json` exports (R4); out-of-order modules (R5).
- Keep list: wire and protocol decode ladders, browser-boundary `catch {}`, hand-rolled backoff in `client/retry.ts` and `internal/reconnect.ts` (FP-TS-01), and `MCP_SESSION_VERSIONS` [^scout].
- Any cut that changes an exported name, argument, or return type is out of scope. Record it in `verification_evidence` as a register candidate and leave the code.
- Record each file you leave unchanged with a one-line reason in `verification_evidence`.

## Test Matrix

| Case | Input | Expected |
| --- | --- | --- |
| Adapter behavior | `tests/unit/*.test.ts` | All pass |
| Live and apex behavior | `tests/live.test.ts`, `tests/apex.test.ts` | All pass |
| Public exports | `bun run build` then compare `dist/**/*.d.ts` export names | No exported name removed |

## Verification

```bash
cd src/ts/vertebra-client && bunx biome check . && bun run typecheck && bunx vitest run tests/live.test.ts tests/apex.test.ts tests/unit
```

## Acceptance Criteria

- Every audited file has either a cut or a recorded keep reason.
- No public export changes.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md` — Scout audit: TypeScript Client, Tools, and Lint Enforcement.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec, requirements, and Owner Approval Register.
