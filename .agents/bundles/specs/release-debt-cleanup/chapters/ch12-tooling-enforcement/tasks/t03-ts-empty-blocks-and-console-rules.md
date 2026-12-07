---
type: Task
id: "ch12-tooling-enforcement:t03"
chapter_id: ch12-tooling-enforcement
title: "Enable Biome empty-block and console rules"
description: "Turn on noEmptyBlockStatements and noConsole (allowing warn and error) with an hmr and vite override, fixing or documenting the 28 empty blocks and console.log/debug calls."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: static_validation
depends_on:
  - "ch12-tooling-enforcement:t02"
read_set:
  - "src/ts/vertebra-client/biome.json"
  - "src/ts/vertebra-client/src/websocket.ts"
  - "src/ts/vertebra-client/src/sse.ts"
files:
  - "src/ts/vertebra-client/biome.json"
  - "src/ts/vertebra-client/src/**/*.ts"
tests:
  - "src/ts/vertebra-client/tests/realtime.test.ts"
estimated_loc: 80
plan_revision: 2
plan_commit: a75234db
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T11:30:14Z"
last_verified_commit: a73cb71a
last_reviewed_commit: null
verification_evidence: "Biome noEmptyBlockStatements + noConsole (allow warn/error) passed; 196/196 vitest passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T11:30:14Z"
commit: a73cb71a
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md
    title: "Scout audit: TypeScript Client, Tools, and Lint Enforcement"
  - id: biome
    resource: src/ts/vertebra-client/biome.json
    title: "Biome lint configuration"
tags:
  - typescript
  - lint
  - enforcement
---

# Enable Biome empty-block and console rules

## Objective & Scope Boundary

Biome reports 28 empty blocks and 16 `console` calls when these rules are on [^scout]. This task enables both rules and resolves every hit. The exact file list comes from the Biome output.

## Bounded Read Manifest

- `src/ts/vertebra-client/biome.json` [^biome]
- Files listed by `bunx biome lint --only=suspicious/noEmptyBlockStatements --only=suspicious/noConsole .`

## Contracts & Edge Cases

- `suspicious.noEmptyBlockStatements: "error"` and `suspicious.noConsole: { "level": "error", "options": { "allow": ["warn", "error"] } }`. This bans `console.log`/`console.debug` across `src/ts/vertebra-client/src/` while keeping intentional `console.error` in `src/htmx/index.ts:90` (tested by `client.test.ts:563`) and `console.warn` in `src/store/index.ts:66` intact.
- Add a Biome `overrides` entry for `src/hmr/**` and `src/vite/**` that sets `noConsole` to `"off"`; dev-server logging is their job.
- Keep list: bindingless `catch {}` around `JSON.parse`, `socket.close`, and `localStorage` stay [^scout]. Give each one a single-line comment naming the browser failure it absorbs, which satisfies the rule.
- Other empty blocks: delete them or move the work they skip into the block.
- Remove `console.log`/`console.debug` calls outside the `hmr`/`vite` override; do not delete `src/htmx/index.ts:90` (`console.error`) or `src/store/index.ts:66` (`console.warn`).

## Test Matrix

| Case | Input | Expected |
| --- | --- | --- |
| Rules pass | `bunx biome check .` | Exit 0 |
| Browser-boundary catches | `websocket.ts`, `sse.ts`, `store/index.ts` | Catch kept with comment |
| Realtime, HTMX, and store behavior | `tests/realtime.test.ts`, `tests/unit/client.test.ts`, `tests/unit/store.test.ts` | All pass (including `client.test.ts:563` `console.error` check) |

## Verification

```bash
cd src/ts/vertebra-client && bunx biome check . && bun run typecheck && bunx vitest run tests/realtime.test.ts tests/unit/client.test.ts tests/unit/store.test.ts
```

## Acceptance Criteria

- Both rules are `error` and Biome passes.
- No keep-list catch block is removed.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md` — Scout audit: TypeScript Client, Tools, and Lint Enforcement.
[^biome]: `src/ts/vertebra-client/biome.json` — Biome lint configuration.
