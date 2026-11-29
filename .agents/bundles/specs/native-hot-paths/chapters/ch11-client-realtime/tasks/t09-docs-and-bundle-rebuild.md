---
type: Task
id: native-hot-paths:ch11:t09
chapter_id: ch11-client-realtime
title: Docs, knowledge, and bundle rebuild
description: Document the new client options and behavior, update knowledge chapters, and rebuild the client bundle.
status: draft
state: completed
priority: medium
verification_strategy: build
worksheet_format: compact
planning_quality: standard
planning_degraded_reason: null
depends_on:
  - "native-hot-paths:ch11:t01"
  - "native-hot-paths:ch11:t02"
  - "native-hot-paths:ch11:t03"
  - "native-hot-paths:ch11:t04"
  - "native-hot-paths:ch11:t05"
  - "native-hot-paths:ch11:t06"
  - "native-hot-paths:ch11:t07"
  - "native-hot-paths:ch11:t08"
read_set:
  - docs/reference/typescript-client.md
  - docs/usage/queues-and-realtime.md
  - .agents/bundles/knowledge/patterns/typescript/client-and-adapter-subpaths.md
  - .agents/bundles/knowledge/domains/framework/live-state.md
  - src/ts/vertebra-client/package.json
  - src/ts/vertebra-client/scripts/sync-bundle.mjs
files:
  - docs/reference/typescript-client.md
  - docs/usage/queues-and-realtime.md
  - .agents/bundles/knowledge/patterns/typescript/client-and-adapter-subpaths.md
  - .agents/bundles/knowledge/domains/framework/live-state.md
tests: []
estimated_loc: 80
plan_revision: 1
plan_commit: null
commit: 8bb5661b
sources:
  - id: client-subpaths
    resource: .agents/bundles/knowledge/patterns/typescript/client-and-adapter-subpaths.md
    title: Client SDK root exports, subpaths, and build entries
  - id: sync-bundle
    resource: src/ts/vertebra-client/scripts/sync-bundle.mjs
    title: Bundle sync script run by bun run build
tags: [typescript-client, docs, bundle]
---
# t09 — Docs, knowledge, and bundle rebuild

## Objective & Scope Boundary

Readers of the client reference see the behavior shipped by t01 through t08, and the local Python bundle matches the source. The task edits two docs pages and two knowledge chapters, then runs the build. It changes no source under `src/ts/vertebra-client/src`.

## Bounded Read Manifest

Read the `computeBackoffDelay`, `OfflineDeltaQueue`, `StateOpcode`, `AgentStreamClient`, and `WorkflowLiveSubscriber` rows in `docs/reference/typescript-client.md`. Read the authenticated LiveState section of `docs/usage/queues-and-realtime.md`. Read the "Fetch and socket credentials" section of the client subpaths chapter. [^client-subpaths] Read `sync-bundle.mjs`. [^sync-bundle]

## Contracts & Edge Cases

- `src/py/vertebra/server/_js/bundle/` is ignored by Git (`.gitignore`). `bun run build` runs `tsup`, then `scripts/sync-bundle.mjs` copies `dist/` there. No bundle file is committed.
- Docs state each fact once, in present tense, with the ch01 names.
- `docs/reference/typescript-client.md`: equal-jitter range for `computeBackoffDelay`; `stableConnectionMs` and `binaryHeartbeat`; bounded per-field `OfflineDeltaQueue` and `maxOfflineDeltas`; `BatchPatch` handling; `streamChat` `signal`; `WorkflowLiveSubscriber.dispose()`.
- `docs/usage/queues-and-realtime.md`: connect order (flush, then `SyncRequest`), snapshot guard for in-flight local writes, and the liveness probe.
- Client subpaths chapter: reconnect rule, sync ordering, and that `internal/sse_events.ts` serves chat, MCP, and A2A streams. Add a `verified` entry.
- Live-state chapter: the client `BatchPatch` value layout, and that Python and Rust define the opcode without emitting it. Add a `verified` entry.

| Case | Behavior |
| --- | --- |
| ch01 edited the same docs page for renames | Rebase the edits onto the ch01 text; keep the new names |
| `bun run build` fails on declaration output | Fix the type error in the owning task's file before closing this task |

## Test Matrix

| Check | Expected |
| --- | --- |
| `bun run build` | Exits 0; prints no missing-artifact error |
| `test -f ../../py/vertebra/server/_js/bundle/agent/index.js` | Present |
| `grep -c "binaryHeartbeat" ../../py/vertebra/server/_js/bundle/index.d.ts` | At least 1 |
| `git status --short src/py/vertebra/server/_js` | Empty |

## Verification

Run from `src/ts/vertebra-client`:

```bash
bunx biome check . && bunx tsc --noEmit
bun run test
bun run build
```

Then from the repository root, validate the edited knowledge chapters with `/flow:validate`.

## Acceptance Criteria

- Every check in the test matrix holds.
- Each new public option and method named in chapter spec section 2.2 appears in `docs/reference/typescript-client.md`.
- The chapter spec section 3 counter reads `[4/4 files documented]`.
- No `legacy`, `modern`, `fallback`, or `compat` wording describes a supported protocol version in the edited files.

[^client-subpaths]: [Client SDK root exports, subpaths, and build entries](../../../../../knowledge/patterns/typescript/client-and-adapter-subpaths.md).
[^sync-bundle]: [`sync-bundle.mjs`](../../../../../../../src/ts/vertebra-client/scripts/sync-bundle.mjs).

## Notes & Discoveries

- The test matrix row `grep -c "binaryHeartbeat" ../../py/vertebra/server/_js/bundle/index.d.ts` returns 0. tsup emits `WebSocketClientOptions` into the shared declaration chunk `index-<hash>.d.ts`, and `index.d.ts` re-exports it by name. `grep -l binaryHeartbeat src/py/vertebra/server/_js/bundle/*.d.ts` lists that chunk, so the option ships in the synced bundle.
- No tracked file under `src/rs` defines a LiveState opcode, register, or `BATCH_PATCH` (`git grep -i -E "BatchPatch|batch_patch|StateOpcode|LwwState" -- src/rs` returns nothing). The live-state chapter states that Python defines `BATCH_PATCH` and no server path emits it. The Rust column of that chapter's wire-protocol table and the chapter spec's "Python and Rust servers define `BATCH_PATCH`" line describe code that is absent.
- `tsup.config.ts` has no `onSuccess` hook. The client subpaths chapter names `scripts/sync-bundle.mjs` as the step that copies `dist/`.
- The `verified` lists in both knowledge chapters mixed two indent levels; they use one level now.
- `.agents/skills/typescript-client/SKILL.md` states the equal-jitter range and the stable-open reset.
- `/flow:validate` over the bundle reports one error before and after this task, in `research/native-hot-paths_20261128.md` (cited source path `git:627c6942..dd43135e`).
