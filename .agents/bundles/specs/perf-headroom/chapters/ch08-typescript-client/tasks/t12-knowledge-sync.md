---
type: Task
id: "perf-headroom:ch08:t12"
chapter_id: ch08-typescript-client
title: Knowledge chapters describe the client
description: Correct the frontend knowledge chapters where t01 to t11 change the client, name the benchmark case behind each kept change, and fix the BoundedKeySet name and the bundle fallback sentence.
status: stable
state: pending
priority: P2
verification_strategy: docs_sync
worksheet_format: compact
depends_on: ["perf-headroom:ch08:t01", "perf-headroom:ch08:t02", "perf-headroom:ch08:t03", "perf-headroom:ch08:t04", "perf-headroom:ch08:t05", "perf-headroom:ch08:t07", "perf-headroom:ch08:t08", "perf-headroom:ch08:t09", "perf-headroom:ch08:t10", "perf-headroom:ch08:t11"]
read_set:
  - .agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md
  - .agents/bundles/knowledge/patterns/typescript/client-and-adapter-subpaths.md
  - .agents/bundles/knowledge/architecture/frontend/bundler-hmr-and-ssr.md
files:
  - .agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md
  - .agents/bundles/knowledge/patterns/typescript/client-and-adapter-subpaths.md
  - .agents/bundles/knowledge/architecture/frontend/bundler-hmr-and-ssr.md
tests: []
estimated_loc: 40
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: sdk-chapter
    resource: repo:.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md
    title: "Bundler and client SDK domain chapter"
  - id: subpaths
    resource: repo:.agents/bundles/knowledge/patterns/typescript/client-and-adapter-subpaths.md
    title: "Client subpath packaging rules"
  - id: hmr-arch
    resource: repo:.agents/bundles/knowledge/architecture/frontend/bundler-hmr-and-ssr.md
    title: "Bundler, HMR, and SSR architecture"
tags: [knowledge, documentation]
---

# ch08:t12 — Knowledge Chapters Describe the Client

## Objective & Scope Boundary

Make the frontend knowledge chapters describe the client as t01–t11 leave it. Each edit states the mechanism and, for a measured change, names its benchmark case or counting test. No edit adds a results table, a measurements section, or a throughput figure; the numbers stay in the commit bodies. Read the commit bodies with `git log --format=%B <chapter base>..HEAD` only to learn which changes stayed and which were reverted under the keep rule.

No earlier chapter in the stack edits these three files, so nothing needs rebasing.

Out of scope: user docs under `docs/`, which name no changed internal, and the "Dev HMR channels" section, which no task in this chapter changes.

## Bounded Read Manifest

- `bundler-and-client-sdk.md`: truth block and the SDK table rows for `QueryCache`, `SseClient`, `WebSocketClient`, and `SessionStore`.[^sdk-chapter]
- `client-and-adapter-subpaths.md`: the subpath table's `./angular` row and the paragraph on `bun run build` and the bundle fallback.[^subpaths]
- `bundler-hmr-and-ssr.md`: the import-map and wheel-sync step and any text about the client bundle.[^hmr-arch]

## Contracts & Edge Cases

Describe a change only if it stayed. A change reverted under the keep rule leaves its row as it is today.

`bundler-and-client-sdk.md`:

- `QueryCache` row: `versionOf(key)` is the per-key `useSyncExternalStore` snapshot, so `useQuery` re-renders when its own key settles, is set, or is invalidated (counted by the wake rows in `tests/react.test.ts`).
- `SseClient` row and `WebSocketClient` row: the set is `BoundedKeySet`, not `BoundedLruSet`.
- `SessionStore` row: `localStorage` is read on the first `get`, `set`, or `delete`, and a storage error surfaces there (`tests/bench/store.bench.ts`).

`client-and-adapter-subpaths.md`:

- The `./angular` row names `ClientService` registered by a plain `Injectable({ providedIn: "root" })` call, with no decorator.
- The build paragraph states that tsup minifies whitespace and syntax and keeps identifiers.
- Correct the fallback sentence. `DevMiddleware` and `ImportMapGenerator.sync_wheel_client` fall back to `src/ts/vertebra-client/src/` only; neither reads `dist/`.

`bundler-hmr-and-ssr.md`: change only sentences that t01–t11 make false. If none, leave the file untouched and say so in the commit body.

Every edit is present tense, adds a `[^id]` footnote for each new source, and keeps each truth block at 40 lines or fewer.

## Test Matrix

| Check | Pass condition |
| --- | --- |
| `flow okf validate` | No error and no new warning in the three files |
| Measurement rule | `git diff` of the three files adds no measured number, results table, or measurements section |
| Stale names | The search in Verification finds no `BoundedLruSet` and no `@Injectable` for `ClientService`, unless t04 was reverted |

## Verification

```bash
source .tmp/bench-env.sh
flow okf validate
rg -n "BoundedLruSet|@Injectable" .agents/bundles/knowledge
```

## Acceptance Criteria

- The three chapters describe the current client and validate cleanly.
- No knowledge file gains a results table, a measurements section, or a throughput figure.

[^sdk-chapter]: repo:.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md
[^subpaths]: repo:.agents/bundles/knowledge/patterns/typescript/client-and-adapter-subpaths.md
[^hmr-arch]: repo:.agents/bundles/knowledge/architecture/frontend/bundler-hmr-and-ssr.md
