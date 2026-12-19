---
type: Spec
parent_flow: limitations-and-support
chapter_id: ch07-ts-framework-adapters
title: "Isolate framework caches and verify the release"
description: "Separate application queries, transfer approved public data and release realtime listeners on teardown."
status: draft
state: planned
planning_status: complete
depends_on_chapters: [ch06-ts-sdk-core]
replan_trigger: null
current_task: t01
planning_quality: standard
planning_degraded_reason: null
kind: Spec
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
last_reviewed_commit: null
created_at: 2026-12-19T02:16:41Z
tags: [typescript, adapters, realtime]
sources:
  - id: seam0
    resource: "repo:src/ts/vertebra-client/src/react/index.tsx::ClientProvider"
    title: "ClientProvider"
  - id: seam1
    resource: "repo:src/ts/vertebra-client/src/vue/index.ts::provideClient"
    title: "provideClient"
  - id: seam2
    resource: "repo:src/ts/vertebra-client/src/svelte/index.ts::setClient"
    title: "setClient"
  - id: seam3
    resource: "repo:src/ts/vertebra-client/src/angular/index.ts::provideVertebra"
    title: "provideVertebra"
  - id: seam4
    resource: "repo:src/ts/vertebra-client/src/sse.ts::SseClient"
    title: "SseClient"
  - id: seam5
    resource: "repo:src/ts/vertebra-client/src/websocket.ts::WebSocketClient"
    title: "WebSocketClient"
  - id: seam6
    resource: "repo:src/ts/vertebra-client/src/live/index.ts::LiveStateClient"
    title: "LiveStateClient"
  - id: seam7
    resource: "repo:src/ts/vertebra-client/src/acp/client.ts::ACPClient"
    title: "ACPClient"
---
# Isolate framework caches and verify the release

## 1. Specification, Context & Provenance

<!-- truth: start -->
React accepts a provider cache but its context defaults to shared state.[^seam0] Vue, Svelte and Angular establish separate client scopes.[^seam1][^seam2][^seam3]

R7 requires independent results for equal keys in concurrent renders. Only approved data can cross the server boundary. Consumer cleanup leaves borrowed clients usable.[^seam4][^seam5][^seam6][^seam7]
<!-- truth: end -->

## 2. Requirements, Concrete Contracts & Architecture

### Alternatives Considered

Higher scores out of five mean more hidden policy and fewer places to change. Count bindings to provider surfaces such as repo:src/ts/vertebra-client/src/react/index.tsx::ClientProvider and repo:src/ts/vertebra-client/src/angular/index.ts::provideVertebra.[^seam0][^seam3]

| Shape | Depth | Locality | Adapters | Decision |
| --- | --- | --- | --- | --- |
| Scoped factory | 5 | 5 | 4 | Choose. Centralize matching and isolate identity. |
| Independent caches | 2 | 1 | 4 | Reject. Each cancellation fix changes four implementations. |
| Process instance | 4 | 5 | 4 | Reject. Concurrent renders can read another request's result. |

### Query ownership

Move QueryCache to internal/query_cache.ts. Export createQueryCache(options?: QueryCacheOptions): QueryCache through each adapter. Replace the owner when authentication identity changes. Preserve stable keys, LRU eviction, error retention and Suspense promise identity. Support exact refresh, prefix, glob and predicate invalidation. Abort shared work only on final release or generation removal.

### Server transfer

Export `dehydrate(cache: QueryCache, publicPaths: readonly string[]): string` and `hydrate(cache: QueryCache, payload: string, publicPaths: readonly string[]): void` from internal/query_transfer.ts. Use JSON `{version:1,entries:[{path,data}]}`. Both callers explicitly allow only public anonymous GET endpoints without inputs or query strings. Allow slash-led static paths containing ASCII alphanumeric, slash, underscore and hyphen. Never transfer raw keys, credentials, errors or promises. Require public responses and validate the entire envelope before writing.

### Realtime bindings

Use the prefix use for React and Vue, create for Svelte and inject for Angular. Apply each prefix to Subscription, Sse, LiveState and ACP. Return an idempotent disposer and release listeners with their owner. Never attach on the server.

### Non-Goals

No forwarding file, root framework dependency, automatic serialization, cross-request persistence or second reconnect policy.

### Failure Modes

Reject invalid transfer versions with TypeError. Ignore old completions after eviction. A cancelled consumer cannot stop another reader. Failed release checks block publication.

## 3. Documentation & OKF Knowledge Plan

Compare domain records to the earlier chapter results. Update the frontend guide and cache references after the move. Document the coordinated broker upgrade and client migration in Unreleased. Keep vendor and environment limits visible.

## 4. Requirement-to-Task Traceability Matrix

| R7 behavior | Worksheet | Observable result |
| --- | --- | --- |
| Remove the implicit React cache | [t01](tasks/t01-provider.md) | Factory instances never share data or invalidations. |
| Move cache policy outside React | [t02](tasks/t02-move.md) | Both suites resolve one framework-neutral implementation. |
| Invalidate matching queries only | [t03](tasks/t03-filters.md) | Only matching keys advance and each subscriber receives one notification. |
| Cancel abandoned query work | [t04](tasks/t04-cancel.md) | Settlement releases listeners and stale completions never replace fresh data. |
| Transfer approved fulfilled results | [t05](tasks/t05-transfer.md) | An empty allowlist transfers nothing and valid hydration avoids a first fetch. |
| Scope React queries to their owner | [t06](tasks/t06-react-queries.md) | Concurrent owners stay isolated and two local readers share a single refresh. |
| Scope Vue queries to their owner | [t07](tasks/t07-vue-queries.md) | Concurrent owners stay isolated and two local readers share a single refresh. |
| Scope Svelte queries to their owner | [t08](tasks/t08-svelte-queries.md) | Concurrent owners stay isolated and two local readers share a single refresh. |
| Scope Angular queries to their owner | [t09](tasks/t09-angular-queries.md) | Concurrent owners stay isolated and two local readers share a single refresh. |
| Bind React realtime listeners | [t10](tasks/t10-react-streams.md) | All four helpers stop independently and leave caller transports usable. |
| Bind Vue realtime listeners | [t11](tasks/t11-vue-streams.md) | All four helpers stop independently and leave caller transports usable. |
| Bind Svelte realtime listeners | [t12](tasks/t12-svelte-streams.md) | All four helpers stop independently and leave caller transports usable. |
| Bind Angular realtime listeners | [t13](tasks/t13-angular-streams.md) | All four helpers stop independently and leave caller transports usable. |
| Verify driver and broker limits | [t14](tasks/t14-drivers.md) | Corrected behavior is no longer listed as a defect and untested support remains unclaimed. |
| Verify engine-specific limits | [t15](tasks/t15-engines.md) | Corrected behavior is no longer listed as a defect and untested support remains unclaimed. |
| Verify extension limits | [t16](tasks/t16-extensions.md) | Corrected behavior is no longer listed as a defect and untested support remains unclaimed. |
| Verify agent limits | [t17](tasks/t17-agents.md) | Corrected behavior is no longer listed as a defect and untested support remains unclaimed. |
| Verify protocol limits | [t18](tasks/t18-protocols.md) | Corrected behavior is no longer listed as a defect and untested support remains unclaimed. |
| Verify runtime limits | [t19](tasks/t19-runtime.md) | Corrected behavior is no longer listed as a defect and untested support remains unclaimed. |
| Verify storage and client delivery limits | [t20](tasks/t20-storage.md) | Corrected behavior is no longer listed as a defect and untested support remains unclaimed. |
| Publish adapter support boundaries | [t21](tasks/t21-sdk-record.md) | The guide shows safe transfer and cleanup and retains unresolved limits. |
| Record the upgrade and verify release readiness | [t22](tasks/t22-release.md) | Notes specify upgrade and rollback order and all combined checks pass. |

## 5. Implementation Plan

- [ ] t01 — Remove the implicit React cache (tasks/t01-provider.md)
- [ ] t02 — Move cache policy outside React (tasks/t02-move.md)
- [ ] t03 — Invalidate matching queries only (tasks/t03-filters.md)
- [ ] t04 — Cancel abandoned query work (tasks/t04-cancel.md)
- [ ] t05 — Transfer approved fulfilled results (tasks/t05-transfer.md)
- [ ] t06 — Scope React queries to their owner (tasks/t06-react-queries.md)
- [ ] t07 — Scope Vue queries to their owner (tasks/t07-vue-queries.md)
- [ ] t08 — Scope Svelte queries to their owner (tasks/t08-svelte-queries.md)
- [ ] t09 — Scope Angular queries to their owner (tasks/t09-angular-queries.md)
- [ ] t10 — Bind React realtime listeners (tasks/t10-react-streams.md)
- [ ] t11 — Bind Vue realtime listeners (tasks/t11-vue-streams.md)
- [ ] t12 — Bind Svelte realtime listeners (tasks/t12-svelte-streams.md)
- [ ] t13 — Bind Angular realtime listeners (tasks/t13-angular-streams.md)
- [ ] t14 — Verify driver and broker limits (tasks/t14-drivers.md)
- [ ] t15 — Verify engine-specific limits (tasks/t15-engines.md)
- [ ] t16 — Verify extension limits (tasks/t16-extensions.md)
- [ ] t17 — Verify agent limits (tasks/t17-agents.md)
- [ ] t18 — Verify protocol limits (tasks/t18-protocols.md)
- [ ] t19 — Verify runtime limits (tasks/t19-runtime.md)
- [ ] t20 — Verify storage and client delivery limits (tasks/t20-storage.md)
- [ ] t21 — Publish adapter support boundaries (tasks/t21-sdk-record.md)
- [ ] t22 — Record the upgrade and verify release readiness (tasks/t22-release.md)
Run t01 through t05 in order. Run the four query bindings independently, then each matching realtime binding. After all four pass, check support records in parallel. Run make ts-test and compare concurrent SSR owners, cancelled reads and repeated teardown in each adapter. Finish with t22.

## 6. Current State & Remaining Plan Snapshot

Chapter 6 must pass before t01 starts. All worksheets remain pending. The combined check requires make dev, make lint-all, make test, make docs and strict bundle validation on one revision.
