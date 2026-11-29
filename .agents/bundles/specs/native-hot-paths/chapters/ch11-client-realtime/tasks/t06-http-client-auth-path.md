---
type: Task
id: native-hot-paths:ch11:t06
chapter_id: ch11-client-realtime
title: HttpClient auth-path caching
description: Parse the HttpClient base URL once and drop the per-attempt header copy and promise race on the authenticated request path.
status: draft
state: pending
priority: medium
verification_strategy: unit
worksheet_format: compact
planning_quality: standard
planning_degraded_reason: null
depends_on: ["native-hot-paths:ch11:t01"]
read_set:
  - src/ts/vertebra-client/src/client/client.ts
  - src/ts/vertebra-client/src/client/types.ts
  - src/ts/vertebra-client/tests/unit/client.test.ts
files:
  - src/ts/vertebra-client/src/client/client.ts
tests:
  - src/ts/vertebra-client/tests/unit/client.test.ts
estimated_loc: 90
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Branch hot-path and naming review, section 12 item 4
  - id: client-ts
    resource: src/ts/vertebra-client/src/client/client.ts
    title: HttpClient request path
tags: [typescript-client, http-client, caching]
---
# t06 — HttpClient auth-path caching

## Objective & Scope Boundary

An authenticated `HttpClient` call parses one URL, copies headers once, and awaits a synchronous token without a promise race. [^research] The task changes `verifyAuthTarget`, `getOrigin`, `authHeaders`, and `waitForSignal`. Every security check keeps its current outcome. It depends on t01 only because both edit `tests/unit/client.test.ts`.

## Bounded Read Manifest

Read `callWithResponse`, `verifyAuthTarget`, `getOrigin`, `authHeaders`, `refreshAuth`, and `waitForSignal` in `client/client.ts`. [^client-ts] Read the nine auth tests in `tests/unit/client.test.ts` from "coalesces concurrent and late unauthorized requests" to "replays a bearer POST".

## Contracts & Edge Cases

- Add a private lazily filled field holding the parsed base: `origin`, `protocol`, `loopback`, and `hasUserInfo`. Fill it on first use from `new URL(this.config.baseURL, globalThis.location?.href)`.
- `getOrigin` and `verifyAuthTarget` read that field. `verifyAuthTarget` still parses the target URL and still compares origins and user info.
- `authHeaders` mutates the per-call `Headers` it is given: set `authorization` when a token is returned, delete it when none is, and return the same object.
- `waitForSignal`: after `signal.throwIfAborted()`, return the value directly when it is not thenable.

| Case | Behavior |
| --- | --- |
| Relative `baseURL` with no `location` at construction | The parse happens on first call, not in the constructor |
| Network-path target such as `//evil.example/x` | Still rejected before the token is read |
| HTTP base with a managed bearer and no loopback opt-in | Still rejected |
| Token becomes `null` on a retry attempt | The stale `authorization` header is removed before the fetch |
| Refresh path | `refreshAuth` still receives the credential that was actually sent, read before `authHeaders` runs again |
| Caller signal already aborted with a synchronous token | Rejects with `signal.reason` |
| Explicit `Authorization` in `options.headers` | `authHeaders` is not called; the header is untouched |

## Test Matrix

All in `tests/unit/client.test.ts`, `describe("HttpClient")`.

| Test | Assertion |
| --- | --- |
| Base parsed once | Wrap `globalThis.URL` in a counting subclass via `vi.stubGlobal`; ten bearer calls on one client construct the base URL string once |
| Token dropped on retry | `getAccessToken` returns a token, then `null`; with a 503 then 200 and `retry: true`, the second fetch has no `Authorization` header |
| Rotated token on retry | `getAccessToken` returns `a` then `b`; the second fetch sends `Bearer b` |
| Existing auth tests | All pass unchanged |

## Verification

Run from `src/ts/vertebra-client`:

```bash
bunx vitest run tests/unit/client.test.ts tests/live.test.ts
bunx biome check . && bunx tsc --noEmit
```

## Acceptance Criteria

- The test matrix passes.
- Measurement, run before and after from `src/ts/vertebra-client`:

```bash
bun -e 'import { HttpClient } from "./src/client/client.ts"; const Real = URL; let parses = 0; globalThis.URL = class extends Real { constructor(...a) { super(...a); parses++; } }; globalThis.fetch = async () => Response.json({}); const c = new HttpClient({ baseURL: "https://api.example.com", getAccessToken: () => "t" }); const t0 = performance.now(); for (let i = 0; i < 5000; i++) await c.call("GET", "/x"); console.log("ms:", (performance.now() - t0).toFixed(1), "URL parses:", parses);'
```

Before the change the script prints 10000 URL parses. After the change it prints 5001 and a lower time.

- Measured: before pending, after pending.

[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 12 item 4.
[^client-ts]: [`client/client.ts`](../../../../../../../src/ts/vertebra-client/src/client/client.ts).

## Notes & Discoveries

- Measurement (three runs each, `bun -e` script above): before 28.0 to 29.7 ms with 10000 URL parses; after 19.6 to 19.8 ms with 5001 URL parses.
- `authHeaders` mutating the per-call `Headers` means the first attempt and the 401 refresh replay pass the same `Headers` object to `fetch`. A real `fetch` snapshots headers at call time, so the wire is unchanged. A `vi.fn()` fetch stores the reference, so a test that reads `fetch.mock.calls[n][1].headers` after the call sees the last value for every attempt of that call.
- `tests/live.test.ts` "rotates the bearer through HttpClient and reconnects with fresh binary LiveState tickets" reads recorded headers that way and expects `[initial, initial, rotated]`; it receives `[initial, rotated, rotated]`. The test needs to record the `Authorization` value inside the fetch mock at call time. That file is outside this task's `tests:` list.
- `waitForSignal` takes a required `signal`; both call sites pass one.
