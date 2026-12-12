---
type: Task
id: "perf-headroom:ch08:t09"
chapter_id: ch08-typescript-client
title: Shared abort helpers
description: Move the abort-reason expression, the not-aborted assertion, the request-compatible signal probe, the abort race, and abort forwarding into src/internal/abort.ts, and point csrf, MCP, WebMCP, and the SSE reader at it.
status: stable
state: pending
priority: P3
verification_strategy: refactor_existing_tests
worksheet_format: compact
depends_on: []
read_set:
  - src/ts/vertebra-client/src/csrf.ts
  - src/ts/vertebra-client/src/agent/mcp_protocol.ts
  - src/ts/vertebra-client/src/agent/mcp.ts
  - src/ts/vertebra-client/src/webmcp.ts
  - src/ts/vertebra-client/src/internal/sse_events.ts
files:
  - src/ts/vertebra-client/src/internal/abort.ts
  - src/ts/vertebra-client/src/csrf.ts
  - src/ts/vertebra-client/src/agent/mcp_protocol.ts
  - src/ts/vertebra-client/src/agent/mcp.ts
  - src/ts/vertebra-client/src/webmcp.ts
  - src/ts/vertebra-client/src/internal/sse_events.ts
tests:
  - src/ts/vertebra-client/tests/csrf.test.ts
  - src/ts/vertebra-client/tests/agent/mcp.test.ts
  - src/ts/vertebra-client/tests/agent/stream.test.ts
  - src/ts/vertebra-client/tests/webmcp.jsdom.test.ts
  - src/ts/vertebra-client/tests/agent/a2a.test.ts
estimated_loc: 120
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: mcp-protocol
    resource: repo:src/ts/vertebra-client/src/agent/mcp_protocol.ts::raceWithAbort
    title: "Abort race, probe, and reason helpers in the MCP protocol module"
  - id: csrf
    resource: repo:src/ts/vertebra-client/src/csrf.ts::raceFetchWithAbort
    title: "Identical copies in the CSRF fetch wrapper"
  - id: webmcp
    resource: repo:src/ts/vertebra-client/src/webmcp.ts::combineCallSignals
    title: "Abort forwarding and call-signal combining"
  - id: mcp
    resource: repo:src/ts/vertebra-client/src/agent/mcp.ts::combinePollSignals
    title: "Poll-signal combining"
  - id: sse
    resource: repo:src/ts/vertebra-client/src/internal/sse_events.ts::readSseEvents
    title: "SSE reader's own not-aborted assertion"
tags: [cleanup, abort-signal, deduplication]
---

# ch08:t09 — Shared Abort Helpers

## Objective & Scope Boundary

Keep one copy of each identical abort helper (R8.9).[^mcp-protocol][^csrf] Behaviour stays the same. The one runtime difference is that the request-compatible probe now builds one `new Request("http://localhost")` per page instead of one per module.

Out of scope, recorded in the chapter Non-Goals:

- `combinePollSignals` in `mcp.ts` and `combineCallSignals` in `webmcp.ts` differ in reason precedence and the `AbortSignal.any` feature check.[^mcp][^webmcp] Each stays, rewritten only to use the shared helpers.
- `waitForSignal` in `client.ts` rejects with the raw `signal.reason` and passes non-promise values through.
- The foreign-realm branches in `csrf.ts`.

## Bounded Read Manifest

- `src/agent/mcp_protocol.ts`: `abortReason`, `assertNotAborted`, `isRequestCompatibleSignal`, `cachedRequestSignalCtor`, `raceWithAbort`.
- `src/csrf.ts`: `isNativeAbortSignal`, `cachedNativeSignalCtor`, `raceFetchWithAbort`, and the two other `?? new Error("The operation was aborted")` throws.
- `src/webmcp.ts`: `forwardAbort` and its imports from `./agent/mcp_protocol`.
- `src/agent/mcp.ts`: `combinePollSignals` and its imports.
- `src/internal/sse_events.ts`: `assertSignalNotAborted`.[^sse]

## Contracts & Edge Cases

- New `src/internal/abort.ts` exports, with bodies moved unchanged:
  - `abortReason(signal)` returns `signal.reason ?? new Error("The operation was aborted")`.
  - `assertNotAborted(signal?)`.
  - `isRequestCompatibleSignal(signal)`, with one module-level cache.
  - `raceWithAbort(promise, signal?)`.
  - `forwardAbort(source, target)`.
- `isNativeAbortSignal` and `raceFetchWithAbort` in `csrf.ts` are byte-for-byte the same logic as `isRequestCompatibleSignal` and `raceWithAbort` with a defined signal. Replace their call sites and delete them.
- `assertSignalNotAborted` in `sse_events.ts` equals `assertNotAborted`. Replace it.
- Every remaining `x.reason ?? new Error("The operation was aborted")` in these files becomes `abortReason(x)`.
- `mcp_protocol.ts` imports `abortReason` and `assertNotAborted` from `../internal/abort` for `mcpTaskDelay`, and keeps exporting `isRequestCompatibleSignal` as a re-export from `../internal/abort`, because `tests/webmcp.jsdom.test.ts` imports it from `../src/agent/mcp_protocol`. It stops exporting `assertNotAborted` and `raceWithAbort`. `mcp.ts`, `webmcp.ts`, `csrf.ts`, and `sse_events.ts` import the helpers from `internal/abort`. None of the helpers is reachable from a `package.json` export: `agent/index.ts` and `src/index.ts` do not re-export them.
- `combinePollSignals` keeps its early returns and its unguarded `AbortSignal.any` call. Only its two reason expressions change.

Search before deleting, from the repository root:

```bash
rg -n "abortReason|assertNotAborted|assertSignalNotAborted|isRequestCompatibleSignal|isNativeAbortSignal|raceWithAbort|raceFetchWithAbort|forwardAbort|The operation was aborted" src/ts/vertebra-client/src src/ts/vertebra-client/tests docs
```

After the edit, a search of `src/ts/vertebra-client/src` finds `The operation was aborted` once, in `src/internal/abort.ts`, and each helper name defined once. The test files `tests/csrf.test.ts` and `tests/agent/mcp.test.ts` keep their assertions on that message, and `docs/` names none of the helpers.

## Test Matrix

No new test. These existing files cover every moved helper and pass unchanged:

| File | Covers |
| --- | --- |
| `tests/csrf.test.ts` | Request-compatible probe, abort race, and abort reasons in the CSRF fetch |
| `tests/agent/mcp.test.ts` | `raceWithAbort`, `assertNotAborted`, poll-signal combining |
| `tests/webmcp.jsdom.test.ts` | `forwardAbort`, call-signal combining, and the `isRequestCompatibleSignal` re-export it imports from `mcp_protocol` |
| `tests/agent/stream.test.ts` | SSE reader abort before and during a stream |
| `tests/agent/a2a.test.ts` | A2A streaming through `consumeRpcSse`, which reads with the SSE reader |

## Verification

```bash
source .tmp/bench-env.sh
make lint-ts
(cd src/ts/vertebra-client && NODE_OPTIONS="--localstorage-file=${TMPDIR:-/tmp}/vertebra-vitest-localstorage" bunx vitest run --reporter=dot tests/csrf.test.ts tests/agent/mcp.test.ts tests/agent/stream.test.ts tests/agent/a2a.test.ts tests/webmcp.jsdom.test.ts)
```

## Acceptance Criteria

- The search of `src/ts/vertebra-client/src` shows one definition per helper and one copy of the reason message.
- Every listed test file passes unchanged.

[^mcp-protocol]: repo:src/ts/vertebra-client/src/agent/mcp_protocol.ts::raceWithAbort
[^csrf]: repo:src/ts/vertebra-client/src/csrf.ts::raceFetchWithAbort
[^webmcp]: repo:src/ts/vertebra-client/src/webmcp.ts::combineCallSignals
[^mcp]: repo:src/ts/vertebra-client/src/agent/mcp.ts::combinePollSignals
[^sse]: repo:src/ts/vertebra-client/src/internal/sse_events.ts::readSseEvents
