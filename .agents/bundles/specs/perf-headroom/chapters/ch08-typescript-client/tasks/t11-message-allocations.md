---
type: Task
id: "perf-headroom:ch08:t11"
chapter_id: ch08-typescript-client
title: Per-message allocations
description: Remove per-line, per-frame, and per-call allocations in the SSE reader, the ACP client, the WebAssembly bridge, and the hybrid logical clock, with tests that pin each path first.
status: stable
state: pending
priority: P3
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: ["perf-headroom:ch08:t09"]
read_set:
  - src/ts/vertebra-client/src/internal/sse_events.ts
  - src/ts/vertebra-client/src/acp.ts
  - src/ts/vertebra-client/src/wasm.ts
  - src/ts/vertebra-client/src/live/index.ts
  - src/ts/vertebra-client/tests/acp.test.ts
  - src/ts/vertebra-client/tests/wasm.test.ts
  - src/ts/vertebra-client/tests/live.test.ts
files:
  - src/ts/vertebra-client/src/internal/sse_events.ts
  - src/ts/vertebra-client/src/acp.ts
  - src/ts/vertebra-client/src/wasm.ts
  - src/ts/vertebra-client/src/live/index.ts
  - src/ts/vertebra-client/tests/acp.test.ts
  - src/ts/vertebra-client/tests/wasm.test.ts
  - src/ts/vertebra-client/tests/live.test.ts
tests:
  - src/ts/vertebra-client/tests/agent/stream.test.ts
  - src/ts/vertebra-client/tests/acp.test.ts
  - src/ts/vertebra-client/tests/wasm.test.ts
  - src/ts/vertebra-client/tests/live.test.ts
estimated_loc: 160
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: sse
    resource: repo:src/ts/vertebra-client/src/internal/sse_events.ts::readSseEvents
    title: "SSE line assembly"
  - id: acp
    resource: repo:src/ts/vertebra-client/src/acp.ts::decodeSocketPayload
    title: "ACP binary frame decoding and update dispatch"
  - id: wasm
    resource: repo:src/ts/vertebra-client/src/wasm.ts::WASMClient
    title: "WASMClient.callJson encoder and decoder"
  - id: hlc
    resource: repo:src/ts/vertebra-client/src/live/index.ts::HybridLogicalClock
    title: "Hybrid logical clock receive"
tags: [cleanup, allocations, realtime]
---

# ch08:t11 — Per-Message Allocations

## Objective & Scope Boundary

Remove allocations that run once per stream line, socket frame, or call, and keep every output identical (R8.9). Each item costs nanoseconds, so this task carries no benchmark; R8.9 has no size column.

The five sites in the Contracts table are independent edits that land as one commit. The commit body lists every site with its change.

Out of scope: `TraceContext.injectHeader`, whose one-copy form changes the returned prototype for a `__proto__` input key.

## Bounded Read Manifest

- `src/internal/sse_events.ts`: the line loop in `readSseEvents` (`lineParts`).[^sse]
- `src/acp.ts`: `decodeSocketPayload` and `ACPClient.dispatchSessionUpdate`.[^acp]
- `src/wasm.ts`: `WASMClient.callJson`.[^wasm]
- `src/live/index.ts`: `HybridLogicalClock.receive` and its two callers in `LiveStateClient` that discard its result.[^hlc]

## Contracts & Edge Cases

| Site | Change | Invariant |
| --- | --- | --- |
| `readSseEvents` line loop | When `lineParts` is empty, use the slice as the line; otherwise push, join, and empty the array in place (`lineParts.length = 0`) | Lines split across chunks and held CRs join exactly as today |
| `decodeSocketPayload` | One lazily created module-level `TextDecoder` (`socketDecoder ??= new TextDecoder()`); decode an `ArrayBuffer` directly, and a view as `new Uint8Array(buffer, byteOffset, byteLength)` | Non-streaming decode, so a shared decoder keeps no state between frames |
| `dispatchSessionUpdate` | `const handlers = [...this.globalUpdateHandlers, ...(this.sessionUpdateHandlers.get(sessionId) ?? [])]` | Same snapshot before the first `await`, same order |
| `callJson` | Private readonly `TextEncoder` and `TextDecoder` fields on `WASMClient` | Same bytes in and out on both the memory and the plain branch |
| `HybridLogicalClock.receive` | Move the state update into a module-private `observeRemote(clock, remotePacked, nowMs)` that reads the remote wall time and counter from the packed value without `unpack`; `receive` calls it and returns `pack()`; the two `LiveStateClient` callers call `observeRemote` directly | `receive` keeps its signature and return value; `unpack` stays public |

## Test Matrix

Write the rows marked "new" first; each passes against the current code and after the change.

| Test | File | Assertion |
| --- | --- | --- |
| SSE framing | `tests/agent/stream.test.ts` | Existing `it.each` rows for CRLF, CR, split CRLF, split multi-byte character, and held CR pass unchanged |
| ACP binary frames (new) | `tests/acp.test.ts` | A JSON-RPC response delivered as an `ArrayBuffer`, and as a `Uint8Array` view with a non-zero `byteOffset` into a larger buffer, resolves the pending request exactly like the same text frame |
| ACP update order | `tests/acp.test.ts` | "streams session/update chunks in strict FIFO order and flushes async callbacks before prompt resolves" passes unchanged |
| WASM JSON call, memory branch (new) | `tests/wasm.test.ts` | A fake instance whose `exports` hold `memory` (a `WebAssembly.Memory`), `alloc`, and a function that writes a JSON reply and returns `(BigInt(ptr) << 32n) \| BigInt(len)` returns the parsed reply; two consecutive calls both succeed |
| WASM JSON call, plain branch (new) | `tests/wasm.test.ts` | With no `alloc`, a function returning a `Uint8Array`, a string, or an object each yields the parsed or raw value |
| HLC receive (new) | `tests/live.test.ts` | For each branch of `receive` (`nowMs` ahead of both clocks, equal wall times, remote ahead, local ahead of remote), the returned packed value and the resulting `wallMs` and `logical` match values computed by hand, including the `0xffff` counter cap |
| Live deltas | `tests/live.test.ts` | Existing delta tests pass unchanged |

## Verification

```bash
source .tmp/bench-env.sh
make lint-ts
(cd src/ts/vertebra-client && NODE_OPTIONS="--localstorage-file=${TMPDIR:-/tmp}/vertebra-vitest-localstorage" bunx vitest run --reporter=dot tests/agent/stream.test.ts tests/agent/a2a.test.ts tests/agent/mcp.test.ts tests/acp.test.ts tests/wasm.test.ts tests/live.test.ts)
```

## Acceptance Criteria

- Every new row passed against the code before this task's edits and passes after them.
- Every existing test in the listed files passes unchanged.
- One commit holds all five sites, and its body lists each site and its change.

[^sse]: repo:src/ts/vertebra-client/src/internal/sse_events.ts::readSseEvents
[^acp]: repo:src/ts/vertebra-client/src/acp.ts::decodeSocketPayload
[^wasm]: repo:src/ts/vertebra-client/src/wasm.ts::WASMClient
[^hlc]: repo:src/ts/vertebra-client/src/live/index.ts::HybridLogicalClock
