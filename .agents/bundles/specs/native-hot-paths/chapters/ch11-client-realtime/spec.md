---
type: Spec
flow_id: native-hot-paths
title: Client realtime and agent SDK fixes
description: Fix reconnect jitter, LiveState batching and ordering, offline queue growth, MCP and HTTP per-request waste, and SSE consumption in the TypeScript client.
status: draft
state: completed
planning_quality: standard
planning_degraded_reason: null
has_chapters: false
parent_flow: native-hot-paths
chapter_id: ch11-client-realtime
planning_status: complete
depends_on_chapters: [ch01-protocol-naming]
replan_trigger: null
plan_revision: 1
plan_commit: null
current_task: null
last_verified_checkpoint: 8bb5661b
last_reviewed_commit: "b4dcd32a2e2f7a6b17bbd5ea86e0c2239840c450"
generated: {by: flow/0.35.0, at: "2026-11-29T03:28:44Z"}
verified: []
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Branch hot-path and naming review, section 12
  - id: root-spec
    resource: .agents/bundles/specs/native-hot-paths/spec.md
    title: Root spec, requirements R11 and R13
  - id: client-subpaths
    resource: .agents/bundles/knowledge/patterns/typescript/client-and-adapter-subpaths.md
    title: Client SDK root exports, subpaths, and build entries
  - id: live-py
    resource: src/py/vertebra/framework/live.py::StateDeltaFrame
    title: Python LiveState frame encoder and room
  - id: ws-mount
    resource: src/rs/vertebra-http/src/ws_mount.rs
    title: Rust WebSocket mount ping and idle watchdog
tags: [typescript-client, realtime, livestate, reconnect, sse, mcp]
---
# Client realtime and agent SDK fixes

<!-- truth: start -->
- Reconnect delays are jittered after the cap, and attempts reset only after a connection stays open for `stableConnectionMs`.
- `LiveStateClient` applies one inbound message with at most one state copy and one notification, handles `BatchPatch`, and caches key to field id.
- `OfflineDeltaQueue` holds one delta per field and is bounded.
- On connect the client flushes queued deltas before `SyncRequest`, and a snapshot never overwrites a field written locally after that request.
- `McpClient` filters reserved headers once, walks each tool schema once, and `registerWebMCPTools` keeps one `McpClient` per endpoint.
- `HttpClient` parses its base URL once.
- Chat and JSON-RPC streams share one event-stream reader that follows the WHATWG line and field rules and always releases the reader.
- `streamChat` takes an `AbortSignal`; `WorkflowLiveSubscriber` has `dispose()`; `WebSocketClient` prunes `lastEventIds` and probes liveness in binary mode.
- The Python and Rust servers define `BATCH_PATCH` and never send it today.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 What changes

The TypeScript client stops synchronized reconnect storms, per-frame state churn, unbounded offline queues, per-request header and URL work, and lost or leaked SSE streams. [^research] This chapter delivers root requirement R11 with R13 evidence. [^root-spec]

### 1.2 Baseline

Work starts after `ch01-protocol-naming` is completed and reviewed. ch01 renames symbols in `src/agent/index.ts`. This chapter uses the names in the table below.

| Name before ch01 | Name used here |
| --- | --- |
| `MCP_LEGACY_VERSIONS` | `MCP_SESSION_VERSIONS` |
| `McpMode` values `"modern"`, `"legacy"` | `"stateless"`, `"session"` |
| `McpClient` field `legacy` | `sessionMode` |
| `LEGACY_MCP_NAMES` | `MCP_SESSION_NAMES` |
| A2A dialect `"legacy"` | `"0.3"` |
| `A2A_LEGACY_METHODS` | `A2A_V03_METHODS` |

### 1.3 Findings verified against the code

| Brief item | Verified state at `dd43135e` | Task |
| --- | --- | --- |
| 1 jitter before cap | `computeBackoffDelay` adds jitter, then applies `Math.min`. Delays equal the cap once the exponent passes it. | t01 |
| 1 reset on open | `WebSocketClient`, `SseClient`, and `HotReloadClient` call `reconnect.reset()` in their open handlers. | t01 |
| 2 per-frame copy and notify | `applyServerDelta` spreads state and notifies per frame, including echoes of local writes. | t03 |
| 2 key re-hash | `mutate` calls `fnv1aFieldId(key)` on every write. | t03 |
| 2 `BatchPatch` dropped | `applyServerDelta` returns `false` for opcode `0x08`. | t03 |
| 3 offline queue | `OfflineDeltaQueue` is a plain array with no cap and no per-field merge. | t02 |
| 4 MCP headers | `requestHeaders` copies and filters configured headers, then copies twice more through `TraceContext.injectHeader`. | t05 |
| 4 schema walk | `sendJsonRpc` runs `mcpParameterHeaders` on every `tools/call` that passes `inputSchema`. | t05 |
| 4 client per call | `registerWebMCPTools` builds a new `McpClient` inside every `execute`. | t05 |
| 4 URL parses | `verifyAuthTarget` parses the base URL and target URL on every authenticated call. | t06 |
| 5 `consumeSseStream` | Splits on LF only, dispatches per line, drops a final unterminated line, and never releases the reader. | t07 |
| 5 `streamChat` signal | No `AbortSignal` parameter exists. | t07 |
| 5 `WorkflowLiveSubscriber` | The `liveClient.subscribe` cleanup is discarded and no `dispose` exists. | t07 |
| 5 `lastEventIds` | Entries are set for any inbound topic and never deleted. | t08 |
| 5 binary heartbeat (SUSPECTED) | `startHeartbeat` runs only when `onBinaryMessage` is unset. A reproducing test comes first. | t08 |
| 5 snapshot overwrite (SUSPECTED) | `onConnectionChange` sends `SyncRequest` before flushing the queue, and the snapshot replaces state. A reproducing test comes first. | t04 |

### 1.4 Server facts that shape the client

- Python encodes `BATCH_PATCH` as `[0x08, state_id, timestamp_ns, value]` and decodes it with arity 4. [^live-py]
- No Python or Rust code path emits `BATCH_PATCH`. `LiveStateRoom.broadcast_pending` sends one frame per field.
- `SYNC_RESPONSE` is `[0x05, state_id, value]` and carries no timestamps.
- The server returns nothing when it rejects a stale delta.
- The Rust mount sends protocol-level pings and closes idle sockets. [^ws-mount] Browser JavaScript cannot observe those pings.

### 1.5 Knowledge and skills

Executors read `.agents/skills/typescript-client/SKILL.md` and `.agents/skills/review-typescript-client/SKILL.md`. Suppression `FP-TS-01` allows hand-rolled backoff in this package. [^client-subpaths]

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Requirements

- **R11.1**: Backoff jitter applies after the cap, and attempts reset only after a stable open period.
- **R11.2**: One inbound LiveState message causes at most one state copy and one notification; `BatchPatch` applies; key to field id is cached.
- **R11.3**: The offline delta queue is keyed by field and bounded.
- **R11.4**: MCP reserved-header filtering, schema walks, WebMCP client construction, and the HTTP base URL parse each happen once.
- **R11.5a**: Event-stream reading follows WHATWG line and field rules, flushes at end of stream, and releases the reader on every exit.
- **R11.5b**: `streamChat` accepts an `AbortSignal`.
- **R11.5c**: `lastEventIds` holds entries only for subscribed topics.
- **R11.5d**: `WorkflowLiveSubscriber.dispose()` releases its `LiveStateClient` subscription.
- **R11.5e**: Binary WebSocket mode detects a dead connection.
- **R11.5f**: A snapshot does not overwrite a field written locally after the matching `SyncRequest`.
- **R11.6**: Docs and knowledge describe the new options, and `bun run build` regenerates the local bundle.

### 2.2 Contracts

All paths are under `src/ts/vertebra-client/src/`.

```typescript
// client/retry.ts — equal jitter: result is in [capped / 2, capped]
export function computeBackoffDelay(attempt: number, baseDelayMs: number, maxDelayMs = 30_000): number;

// internal/reconnect.ts
export class ReconnectScheduler {
  constructor(maxAttempts: number, baseDelayMs: number, maxDelayMs: number, stableAfterMs?: number);
  schedule(onRetry: () => void): boolean;
  opened(): void;
  closed(): void;
  cancel(): void;
}

// websocket.ts — additions to WebSocketClientOptions
stableConnectionMs?: number;
binaryHeartbeat?: () => WebSocketBinaryFrame;

// sse.ts — addition to SseClientOptions
stableConnectionMs?: number;

// live/index.ts
export class OfflineDeltaQueue {
  constructor(maxEntries?: number);
  enqueue(delta: StateDeltaMessage): void;
  drain(): StateDeltaMessage[];
  get size(): number;
}
// LiveStateClient constructor options gain: maxOfflineDeltas?: number

// internal/sse_events.ts
export interface SseEventReadOptions {
  signal?: AbortSignal;
  flushAtEnd?: boolean;
}
export function readSseEvents(
  response: Response,
  onEvent: (data: string, eventName: string) => boolean | undefined | Promise<boolean | undefined>,
  options?: SseEventReadOptions,
): Promise<number>;

// agent/index.ts
AgentStreamClient.streamChat(request, onFrame, options?: { signal?: AbortSignal }): Promise<void>;
WorkflowLiveSubscriber.dispose(): void;
```

| Constant | Value | Reason |
| --- | --- | --- |
| Default `stableAfterMs` | 5000 | Longer than a ticket-reject round trip, shorter than a user-visible stall |
| Default `maxEntries` | 256 | Matches Python `LiveState._max_pending_deltas` |

`ReconnectScheduler.reset()` is removed. `stableConnectionMs: 0` resets attempts as soon as the socket opens.

### 2.3 `BatchPatch` message contract

The decoded message is `{ opcode: StateOpcode.BatchPatch, stateId, timestampNs, value }`. `value` is a plain object keyed by field name, the same shape as a `SyncResponse` value. Every field shares `timestampNs`. Each field is accepted or rejected by the per-field last-write-wins rule. Deletions travel as `FieldDelete` frames.

### 2.4 Sync ordering design

`LiveStateClient` gains a private `syncRequestFrame()` and a private `requestSync()` that sends that frame. They serve the connect, the follow-up, and the liveness probe.

1. On connect the client flushes the offline queue, then sends `SyncRequest`.
2. `syncRequestFrame()` appends the current packed HLC to a first-in, first-out list of sync marks and returns the encoded frame.
3. The server answers sync requests in order, so each arriving snapshot removes the oldest mark and uses it.
4. A field whose local timestamp is greater than that mark keeps its local value.
5. If any field was kept, the client sends one more `SyncRequest`.
6. The follow-up snapshot reflects how the server resolved those writes, so the client converges even when the server silently rejected one.
7. A disconnect clears the list. A snapshot that arrives with an empty list replaces state in full.

### 2.5 Caller to collaborator map

`WebSocketClient` → `ReconnectScheduler` → `computeBackoffDelay`. `LiveStateClient.connectTransport` → `WebSocketClient` (binary mode, `binaryHeartbeat`) → codec. `registerWebMCPTools` → shared `McpClient` → `transport`. `AgentStreamClient.streamChat` and `consumeRpcSse` → `readSseEvents`.

### 2.6 Edge cases and failure modes

| Case | Required behavior |
| --- | --- |
| Server accepts the socket, then closes within the stable period | Attempts keep counting; delay grows to the cap; the client stops at `maxReconnectAttempts` |
| Exponent overflows to `Infinity` | Delay is within `[maxDelayMs / 2, maxDelayMs]` |
| Echo of a local write with an equal value | Timestamp is recorded; no copy and no notification |
| `BatchPatch` with some fields older than local | Newer fields apply; older fields are skipped; one notification |
| Queue at capacity receives a new field | The oldest entry is evicted |
| Stream ends with a held CR or a split multi-byte character | The decoder and the line buffer are flushed before the reader is released |
| Stream ends inside an event with `flushAtEnd` unset | The pending event is discarded, per WHATWG |
| `onEvent` throws | The reader is cancelled and released; the error propagates |
| Abort during `streamChat` | The promise rejects with `signal.reason`; the reader is released |
| Late frame for an unsubscribed topic | No `lastEventIds` entry is created |
| Binary socket goes silent past `heartbeatTimeoutMs` | The attempt ends locally with code 4000 and a reconnect is scheduled |
| Binary mode without `binaryHeartbeat` | No probe and no timeout; behavior is unchanged |

### 2.7 Alternatives considered

Full jitter was set aside because a near-zero delay still lets many clients mint tickets at once. Per-field timestamps inside `SyncResponse` would give exact ordering, and they need a server wire change outside this chapter. A passive binary watchdog was set aside because protocol pings are invisible to browser code.

## 3. Documentation & OKF Knowledge Plan

[4/4 files documented]

- `docs/reference/typescript-client.md` — `computeBackoffDelay` range, new options, `streamChat` signal, `dispose`, `BatchPatch` handling, bounded `OfflineDeltaQueue`.
- `docs/usage/queues-and-realtime.md` — connect ordering and binary liveness for authenticated LiveState.
- `.agents/bundles/knowledge/patterns/typescript/client-and-adapter-subpaths.md` — reconnect, sync ordering, and the internal event-stream reader.
- `.agents/bundles/knowledge/domains/framework/live-state.md` — the client `BatchPatch` value layout and that servers do not emit it yet.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Brief item | Task |
| --- | --- | --- |
| R11.1 | 1 | t01 |
| R11.3 | 3 | t02 |
| R11.2 | 2 | t03 |
| R11.5f | 5 (SUSPECTED snapshot) | t04 |
| R11.4 | 4 (MCP, WebMCP) | t05 |
| R11.4 | 4 (HTTP client) | t06 |
| R11.5a, R11.5b, R11.5d | 5 (SSE, signal, dispose) | t07 |
| R11.5c, R11.5e | 5 (`lastEventIds`, SUSPECTED heartbeat) | t08 |
| R11.6 | docs and bundle | t09 |
| R13 | all | t01 through t08 each carry a public-seam test and a measurement |

## 5. Implementation Plan

- [x] [8bb5661b] t01 — Jitter after cap and stable-open reset (tasks/t01-backoff-jitter-and-stable-reset.md)
- [x] [8bb5661b] t02 — Offline delta queue keyed by field (tasks/t02-offline-queue-by-field.md)
- [x] [8bb5661b] t03 — LiveState batch apply and single notify (tasks/t03-live-batch-apply-and-notify.md)
- [x] [8bb5661b] t04 — Snapshot ordering against local writes (tasks/t04-snapshot-ordering.md)
- [x] [8bb5661b] t05 — MCP header and schema caching (tasks/t05-mcp-header-and-schema-caching.md)
- [x] [8bb5661b] t06 — HttpClient auth-path caching (tasks/t06-http-client-auth-path.md)
- [x] [8bb5661b] t07 — Event-stream reader, chat abort, subscriber dispose (tasks/t07-sse-event-reader-and-chat-abort.md)
- [x] [8bb5661b] t08 — Topic pruning and binary liveness (tasks/t08-websocket-pruning-and-binary-liveness.md)
- [x] [8bb5661b] t09 — Docs, knowledge, and bundle rebuild (tasks/t09-docs-and-bundle-rebuild.md)

### Task order

| Task | Depends on | Shared file that forces the order |
| --- | --- | --- |
| t01 | none | |
| t02 | none | |
| t03 | t02 | `live/index.ts` |
| t04 | t03 | `live/index.ts` |
| t05 | none | |
| t06 | t01 | `tests/unit/client.test.ts` |
| t07 | t05 | `agent/index.ts` |
| t08 | t01, t04 | `websocket.ts`, `live/index.ts` |
| t09 | t01 through t08 | |

t01, t02, and t05 can run in parallel.

### Chapter Recovery Checkpoint

Run from `src/ts/vertebra-client`. The whole Vitest suite for this package finishes well inside the 60 second budget.

```bash
bunx biome check . && bunx tsc --noEmit
bunx vitest run tests/unit/client.test.ts tests/realtime.test.ts tests/live.test.ts tests/agent.test.ts
```

## 6. Current State & Remaining Plan Snapshot

All nine tasks are completed in `8bb5661b`. The built bundle under `src/py/vertebra/server/_js/bundle/` is ignored by Git and regenerated by `bun run build`. Two items remain for the root spec: no server emits `BATCH_PATCH`, and `SYNC_RESPONSE` carries no per-field timestamps.

[^research]: [Branch hot-path and naming review](../../../../research/native-hot-paths_20261128.md), section 12.
[^root-spec]: [Root spec](../../spec.md), requirements R11 and R13.
[^client-subpaths]: [Client SDK root exports, subpaths, and build entries](../../../../knowledge/patterns/typescript/client-and-adapter-subpaths.md).
[^live-py]: [`live.py`](../../../../../../src/py/vertebra/framework/live.py), `StateDeltaFrame.encode` and `_OPCODE_ARITY`.
[^ws-mount]: [`ws_mount.rs`](../../../../../../src/rs/vertebra-http/src/ws_mount.rs), ping ticker and idle timeout.
