---
type: Task
id: native-hot-paths:ch11:t07
chapter_id: ch11-client-realtime
title: Event-stream reader, chat abort, subscriber dispose
description: Share one WHATWG-conformant event-stream reader, add an AbortSignal to streamChat, and add dispose to WorkflowLiveSubscriber.
status: draft
state: completed
priority: high
verification_strategy: unit
worksheet_format: full
planning_quality: standard
planning_degraded_reason: null
depends_on: ["native-hot-paths:ch11:t05"]
read_set:
  - src/ts/vertebra-client/src/agent/index.ts
  - src/ts/vertebra-client/src/live/index.ts
  - src/ts/vertebra-client/tests/agent.test.ts
  - src/ts/vertebra-client/tsup.config.ts
files:
  - src/ts/vertebra-client/src/internal/sse_events.ts
  - src/ts/vertebra-client/src/agent/index.ts
tests:
  - src/ts/vertebra-client/tests/agent.test.ts
estimated_loc: 230
plan_revision: 1
plan_commit: null
commit: 8bb5661b
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Branch hot-path and naming review, section 12 item 5
  - id: agent-ts
    resource: src/ts/vertebra-client/src/agent/index.ts
    title: consumeSseStream, consumeRpcSse, AgentStreamClient, WorkflowLiveSubscriber
tags: [typescript-client, sse, abort, lifecycle]
---
# t07 — Event-stream reader, chat abort, subscriber dispose

## Objective & Scope Boundary

Chat streams deliver every event, including multi-line and CR-terminated ones, release their reader on every exit, and can be cancelled. `WorkflowLiveSubscriber` can be torn down. [^research] The task adds `internal/sse_events.ts`, rebuilds `consumeSseStream` and `consumeRpcSse` on it, and edits `AgentStreamClient.streamChat` and `WorkflowLiveSubscriber`. It does not change `SseClient`, which wraps the browser `EventSource`.

## Bounded Read Manifest

In `agent/index.ts` read `consumeSseStream`, `consumeRpcSse`, `parseMcpJsonRpcResponse`, `A2aClient.stream`, `AgentStreamClient`, and `WorkflowLiveSubscriber`. [^agent-ts] `consumeRpcSse` already handles CR, CRLF, multi-line `data:`, abort, and reader release; its loop is the starting point for the shared reader. `tsup.config.ts` needs no new entry because the new module is internal.

## Symbol & Signature Contracts

Signatures are in chapter spec section 2.2.

`readSseEvents(response, onEvent, options)`:

- Throw `Error("Event stream has no response body")` when `response.body` is null.
- Decode UTF-8 with `stream: true`, and call `decoder.decode()` at end of stream.
- Strip one leading U+FEFF from the stream.
- Split lines on CRLF, LF, or CR. Hold a trailing CR across chunks so CRLF split over two chunks is one line end.
- A line starting with `:` is a comment. Otherwise split at the first colon and drop one leading space from the value. A line with no colon is a field name with an empty value.
- `data` appends the value to the data buffer; `event` sets the event name; other fields are ignored.
- An empty line dispatches when the data buffer is non-empty: call `onEvent(lines.join("\n"), eventName)`, then clear the buffer and the name.
- `onEvent` returning `true` stops reading.
- At end of stream, process a held CR and any final unterminated line as a complete line. Then, when `flushAtEnd` is true and the data buffer is non-empty, dispatch it. When `flushAtEnd` is unset, discard it.
- On abort, cancel the reader with `signal.reason` and reject with `signal.reason`.
- In `finally`: remove the abort listener, cancel the reader, and release the lock.
- Return the number of events dispatched.

`consumeRpcSse` keeps its signature. It calls `readSseEvents`, parses each payload with `JSON.parse`, and throws its existing "contains no complete response events" error when the count is zero and no frame completed the call. It keeps `flushAtEnd` unset.

`consumeSseStream(resp, onEvent, signal?)` calls `readSseEvents` with `flushAtEnd: true`. It passes `JSON.parse(data)` to `onEvent`, or the raw string when parsing fails. It returns silently when the body is null, as today.

`AgentStreamClient.streamChat(request, onFrame, options?)`: pass `options?.signal` into the `Request` and into `consumeSseStream`. When the response is not ok, cancel the body before throwing.

`WorkflowLiveSubscriber`: store the function returned by `liveClient.subscribe`. `dispose()` calls it once, clears `listeners`, and is safe to call again.

## Edge Cases & Error Semantics

| Input | Result |
| --- | --- |
| `data: {"a":1}\n\n` | One event `{a: 1}` |
| `data: {"a":1}\r\n\r\n` and `data: {"a":1}\r\r` | One event each |
| `data: {\ndata: "a":1}\n\n` | One event `{a: 1}` |
| CRLF split across two chunks | One line end; no empty event |
| A three-byte character split across chunks | Decoded correctly |
| `: keep-alive\n\n` | No event |
| `event: token\ndata: 1\n\n` | Chat receives `1`; the RPC reader receives event name `token` |
| Chat stream ends with `data: {"done":true}` and no newline | One event, because chat sets `flushAtEnd` |
| RPC stream ends inside an event | The partial event is discarded |
| `onFrame` throws on the first event | The error propagates; `response.body.locked` is `false` |
| Signal aborted before the call | Rejects with `signal.reason`; no transport call completes a read |
| Signal aborted mid-stream | Rejects with `signal.reason`; the underlying source `cancel` runs |
| `dispose()` then a delta | No listener call |

## Public-Seam Test Blueprint

In `tests/agent.test.ts`, add `describe("AgentStreamClient.streamChat")`. Build responses from a `ReadableStream` whose chunks are given byte arrays and whose `cancel` is a `vi.fn()`. Drive every row of the table above through `new AgentStreamClient({ transport })`, asserting on the frames passed to `onFrame`.

- Reader release: after a throwing `onFrame`, assert `resp.body?.locked === false` and that the stream `cancel` spy ran.
- Abort: start a stream that never ends, abort the controller, assert the promise rejects with the abort reason and the `cancel` spy ran.
- The request passed to `transport` has `signal.aborted === true` after the abort.
- Existing MCP and A2A streaming tests pass unchanged; add one MCP case with a CR-only stream to prove the shared reader serves `parseMcpJsonRpcResponse`.
- `WorkflowLiveSubscriber`: subscribe a `vi.fn()`, apply a delta, `dispose()`, apply another delta. The listener is called once. Pass in a `LiveStateClient` and assert its own later `subscribe` listeners still fire.

## Verification

Run from `src/ts/vertebra-client`:

```bash
bunx vitest run tests/agent.test.ts
bunx biome check . && bunx tsc --noEmit
```

## Acceptance Criteria

- Every blueprint test passes.
- `agent/index.ts` contains one line-splitting loop fewer: `consumeSseStream` and `consumeRpcSse` hold no `matchAll` or `split("\n")` of their own.
- Measurement: the table rows for CR endings, multi-line data, the unterminated final frame, and reader release fail on the unchanged source (4 failures) and pass after the change (0 failures). Record the failing test names under Notes & Discoveries.

## Notes & Discoveries

- WHATWG discards an event that is not followed by a blank line at end of stream. Chat sets `flushAtEnd` so a final frame is not lost when a proxy trims the trailing newline. This choice is listed in `planner-notes.md` under Open Questions.
- Measured with `bunx vitest run tests/agent.test.ts`: the unchanged source fails 8 of 47 tests and the changed source fails 0 of 47. The four acceptance rows fail before the change: `delivers frames for CR line ends`, `delivers frames for multi-line data`, `delivers frames for an unterminated final frame`, and `releases the reader when onFrame throws`. The other four failures before the change are `cancels the body of a failed response`, both abort tests (each times out at 5000 ms), and `WorkflowLiveSubscriber.dispose`.
- The unchanged `consumeSseStream` calls `onFrame` a second time with the raw string when `onFrame` throws, because the call sits inside the `JSON.parse` `try`. The reader-release test asserts one call.
- `readSseEvents` counts the event whose `onEvent` returns `true`, so `consumeRpcSse` throws its "contains no complete response events" error on a zero count alone.
- `TextDecoder` strips the leading U+FEFF by default; `readSseEvents` relies on that and a test covers it.
- A response with a null body on a JSON-RPC stream now raises `Event stream has no response body` in place of `JSON-RPC stream has no response body`. No test or caller matches on the old text.
- A `data` line with an empty value followed by a blank line reaches chat `onFrame` as `""`. The unchanged source skipped empty payloads.

[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 12 item 5.
[^agent-ts]: [`agent/index.ts`](../../../../../../../src/ts/vertebra-client/src/agent/index.ts).
