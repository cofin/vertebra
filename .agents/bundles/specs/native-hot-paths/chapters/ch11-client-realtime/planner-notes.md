# Planner notes: ch11-client-realtime

## Files Written

- `chapters/ch11-client-realtime/spec.md`
- `chapters/ch11-client-realtime/tasks/t01-backoff-jitter-and-stable-reset.md`
- `chapters/ch11-client-realtime/tasks/t02-offline-queue-by-field.md`
- `chapters/ch11-client-realtime/tasks/t03-live-batch-apply-and-notify.md`
- `chapters/ch11-client-realtime/tasks/t04-snapshot-ordering.md`
- `chapters/ch11-client-realtime/tasks/t05-mcp-header-and-schema-caching.md`
- `chapters/ch11-client-realtime/tasks/t06-http-client-auth-path.md`
- `chapters/ch11-client-realtime/tasks/t07-sse-event-reader-and-chat-abort.md`
- `chapters/ch11-client-realtime/tasks/t08-websocket-pruning-and-binary-liveness.md`
- `chapters/ch11-client-realtime/tasks/t09-docs-and-bundle-rebuild.md`
- `chapters/ch11-client-realtime/planner-notes.md`

## Task Summaries

- t01 (brief item 1): equal jitter after the cap in `computeBackoffDelay`; `ReconnectScheduler` resets attempts only after `stableConnectionMs` of open time; callers in `websocket.ts`, `sse.ts`, `hmr/index.ts`. About 150 LOC. No dependencies.
- t02 (item 3): `OfflineDeltaQueue` keyed by field id, last write wins, capped at 256 entries; `maxOfflineDeltas` option. About 90 LOC. No dependencies.
- t03 (item 2): key to field id cache, `BatchPatch` apply with one copy and one notify, no copy or notify for unchanged values or equal snapshots. About 170 LOC. Depends on t02.
- t04 (item 5, SUSPECTED snapshot overwrite): reproducing test first; flush before `SyncRequest`; snapshot keeps fields written after the matching sync mark and sends one follow-up sync. About 120 LOC. Depends on t03.
- t05 (item 4, MCP): reserved headers filtered in the `McpClient` constructor, one header copy per request, schema walk cached by schema object, one `McpClient` per endpoint in `registerWebMCPTools`. About 120 LOC. No dependencies.
- t06 (item 4, HTTP): cached base URL parse in `HttpClient`, in-place `authorization` header, synchronous fast path in `waitForSignal`. About 90 LOC. Depends on t01 (shared test file).
- t07 (item 5): new `internal/sse_events.ts` reader shared by `consumeSseStream` and `consumeRpcSse`; `streamChat` `AbortSignal`; `WorkflowLiveSubscriber.dispose()`. About 230 LOC. Depends on t05.
- t08 (item 5, `lastEventIds` and SUSPECTED binary heartbeat): prune on unsubscribe; reproducing test first; `binaryHeartbeat` probe with local timeout and reconnect; LiveState passes a `SyncRequest` probe. About 160 LOC. Depends on t01 and t04.
- t09: docs, two knowledge chapters, and `bun run build` to regenerate the ignored bundle. About 80 LOC. Depends on t01 through t08.

## Root Spec Issues

- **No server emits `BATCH_PATCH`.** `src/py/vertebra/framework/live.py` encodes and decodes `[0x08, state_id, timestamp_ns, value]`, and `LiveStateRoom.broadcast_pending` sends one frame per field. No Rust source references the opcode. t03 makes the client accept it with `value` as an object keyed by field name. The saving appears only when a server chapter (ch08 owns the LiveState ingress) emits one `BATCH_PATCH` for a multi-field drain and adopts that value layout. The root Shared Contracts table needs this row.
- **`SYNC_RESPONSE` carries no per-field timestamps** (`[0x05, state_id, value]`). t04 orders snapshots against local writes with a client-side sync mark and a follow-up sync. A remote delta that overtakes a snapshot on the wire cannot be ordered exactly without timestamps in the snapshot. A wire extension belongs to the chapter that owns `live.py` and the Rust protocol.
- **No lightweight binary ping exists.** t08 probes with `SyncRequest`, which costs the server one snapshot encode per quiet interval per client. A reply-only ping opcode on the ingress (ch08) would remove that cost; the client hook `binaryHeartbeat` already takes any frame.
- **Shared files with ch01**: `src/ts/vertebra-client/src/agent/index.ts`, `src/ts/vertebra-client/tests/agent.test.ts`, and `docs/reference/typescript-client.md` are renamed by ch01 and edited here by t05, t07, and t09. The chapter dependency covers the order.
- **Shared files with ch08**: `docs/usage/queues-and-realtime.md` and `.agents/bundles/knowledge/domains/framework/live-state.md` are edited by t09 and plausibly by ch08. `.agents/bundles/knowledge/patterns/typescript/client-and-adapter-subpaths.md` is edited only here.
- **t09 writes outside the planner brief's owned paths** (`docs/**` and two knowledge chapters). The root spec lists `docs/reference/typescript-client.md` and `docs/usage/queues-and-realtime.md` in its documentation plan without an owner.
- **ch01 leaves two TypeScript names unspecified** in the brief's rename table: the `MCP_MODERN_ERRORS` constant and the private `legacy` field of `A2aClient`. This chapter's worksheets avoid naming them.

## Open Questions

- **End-of-stream flush for chat.** The brief calls the dropped final line a bug. WHATWG says an event not followed by a blank line is discarded at end of stream. t07 follows WHATWG for line endings and fields, and sets `flushAtEnd` for `streamChat` only, so a final `data:` frame is delivered when a proxy trims the trailing newline. The risk is a truncated JSON payload delivered as a raw string. JSON-RPC streams stay strict. Flipping one flag selects strict behavior for chat.
- **Jitter form.** t01 uses equal jitter, range `[cap / 2, cap]`. Full jitter, range `[0, cap]`, spreads more and allows near-immediate retries that each mint a ticket.
- **Stable period default.** `stableConnectionMs` defaults to 5000 ms. No measured server-side reject latency backs that number.
- **Heartbeat finding is confirmed by reading, not by running.** `attachSocket` starts the heartbeat only when `onBinaryMessage` is unset. Whether it bites in production depends on half-open sockets, which the Rust ping ticker closes on the server side only. t08 records the reproducing test result.
- **Snapshot finding is confirmed by reading, not by running.** `onConnectionChange` sends `SyncRequest` before the flush, and the existing ticket transport test asserts that order. t04 changes that assertion to `[FieldSet, SyncRequest]`.
- **`HttpClient` retry floor.** `computeBackoffDelay` also times HTTP retries, so their minimum delay halves under equal jitter.
- **Reconnect ceiling.** With t01, a server that always accepts then closes exhausts `maxReconnectAttempts` (default 20) and the client stops. Before the change it retried forever at base delay.
