---
type: Spec
parent_flow: limitations-and-support
chapter_id: ch07-ts-sdk-core
title: "Make client requests and realtime protocols safe to resume"
description: "Prevent unintended replays, isolate cancellation and validate incoming client data before delivery."
status: stable
state: completed
planning_status: complete
depends_on_chapters: []
replan_trigger: null
current_task: t01
planning_quality: standard
planning_degraded_reason: null
kind: Spec
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
last_reviewed_commit: null
created_at: 2026-12-19T02:11:54Z
tags: [typescript, client, realtime]
sources:
  - id: http
    resource: "repo:src/ts/vertebra-client/src/client/client.ts::HttpClient"
    title: "Request preparation and retries"
  - id: events
    resource: "repo:src/ts/vertebra-client/src/sse.ts::SseClient"
    title: "Browser event delivery"
  - id: mcp
    resource: "repo:src/ts/vertebra-client/src/agent/mcp.ts::MCPClient"
    title: "Shared negotiation"
  - id: abort
    resource: "repo:src/ts/vertebra-client/src/internal/abort.ts::raceWithAbort"
    title: "Caller cancellation"
  - id: live
    resource: "repo:src/ts/vertebra-client/src/live/index.ts::LiveStateClient"
    title: "State and transport ownership"
  - id: wasm
    resource: "repo:src/ts/vertebra-client/src/wasm.ts::WASMClient"
    title: "Guest memory ownership"
  - id: arrow
    resource: "repo:src/ts/vertebra-client/src/arrow.ts::ArrowStreamClient"
    title: "IPC prefix detection"
---
# Make client requests and realtime protocols safe to resume

## 1. Specification, Context & Provenance

<!-- truth: start -->
A failed request must not repeat a mutation without permission. Request preparation currently grants retries to non-bearer calls regardless of method.[^http]

The browser event client separates a resume cursor from explicit payload keys.[^events] Shared negotiation instead takes the first caller's signal.[^mcp] Keep that caller from canceling independent work.[^abort]

Live updates use compact field identifiers.[^live] Validate them before changing state. Guest results can reference mutable memory, and Arrow files carry padding outside the magic bytes.[^wasm][^arrow]
<!-- truth: end -->

This chapter implements R6 from the [root specification](../../spec.md). Framework bindings consume these contracts in chapter 7.

## 2. Requirements, Concrete Contracts & Architecture

- **R6.1 Requests.** A replay needs a reusable body and GET, HEAD, a nonblank idempotency key or explicit permission. A false override wins. Apply the same origin checks to injected and native fetch. Server-side socket URLs require a base.
- **R6.2 Bytes.** Return independent guest results. Free only under the declared ownership ABI. Distinguish six magic bytes from two padding bytes and the IPC stream marker.
- **R6.3 Realtime.** Reject failed or non-event fetch responses. Pause and abort release resources. Resume from the event cursor without dropping distinct deliveries carrying the same inherited ID. Bound socket opening time. Refuse ambiguous state updates and recheck storage misses.
- **R6.4 Agents.** Cancel a waiter without canceling shared negotiation. Fall back only during protocol discovery. Keep typed A2A errors and chat metadata. Bind workflow topics to rooms. Limit ACP work and validate A2UI versions, paths and expansion while retaining configured custom catalogs.
- **R6.5 Browser integrations.** Validate tools before registration. Preserve conflicting edits in the APEX queue. Replace trace headers case-insensitively. Release only owned listeners, transports and timers.

### Alternatives Considered

Higher scores mean more policy behind one call and fewer places to change. Adapter counts cover cancellation around `repo:src/ts/vertebra-client/src/agent/mcp.ts::MCPClient` and `repo:src/ts/vertebra-client/src/internal/abort.ts::raceWithAbort`.[^mcp][^abort]

| Shape | Depth / 5 | Locality / 5 | Added adapters | Result |
| --- | --- | --- | --- | --- |
| Client-owned handshake with a separate wait per caller | 5 | 5 | 0 | Choose. One session survives independent aborts. |
| First caller owns the handshake | 2 | 5 | 0 | Reject. Aborting one call fails all waiters. |
| Session wrapper per caller | 3 | 2 | 1 | Reject. Concurrent clients repeat initialization and teardown. |

### Non-Goals

Keep the runtime dependency-free. Leave Arrow table decoding, guest execution limits, durable offline storage and framework caches outside this chapter. Native EventSource does not expose response headers. Check media types in fetch readers only.

### Failure Modes

Reject invalid input before callbacks or state changes. Keep caller abort distinct from network failure. Ignore stale completions after disposal. A borrowed transport stays open when its subscriber leaves. Do not include raw response bodies in exception messages.

## 3. Documentation & OKF Knowledge Plan

Update option comments with each contract. Give chapter 7 the test names and remaining browser restrictions for `.agents/bundles/knowledge/domains/frontend/typescript-client-limitations.md` and `docs/changelog/index.md`. Keep publication edits with that chapter.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Tasks | Observable acceptance |
| --- | --- | --- |
| R6.1 | t01, t02, t03, t04 | A consumed body sends once. A foreign target receives no injected token. Missing server base throws. |
| R6.2 | t05, t06 | Guest memory reuse cannot alter returned bytes. Split IPC prefixes match buffered input. |
| R6.3 | t07, t08, t09, t10 | Two inherited IDs deliver twice. Control frames bypass data handlers. Timers stop on close. |
| R6.3 | t11, t12 | Invalid updates preserve snapshots. A later storage write becomes visible. |
| R6.4 | t13, t14, t15, t16, t17 | One handshake serves surviving calls. Errors retain status. Room teardown leaves borrowed connections intact. |
| R6.4 | t18, t19, t20, t21, t22 | Unsupported calls send nothing. Slow handlers time out. Invalid UI updates leave prior state intact. |
| R6.5 | t23, t24, t25 | Invalid tools never register. Conflicts retain edits. Exactly one child trace header leaves the client. |
| R6.5 | t26, t27, t28 | Replacing or disposing integrations leaves no stale callback or timer. |

## 5. Implementation Plan

- [x] [53b0e2f2] t01 — Prevent unsafe HTTP replays (tasks/t01-retry.md)
- [x] [53b0e2f2] t02 — Preserve fetch options across realms (tasks/t02-csrf-fetch.md)
- [x] [53b0e2f2] t03 — Apply CSRF policy to HTTP attempts (tasks/t03-csrf-client.md)
- [x] [53b0e2f2] t04 — Require a WebSocket base outside browsers (tasks/t04-router.md)
- [x] [53b0e2f2] t05 — Copy results before releasing guest memory (tasks/t05-wasm.md)
- [x] [53b0e2f2] t06 — Separate Arrow file magic from padding (tasks/t06-arrow.md)
- [x] [53b0e2f2] t07 — Retain recently observed event keys (tasks/t07-keys.md)
- [x] [53b0e2f2] t08 — Reject invalid fetch event streams (tasks/t08-event-parser.md)
- [x] [53b0e2f2] t09 — Pause and resume EventSource subscriptions (tasks/t09-event-client.md)
- [x] [53b0e2f2] t10 — Bound socket attempts and handle control frames (tasks/t10-socket.md)
- [x] [53b0e2f2] t11 — Reject ambiguous live updates before changing state (tasks/t11-live.md)
- [x] [53b0e2f2] t12 — Refresh persistent session misses (tasks/t12-store.md)
- [x] [08cea3cd] t13 — Isolate MCP negotiation from caller abort (tasks/t13-mcp-connect.md)
- [x] [08cea3cd] t14 — Constrain session fallback and forward call options (tasks/t14-mcp-session.md)
- [x] [08cea3cd] t15 — Preserve typed A2A failures (tasks/t15-a2a.md)
- [x] [08cea3cd] t16 — Preserve chat event metadata and cancellation (tasks/t16-agent-stream.md)
- [x] [08cea3cd] t17 — Bind workflow subscriptions to their room (tasks/t17-workflow.md)
- [x] [08cea3cd] t18 — Enforce negotiated ACP capabilities (tasks/t18-acp-version.md)
- [x] [08cea3cd] t19 — Bound ACP notification work (tasks/t19-acp-limits.md)
- [x] [08cea3cd] t20 — Validate A2UI updates atomically (tasks/t20-a2ui-validation.md)
- [x] [08cea3cd] t21 — Reject invalid model paths without partial writes (tasks/t21-a2ui-paths.md)
- [x] [08cea3cd] t22 — Limit projected A2UI trees (tasks/t22-a2ui-render.md)
- [x] [08cea3cd] t23 — Validate browser tools before registration (tasks/t23-webmcp.md)
- [x] [08cea3cd] t24 — Expose APEX row mutations and conflicts (tasks/t24-apex.md)
- [x] [08cea3cd] t25 — Validate and replace trace headers consistently (tasks/t25-trace.md)
- [x] [08cea3cd] t26 — Release stale hot reload connections (tasks/t26-hmr.md)
- [x] [08cea3cd] t27 — Keep HTMX headers and teardown scoped (tasks/t27-htmx.md)
- [x] [08cea3cd] t28 — Cancel stale manifest polls on shutdown (tasks/t28-vite.md)
Follow worksheet dependencies. Tasks sharing the realtime suite run in order. Use fake clocks and deferred responses to control completion order. Run the focused checks in each worksheet, then verify the complete client and its exported types.

```sh
make lint-ts && make ts-test
(cd src/ts/vertebra-client && bun run build)
```

## 6. Current State & Remaining Plan Snapshot

All worksheets are pending. Start after chapter 5 passes review. Pass the public behavior checks and build before the framework work begins. The root release checks still apply.
