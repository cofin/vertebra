# Planner notes: ch04-a2a-request-path

## Files Written

- `chapters/ch04-a2a-request-path/spec.md`
- `chapters/ch04-a2a-request-path/tasks/t01-sorted-json-encode.md`
- `chapters/ch04-a2a-request-path/tasks/t02-task-store-indexes.md`
- `chapters/ch04-a2a-request-path/tasks/t03-protojson-wire-structs.md`
- `chapters/ch04-a2a-request-path/tasks/t04-controller-stream-expiry.md`
- `chapters/ch04-a2a-request-path/tasks/t05-event-driven-task-streams.md`
- `chapters/ch04-a2a-request-path/tasks/t06-webhook-delivery-queue.md`
- `chapters/ch04-a2a-request-path/tasks/t07-service-request-costs.md`
- `chapters/ch04-a2a-request-path/tasks/t08-sdk-model-operations.md`
- `chapters/ch04-a2a-request-path/tasks/t09-route-request-plumbing.md`
- `chapters/ch04-a2a-request-path/tasks/t10-json-bindings-on-wire-structs.md`
- `chapters/ch04-a2a-request-path/tasks/t11-agent-card-memo.md`
- `chapters/ch04-a2a-request-path/tasks/t12-plugin-lifecycle-and-docs.md`
- `chapters/ch04-a2a-request-path/planner-notes.md`

## Task Summaries

| Task | Title | Production files | LOC | Depends on | Brief items |
| --- | --- | --- | --- | --- | --- |
| t01 | Sorted-order JSON encode and card signing | `utils/serializers/_json.py`, `utils/serializers/__init__.py`, `agent/a2a/signing.py` | 70 | none | 10 |
| t02 | Task store indexes and listeners | `agent/a2a/tasks.py`, one line in `agent/a2a/service.py` | 240 | none | 1, 3, 6, 9 |
| t03 | ProtoJSON wire structs and golden fixtures | `agent/a2a/wire.py` (new) | 320 | none | 2, 4 |
| t04 | Chat controller stream expiry order | `agent/controller.py` | 45 | none | 13 |
| t05 | Event-driven task streams and buffer cleanup | `agent/a2a/service.py` | 230 | t02 | 3, 4, 6, empty-cursor note |
| t06 | Webhook delivery queue and pooled clients | `agent/a2a/service.py` | 260 | t01, t05 | 5 |
| t07 | Digest, task listing, and 0.3 store costs | `agent/a2a/service.py` | 210 | t01, t02, t06 | 9, 10, 12 |
| t08 | Model operations and single-owner streams | `agent/a2a/sdk.py` | 300 | t03, t07 | 2, 4, 8 |
| t09 | Route plumbing and request-task rule | `agent/a2a/routes.py` | 200 | t07 | 11, 12, mutated-params note, `_enter_request_task` |
| t10 | JSON bindings on wire structs | `agent/a2a/routes.py` | 280 | t03, t08, t09 | 2, 4 |
| t11 | Agent card memo and early 304 | `agent/a2a/routes.py` | 120 | t10 | 7 |
| t12 | Plugin lifecycle and documentation | `agent/plugin.py`, two docs, one knowledge chapter | 110 | t06, t11 | 5, 6 |

t01 through t04 can run in parallel. t08 and t09 can run in parallel. t03, t08, and t10 exceed 250 lines because each is one cohesive contract in one file.

## Root Spec Issues

Files this chapter edits that another chapter also edits:

- `src/py/vertebra/agent/controller.py` — ch04 t04 (`_prune_streams`, `turns_async`), ch05 (session save), ch06 (turn streams on the hub). t04 limits itself to the expiry queue.
- `src/py/tests/unit/agent/test_runtime_and_workflows.py` — ch04 t04 and ch05 both add tests. They must not run at the same time.
- `src/py/vertebra/agent/a2a/service.py` — ch01 (renames), ch04, ch07 (swaps the body of `PushNotificationDispatcher._client`).
- `src/py/vertebra/agent/a2a/routes.py` — ch01, ch04, ch09 (discovery registration), ch12 (gRPC routes).
- `src/py/vertebra/agent/a2a/sdk.py` — ch01, ch04, ch12 (reads `on_message_send_stream` and `on_subscribe_to_task`, which ch04 keeps).
- `src/py/vertebra/agent/plugin.py` — ch01, ch04 t12, ch09, ch12.
- `docs/usage/a2a-and-workflows.md`, `docs/reference/agent.md`, `knowledge/domains/agent/mcp-and-a2a-protocol-harness.md` — listed in the root documentation plan and edited by several chapters.
- `src/py/vertebra/utils/serializers/_json.py` and `__init__.py` — ch04 t01 adds `encode_json_sorted`; ch03 only imports it.

Contracts this chapter needs from ch02 (`agent/core/sse.py`), which had no chapter spec when this chapter was planned:

- `SseFrame` accepts the JSON payload as bytes and frames it without a `str` round trip. t05 and t10 name "the form ch02 defines"; the executor reads the ch02 spec for the exact field and function.
- A subscriber receives every frame published after it subscribed, or can detect loss. ch04 also detects loss itself through per-task contiguous event ids.
- `close_session(topic)` releases one topic's replay buffer. `CacheSseStreamBroker.close_session` still rewrites the shared session list with synchronous cache I/O; ch04 calls it once per evicted task and leaves that cost to ch02 and ch06.
- Thread safety of `SseStreamBroker` across loops. ch04 calls `close_session` from a store eviction listener, which can run on any thread that uses the store.
- A way to tell a cross-worker broker from a local one. ch04 uses `isinstance(broker, CacheSseStreamBroker)`. A class attribute on the broker would be cleaner and would survive the ch06 swap; the root spec should say which chapter adds it.

Contracts other chapters take from this chapter:

- ch03: `encode_json_sorted` (spec 2.2) and the `_enter_request_task` rule (spec 2.11). The helper keeps its name and location in `agent/a2a/routes.py`, and `agent/mcp/routes.py` keeps importing it from there.
- ch07: the pooled client is a per-host LRU behind `PushNotificationDispatcher._client(scheme, host, port)`, not one client. The ch07 spec says "one pooled webhook client"; the per-host split exists so a pooled TLS connection never serves a different SNI host when two hosts share an address. The native client needs the same guarantee and address pinning.
- ch09: `A2AHttpHandler.register_in_discovery_cache(cache)` keeps its signature and reads the memo.
- ch12: `A2ARequestHandler.on_*` protobuf methods stay; `A2AHttpHandler.request_context` keeps its signature.

The root shared-contract table has no row for the task store listener API or for `A2ACall` and the model operations. Both are internal to `agent/a2a`, so no row is required unless ch12 chooses to call the model operations directly.

## Open Questions

1. `_enter_request_task` cannot be removed. Evidence: `dispatch_batch` in `server/_dispatch.py` sends async native handlers to `drive_native_batch` when the scheduler has one loop and no error handler; `drive_native_items_inline` in `src/rs/vertebra-py/src/asgi.rs` calls `step_coro_once` (`PyIter_Send`) outside any task and only wraps the coroutine in a task through `spawn_stepped_coroutine` after it first yields. Before that yield there is no current task, and a `ContextVar` set there lives in the dispatcher's ambient context and is later reset in the task's copied context. The second effect was derived from reading the code, not reproduced. t09's inline-read test and task-entry tests will confirm it. If binding before the yield does not fail as predicted, the rule in spec 2.11 still holds for the task-bound primitives and only its justification changes.
2. The narrowing saves the yield only for six HTTP+JSON read operations, and only with no identity source or an already bound `AgentContext`, no tenant authorizer, and a non-blocking store. Deployments with an identity source keep the yield on every call. A larger saving needs the ingress to create the task before the first step, which is a `vertebra-py` change outside this chapter.
3. The item 11 finding says an `AsgiScope` is built to read four keys. `Request.asgi_scope()` returns a lazy view backed by an `Arc` clone, so the cost is one small object plus the lookups. `Request` exposes no `client`, `scheme`, `user`, or `auth` accessor, so t09 makes the scope lazy instead of removing it. A direct accessor on `Request` would remove it and would also serve MCP; that belongs to a chapter that owns `src/rs/vertebra-py/src/request.rs`.
4. `A2AEventStream` exits its span with `contextvars.Context.run`. `AgentTelemetryRecorder._span` restores `TraceContext` with `set_current`, which is safe. With the OpenTelemetry SDK installed, `activate_span` uses an attach and detach token; t08 records whether detach through `Context.run` is clean and stops for a revision if it is not.
5. Webhook delivery changes from awaited to queued. `send_message` can now return before the webhook is delivered, and a full queue drops events. Tests and the conformance app call `drain()`. This is the behavior the brief asks for; the user-visible change is documented by t12.
6. `httpx2` 2.16.2 is installed and exposes `AsyncClient`, `MockTransport`, `AsyncBaseTransport`, and `HTTPError`. Its handling of the `sni_hostname` request extension on a real TLS connection was not checked; t06 records the check.
7. Per-task event ids replace the store-wide counter, so ids restart at `evt-1` for each task. Ids are scoped to one SSE stream, and no test asserts a store-wide sequence. A cross-worker deployment with an injected atomic store must implement `next_event_id(task_id)` itself.
8. `agent/core/context.py::AgentContext.from_headers` lowercases the headers again. That file belongs to ch03 item 7; ch04 does not edit it.
9. Integers above 2^53 inside `metadata` and `data` keep full precision on the direct ProtoJSON path and are rounded by protobuf `Struct` on the gRPC path. The fixtures state this as the one intended difference.
