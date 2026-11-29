# Planner Notes: ch06-native-sse-hub

## Files Written

- `spec.md`
- `tasks/t01-control-frame-wire.md`
- `tasks/t02-hub-scoped-topics.md`
- `tasks/t03-hub-limits-and-eviction.md`
- `tasks/t04-dispatcher-hub-binding.md`
- `tasks/t05-vertebra-sse-binding.md`
- `tasks/t06-capped-append-store.md`
- `tasks/t07-broker-attach-and-capped-replay.md`
- `tasks/t08-hub-stream-broker.md`
- `tasks/t09-hub-shared-mode.md`
- `tasks/t10-mcp-streams-on-hub.md`
- `tasks/t11-a2a-streams-on-hub.md`
- `tasks/t12-controller-turn-streams.md`
- `tasks/t13-real-server-evidence.md`
- `planner-notes.md`

## Task Summaries

| Task | Summary | Est. LOC | Depends on |
| --- | --- | --- | --- |
| t01 | `FLAG_SSE_PUBLISH`, `FLAG_SSE_ATTACH`, the `sse_control` codec, and the bridge detach queue in `vertebra-core` | 300 | none |
| t02 | Scoped topic map, byte framing, replay modes, exceeded signal, lag recovery, terminal and pause close in `sse.rs`; Criterion bench | 420 | t01 |
| t03 | Owner limits, idle eviction for scoped and public topics, topic cap, detach notices in `sse.rs` | 260 | t02 |
| t04 | `ResponseStreamRegistry` routes control frames to the hub; SHM reader, dispatcher, `ServerState`, `main.rs` wiring | 280 | t01, t03 |
| t05 | `vertebra-py/src/sse.rs`, `_vertebra.pyi`, marker recognition in `_dispatch.py`, stubtest, publish micro-benchmark | 380 | t01, t04 |
| t06 | `append_capped`, `read_capped`, `delete_capped` on sync and async cache stores | 260 | none |
| t07 | `SseStreamBroker.attach`, `attach_async`, `open_topic`; `CacheSseStreamBroker` on capped append | 280 | t05, t06 |
| t08 | `HubStreamBroker`, `scoped_topic` export, `resolve_stream_broker` | 300 | t05, t07 |
| t09 | Shared mode: writer task, relay listener, sequence-based resume | 320 | t06, t08 |
| t10 | MCP session, listen, progress, and task-status streams on broker attach | 340 | t08, t09 |
| t11 | A2A task streams with per-version topics and JSON-RPC envelopes | 360 | t10 |
| t12 | Controller turn streams on broker attach | 160 | t11 |
| t13 | Real-server tests in embedded and SHM, measurements, docs | 320 | t10, t11, t12 |

Run order: t01 → t02 → t03 → t04 → t05 → t07 → t08 → t09 → t10 → t11 → t12 → t13. t06 shares no file with t01 through t05 and can run beside them.

`flow spec preflight --flow native-hot-paths --chapter ch06-native-sse-hub` reports only `CHAPTER_DEPENDENCY_OPEN` for ch02, ch03, and ch04.

## Root Spec Issues

Shared files that other chapters also edit. Each needs one writer at a time:

| File | ch06 task | Other chapters |
| --- | --- | --- |
| `src/py/vertebra/_vertebra.pyi` | t05 | ch07, ch08, ch09 add `_vertebra` symbols; ch03 may touch agent symbols |
| `src/rs/vertebra-py/src/lib.rs` | t05 | ch07, ch08, ch09 register pyfunctions |
| `src/rs/vertebra-py/src/broker.rs` | t05 (visibility of one helper) | ch08 if it reuses the lease table |
| `src/rs/vertebra-http/src/server.rs` | t04 | ch08 (WebSocket mounts), ch09 (discovery cache) |
| `src/rs/vertebra-http/src/main.rs` | t04 | ch08, ch10, ch12 |
| `src/rs/vertebra-http/src/response.rs` | none; ch06 reads it only | ch08, ch09, ch12 |
| `src/rs/vertebra-http/src/dispatcher/streams.rs`, `shm_reader.rs` | t04 | ch12 (server-streaming with trailers) |
| `src/rs/vertebra-core/src/ipc.rs`, `bridge.rs` | t01 | ch08, ch12 if they add flags or sinks |
| `src/py/vertebra/server/_dispatch.py` | t05 | ch03 (`_enter_request_task`), ch12 |
| `src/py/vertebra/agent/core/sse.py` | t07 | ch02 (owner of framing and replay) |
| `src/py/vertebra/agent/mcp/service.py`, `tasks.py`, `routes.py` | t10 | ch01, ch03, ch09 |
| `src/py/vertebra/agent/a2a/service.py`, `routes.py` | t11 | ch01, ch04, ch07 (webhook client), ch09, ch12 |
| `src/py/vertebra/agent/controller.py` | t12 | ch04 (item 13), ch05 (item 7) |
| `src/py/vertebra/cache/_sync.py`, `_async.py` | t06, t09 | ch03 and ch04 if their cache-backed stores add operations |
| `tools/benchmarks/micro.py`, `Makefile` | t05, t13 | any chapter that adds a benchmark |
| `src/py/tests/integration/server/conftest.py` | t13 | ch08, ch12 |

Contract and scheduling points for the root spec:

1. ch06 does not edit `response.rs`. The attach response uses the existing streaming branch of `build_response_with_offloads`. Root section 1.3 lists `response.rs` under ch09 only, which stays correct.
2. ch06 claims stream-frame flag bits 6 and 7 in `ipc.rs`. ch12 needs to know before it adds trailer or gRPC flags.
3. Root section 6 says ch06, ch07, and ch08 run one at a time. ch09 also adds `_vertebra` symbols per the brief, so its binding task belongs in that sequence.
4. `depends_on_chapters` omits ch05, but t12 edits `controller.py` after ch05 item 7. Either add ch05 to the chapter dependencies or sequence t12 after ch05's controller task.
5. ch06 needs these from ch02: byte-based `SseFrame.encode` whose output `encode_frame` in Rust matches, a bytes payload accessor on `SseFrame`, lossless replay with `replay_after_checked`, and an event-id scheme unique per stream across workers. The root shared-contracts row names the first two only.
6. ch06 needs these from ch04: one wire encoder per protocol version for task events, and the task eviction hook where t11 closes version streams.
7. ch06 needs from ch03: a task-store method that returns task ids, used by `_emit_list_changed`.
8. ch06 adds a broker surface that ch03 and ch04 consume if they touch stream sites after ch06: `attach`, `attach_async`, `open_topic`, and `publish(..., terminal=, pause=)`. Add it to root section 2.2.
9. `append_capped`, `read_capped`, and `delete_capped` are a new cache-store contract owned by ch06. ch03 item 6 and ch04 item 12 describe the same read-modify-write problem for task id lists and could reuse it.

## Open Questions

1. **Detach notices are new machinery.** No ingress-to-worker disconnect signal exists at `dd43135e`: an SHM stream submit writes to the response ring and returns no delivery status. MCP listen registrations and the POST dispatch task need one, so the plan adds a bridge queue (embedded) and a lease-table channel (SHM) drained by `sse_drain_detached`. The lease table has 64 slots across all channels; a full table delays a notice until the next hub sweep. If the user prefers, a fire-and-forget internal request to the worker is the alternative; it needs per-worker targeting that the SHM dispatcher lacks.
2. **Every stream frame uses the xlarge response tier**, which has 8 slots by default and 2 in the compact profile. A burst of publishes from one SHM worker blocks in `send_stream_frame_blocking` until the reader drains. This is today's behavior for streamed responses. t13 measures it. If the figure is poor, routing small control frames to a smaller tier is a follow-up inside `ring_pair.rs` and changes ordering guarantees across tiers.
3. **`publish` return value changes meaning on the hub.** It reports "stream registered", not "a subscriber received it". `MCPCore.log` and `notify_resource_updated` return counts built from it. The plan documents the change; confirm no caller depends on exact delivery counts.
4. **Capped append rejects `shm://` and object-store cache URLs.** Those backends cannot append atomically. `CacheSseStreamBroker` on such a URL fails at construction after t07. This is fail-closed per the root edge-case table, and a behavior break for anyone using those schemes for MCP or A2A replay.
5. **Shared mode adds one cache round trip of latency per event** to local subscribers, because the store assigns the sequence that makes cross-process resume exact. It applies only when a Redis or Valkey `cache_url` is set. A single-node deployment with `cache_url` set for sessions also pays it; a config switch to force single-ingress mode may be wanted.
6. **A2A has two wire encodings per event** (v1.0 and v0.3), so the plan uses one topic per version and a per-subscriber JSON-RPC envelope added by the hub. The envelope assumes ch04's frame is a single JSON value per event. If ch04 keeps protobuf `json_format` output for JSON-RPC, t11 still works but pays that encode once per event.
7. **The pause flag** (`end_on_pause`) exists only because A2A message streams end at `input-required` while subscribe streams continue. It is small, but it is an A2A concept inside a generic hub.
8. **Heartbeat interval is hub-wide** (15 s). `MCPConfig.sse_heartbeat_seconds` is ignored on the hub transport. A per-attach interval is a one-field addition to `AttachRequest` if the user wants it kept.
9. **Line endings.** The scoped encoder matches the Python broker (LF). The public route keeps CRLF. Both are valid SSE.
10. **Finding check.** Every statement in brief section 7 matches the code at `dd43135e`. The brief's `response.rs:306-317` location is correct. One addition the brief does not list: `SseHub.topics` grows without bound through the public route; t03 fixes it.
11. **t12 test file.** No controller-specific test file exists under `src/py/tests/unit/agent`. The worksheet tells the executor to locate the canonical file with `grep` and record it.
12. **Sibling chapter specs were not on disk** while this chapter was planned. Names taken from ch02, ch03, ch04, and ch05 are assumptions listed in Root Spec Issues items 5 through 7.
