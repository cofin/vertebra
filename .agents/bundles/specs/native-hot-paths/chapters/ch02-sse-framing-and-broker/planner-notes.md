# Planner notes: ch02-sse-framing-and-broker

## Files Written

- `chapters/ch02-sse-framing-and-broker/spec.md`
- `chapters/ch02-sse-framing-and-broker/tasks/t01-byte-framing.md`
- `chapters/ch02-sse-framing-and-broker/tasks/t02-replay-cursor-and-gap-marker.md`
- `chapters/ch02-sse-framing-and-broker/tasks/t03-lossless-follow-streams.md`
- `chapters/ch02-sse-framing-and-broker/tasks/t04-loop-and-thread-safety.md`
- `chapters/ch02-sse-framing-and-broker/tasks/t05-event-id-sequence.md`
- `chapters/ch02-sse-framing-and-broker/tasks/t06-shared-replay-slots.md`
- `chapters/ch02-sse-framing-and-broker/tasks/t07-replay-write-behind.md`
- `chapters/ch02-sse-framing-and-broker/planner-notes.md`

## Task Summaries

All tasks edit `src/py/vertebra/agent/core/sse.py` and test in `src/py/tests/unit/agent/test_core_and_observability.py`, so they run in order.

| Id | Title | Other files | LOC | Depends on |
| --- | --- | --- | --- | --- |
| `native-hot-paths:ch02:t01` | Byte framing in `SseFrame.encode`; `data: bytes \| str`; LF/CR-only splitting; MessagePack record for cached frames | none | 150 | none |
| `native-hot-paths:ch02:t02` | Sequence cursors on `SseReplayBuffer`; `SseReplay.gap`; queue replay no longer stops at 128 | `agent/core/__init__.py` | 190 | t01 |
| `native-hot-paths:ch02:t03` | `follow`, `SseSubscription`, `SseByteStream`, `SseReplayGapError`, resync frame; `open_stream` rebuilt on log cursors | `agent/core/__init__.py` | 340 | t02 |
| `native-hot-paths:ch02:t04` | One broker lock; wake and queue sends on the subscriber's loop; atomic owner quota | none | 230 | t03 |
| `native-hot-paths:ch02:t05` | `SseEventIdSequence` with a per-instance token | `agent/core/__init__.py` | 90 | t04 |
| `native-hot-paths:ch02:t06` | One cache slot per frame claimed with `add`; epoch head; tombstones; shared-log resume | none | 420 | t05 |
| `native-hot-paths:ch02:t07` | Writer thread and offloaded resume reads for I/O stores; `SyncCacheStore.scheme`; knowledge sync | `cache/_sync.py`, `test_cache_store.py`, two knowledge chapters | 380 | t06 |

t03, t06, and t07 exceed the 250 LOC guide. Each adds one contract whose tests cannot be split from it, and about half of each estimate is test code.

## Root Spec Issues

### Files shared with other chapters

- `src/py/vertebra/agent/core/__init__.py` — t02, t03, and t05 add exports. ch01 and any chapter adding core exports also edit it.
- `src/py/vertebra/cache/_sync.py` — t07 adds the read-only `scheme` property on `_BaseCacheStore`. ch06 plans a capped append in the cache driver and may edit the same class.
- `.agents/bundles/knowledge/domains/agent/mcp-limitations.md` and `mcp-and-a2a-protocol-harness.md` — t07 edits the SSE broker lines. The root documentation plan lists the harness chapter for other chapters too.
- `src/py/tests/unit/agent/test_core_and_observability.py` — canonical tests for all of `agent/core`. ch03 may add JSON-RPC tests there.

### Ordering

ch02 keeps every existing signature, so ch03 and ch04 stay green whether they land before or after it. Their adoption edits below need ch02 merged first. The root spec should add `ch02-sse-framing-and-broker` to `depends_on_chapters` for ch03, ch04, ch05, and ch06.

### Call-site changes for ch03 (`agent/mcp/**`)

None is required for lint or tests. These close the findings at the MCP call sites:

1. `MCPCore._next_event_id`: hold `self._event_ids = SseEventIdSequence("mcp-evt")` and return `self._event_ids.next()`. Remove `_event_counter`.
2. `MCPCore._make_sse_frame`: pass `data=encode_json_bytes(payload)` without `.decode("utf-8")`.
3. `_open_post_progress_stream`: build the final frame with `data=resp_bytes`.
4. `MCPTaskStore._emit_status` in `mcp/tasks.py`: pass `data=payload`.
5. `MCPCore.__init__`: build the default broker as `CacheSseStreamBroker(cache_url=self.config.cache_url, key_prefix="vtb:mcp:sse:")` so replay slots do not share the LRU budget of the task store.
6. MCP GET and listen streams can now carry one `event: resync` frame. No code change; document it in `docs/reference/mcp.md`.

### Call-site changes for ch04 (`agent/a2a/**`, `agent/controller.py`)

1. `a2a/routes.py::_event_frame`: pass `data=encode_json_bytes(payload)` without `.decode()`.
2. `A2AService._publish_event`: use `encode_json_bytes`.
3. `A2AService._follow_frames`: replace the 50 ms poll and the `MemoryObjectReceiveStream` parameter with `self.stream_broker.follow(task_id, cursor)`. Map `SseReplayGapError` to the existing "exceeded its replay window" JSON-RPC error.
4. `send_message_stream`, `subscribe_to_task`, `stream_message`, `stream_resubscribe`: drop `replay_subscription` once `_follow_frames` uses `follow`.
5. `A2ATaskStore.next_event_id` in `a2a/tasks.py`: use `SseEventIdSequence("evt")`. The per-store counter collides across workers on a shared replay cache.
6. `A2AService.__init__`: give the broker its own store, as in the MCP item 5.
7. `AgentController.get_turn_stream`: use `follow(turn_id, last_event_id or "")`, keep the integer id checks, and turn `SseReplayGapError` into an error frame. Until then, check `replay.gap` on the `replay_subscription` result.
8. `_decode_update(frame)` needs no change. `decode_json` accepts `bytes`.

### Call-site change for ch05 (`agent/runtime.py`)

- `AgentStreamFrame.to_sse_frame`: pass `data=encode_json(self, as_bytes=True)`.

### Contract for ch06

- The caller surface is the table in chapter spec section 2.2. ch06 replaces the internals behind `publish`, `follow`, `open_stream`, and `replay_after_checked`.
- `SseByteStream` exposes `session_id`, `owner_id`, and `last_event_id` for the native topic-subscription marker.
- `subscribe`, `replay_subscription`, `replay_after`, and `SseReplayBuffer` have no production caller once ch03 and ch04 adopt `follow`. ch06 removes them when it rewrites the module.
- The shared-log slot layout is private. ch06 replaces it with the capped append in the cache driver.

## Open Questions

1. **Queue helpers stay wake-only.** `publish` still skips a full 128-slot queue for `subscribe` and `replay_subscription` consumers. Evidence that an in-band signal there is unsafe: `A2AService._follow_frames` never drains its queue on long tasks, and `AgentController.get_turn_stream` calls `int(frame.id)` on every queued frame. The lossless path is `follow`. The drop is fully gone only after the ch04 edits above. The orchestrator may prefer to move those edits into ch02.
2. **Resync on the wire.** `open_stream` emits `event: resync` and keeps the stream open. The alternative is closing the stream with an error. MCP defines no frame for a failed replay, so this is a product choice.
3. **Unknown cursor is a gap.** `open_stream` with a `Last-Event-ID` the broker has never seen replays everything today. It now sends the resync frame first. Clients that reconnect to a restarted single worker will see it.
4. **`broadcast(frame)` without targets is worker-local on the cache broker.** The shared session list cost a read-modify-write per frame. No production call passes `None`; both MCP call sites pass explicit lists.
5. **Loop safety finding is SUSPECTED.** t04 writes the cross-thread test first. If it passes on current code under the GIL, the fix still lands, because `MemoryObjectSendStream.send_nowait` is documented as loop-bound and the dict mutations are unguarded on free-threaded builds.
6. **Event id finding is SUSPECTED.** It follows from the code without a run: both counters start at `1` in each process and replay matches ids by equality. ch02 ships the allocator; the collision is closed by the ch03 and ch04 edits.
7. **Sync replay reads on I/O stores.** `replay_after_checked` keeps its synchronous signature and does bounded `get` calls on the caller's thread. An async variant would change a signature that ch04 calls.
8. **Object-store schemes.** `SyncCacheStore.add` is a read then a write for `s3`, `gs`, `az`, `r2`, `oci`, and `file`. Two workers can claim one slot there. Atomic append for those needs the ch06 driver primitive.
9. **SHM value limit.** `shm` stores reject values over 856 bytes. Larger frames become tombstones and resume across them reports a gap. Chunking a frame over several slots is possible but is left to the ch06 primitive.
10. **Collection errors on the planning host.** `test_mcp_protocol_sessions_and_sse.py` and `test_mcp_skills_and_ui_extensions.py` fail to import `LEGACY_PROTOCOL_VERSIONS` and `modern_request_meta` in the current working tree. ch01 is mid-rename. ch02 verification assumes ch01 is complete.
