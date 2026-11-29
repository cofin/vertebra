# Planner notes: ch08-native-realtime-auth

## Files Written

- `chapters/ch08-native-realtime-auth/spec.md`
- `chapters/ch08-native-realtime-auth/tasks/t01-asgi-mount-in-place.md`
- `chapters/ch08-native-realtime-auth/tasks/t02-grant-record-and-shared-table.md`
- `chapters/ch08-native-realtime-auth/tasks/t03-ingress-grant-store-and-handshake.md`
- `chapters/ch08-native-realtime-auth/tasks/t04-grant-put-ffi.md`
- `chapters/ch08-native-realtime-auth/tasks/t05-mount-config-and-startup.md`
- `chapters/ch08-native-realtime-auth/tasks/t06-upgrade-and-connection-task.md`
- `chapters/ch08-native-realtime-auth/tasks/t07-worker-realtime-operations.md`
- `chapters/ch08-native-realtime-auth/tasks/t08-offload-registration.md`
- `chapters/ch08-native-realtime-auth/tasks/t09-shm-publication-stream.md`
- `chapters/ch08-native-realtime-auth/tasks/t10-real-server-test-and-measurement.md`
- `chapters/ch08-native-realtime-auth/tasks/t11-docs-and-knowledge.md`
- `chapters/ch08-native-realtime-auth/planner-notes.md`

## Task Summaries

| Task | Title | Format | Est. LOC | Depends on |
| --- | --- | --- | --- | --- |
| t01 | Fix the ASGI mount in place: opcode byte check, `ExpiringTable`, one header view, channel identity | compact | 220 | none |
| t02 | Grant record, codec, `ShmCache::add_no_evict`, `SharedGrantTable` in `vertebra-core` | full | 330 | none |
| t03 | `GrantStore`, `LocalGrantTable`, handshake checks, private pub/sub topics in `vertebra-http` | full | 320 | t02 |
| t04 | `_vertebra.realtime_grant_put`, bridge grant sink, stub and stubtest | full | 230 | t02 |
| t05 | `realtime_mounts` parsing, `RealtimeIngress` on `ServerState`, store per topology, worker env, embedded multi-process refusal | full | 260 | t03, t04, t09 |
| t06 | `handle_realtime_upgrade`, operation codec, connection task, `WsOutgoing::BinaryShared`, Rust integration tests | full | 520 | t05 |
| t07 | `RealtimeConnections`, worker hook for `_REALTIME_HANDLER_ID`, mount ingress methods, ticket POST through the ingress store | full | 420 | t01, t04 |
| t08 | `_attach_realtime_mounts` in the CLI offload plan | compact | 90 | t07 |
| t09 | SHM worker publications as ordered stream frames on `PUBSUB_STREAM_ID` | full | 240 | none |
| t10 | Real-server test in both topologies with a WebSocket client; fan-out measurement script | compact | 380 | t06, t08, t09 |
| t11 | User docs and knowledge chapters | compact | 160 | t10 |

Research section 9 coverage: the boundary paragraph maps to t02 through t09; the four in-place items map to t01 (and t07 for the ingress recheck); tests, stubs, and measurement map to t04, t06, and t10; docs map to t11.

## Root Spec Issues

Shared files this chapter edits that other chapters also plausibly edit:

| File | This chapter | Other chapters |
| --- | --- | --- |
| `src/rs/vertebra-http/src/response.rs` | t06: one branch inside the `Upgrade` header check, a 404 guard in `match_ws_mount` and the SSE fast path, `CorrelationCancelGuard` becomes `pub(crate)` | ch06 (SSE subscription response), ch09 (SPA index, discovery paths) |
| `src/rs/vertebra-http/src/config.rs` | t05: `RealtimeMountConfig`, one field on `OffloadPlanPayload` and `ServerConfig` | ch06, ch09 (discovery headers and paths) |
| `src/rs/vertebra-http/src/server.rs` | t05: `ServerState.realtime` and `with_realtime` | ch06 (`SseHub` wiring), ch09 (`discovery_cache`, asset index) |
| `src/rs/vertebra-http/src/main.rs` | t05 and t09: grant store, sinks, startup refusal | ch06, ch09 |
| `src/rs/vertebra-http/src/pubsub.rs` | t03: `PRIVATE_TOPIC_PREFIX`, skip pattern and SSE fan-out for private topics | ch06 (hub binding, topic eviction) |
| `src/rs/vertebra-http/src/routing.rs` | t05: `REALTIME_HANDLER_ID = 0xFFFE_0000_0000_0002` | ch06 or ch12 if either reserves a handler id; the value must stay unique |
| `src/rs/vertebra-http/src/dispatcher/shm_reader.rs`, `dispatcher/shm.rs` | t09: reserved stream id interception and sink | ch06 and ch12 if they touch stream frames |
| `src/rs/vertebra-core/src/bridge.rs` | t04: realtime grant sink | ch06 (SSE publish sink), ch07 |
| `src/rs/vertebra-core/src/ipc.rs` | t09: `PUBSUB_STREAM_ID = u64::MAX - 1` | ch06 if it reserves a stream id |
| `src/rs/vertebra-core/src/broker.rs` | t02: `ShmCache::add_no_evict` | ch06 (capped append in the cache driver) |
| `src/rs/vertebra-py/src/lib.rs`, `src/py/vertebra/_vertebra.pyi` | t04: one function and one `__all__` entry | ch03, ch06, ch07, ch09 |
| `src/rs/vertebra-py/src/broker.rs` | t09: `pubsub_publish_bytes` SHM branch | ch06 if SSE publish reuses it |
| `src/py/vertebra/cli/plugin_registry.py` | t08: `_attach_realtime_mounts` next to `_attach_frontend_policy` | ch09 (discovery map), ch10 |
| `src/py/vertebra/server/worker.py`, `server/_dispatch.py` | t07: `_REALTIME_HANDLER_ID` at the three z-page check sites | ch05, ch06 |
| `src/py/vertebra/framework/live.py` | t07: `LiveStateRoom.has_publisher` | none known |
| `pyproject.toml`, `uv.lock` | t10: `websockets` as a direct dev dependency | ch07 (`httpx` to `httpx2`) |
| `src/py/tests/unit/framework/test_realtime_auth.py` | t01, t07: new cases | ch07 replaces its `httpx` import |
| `docs/usage/queues-and-realtime.md`, `docs/usage/native-webview*.md` | t11 | root spec section 3 lists them once; ch11 may touch the client section |

Shared contracts and cross-chapter notes:

- **Shared helper for ch09**: t01 creates `vertebra.framework._expiring.ExpiringTable`. `framework/auth/passkeys.py` belongs to ch09, which replaces the dict rebuild in `PasskeyMemoryStore.put_challenge` with it. The root shared-contract table should list `ExpiringTable` with owner ch08 and consumer ch09, and ch09 should depend on ch08 t01 or run after it.
- **Root spec section 6 ordering**: ch06, ch07, and ch08 run one at a time. That holds here because all three add `_vertebra` symbols and edit `bridge.rs` and `_vertebra.pyi`.
- **Root spec section 2.4, "Multiple workers"**: this chapter satisfies it by a shared grant region in `Shm`, a home worker per topic, and a startup refusal for `Embedded` with several worker processes. The root row could name the refusal.
- **Private topics affect ch06**: `PubSubBroker::publish_internal` mirrors every publication into `SseHub` as lossy UTF-8 text. t03 skips that for private topics only. ch06 should decide whether public topics keep paying that conversion when no SSE subscriber exists.
- **SHM pub/sub size limit affects ch06**: `pubsub_publish` from an SHM worker is capped at 256 bytes today. t09 lifts it with `PUBSUB_STREAM_ID`. If ch06 adds `sse_publish` for SHM workers it needs the same carrier or a second reserved id.
- **Rust symbol names**: the brief and the root spec say "authorized WebSocket mount". The types are `RealtimeMountConfig`, `RealtimeMount`, `RealtimeIngress`, and `GrantStore`, with no `Native` or `Vertebra` prefix.
- **ch01 dependency**: no symbol this chapter touches is renamed by research section 2. The dependency is ordering only.

## Open Questions

1. **Embedded with several worker processes.** Each `SO_REUSEPORT` child owns its own `PubSubBroker` and Python rooms, so a socket on one child never sees publications from another. The plan refuses startup when a realtime mount is present (t05) and names `--topology shm` or `--workers 1`. This affects free-threaded deployments that use `--workers > 1`, which resolve to `Embedded`. The alternative is cross-process broker forwarding, which does not exist for any pub/sub or SSE topic today and would be a separate chapter. Decision needed: keep the refusal (planned), or open a follow-up for cross-process forwarding.
2. **Mismatched ticket is spent.** The Python store leaves a grant in place when the audience, mount, origin, or topic does not match. `GrantStore::consume` removes it first, which the shared table needs for atomicity and which is the stricter rule. A client that presents a ticket on the wrong topic must mint a new one. The ASGI path keeps its current rule. Confirm the stricter ingress rule is acceptable.
3. **Shared store capacity is physical.** `LocalGrantTable` enforces `max_pending` exactly. `SharedGrantTable` holds `next_power_of_two(max_pending * 8)` slots and refuses when a 16-slot probe window is full of live entries, so it admits at least `max_pending` grants in practice but the bound is not an exact count. An exact cross-process count needs a counter in the region header.
4. **Session blob limit.** A `RealtimeSession` that encodes above 4,096 bytes fails the ticket POST with 503 on the ingress. The ASGI store has no limit. A principal with very large claims would need the limit raised (each extra 856 bytes is one more continuation slot).
5. **Secure-transport signal in Rust.** Step 2 of the upgrade must agree with `LiveStateTicketMount._secure`, which reads `scope["scheme"]` and `scope["server"]`. t06 directs the executor to read how `vertebra-py/src/asgi.rs` derives the scheme and reuse that signal. I did not find a scheme or TLS flag in `response.rs` or `server.rs` by search, so a deployment behind a TLS-terminating proxy needs a check that both sides honor the same trusted-proxy rule.
6. **Stream frame ordering across ring tiers.** Unary response frames choose a ring tier by size, so frames of different sizes can be read out of order. t09 uses stream frames, described in the code as the ordered path, and tests ordering with mixed sizes. If that test shows stream chunks also split across tiers, t09 caps each chunk at one tier's capacity; the worksheet says so.
7. **`ShmCache` open semantics.** `SharedGrantTable::open` uses `open_or_create_named` and fails if it created the region. I did not confirm that `ShmCache` exposes whether a named region pre-existed for this exact call shape beyond the `(Self, bool)` return; the executor confirms in t02.
8. **`resolve_room` on the ticket POST in `Shm`.** The POST may run on a worker other than the topic's home worker. It is an authorization check there, and the room that serves frames is the one resolved on the home worker. Applications that create rooms lazily in `resolve_room` will create one per worker that handles a POST. The docs task states this; routing the POST to the home worker would need path-aware dispatch in the batcher.
9. **Research finding check.** All four in-place items and the boundary description match the code at `dd43135e`. One refinement: the brief cites `cli/plugin_registry.py:612-625` as feeding the `discovery` map. Those lines are `_attach_frontend_policy`; no `discovery` key is written there today. That belongs to ch09 and does not change this chapter.
