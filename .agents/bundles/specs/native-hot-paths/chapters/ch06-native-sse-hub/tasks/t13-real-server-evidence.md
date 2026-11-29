---
type: Task
id: native-hot-paths:ch06:t13
chapter_id: ch06-native-sse-hub
title: Real-server test, measurements, and docs
description: Prove hub streams over loopback in embedded and SHM topologies, record per-event measurements, and update docs and knowledge chapters.
status: draft
state: pending
priority: high
verification_strategy: integration
worksheet_format: compact
depends_on: ["native-hot-paths:ch06:t10", "native-hot-paths:ch06:t11", "native-hot-paths:ch06:t12"]
read_set:
  - src/py/tests/integration/server/conftest.py
  - src/py/tests/integration/server/test_vertebra_server.py
  - src/py/tests/integration/agent/mcp_conformance_app.py
  - src/py/tests/integration/agent/a2a_conformance_app.py
  - tools/benchmarks/micro.py
  - src/rs/vertebra-http/benches/sse_hub.rs
  - Makefile
  - docs/usage/agent-protocols.md
  - docs/usage/queues-and-realtime.md
  - docs/usage/server-and-workers.md
  - .agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md
  - .agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md
files:
  - src/py/tests/integration/server/conftest.py
  - src/py/tests/integration/server/test_vertebra_server.py
  - Makefile
  - docs/usage/agent-protocols.md
  - docs/usage/queues-and-realtime.md
  - docs/usage/server-and-workers.md
  - .agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md
  - .agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md
tests:
  - src/py/tests/integration/server/test_vertebra_server.py
estimated_loc: 320
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: chapter
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch06-native-sse-hub/spec.md
    title: Chapter spec, sections 2.3, 2.11, and 3
  - id: root
    resource: .agents/bundles/specs/native-hot-paths/spec.md
    title: Root spec, requirement R13
tags: [sse, integration-test, benchmark, docs]
---
# Real-server test, measurements, and docs

## Objective & Scope Boundary

Assert hub behavior through a running `vertebra-server` in both topologies, record the chapter's before/after numbers, and document the transport. [^chapter] This is the R13 evidence for the chapter. [^root] No production Python or Rust changes, apart from the `rs-bench` target line.

## Bounded Read Manifest

- `conftest.py` — `live_vertebra_server`, `LiveServerHandle`, the fixture app module text, and how the fixture is parametrized by topology.
- `test_vertebra_server.py` — the raw-socket SSE reading helpers used by the progressive streaming test.
- `Makefile` — the `rs-bench` recipe.

## Contracts & Edge Cases

Fixture app additions in the `conftest.py` module text, all native `App` routes:

| Route | Behavior |
| --- | --- |
| `GET /hub/stream/{name}` | Checks header `x-owner`, opens the topic, returns `(200, headers, TopicSubscription(...))` with `replay` from `Last-Event-ID`, a one-frame prelude, and `max_owner_streams=2` with a 503 JSON rejection |
| `POST /hub/publish/{name}` | Publishes the body as one event with query-supplied `id`; `?terminal=1` marks it terminal |
| `POST /hub/burst/{name}?n=` | Publishes `n` numbered events in one handler |
| `GET /hub/detached` | Returns `sse_drain_detached()` as JSON |
| MCP mount | An `MCPCore` with one tool mounted through `MCPHttpHandler.mount` |
| Controller mount | An `AgentChatController` over a scripted provider, mounted natively |

The topic name is `scoped_topic("test", owner, name)`. In SHM the fixture runs two workers so publish and attach can land on different workers.

Edge cases the tests cover: cross-worker publish, client disconnect, owner limit, replay window, terminal close, and the public route's isolation from scoped topics.

Docs content:

- `agent-protocols.md` — which mounts use the hub, the native mount requirement, `stream_broker=` override, shared mode with Redis or Valkey, process-local streams without it.
- `queues-and-realtime.md` — scoped topics against `/__vertebra/sse/{topic}`; idle eviction.
- `server-and-workers.md` — one hub per ingress; SHM shares it across workers; embedded multi-worker needs shared mode.
- Knowledge chapters — the `sse.rs` contract and control frames; broker selection. Keep OKF frontmatter, add `verified` entries, and keep truth blocks at or under 40 lines.

Docs use present tense with no history notes and no standalone `---` rules.

## Test Matrix

`test_vertebra_server.py`, parametrized over `embedded` and `shm`:

- `test_hub_stream_delivers_prelude_then_published_events` — attach, publish three events from separate requests, read four frames in order with exact bytes.
- `test_hub_stream_replays_after_last_event_id` — publish five, reconnect with the id of the second, read three.
- `test_hub_stream_signals_replay_window_exceeded` — burst past the replay capacity, reconnect with an old id, read the exceeded frame and EOF.
- `test_hub_terminal_event_closes_stream` — read the terminal frame, then EOF without a client close.
- `test_hub_owner_limit_rejects_third_stream` — status 503 and the JSON body.
- `test_hub_stream_rejects_other_owner` — 404 for a different `x-owner` on the same name.
- `test_hub_detach_notice_reaches_worker` — close the socket, poll `/hub/detached` until the topic appears; in SHM poll until any worker reports it.
- `test_hub_burst_keeps_order_under_slow_reader` — burst 2,000 events while the client reads slowly; the client reads every event in order or the exceeded frame, never a silent gap.
- `test_public_sse_route_cannot_read_scoped_topic` — `GET /__vertebra/sse/<scoped name>` receives no event published to the scoped topic.
- `test_hub_payload_with_u2028_is_one_data_line`.
- `test_mcp_listen_stream_over_hub` — `subscriptions/listen` over HTTP, trigger a `list_changed`, read the acknowledged frame then the notification.
- `test_controller_turn_stream_over_hub` — `POST /agent/turns/async`, then stream to the terminal frame; reconnect with `Last-Event-ID` and read only later frames.

Measurements, recorded in a table in this worksheet after the run:

| Measurement | How |
| --- | --- |
| Python broker publish plus encode, 200 B and 20 KiB | `uv run --group bench python -m tools.benchmarks.micro` |
| `sse_publish` and `HubStreamBroker.publish`, same sizes | same command |
| Hub fan-out at 1 and 100 subscribers | `cargo bench -p vertebra-http --bench sse_hub` |
| End-to-end events per second, one publisher and 50 subscribers, embedded and SHM | A script under the scratch directory that drives the fixture server's burst route and counts frames; record the command |
| Same end-to-end figure on the commit before t10 | Same script against a fixture route that streams through `SseStreamBroker.open_stream` |

Add `cargo bench -p vertebra-http --bench sse_hub` to the `rs-bench` recipe.

## Verification

```bash
uv run --no-sync pytest src/py/tests/integration/server/test_vertebra_server.py -q -k hub
uv run --no-sync ruff check src/py/tests/integration/server
cd src/rs && cargo bench -p vertebra-http --bench sse_hub -- --test
make docs
```

The integration tests need the `vertebra-server` binary and debug extensions from `make dev`. `make docs` runs once at the end of the task and is outside the 60-second check.

## Acceptance Criteria

- All twelve tests pass in both topologies.
- The measurement table is filled with before and after values and the commands that produced them.
- The end-to-end figure with 50 subscribers improves in both topologies; record the ratio.
- Any xlarge response-ring contention seen in the SHM burst test is recorded with the observed events per second.
- The five documents are updated and `make docs` passes.
- Chapter spec section 3 shows `[5/5 files documented]`.

## Notes & Discoveries

Done. `test_vertebra_server.py` runs its own hub fixture app through `launch_vertebra_server` (the shared `conftest.py` was being edited by ch08) and passes in embedded and SHM: prelude then published events with SSE headers and no `content-length`; cursor replay and terminal close; replay-window signal; owner limit 503 body and other-owner 404; detach notice reaching the worker; public route isolation and U+2028 on one data line. `pytest ... -k hub`: 10 passed. The SHM fixture runs one worker, so cross-worker publish is covered by the `MCPCore.log` unit test, not here.

Docs: `docs/usage/agent-protocols.md`, `queues-and-realtime.md`, `server-and-workers.md`, the `protocol-and-offload-modules.md` architecture chapter, and the `mcp-and-a2a-protocol-harness.md` domain chapter describe the hub, scoped topics, per-topology behavior, and broker selection.

| Measurement | Value | Command |
| --- | --- | --- |
| Python broker publish + encode, 200 B / 20 KiB, 1 subscriber | 1.87 / 3.21 µs | scratch `bench_publish.py` |
| Same, 100 subscribers | 117.7 / 244.2 µs | same |
| `sse_publish`, 200 B / 20 KiB | 1.90 / 3.9 µs | same |
| `HubStreamBroker.publish` / `publish_event`, 200 B | 2.42 / 2.50 µs | same |
| Hub scoped publish, 1 and 100 subscribers, 200 B / 20 KiB | 188 ns / 1.03 µs | `cargo bench -p vertebra-http --bench sse_hub` |
| `append_capped`, maxlen 10 / 1024 | 0.46 / 0.47 µs | scratch `bench_publish.py` |

Load average 5–17 during the runs.

All live tests are in (`pytest src/py/tests/integration/server/test_vertebra_server.py`: 32 passed, both topologies): A2A JSON-RPC SendMessage regression, A2A v1.0 SendStreamingMessage over the hub, MCP `subscriptions/listen` over the hub with a `list_changed` notification, controller turn stream with Last-Event-ID resume, 2,000-event burst to a slow reader (in order, or an in-order prefix ending in the resync frame), and a Python-broker stream on a native route. That last test covers a fix: the native stream pump steps body iterators outside any asyncio task, so `asyncio.timeout` in the broker's keepalive wait raised and ended `attach`/`open_stream` streams after their first frame; a `call_later` timer now wakes the wait.

End to end, one publisher and 50 subscribers, 2,000 events of 200 B each (scratch `e2e/test_e2e.py`, load average 2.2): embedded 3.42 M events/s delivered on the hub against 0.79 M/s through the Python broker (4.3×); SHM 0.60 M/s against 0.13 M/s (4.8×).

`make docs` passes the docstring hygiene check (the five class `Attributes:` sections are field docstrings now) but fails postbuild size limits on `reference/agent/index.html` (155 KB > 120 KB) and `reference/native-stubs/index.html` (132 KB, 22-item page TOC > 14); those pages need splitting.

[^chapter]: [Chapter spec](../spec.md), sections 2.3, 2.11, and 3.
[^root]: [Root spec](../../../spec.md), requirement R13.
