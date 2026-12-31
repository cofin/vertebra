---
type: Decision
title: 'ADR-007: Agent Streams on the Ingress SSE Hub'
description: "MCP, A2A, and chat-controller streams publish once to a Rust SSE hub in the ingress, and a Redis or Valkey capped log relays them across ingress processes."
status: stable
tags:
- decisions
- adr
- sse
- agent
- streaming
generated:
  by: flow/0.35.0
  at: '2026-11-29T00:00:00Z'
sources:
- id: rust-hub
  resource: repo:src/rs/vertebra-http/src/sse.rs::SseHub
  title: Rust SSE hub, topic buffers, and the applied-sequence window
- id: hub-broker
  resource: repo:src/py/vertebra/framework/realtime/streams.py::HubStreamBroker
  title: Python broker that publishes to the hub and runs shared mode
- id: log-entry
  resource: repo:src/py/vertebra/framework/realtime/streams.py::_encode_entry
  title: Shared-log entry layout
- id: resolver
  resource: repo:src/py/vertebra/framework/realtime/streams.py::resolve_stream_broker
  title: Broker selection order
- id: capped-log
  resource: repo:src/py/vertebra/cache/_async.py::AsyncCacheStore.append_capped
  title: Atomic capped log with relay publish
- id: live-tests
  resource: repo:src/py/tests/integration/agent/test_sse_hub_shared.py
  title: Live Redis and Valkey shared-mode tests
verified:
- by: agent:flow-archive
  at: '2026-11-29T00:00:00Z'
  commit: 6cbefb6d
---
# ADR-007: Agent Streams on the Ingress SSE Hub

<!-- truth: start -->
- On a native mount, MCP, A2A, and `AgentChatController` streams publish each event once to the Rust `SseHub` in the ingress, which frames it, fans it out, replays it after `Last-Event-ID`, and closes the stream [^rust-hub] [^hub-broker].
- Topics are `"{namespace}:{stream_id}"`; any worker can publish to a stream without knowing which worker opened it, and the hub refuses a second owner [^hub-broker].
- With a Redis or Valkey cache store, shared mode appends every event to a capped log whose server-side counter assigns the sequence, and a pattern subscription relays it to every ingress [^hub-broker] [^capped-log].
- The log entry layout (`id_len u16 LE`, id, `event_len u16 LE`, event, `flags u8`, data) and the relay payload (`"{seq}\n" + entry`) are a wire format shared by every process on one key prefix [^log-entry].
- The hub accepts each sequence once within a 64-wide window, so a relayed echo of a local event is dropped and concurrent publishers on one topic keep every event [^rust-hub].
- `resolve_stream_broker` picks a configured broker, then the hub on a native mount, then a cache broker, then the in-memory broker [^resolver].
<!-- truth: end -->

## Context

Before this decision, each worker held agent streams in a Python broker. Every event crossed the worker-to-ingress boundary once per subscriber, replay ran in Python, and a client that reconnected to another worker or another embedded `SO_REUSEPORT` child could not resume, because the stream lived in the first worker's memory. Fan-out and framing cost Python time on every event for every subscriber.

## Decision

The ingress owns agent streams. `HubStreamBroker` sends one control frame per event to the Rust `SseHub` (configure, event, terminal, end, close), and the hub keeps a bounded replay ring per topic, writes frames to every subscriber without the GIL, and answers resumes from the ring [^rust-hub] [^hub-broker].

Across ingress processes, shared mode uses the configured Redis or Valkey cache store. `publish` only queues the event. A writer task appends it with one Lua script that trims the log, increments the sequence, and publishes `"{seq}\n" + entry` on `{key_prefix}relay:{topic}`; the writer then applies the event locally with that sequence. One relay task per process applies other processes' events with the relayed sequence. An attach reads the log, sends the frames after the cursor as prelude, and resumes the hub above the log's last sequence; a cursor outside the log gets the exceeded frame and a closed stream [^hub-broker] [^capped-log] [^live-tests].

## Alternatives Rejected

- **Keep streams in the Python worker broker.** Simple, but fan-out and replay stay in Python per subscriber, and resume fails across workers.
- **Redis Streams for shared mode.** They fit a capped append, but the Redis and Valkey drivers differ in pipeline shape, while `eval_script` is uniform across both; one Lua script does the trim, sequence, and relay publish atomically.
- **A dedicated bridge sink for hub publishes.** It needs a second shared-memory path, and the 256-byte lease channel cannot carry frames.

## Consequences

- The Python side holds only registrations (stream, owner, attach count, detach callbacks); frames never return to the worker, so the broker's pull methods raise `TypeError` on the hub transport [^hub-broker].
- The log entry and relay payload formats are shared by every process on one key prefix. Changing either needs a new key prefix or a coordinated restart.
- An event more than 64 sequences behind the newest applied one on a topic is dropped by the hub.
- Without Redis or Valkey, streams are process-local; an embedded worker logs one warning at first broker use.
- When the store fails an append, the event is applied locally with `seq=0` and the stream stays live on that process.

[^rust-hub]: `src/rs/vertebra-http/src/sse.rs::SseHub` — Rust SSE hub, topic buffers, and `SEQ_WINDOW`.
[^hub-broker]: `src/py/vertebra/framework/realtime/streams.py::HubStreamBroker` — Python hub broker and shared mode.
[^log-entry]: `src/py/vertebra/framework/realtime/streams.py::_encode_entry` — Shared-log entry layout.
[^resolver]: `src/py/vertebra/framework/realtime/streams.py::resolve_stream_broker` — Broker selection order.
[^capped-log]: `src/py/vertebra/cache/_async.py::AsyncCacheStore.append_capped` — Atomic capped log with relay publish.
[^live-tests]: `src/py/tests/integration/agent/test_sse_hub_shared.py` — Live Redis and Valkey shared-mode tests.
