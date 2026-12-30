---
type: Gotcha
title: Server Runtime Limitations
description: Residual runtime boundaries around mid-stream error signaling, per-stream backpressure, client disconnect visibility, fail-loud OS entropy checks, shared libpython requirements, SHM pub/sub limits, diagnostic profiling, WebTransport scope, RSGI WebSocket subprotocols, nested mount limits, shared-memory root discovery documents, and streamed responses under middleware.
status: stable
tags:
- server
- worker
- streaming
- limitations
generated:
  by: flow/0.40.0
  at: "2026-12-12T01:02:03Z"
verified:
- by: agent:antigravity
  at: "2026-12-28T01:20:00Z"
  commit: "53c05ed27"
- by: agent:bb-learn
  at: "2026-12-27T17:45:00Z"
  commit: "e75b06428"
- by: agent:executor
  at: "2026-12-20T20:55:00Z"
  commit: "712f80c60"
- by: agent:executor
  at: "2026-12-19T18:35:00Z"
  commit: 48cc1425
- by: agent:bb-executor
  at: "2026-12-17T01:50:00Z"
  commit: 5adf4c459
- by: agent:flow-executor
  at: "2026-12-13T16:59:04Z"
  commit: d64def3b
- by: agent:flow-docs
  at: '2026-12-13T15:48:03Z'
  commit: 30416beb
- by: agent:flow-learn
  at: "2026-12-12T01:56:52Z"
  commit: 565e5a797
- by: agent:flow-learn
  at: "2026-12-12T01:02:03Z"
  commit: 1f216a63
- by: agent:flow-setup
  at: "2026-11-27T22:10:00Z"
  commit: f3b624a2
- by: agent:flow-executor
  at: "2026-11-17T04:20:00Z"
  commit: 5a833832
- by: agent:flow-executor
  at: "2026-11-13T06:06:00Z"
  commit: 05d88d00
sources:
- id: wire-submit
  resource: repo:src/rs/vertebra-py/src/transport/submit.rs::submit_batch_raw
  title: Batch response handoff
- id: wire-streams
  resource: repo:src/rs/vertebra-py/src/transport/stream.rs::submit_stream_frame
  title: Stream delivery
- id: wire-frame
  resource: repo:src/rs/vertebra-core/src/transport/ring_pair.rs::RESPONSE_FRAME_MAGIC
  title: Response encoding and overflow handling
- id: asgi-protocol-rs
  resource: repo:src/rs/vertebra-py/src/asgi/protocol.rs::AsgiProtocol
  title: Rust ASGI progressive stream flush and mid-stream FLAG_ERROR emission
- id: rsgi-http-rs
  resource: repo:src/rs/vertebra-py/src/rsgi/http.rs::RsgiHttpProtocol
  title: Rust RSGI HTTP progressive response_stream flush
- id: bridge-http-rs
  resource: repo:src/rs/vertebra-http/src/dispatcher/bridge.rs::BridgeCorrelation
  title: Embedded bridge correlation completion and pre-first-frame stream probe
- id: correlation-http-rs
  resource: repo:src/rs/vertebra-http/src/dispatcher/correlation.rs::InFlightRequests
  title: InFlightRequests pre-first-frame probe_pending and take_closed_with_worker reclamation
- id: shm-http-rs
  resource: repo:src/rs/vertebra-http/src/dispatcher/shm.rs::ShmDispatcher
  title: ShmDispatcher periodic sweep_closed_pending reclamation and ClosedStreamRing notification
- id: grpc-http-rs
  resource: repo:src/rs/vertebra-http/src/grpc.rs::is_native_grpc_content_type
  title: Native gRPC vs gRPC-Web media type classification
- id: grpc-py-rs
  resource: repo:src/rs/vertebra-py/src/grpc.rs::GrpcResponseStream
  title: Native gRPC response stream pre-first-frame closed checks and max_message_bytes validation
- id: ring-pair-rs
  resource: repo:src/rs/vertebra-core/src/transport/ring_pair.rs::RingPair
  title: Unified VRE2 SHM unary and streaming frames
- id: shm-reader-rs
  resource: repo:src/rs/vertebra-http/src/dispatcher/shm_reader.rs::drain_worker
  title: Per-worker reader StreamPumpTable isolation and shutdown cancellation
- id: streams-http-rs
  resource: repo:src/rs/vertebra-http/src/dispatcher/streams.rs::ResponseStreamRegistry
  title: Stream frame receiver Infallible contract and disconnect notification
- id: core-id-rs
  resource: repo:src/rs/vertebra-core/src/id.rs
  title: Fail-loud OS entropy pool and Unix fork reseed hook
- id: supervisor-py
  resource: repo:src/py/vertebra/supervisor/_supervisor.py::EmbeddedPythonRuntime
  title: Shared libpython runtime verification for packaged vertebra-server
- id: queue-base-py
  resource: repo:src/py/vertebra/framework/queues/base.py::QueueBackendSettings
  title: Platform-aware queue backend default (memory on win32, shm on POSIX)
- id: shm-queue-py
  resource: repo:src/py/vertebra/framework/queues/backends/core.py::SharedQueueBackend
  title: Multi-process POSIX SharedQueue queue backend
- id: queue-ring-rs
  resource: repo:src/rs/vertebra-py/src/queue_ring.rs::SharedQueue
  title: Rust SharedQueue configurable POSIX SHM ring with payload spill and CAS store
- id: transport-py-rs
  resource: repo:src/rs/vertebra-py/src/transport/mod.rs::init_transport
  title: Unix-only SHM transport and Windows notify-FD fallback
- id: channel-bus-py
  resource: repo:src/py/vertebra/server/channels.py::ChannelBus
  title: Bounded subscriber backpressure and notification bridge
- id: pg-notify-py
  resource: repo:src/py/vertebra/db/adapters/postgres/notify.py::AsyncPostgresNotificationSource
  title: PostgreSQL NOTIFY 8000-byte frame limit and spill envelopes
- id: ora-notify-py
  resource: repo:src/py/vertebra/db/adapters/oracle/notify.py::AsyncOracleNotificationSource
  title: Oracle TxEventQ and DBMS_AQ notification transport
- id: wt-bridge-py
  resource: repo:src/rs/vertebra-py/src/webtransport.rs::register_webtransport_handler
  title: Embedded BatchBridge and SHM worker WebTransport session and unidirectional stream dispatch
- id: broker-py
  resource: repo:src/rs/vertebra-py/src/broker.rs::pubsub_publish
  title: Worker pubsub_publish Embedded and SHM bridge routing
- id: core-bridge-rs
  resource: repo:src/rs/vertebra-core/src/ipc.rs::encode_pubsub_message
  title: Pub/sub inline and one-shot SHM overflow message encoding up to MAX_PUBSUB_MESSAGE_BYTES (16 MiB)
- id: http-profile-rs
  resource: repo:src/rs/vertebra-http/src/profile.rs::ProfileEndpoint
  title: Diagnostic /debug/pprof/heap snapshot and /debug/pprof/profile authorization and feature guards
- id: server-loops-py
  resource: repo:src/py/vertebra/server/loops.py::EventLoopPool
  title: Inline EventLoopPool exit hook and fast-loop eager task factory
- id: server-platform-py
  resource: repo:src/py/vertebra/server/platform.py::ZPagesRegistry
  title: Diagnostic /taskz call-graph and /debug/pprof/heap tracemalloc snapshot boundaries
- id: rsgi-websocket-py
  resource: repo:src/py/vertebra/server/protocols/rsgi/websocket.py::RsgiWebSocketProtocol
  title: RSGI 1.6 WebSocket protocol without subprotocol negotiation
- id: http-zpages-rs
  resource: repo:src/rs/vertebra-http/src/zpages.rs::ZPagesEndpoint
  title: Opt-in HTTP Z-Pages authorization, timeout, and SHM fan-out aggregation
- id: server-worker-py
  resource: repo:src/py/vertebra/server/worker/runner.py::Worker
  title: WebSocket registry construction, mount middleware wrapping, and root WebSocket targets
- id: vertebra-mount-py
  resource: repo:src/py/vertebra/server/mounts/runners.py::MountedAppRunner
  title: Nested Vertebra mount progressive streaming, state inheritance, and before_send propagation
- id: openapi-py
  resource: repo:src/py/vertebra/framework/openapi.py::OpenAPISpecBuilder
  title: OpenAPI schema assembly across root and mounted Vertebra sub-apps
- id: app-discovery-py
  resource: repo:src/py/vertebra/framework/app/core.py::Vertebra
  title: Discovery publication and worker fallback
- id: discovery-publish-rs
  resource: repo:src/rs/vertebra-py/src/discovery.rs::discovery_publish
  title: Shared-memory publication of inline and overflow documents
- id: discovery-cache-rs
  resource: repo:src/rs/vertebra-http/src/discovery.rs::WellKnownDiscoveryCache
  title: Ingress discovery cache and conditional withdrawal
- id: dispatch-mw-py
  resource: repo:src/py/vertebra/server/dispatch/batch.py::run_worker_middleware_request
  title: Middleware stream sentinel continuation and abandoned stream cleanup
- id: server-offload-py
  resource: repo:src/py/vertebra/server/offload.py::register_middleware_stream_response
  title: Worker middleware stream response registration and inline fallback
- id: app-ingress-table-py
  resource: repo:src/py/vertebra/framework/app/core.py::Vertebra.ingress_route_table
  title: Flattened mounted Vertebra route table emission
- id: server-main-rs
  resource: repo:src/rs/vertebra-http/src/main.rs
  title: Ingress router registration of flattened routes and fallback mounts
- id: dispatch-partition-py
  resource: repo:src/py/vertebra/server/dispatch/batch.py::partition_batch
  title: Root discovery documents answered ahead of mounts
- id: http3-rs
  resource: repo:src/rs/vertebra-http/src/http3.rs
  title: HTTP/3 response trailers sent with send_trailers
- id: plain-server-rs
  resource: repo:src/rs/vertebra-http/src/server.rs
  title: Cleartext connections served as HTTP/1.1 unless h2c prior knowledge is enabled
- id: server-guide
  resource: repo:docs/usage/server-and-workers.md
  title: Trailer delivery by protocol and streamed compression
- id: event-loop-research
  resource: repo:.agents/bundles/research/custom_event_loop_20261223.md
  title: Custom Rust event loop vs runtime bridge research dossier
---

# Server Runtime Limitations

<!-- truth: start -->
- Progressive ASGI, RSGI, and native `App` streaming flushes headers on the first non-final chunk; mid-stream application exceptions emit `STREAM_FLAG_ERROR` and terminate the body early because `FrameReceiver` yields `Result<Frame<Bytes>, Infallible>` and HTTP status/headers are already on the wire (`AsgiRunner.__call__` remains collecting by contract) [^asgi-protocol-rs] [^rsgi-http-rs] [^bridge-http-rs] [^ring-pair-rs].
- Each SHM response stream enforces configurable bounded staging (`VERTEBRA_STREAM_QUEUE_DEPTH` / `--stream-queue-depth`, default `64`, minimum `1`) through `StreamPumpTable` and SHM credit grants (`StreamCreditRing` + `control_notifier`): slow clients pause only that stream's async generator or ASGI/RSGI send awaitable (`Condvar` wait outside `SHM_RESPONSE_LOCK` for sync producers) without stalling sibling requests on the same worker or returning `500` overflow errors [^shm-reader-rs] [^streams-http-rs].
- Both `BatchBridge::submit_stream_frame` and SHM worker streams receive client disconnect notifications (`ConnectionResetError` / `asyncio.Task.cancel()` / `notify_disconnect()`) both before and after the first response frame: pre-first-frame liveness is detected immediately on probe in embedded `BridgeCorrelation::deliver_stream_frame` via `InFlightRequests::probe_pending` (`PendingProbe::{Open, Closed, Missing}`) and reclaimed on periodic sweeps in SHM `ShmDispatcher::sweep_closed_pending` (`InFlightRequests::take_closed_with_worker`) pushing `ClosedStreamRing` notices, while `GrpcResponseStream.closed` checks peer disconnect in both `STATE_OPEN` and `STATE_HEADERS_SENT` (and validates `max_message_bytes: int | None`). Post-first-frame drops on HTTP/1.1, HTTP/2, and HTTP/3 (`quic_conn.closed()`) wake `StreamPump` (`sender.closed()`) and `FrameReceiver` drop guards immediately to push `ClosedStreamRing` and wake the worker `vertebra-shm-ctrl` watcher thread via `control_notifier`, while periodic dispatcher sweeps remain a fallback [^bridge-http-rs] [^correlation-http-rs] [^shm-http-rs] [^grpc-py-rs] [^streams-http-rs] [^shm-reader-rs] [^http3-rs].
- Rust ingress classifies native gRPC requests via `is_native_grpc_content_type` (`application/grpc` and `application/grpc+<subtype>`), excluding `application/grpc-web` and `application/grpc-web-text` so gRPC-Web traffic bypasses native gRPC timeout interception and reaches ASGI/Python dispatch unmodified [^grpc-http-rs].
- ID generation in `vertebra-core` requires a functioning OS entropy source (`getrandom::fill`) and panics on failure rather than falling back to time-seeded PRNG state; Unix worker forks automatically advance `FORK_GENERATION` via `pthread_atfork` to reseed child entropy pools [^core-id-rs].
- Packaged POSIX `vertebra-server` wheels use `$ORIGIN`/`@loader_path` relative rpaths and require a dynamically linked shared `libpython` runtime (`ENABLE_SHARED=1`, checked by `EmbeddedPythonRuntime.require_shared_library` unless `VERTEBRA_SERVER_BINARY` is set) [^supervisor-py].
- `SharedQueueBackend` (`vertebra.framework.queues.backends.core` and `vertebra.extensions.litestar.queues.shm_backend`) persists tasks and CAS records across single-host Unix processes via Rust `SharedQueue` with futex and ulock wakeups (configurable `capacity` defaulting to `4096` and `slot_bytes` defaulting to `8192`, `256`-byte record keys, 22-byte `/vtbq_<16-hex>` POSIX `shm_open` names). Payloads exceeding `slot_bytes` spill out-of-line to one-shot POSIX SHM segments or `spill_dir` files (requiring `slot_bytes >= 64`); ring capacity stays fixed per segment (`OverflowError` when full). On Windows (`win32`), `SharedQueue` raises `NotImplementedError`, `QueueBackendSettings` defaults to `"memory"` (`_default_queue_backend_kind`), `init_transport(mode="shm")` raises `RuntimeError`, and `get_request_notify_fd()` returns `-1` (using `get_batch` polling). `ChannelBus` stays single-host in memory; cross-host queue wakeups and channels require Valkey, Redis, PostgreSQL (`NOTIFY` capped at `8,000` bytes with `ChangeFeed` spill envelopes), or Oracle (`TxEventQ` / `DBMS_AQ` with adaptive polling fallback) [^queue-base-py] [^shm-queue-py] [^queue-ring-rs] [^transport-py-rs] [^channel-bus-py] [^pg-notify-py] [^ora-notify-py].
- HTTP/3 WebTransport (`WebTransportSession`, `WebTransportStream`, `WebTransportRecvStream`, `WebTransportSendStream`, `register_webtransport_handler`) runs in both `Topology::Embedded` (`BatchBridge`) and multi-worker `Topology::Shm` (`ShmDispatcher` + `WEBTRANSPORT_HANDLER_ID` worker-pinned SHM IPC) and forwards bidirectional streams, unidirectional streams (`0x54` + `SessionId`), datagrams, and session close codes/reasons; endpoints with WebTransport disabled, unattached embedded sinks, or SHM workers without a registered handler reject extended `CONNECT` with `501 Not Implemented` [^wt-bridge-py].
- SHM worker `pubsub_publish` frames `[topic_len][key_len][topic][key][payload]` into `ShmLeaseTable` channel `__vtb_pubsub__`: encoded frames up to `CHAN_MAX_PAYLOAD_BYTES` (`256` bytes) stay inline, while larger frames up to `MAX_PUBSUB_MESSAGE_BYTES` (`16 MiB`) spill via one-shot POSIX SHM overflow segments (`SHM_PUBSUB_OVERFLOW_MAGIC`) on Unix; `ValueError` is raised when `topic` or `idempotency_key` exceeds `65,535` bytes, total length exceeds `16 MiB`, or on non-Unix targets above `256` bytes. In Python, `vertebra.server.channels.pubsub_publish` reads `vars(_native).get("pubsub_publish")` at import time and resolves it on first call when `None` so stubbed `vertebra._vertebra` modules (such as `tools/docs/generate_cli_docs.py`) import cleanly [^broker-py] [^core-bridge-rs].
- `ProfileEndpoint` (`/debug/pprof/*`) serves `200 OK` JSON process heap/memory snapshots (`/proc/self/statm` on Linux, `mach_task_basic_info` on macOS, without global allocation hooks) for `/debug/pprof/heap` when enabled and bearer-authorized (and `ZPagesRegistry` / `ZPagesConfig` expose `/debug/pprof/heap` with `tracemalloc` when active or `enable_heap_capture=True` / `?capture=1`), while `/debug/pprof/profile` returns `404 Not Found` (`{"error":"profiling feature disabled"}`) unless built with `all(unix, feature = "profiling")` and clamps CPU capture duration to `10 ms..5000 ms` (default `1000 ms`) [^http-profile-rs] [^server-platform-py].
- Inline single-loop `EventLoopPool` instances wrap `loop.run_forever` and `loop.run_until_complete` at construction so `stop()` called from a running loop closes the loop on exit after `_drain_loop()`; custom C or Rust loop types with read-only method descriptors suppress wrapper assignment and still drain pending tasks and async generators before `loop.stop()`, leaving final `loop.close()` to the caller after `run_forever()` returns [^server-loops-py].
- `capture_loop_task_snapshots` and `/taskz` (`ZPagesRegistry.get_tasks_payload` and `get_tasks_payload_async`) use Python 3.14+ `asyncio.capture_call_graph` and `asyncio.format_call_graph` when supported and fall back to `Task.get_stack(limit=8)` on Python 3.12–3.13 or non-stdlib task types; cross-thread background shard inspections bound each shard probe to a `1.0 s` timeout and omit unresponsive, stopped, or closed loops [^server-loops-py] [^server-platform-py].
- Opt-in HTTP Z-Pages on `vtb run` require `--zpages` (`VERTEBRA_ZPAGES_ENABLED=1`) and enforce loopback-only or constant-time Bearer auth, failing closed with `401` on non-loopback binds without a token. Diagnostic worker probes time out after `2.0 s`, Embedded threads share one `ZPagesRegistry` per process, and SHM supports `?worker=<id>` or parallel fan-out merging. Loop lag sampling runs when `VERTEBRA_LOOP_TELEMETRY` is `1` or `true` (or a recorder is attached) and exports under `"loop_telemetry"` in `/varz` on both request-serving workers and `vtb run --worker-only` `HealthProbeServer`, while sync-only workers still record no scheduling lag [^http-zpages-rs] [^server-loops-py] [^server-platform-py].
- `ChannelBus` handles subscriber shutdown cleanly without raising `QueueFull` on full subscriber queues, `MiddlewareMountRunner` preserves idle inline loops without dropping them, `_enter_shared_lifespan` serializes concurrent lifespan startup without races, and `TelemetryPlugin` closes spans deterministically on buffered and streaming completions [^channel-bus-py] [^server-worker-py].
- Warm subprocess startup for `from vertebra import Vertebra, get` benefits from lazy `vtb` CLI and PEP 810 module loading; Criterion `sse_hub` single-subscriber publish runs show `+4.9%` (`200B`) to `+9.4%` (`20KiB`) variance on shared development hardware. Free-threaded `pytest` verification against `.venv-ft` (Python `3.15t`) runs via the free-threaded test and benchmark gates.
- RSGI 1.6 `WebsocketProtocol.accept()` takes no subprotocol argument, so `RsgiWebSocketProtocol.accept()` (server and test client) never sends `Sec-WebSocket-Protocol`; RSGI mounts cannot negotiate a subprotocol offered by the client, and apps that need one must be mounted as ASGI [^rsgi-websocket-py].
- Nested mount boundaries: mounted `Vertebra` and nested `ASGI`/`RSGI`/`WSGI` apps inherit parent `request.state`, run root `before_send` hooks child-to-root without double-running, forward streaming chunks progressively through `mount_stream_scope` and `submit_stream_frame`, wrap mounted native and ASGI/RSGI WebSocket targets with configured `websocket_middleware`, and merge mounted `Vertebra` sub-app routes (and resolvable lazy `Vertebra` mounts) into root OpenAPI schemas unless disabled via `include_in_schema=False`, `inherit_state=False`, `inherit_before_send=False`, or `inherit_websocket_middleware=False`. Remaining boundaries: foreign `ASGI`/`RSGI`/`WSGI` targets do not expose route metadata to OpenAPI, plain HTTP `middleware` stays separate from `websocket_middleware` unless explicitly configured, and `AsgiRunner.__call__` retains its buffered compatibility helper while `drive_asgi_mount` streams progressively [^vertebra-mount-py] [^server-worker-py] [^openapi-py].
- Embedded and shared-memory workers publish updates to the ingress (root discovery documents are answered ahead of mounts in `partition_batch`). A successful publication can take one polling interval to become visible. Withdrawing an ingress entry keeps worker fallback by default [^app-discovery-py] [^discovery-publish-rs] [^discovery-cache-rs] [^dispatch-partition-py].
- Streamed results under Python middleware (`PendingStream` and `register_middleware_stream_response`) stay streamed when middleware returns either the tagged sentinel `Response` or a rebuilt empty-body `Response` preserving status or returning a `2xx` status other than `204`, merging updated headers and status onto the stream; returning a non-empty body, a replacement response without the stream marker, or a non-`2xx`/`204` response (or raising) abandons and closes the unconsumed stream (`PendingStream.claim` / `PendingStream.abandon`), and a dropped mount stream cancels the mounted app [^dispatch-mw-py] [^server-offload-py].
- Trailers on an async body iterator or from an ASGI app reach every HTTP/2 and HTTP/3 client; cleartext HTTP/2 needs `VERTEBRA_H2C=1`, since `serve_plain` otherwise speaks HTTP/1.1 only. Over HTTP/1.1, hyper 1.13 sends them only when the request carries `TE: trailers` and the chunked response lists each field in a `Trailer` header; otherwise the response ends without them. Python compression middleware leaves streamed bodies uncompressed [^http3-rs] [^plain-server-rs] [^server-guide].
- WebSocket root targets: two top-level mounts at `/` resolve silently to the last one, while an ASGI or RSGI app at `/` inside a mounted `Vertebra` app beside another `/` target stops the worker with `WorkerStartupError("/", "websocket")` [^server-worker-py].
- Vertebra flattens only isolated mounts with static or string prefix segments. Constrained parameters stay on the mount matcher so it can reject invalid values. If a parent HTTP or WebSocket route can reach the prefix, or a sibling mount overlaps it, the mount dispatcher serves the child. A root catch-all keeps all mounts on the dispatcher. [^app-ingress-table-py] [^server-main-rs].
- `init_transport(mode)` selects the embedded `BatchBridge` (`"inprocess"`) or inherited SHM ring descriptors (`"shm"` on Unix). Use `submit_batch_raw` for unary replies and `submit_stream_frame` for ordered chunks [^wire-submit][^wire-streams].
- Unary and streaming responses share a 24-byte `VRE2` header. The little-endian fields are magic (`u32`), correlation ID (`u64`), status and flags (`u16` each), then header and body lengths (`u32` each) [^wire-frame].
- Small responses retain all 16 flag bits. Readers and writers must use the same frame layout [^wire-frame].
- `BatchBridge` per-consumer wakeup claims (`get_request_notify_fd`) return `-1` when all `max_workers` entries are claimed, during TLS teardown, or on platforms without a pollable FD (Windows); affected workers fall back to blocking `get_batch` polling [^core-bridge-rs] [^transport-py-rs].
- `activate_pending_webtransport_handler` binds the first activating worker's primary loop as the single `BatchBridge::webtransport_sink`, rather than balancing sessions across multiple worker threads [^wt-bridge-py] [^core-bridge-rs].
- `drive_native_batch`, `drive_asgi_batch`, and `drive_rsgi_batch` run every async request inside a native `RequestTask` (`RequestTaskScope`) with its own `contextvars.Context` from step 1, recycling the task object across non-suspending GIL requests only when no extra reference, weak reference, callback, custom name, or pending cancel is observed (and allocating per request on free-threaded builds). On Python 3.14+, loops that are not yet running execute the batch inside `run_until_complete` so current-task registration succeeds [^server-worker-py].
<!-- truth: end -->

## Operational Context

- **Event-loop close hooks and tracked coroutines**: `uvloop` 0.24.0 and `rloop` 0.5.0 both accept `setattr("close")` in `vertebra-core` `py_async.rs`. `rloop` 0.5.0 lacks `start_tls` and `create_connection(ssl=...)` TLS transport support. It raises `NotImplementedError: TCPTransport protocol cannot be changed` when the server declines SSL under `asyncpg`'s default `ssl=prefer`, and bare `NotImplementedError` when TLS is attempted. Use DSN `sslmode=disable` (or `ssl=False`, `ssl="disable"`, or `PGSSLMODE=disable`) with `asyncpg` on `rloop` [^event-loop-research]. `zuvloop` supports Python 3.14 and newer only, so `setattr` rejection is tested on older interpreters with a `ReadOnlyCloseLoop` subclass. In CI, the `py_async.rs` `zuvloop` check runs only in `ci.yml` `test-rust` on Python 3.14 when the cached virtual environment includes `zuvloop`. `_TrackedCoroutine` from `LameDuckController.track_coro` satisfies `asyncio.iscoroutine` and `inspect.isawaitable`, while `inspect.iscoroutine` returns `False` because it requires `types.CoroutineType`.
- **SSE recycling and ingress JWT `sub` claims**: In `src/rs/vertebra-http/src/sse.rs`, `PublishState.recycled` keeps one uniquely owned evicted `Arc<ScopedEntry>` per topic. It skips recycling on terminal events or closed topics, clears the cached slot on `TopicOpKind::End`, and resets `slot.frame` to empty when `slot.frame.len()` exceeds 256 KiB. Lagging subscribers past `replay_capacity` still cause fresh allocations until they catch up. In `vertebra-http` JWKS verification, `jsonwebtoken` 11.1 `ClaimsForValidation` rejects container-valued `sub` claims with a JSON error.
- **PyO3 cyclic GC and freelists**: `AsgiScope`, `AsgiProtocol`, `RsgiHttpProtocol`, and `WsgiEnviron` gate `freelist = 128` on `not(Py_GIL_DISABLED)` and track recycled instances with `ensure_gc_tracked` [^asgi-protocol-rs] [^rsgi-http-rs]. `RsgiTransport` defines no `__traverse__`, so a cycle anchored solely through `transport -> stream -> disconnect_future -> transport` after `RsgiHttpProtocol` drops is not collected.
- **Platform-gated Rust compilation**: Windows-only branches in `shm.rs` (`ERROR_ACCESS_DENIED`) and `shm_reader.rs` (`run_worker_reader_windows`) compile in Windows CI [^shm-reader-rs]. The `ci.yml` `x86_64-pc-windows-msvc` check covers `vertebra-core` only, while `ci-full.yml` `test-windows` compiles and tests `vertebra-core`, `vertebra-http`, and `vertebra-py`. `#[cfg(Py_GIL_DISABLED)]` and `#[cfg(windows)]` branches in `vertebra-py` run in 3.14t, 3.15t, and Windows CI. `#[cfg(target_endian = "big")]` is not compiled on x86_64 or arm64 CI.

Current server architecture and streaming transport details live in [ASGI, RSGI & WSGI Runners](../../architecture/worker/asgi-and-wsgi-runners.md), [Python Server, Worker Loop & Protocol Adapters Domain](worker-and-protocols.md), [Mounted Vertebra Apps in the Worker](mounted-vertebra-apps.md), and [Multi-Lane Worker Runner](worker-lanes.md).

[^asgi-protocol-rs]: `src/rs/vertebra-py/src/asgi/protocol.rs::AsgiProtocol` — Rust ASGI progressive stream flush and mid-stream `FLAG_ERROR` emission.
[^rsgi-http-rs]: `src/rs/vertebra-py/src/rsgi/http.rs::RsgiHttpProtocol` — Rust RSGI HTTP progressive `response_stream` flush.
[^bridge-http-rs]: `src/rs/vertebra-http/src/dispatcher/bridge.rs::BridgeCorrelation` — Embedded bridge correlation completion and pre-first-frame stream probe.
[^correlation-http-rs]: `src/rs/vertebra-http/src/dispatcher/correlation.rs::InFlightRequests` — `InFlightRequests` pre-first-frame `probe_pending` and `take_closed_with_worker` reclamation.
[^shm-http-rs]: `src/rs/vertebra-http/src/dispatcher/shm.rs::ShmDispatcher` — `ShmDispatcher` periodic `sweep_closed_pending` reclamation and `ClosedStreamRing` notification.
[^grpc-http-rs]: `src/rs/vertebra-http/src/grpc.rs::is_native_grpc_content_type` — Native gRPC vs gRPC-Web media type classification.
[^grpc-py-rs]: `src/rs/vertebra-py/src/grpc.rs::GrpcResponseStream` — Native gRPC response stream pre-first-frame `closed` checks and `max_message_bytes` validation.
[^ring-pair-rs]: `src/rs/vertebra-core/src/transport/ring_pair.rs::RingPair` — Unified `VRE2` unary and streaming frames.
[^shm-reader-rs]: `src/rs/vertebra-http/src/dispatcher/shm_reader.rs::drain_worker` — Per-worker reader `StreamPumpTable` isolation and shutdown cancellation.
[^streams-http-rs]: `src/rs/vertebra-http/src/dispatcher/streams.rs::ResponseStreamRegistry` — `FrameReceiver` `Infallible` contract and `notify_disconnect`.
[^core-id-rs]: `src/rs/vertebra-core/src/id.rs` — Fail-loud OS entropy pool and Unix `pthread_atfork` reseed hook.
[^supervisor-py]: `src/py/vertebra/supervisor/_supervisor.py::EmbeddedPythonRuntime` — Shared `libpython` validation for packaged `vertebra-server`.
[^queue-base-py]: `src/py/vertebra/framework/queues/base.py::QueueBackendSettings` — Platform-aware queue backend default (`memory` on `win32`, `shm` on POSIX).
[^shm-queue-py]: `src/py/vertebra/framework/queues/backends/core.py::SharedQueueBackend` — Multi-process POSIX `SharedQueue` queue backend.
[^queue-ring-rs]: `src/rs/vertebra-py/src/queue_ring.rs::SharedQueue` — Rust `SharedQueue` configurable POSIX SHM ring with payload spill and CAS store.
[^transport-py-rs]: `src/rs/vertebra-py/src/transport/mod.rs::init_transport` — Unix-only SHM transport and Windows notify-FD fallback.
[^channel-bus-py]: `src/py/vertebra/server/channels.py::ChannelBus` — Bounded subscriber backpressure and notification bridge.
[^pg-notify-py]: `src/py/vertebra/db/adapters/postgres/notify.py::AsyncPostgresNotificationSource` — PostgreSQL `NOTIFY` 8000-byte frame limit and spill envelopes.
[^ora-notify-py]: `src/py/vertebra/db/adapters/oracle/notify.py::AsyncOracleNotificationSource` — Oracle `TxEventQ` and `DBMS_AQ` notification transport.
[^wt-bridge-py]: `src/rs/vertebra-py/src/webtransport.rs::register_webtransport_handler` — Embedded `BatchBridge` and SHM worker WebTransport session/stream dispatch (`501` when disabled or unattached).
[^broker-py]: `src/rs/vertebra-py/src/broker.rs::pubsub_publish` — Worker `pubsub_publish` Embedded and SHM bridge routing.
[^core-bridge-rs]: `src/rs/vertebra-core/src/ipc.rs::encode_pubsub_message` — Pub/sub inline and one-shot SHM overflow message encoding up to `MAX_PUBSUB_MESSAGE_BYTES` (`16 MiB`).
[^http-profile-rs]: `src/rs/vertebra-http/src/profile.rs::ProfileEndpoint` — Diagnostic `/debug/pprof/heap` snapshot and `/debug/pprof/profile` authorization and feature guards.
[^server-loops-py]: `src/py/vertebra/server/loops.py::EventLoopPool` — Inline `EventLoopPool` exit hook and fast-loop eager task factory.
[^server-platform-py]: `src/py/vertebra/server/platform.py::ZPagesRegistry` — Diagnostic `/taskz` call-graph and `/debug/pprof/heap` `tracemalloc` snapshot boundaries.
[^rsgi-websocket-py]: `src/py/vertebra/server/protocols/rsgi/websocket.py::RsgiWebSocketProtocol` — RSGI 1.6 WebSocket protocol without subprotocol negotiation.
[^http-zpages-rs]: `src/rs/vertebra-http/src/zpages.rs::ZPagesEndpoint` — Opt-in HTTP Z-Pages authorization, `2.0 s` diagnostic timeout, and SHM fan-out aggregation.
[^server-worker-py]: `src/py/vertebra/server/worker/runner.py::Worker` — WebSocket registry construction, mount middleware wrapping, and root WebSocket targets.
[^vertebra-mount-py]: `src/py/vertebra/server/mounts/runners.py::MountedAppRunner` — Nested `Vertebra` mount progressive streaming, state inheritance, and `before_send` propagation.
[^openapi-py]: `src/py/vertebra/framework/openapi.py::OpenAPISpecBuilder` — OpenAPI schema assembly across root and mounted `Vertebra` sub-apps.
[^app-discovery-py]: `src/py/vertebra/framework/app/core.py::Vertebra` — Discovery publication and worker fallback.
[^discovery-publish-rs]: `src/rs/vertebra-py/src/discovery.rs::discovery_publish` — Shared-memory publication of inline and overflow documents.
[^discovery-cache-rs]: `src/rs/vertebra-http/src/discovery.rs::WellKnownDiscoveryCache` — Ingress discovery cache and conditional withdrawal.
[^dispatch-mw-py]: `src/py/vertebra/server/dispatch/batch.py::run_worker_middleware_request` — Middleware stream sentinel continuation and abandoned stream cleanup.
[^server-offload-py]: `src/py/vertebra/server/offload.py::register_middleware_stream_response` — Worker middleware stream response registration and inline fallback.
[^dispatch-partition-py]: `src/py/vertebra/server/dispatch/batch.py::partition_batch` — Root discovery documents answered ahead of mounts.
[^http3-rs]: `src/rs/vertebra-http/src/http3.rs` — HTTP/3 response trailers sent with `send_trailers`.
[^plain-server-rs]: `src/rs/vertebra-http/src/server.rs` — Cleartext connections served as HTTP/1.1 unless h2c prior knowledge is enabled.
[^server-guide]: `docs/usage/server-and-workers.md` — Trailer delivery by protocol and streamed compression.
[^app-ingress-table-py]: `src/py/vertebra/framework/app/core.py::Vertebra.ingress_route_table` — Flattened mounted `Vertebra` route table emission.
[^server-main-rs]: `src/rs/vertebra-http/src/main.rs` — Ingress router registration of flattened routes and fallback mounts.
[^wire-submit]: `src/rs/vertebra-py/src/transport/submit.rs::submit_batch_raw` — Batch response handoff.
[^wire-streams]: `src/rs/vertebra-py/src/transport/stream.rs::submit_stream_frame` — Stream delivery.
[^wire-frame]: `src/rs/vertebra-core/src/transport/ring_pair.rs::RESPONSE_FRAME_MAGIC` — Response encoding and overflow handling.
[^event-loop-research]: `.agents/bundles/research/custom_event_loop_20261223.md` — Release event-loop matrix and `rloop` 0.5.0 `asyncpg` compatibility findings.
