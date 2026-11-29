# Planner notes: ch12-a2a-native-grpc

## Files Written

- `chapters/ch12-a2a-native-grpc/spec.md`
- `chapters/ch12-a2a-native-grpc/tasks/t01-core-grpc-codec.md`
- `chapters/ch12-a2a-native-grpc/tasks/t02-grpc-response-stream.md`
- `chapters/ch12-a2a-native-grpc/tasks/t03-stream-close-notice.md`
- `chapters/ch12-a2a-native-grpc/tasks/t04-native-grpc-routes.md`
- `chapters/ch12-a2a-native-grpc/tasks/t05-a2a-grpc-routes.md`
- `chapters/ch12-a2a-native-grpc/tasks/t06-binding-selection.md`
- `chapters/ch12-a2a-native-grpc/tasks/t07-live-test-and-benchmark.md`
- `chapters/ch12-a2a-native-grpc/tasks/t08-docs-and-knowledge.md`
- `chapters/ch12-a2a-native-grpc/planner-notes.md`

## Task Summaries

- t01 — Move gRPC status, frame, percent-encoding, and timeout code to `vertebra_core::grpc`; `vertebra_http::grpc` re-exports it. About 120 LOC. No dependencies.
- t02 — Add `_vertebra.GrpcResponseStream` (`send`, `reply`, `finish`, `closed`) and `grpc_timeout_seconds`; Rust frames messages and sends headers and trailers. About 300 LOC. Depends on t01.
- t03 — Report client close to the producing worker: close sink in `ResponseStreamRegistry`, a per-worker closed-stream ring for SHM, a zero-body probe for embedded. About 280 LOC. Depends on t02.
- t04 — Add `grpc_unary_route` and `grpc_stream_route` in `vertebra.extensions.grpc.routes`; map errors, enforce `grpc-timeout`, stop on close; one type check in `_dispatch_special_return`. About 260 LOC. Depends on t02, t03.
- t05 — Add `mount_a2a_grpc` and shared `call_metadata` in `agent/a2a/grpc_routes.py`; all eleven service methods; A2A status mapping with `google.rpc.Status` details. About 280 LOC. Depends on t04.
- t06 — Add `A2ABindingsConfig.grpc_ingress` and `grpc_require_auth`; mount from `A2AHttpHandler.mount`; advertise the GRPC interface; reject on the Litestar mount. About 120 LOC. Depends on t05.
- t07 — grpcio stub against a live Vertebra server over h2c in embedded and SHM topologies; `tools/benchmarks/a2a_grpc.py` for unary and per-event numbers. About 320 LOC. Depends on t06.
- t08 — Update two user docs and three knowledge chapters. About 140 LOC. Depends on t06.

## Root Spec Issues

Gating check result: native routes do not support gRPC trailers today, so R12 takes its "add that support first" branch. The transport below native routes supports trailers in both topologies. Evidence is in chapter spec section 1.2.

Files shared with other chapters:

- `src/py/vertebra/agent/a2a/sdk.py` — ch01 (renames), ch04 (items 2, 8). ch12 t06 adds two `A2ABindingsConfig` fields.
- `src/py/vertebra/agent/a2a/routes.py` — ch01, ch04 (items 2, 7, 11), ch06 (SSE hub), ch09 (card registration). ch12 t06 edits `_interfaces` and `mount`.
- `src/py/vertebra/agent/a2a/grpc.py` — ch01 if any renamed symbol is imported. ch12 t05 replaces the metadata loop with `call_metadata`.
- `src/py/vertebra/agent/a2a/__init__.py` — ch01. ch12 t06 adds one lazy export.
- `src/py/vertebra/agent/plugin.py` — ch01 (`a2a_v03_only`), ch06, ch09. ch12 t06 adds one check in `_mount_litestar_a2a`.
- `src/py/vertebra/_vertebra.pyi` and `src/rs/vertebra-py/src/lib.rs` — ch03, ch06, ch07, ch08 add symbols. ch12 t02 adds `GrpcResponseStream` and `grpc_timeout_seconds`. These chapters must not run in parallel with ch12.
- `src/rs/vertebra-py/src/transport.rs` — ch06 if it adds a hub submit path. ch12 t03 adds `stream_closed` and `forget_stream`.
- `src/rs/vertebra-http/src/dispatcher/streams.rs` and `dispatcher/shm.rs` — ch06 owns SSE disconnect and may edit them. ch12 t03 adds the close sink.
- `src/rs/vertebra-http/src/response.rs` — ch09 (assets, discovery). ch12 does not edit it.
- `src/py/vertebra/server/_dispatch.py` — ch06 if hub subscription responses are recognized there. ch12 t04 adds one branch at the top of `_dispatch_special_return`.
- `src/py/tests/unit/agent/test_a2a_grpc_binding.py`, `test_a2a_http_bindings.py` — ch01, ch04.
- `docs/usage/a2a-and-workflows.md`, `knowledge/domains/agent/mcp-and-a2a-protocol-harness.md`, `knowledge/architecture/http/protocol-and-offload-modules.md` — listed in root spec section 3 and edited by ch01, ch04, ch06, ch09.

Shared contracts ch12 needs:

- From ch04: `A2AService.send_streaming_message` and `subscribe_to_task` stay async iterators of task events, and `A2ARequestHandler.on_message_send_stream` and `on_subscribe_to_task` keep their signatures. ch12 streams iterate them.
- From ch04 item 11: the peer-address accessor that replaces `request.asgi_scope()` in `A2AHttpHandler.request_context`. ch12 t05 uses the same accessor. If ch04 keeps `asgi_scope()`, t05 calls it only when an identity source is set.
- From ch06: none for gRPC payloads. Hub frames are SSE JSON, so gRPC streams read the task-event iterator, not hub topics. If ch06 adds a worker-bound disconnect signal for native SSE, it should be the close sink in ch12 t03; the root spec should name one owner. Root spec section 2.2 has no row for it.

Suggested root spec additions: a shared-contract row "Stream close notice to producing worker — owner ch12 (or ch06) — consumers native gRPC routes, native SSE", and a row "`vertebra_core::grpc` codec — owner ch12".

## Open Questions

- SHM closed-stream ring layout. `ring_pair.rs` was not read in full during planning. t03 fixes the behavior, the API (`push_closed_stream`, `drain_closed_streams`), capacity, and overflow rule, and leaves placement inside the shared segment set to the task. If the segment set cannot take another ring without a layout version change, t03 needs a revise pass before coding.
- Zero-body probe in embedded mode. `deliver_blocking` and `deliver` return `Closed` for a closed sender and write nothing for an empty body, by reading. No existing test submits an empty continuation frame; `_stream_async_iterable` skips empty chunks. t03's unit test is the proof.
- Procedure gRPC route. `App._register_procedure_and_mount` answers `application/grpc` with `grpc-status` in response headers plus a body and no trailers. That is outside brief section 13 and this chapter leaves it. It can move onto `grpc_unary_route` in a follow-up; the user should decide whether it belongs in this flow.
- Unary cancellation. A client that cancels a unary call before any response frame is not reported to the handler. The grpcio binding cancels the coroutine. `grpc-timeout` bounds the work when the client sets a deadline. Closing this gap needs a request-level cancel signal, which no chapter owns.
- Unary latency direction. The ingress adds a worker hop that `grpc.aio.Server` in-process does not have. t07 records both numbers and does not assume the ingress wins on unary p50; the per-event streaming cost is the number expected to drop.
- Unexpected-exception message. grpcio returns status 2 with the exception text. The plan returns status 2 with the exception type name only, to avoid leaking internals. Confirm that difference is wanted.
