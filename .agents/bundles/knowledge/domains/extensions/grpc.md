---
type: Concept
title: "gRPC Services & Wire Framing"
description: "gRPC wire codec in vertebra-core, GrpcResponseStream trailers from native routes, native unary and streaming route helpers, and typed @grpc_method services with Protobuf v3 schema generation."
status: stable
tags:
  - domains
  - extensions
  - grpc
  - http2
  - protobuf
generated:
  by: flow/0.26.0
  at: "2026-11-04T04:33:00Z"
verified:
  - by: agent:flow-executor
    at: "2026-12-06T11:40:00Z"
    commit: 07a8a2fc
  - by: agent:flow-executor
    at: "2026-11-29T05:30:00Z"
    commit: 1e87eea3
  - by: agent:flow-executor
    at: "2026-11-17T05:50:00Z"
    commit: 5a833832
  - by: agent:flow-setup
    at: "2026-11-07T03:55:00Z"
    commit: 067fa901
  - by: agent:flow-setup
    at: "2026-11-04T04:33:00Z"
    commit: f741701
sources:
  - id: src-vertebra-core-src-grpc-rs
    resource: repo:src/rs/vertebra-core/src/grpc.rs
    title: "gRPC status, LPM frame, percent-encoding, and timeout codec"
  - id: src-vertebra-py-src-grpc-rs
    resource: repo:src/rs/vertebra-py/src/grpc.rs::GrpcResponseStream
    title: "GrpcResponseStream and grpc_timeout_seconds"
  - id: src-extensions-grpc-routes-py
    resource: repo:src/py/vertebra/extensions/grpc/routes.py
    title: "grpc_unary_route and grpc_stream_route"
  - id: src-vertebra-http-src-grpc-rs
    resource: repo:src/rs/vertebra-http/src/grpc.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/grpc.rs)"
  - id: src-extensions-grpc-init-py
    resource: repo:src/py/vertebra/extensions/grpc/__init__.py
    title: "Public gRPC package re-export facade (src/py/vertebra/extensions/grpc/__init__.py)"
  - id: src-extensions-grpc-status-py
    resource: repo:src/py/vertebra/extensions/grpc/status.py
    title: "gRPC status codes, errors, context, and method specs (src/py/vertebra/extensions/grpc/status.py)"
  - id: src-extensions-grpc-framing-py
    resource: repo:src/py/vertebra/extensions/grpc/framing.py
    title: "gRPC LPM framing and status percent-encoding (src/py/vertebra/extensions/grpc/framing.py)"
  - id: src-extensions-grpc-registry-py
    resource: repo:src/py/vertebra/extensions/grpc/registry.py
    title: "gRPC @grpc_method decorator and GrpcServiceRegistry (src/py/vertebra/extensions/grpc/registry.py)"
  - id: src-extensions-grpc-proto-py
    resource: repo:src/py/vertebra/extensions/grpc/proto.py
    title: "Protobuf v3 schema generator (src/py/vertebra/extensions/grpc/proto.py)"
  - id: src-extensions-grpc-plugin-py
    resource: repo:src/py/vertebra/extensions/grpc/registry.py::GrpcPlugin
    title: "GrpcPlugin InitPlugin integration (src/py/vertebra/extensions/grpc/registry.py)"
  - id: src-build-codegen-protobuf-py
    resource: repo:src/py/vertebra/build/codegen/protobuf.py
    title: "Python implementation module (src/py/vertebra/build/codegen/protobuf.py)"
  - id: src-framework-security-jwks-py
    resource: repo:src/py/vertebra/framework/security/jwt.py::JWKSVerifier
    title: "Shared JWKSVerifier for inbound gRPC bearer authentication"
---

# gRPC Services & Wire Framing

<!-- truth: start -->
- `vertebra_core::grpc` owns `GrpcStatus`, `GrpcError`, `GrpcFrame`, LPM framing, `grpc-message` percent-encoding, and `parse_grpc_timeout`; `vertebra_http::grpc` re-exports them and keeps the `http`-typed builders.
- `_vertebra.GrpcResponseStream` frames each message in Rust, sends response headers once, and ends the call with `grpc-status`, `grpc-message`, and `grpc-status-details-bin` HTTP/2 trailers in embedded and SHM topologies.
- `grpc_unary_route` and `grpc_stream_route` in `vertebra.extensions.grpc.routes` decode one protobuf request, map `GrpcError` and other failures to trailers, enforce `grpc-timeout`, and stop a stream when the client closes it.
- A native route that returns an unfinished `GrpcResponseStream` ends with status `13`; the ingress submits nothing else for it.
- `GrpcServiceRegistry` negotiates `application/grpc+proto` vs `application/grpc+msgpack` codecs (`grpc-status` `12` when unsupported, matching response `content-type`), bounds streaming and unary frames to `max_message_bytes` (`4 MiB` default, `grpc-status` `8` when exceeded), and enforces optional inbound JWT auth via `JWKSVerifier`.
- `@grpc_method`, `ProtobufSchemaGenerator`, `GrpcPlugin`, `ProtobufGenerator`, and `ProtobufParser` expose typed unary and streaming gRPC handlers paired with bidirectional `.proto` route codegen across `vertebra.extensions.grpc.{status,framing,registry,proto,routes}` (re-exported from `vertebra.extensions.grpc`).
<!-- truth: end -->

Vertebra pairs the gRPC codec in [`src/rs/vertebra-core/src/grpc.rs`](../../../../../src/rs/vertebra-core/src/grpc.rs)[^src-vertebra-core-src-grpc-rs], native HTTP/2 framing in [`src/rs/vertebra-http/src/grpc.rs`](../../../../../src/rs/vertebra-http/src/grpc.rs)[^src-vertebra-http-src-grpc-rs], and native route responses in [`src/rs/vertebra-py/src/grpc.rs`](../../../../../src/rs/vertebra-py/src/grpc.rs)[^src-vertebra-py-src-grpc-rs] with typed Python handlers, JWKS bearer authentication, and `.proto` v3 schema generation in [`vertebra.extensions.grpc`](../../../../../src/py/vertebra/extensions/grpc/__init__.py)[^src-extensions-grpc-init-py] and [`vertebra.build.codegen.protobuf`](../../../../../src/py/vertebra/build/codegen/protobuf.py)[^src-build-codegen-protobuf-py].

## 1. Rust gRPC Codec and HTTP/2 Framing (`vertebra-core/src/grpc.rs`, `vertebra-http/src/grpc.rs`)

| Symbol | Responsibility |
|---|---|
| [`GrpcFrame`](../../../../../src/rs/vertebra-core/src/grpc.rs) / `encode_grpc_frame` / `decode_grpc_frames` | Encodes and decodes 5-byte LPM headers (`1` compression byte + `4` big-endian length bytes, `DEFAULT_MAX_GRPC_MESSAGE_SIZE = 4 MiB`). |
| [`GrpcStatus`](../../../../../src/rs/vertebra-core/src/grpc.rs) / [`GrpcError`](../../../../../src/rs/vertebra-core/src/grpc.rs) | Canonical status codes `0..=16`, `parse_grpc_timeout` (`1` to `8` digits, `H`, `M`, `S`, `m`, `u`, `n`), and RFC 3986 `percent_encode_grpc_message` / `percent_decode_grpc_message`. `vertebra_http::grpc` re-exports every item. |
| [`GrpcWireFormat`](../../../../../src/rs/vertebra-http/src/grpc.rs) | Negotiates `application/grpc+msgpack` (`Msgpack`) vs `application/grpc+proto` / `application/grpc` (`Proto`) from `content-type`. |
| [`build_grpc_response_with_trailers`](../../../../../src/rs/vertebra-http/src/grpc.rs) | Hyper body streaming LPM data frames followed by HTTP/2 `Frame::trailers` when `FLAG_TRAILERS` (`1 << 5`) is set; `build_grpc_trailers_only_response` answers ingress rejections. |

## 2. Native Route Responses (`vertebra-py/src/grpc.rs`, `extensions/grpc/routes.py`)

[`GrpcResponseStream`](../../../../../src/rs/vertebra-py/src/grpc.rs)[^src-vertebra-py-src-grpc-rs] is one call's response. Its state is one atomic, so free-threaded builds cannot send headers twice.

| Call | Frames |
| --- | --- |
| `send(payload)` | First call: `STREAMING \| HEADERS_SENT` with `content-type` and one LPM frame; later calls: `STREAMING` with one LPM frame. `ValueError` over `max_message_bytes`, `ConnectionResetError` after the client left, `RuntimeError` after `finish`. |
| `reply(payload)` | The message and OK trailers in one GIL-detached submit. |
| `finish(status, message, details)` | A headers frame when no message went out, then `STREAMING \| TRAILERS \| FINAL` with `grpc-status`, a percent-encoded `grpc-message`, and unpadded base64 `grpc-status-details-bin`. Silent after the client left. |
| `closed` | `False` until headers are sent; then the SHM closed-stream set or an embedded zero-body probe. |

Every submit goes through `ResponseSubmitter::submit_stream_frames_inner`. `grpc_timeout_seconds` converts a `grpc-timeout` value to seconds.

[`grpc_unary_route` and `grpc_stream_route`](../../../../../src/py/vertebra/extensions/grpc/routes.py)[^src-extensions-grpc-routes-py] build `POST` routes tagged `grpc`. The endpoint decodes exactly one request message with `Request.decode_grpc_frames(request_type, "proto")` (status `3` otherwise), runs the call under `asyncio.timeout` when `grpc-timeout` is present (status `4`), maps `GrpcError(status, details, status_details=...)` to trailers, an oversize reply to `8`, worker shutdown to `14`, and any other exception to `2` with the exception type name. Streaming routes poll `closed` from one re-armed `loop.call_later` timer every `close_poll_seconds` and cancel the endpoint task when the client left; the source iterator is closed and no trailers are written. `_dispatch_special_return` and the Rust native return path treat a returned stream as submitted.

## 3. Python `@grpc_method`, Registry, Plugin, Auth & Protobuf v3 Codegen (`extensions/grpc/*`, `build/codegen/protobuf.py`)

- **[`status.py`](../../../../../src/py/vertebra/extensions/grpc/status.py)[^src-extensions-grpc-status-py] & [`framing.py`](../../../../../src/py/vertebra/extensions/grpc/framing.py)[^src-extensions-grpc-framing-py]**: Define canonical `GrpcStatus` codes (`0..16`), `GrpcError`, frozen `GrpcContext`, `GrpcMethodKind` (`UNARY`, `SERVER_STREAMING`, `CLIENT_STREAMING`, `BIDI_STREAMING`), `GrpcMethodSpec`, and 5-byte LPM framing helpers (`encode_lpm_frame`, `decode_lpm_frames`, `percent_encode_grpc_message`).
- **[`@grpc_method(service=..., package="vertebra", name=...)`](../../../../../src/py/vertebra/extensions/grpc/registry.py)[^src-extensions-grpc-registry-py] & [`GrpcServiceRegistry`](../../../../../src/py/vertebra/extensions/grpc/registry.py)**: `@grpc_method` introspects type annotations on async handlers to build a frozen `GrpcMethodSpec` over `msgspec.Struct`, registered Protobuf types (`register_proto_codec`), and `AsyncIterator` streams. `GrpcServiceRegistry` registers `@grpc_method` callables by `/<package>.<service>/<Method>` path and dispatches ASGI HTTP/2 requests (`handle_asgi`). `_resolve_codec` matches `application/grpc+proto` (registered `_proto_codecs` or `FromString`/`SerializeToString`, returning `GrpcStatus.UNIMPLEMENTED` `12` when unsupported) and `application/grpc+msgpack` (`msgspec.Struct`), always emitting the matching response `content-type` header. Frame priming and `_iter_lpm_frames` enforce `max_message_bytes` (`4 MiB` default), rejecting oversized unary or streaming frames with `GrpcStatus.RESOURCE_EXHAUSTED` (`8`). When `jwks_verifier` ([`JWKSVerifier`](../../../../../src/py/vertebra/framework/security/jwt.py)[^src-framework-security-jwks-py]) or `auth_required=True` is set, inbound Bearer tokens are verified and bound into `AgentContext`, rejecting missing or invalid tokens with `GrpcStatus.UNAUTHENTICATED` (`16`).
- **[`GrpcPlugin`](../../../../../src/py/vertebra/extensions/grpc/registry.py)[^src-extensions-grpc-plugin-py]**: Implements `InitPlugin` to wire `GrpcServiceRegistry`, `@grpc_method` handlers, native routes, optional ASGI mounts, and `TypeDependency[GrpcServiceRegistry]` providers onto `Vertebra(plugins=[...])`.
- **[`ProtobufSchemaGenerator`](../../../../../src/py/vertebra/extensions/grpc/proto.py)[^src-extensions-grpc-proto-py], [`ProtobufGenerator`](../../../../../src/py/vertebra/build/codegen/protobuf.py), & [`ProtobufParser`](../../../../../src/py/vertebra/build/codegen/protobuf.py)**: Renders `.proto` v3 schemas from registered `GrpcServiceRegistry` definitions (`generate_from_registry`) and supports bidirectional `.proto` v3 route and client codegen.

[^src-vertebra-core-src-grpc-rs]: `src/rs/vertebra-core/src/grpc.rs` — gRPC status, LPM frame, percent-encoding, and timeout codec.
[^src-vertebra-py-src-grpc-rs]: `src/rs/vertebra-py/src/grpc.rs::GrpcResponseStream` — `GrpcResponseStream` and `grpc_timeout_seconds`.
[^src-extensions-grpc-routes-py]: `src/py/vertebra/extensions/grpc/routes.py` — `grpc_unary_route` and `grpc_stream_route`.
[^src-vertebra-http-src-grpc-rs]: `src/rs/vertebra-http/src/grpc.rs` — Rust implementation module (src/rs/vertebra-http/src/grpc.rs).
[^src-extensions-grpc-init-py]: `src/py/vertebra/extensions/grpc/__init__.py` — Public gRPC package re-export facade.
[^src-extensions-grpc-status-py]: `src/py/vertebra/extensions/grpc/status.py` — `GrpcStatus`, `GrpcError`, `GrpcContext`, `GrpcMethodKind`, and `GrpcMethodSpec`.
[^src-extensions-grpc-framing-py]: `src/py/vertebra/extensions/grpc/framing.py` — `encode_lpm_frame`, `decode_lpm_frames`, and `percent_encode_grpc_message`.
[^src-extensions-grpc-registry-py]: `src/py/vertebra/extensions/grpc/registry.py` — `@grpc_method` decorator and `GrpcServiceRegistry`.
[^src-extensions-grpc-proto-py]: `src/py/vertebra/extensions/grpc/proto.py` — `ProtobufSchemaGenerator` for `.proto` v3 schema rendering.
[^src-extensions-grpc-plugin-py]: `src/py/vertebra/extensions/grpc/registry.py::GrpcPlugin` — `GrpcPlugin` `InitPlugin` integration.
[^src-build-codegen-protobuf-py]: `src/py/vertebra/build/codegen/protobuf.py` — Python implementation module (src/py/vertebra/build/codegen/protobuf.py).
[^src-framework-security-jwks-py]: `src/py/vertebra/framework/security/jwt.py::JWKSVerifier` — Shared `JWKSVerifier` for inbound gRPC bearer authentication.
