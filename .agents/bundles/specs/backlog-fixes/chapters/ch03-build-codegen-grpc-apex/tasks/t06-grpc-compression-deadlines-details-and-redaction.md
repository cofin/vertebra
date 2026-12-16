---
type: Task
id: "ch03:t06"
chapter_id: ch03-build-codegen-grpc-apex
title: "Issue #547: Wire gRPC LPM compression, grpc-timeout, status details, pre-header checks, and INTERNAL redaction"
description: "Implement gzip LPM payload compression/decompression, enforce grpc-timeout deadlines, emit grpc-status-details-bin, validate requests before sending headers, redact INTERNAL exceptions, and fix native route inbound limits and CancelledError mapping."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/utils/grpc.py:54-101"
  - "src/py/vertebra/extensions/grpc/registry.py:148-204"
  - "src/py/vertebra/extensions/grpc/registry.py:289-354"
  - "src/py/vertebra/extensions/grpc/registry.py:455-506"
  - "src/py/vertebra/framework/routing/grpc.py:43-146"
  - "src/py/vertebra/framework/routing/grpc.py:201-209"
  - "src/py/tests/unit/extensions/grpc/test_routes.py:428-622"
files:
  - src/py/vertebra/utils/grpc.py
  - src/py/vertebra/extensions/grpc/registry.py
  - src/py/vertebra/framework/routing/grpc.py
tests:
  - src/py/tests/unit/extensions/grpc/test_routes.py
estimated_loc: 220
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: grpc-utils
    resource: repo:src/py/vertebra/utils/grpc.py::encode_lpm_frame
    title: "gRPC LPM frame encoder and decoder"
  - id: grpc-registry
    resource: repo:src/py/vertebra/extensions/grpc/registry.py::GrpcServiceRegistry.handle_asgi
    title: "GrpcServiceRegistry ASGI dispatch and trailers"
  - id: grpc-routes
    resource: repo:src/py/vertebra/framework/routing/grpc.py::grpc_unary_route
    title: "Native gRPC route helpers"
tags:
  - grpc
  - framing
  - security
completed_at: 2026-12-16T01:04:49Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve GitHub issue `#547` across `src/py/vertebra/utils/grpc.py`, `src/py/vertebra/extensions/grpc/registry.py`, and `src/py/vertebra/framework/routing/grpc.py`, with unit tests in `src/py/tests/unit/extensions/grpc/test_routes.py`. Leave `src/rs/` untouched.

## Bounded Read Manifest

- `src/py/vertebra/utils/grpc.py:54-101` — `encode_lpm_frame` and `decode_lpm_frames`.
- `src/py/vertebra/extensions/grpc/registry.py:148-204` — `handle_asgi` header emission, auth, method/codec checks, and exception handling.
- `src/py/vertebra/extensions/grpc/registry.py:289-354` — `_prime_frame_header` and `_iter_lpm_frames`.
- `src/py/vertebra/extensions/grpc/registry.py:455-506` — `_send_trailers` and `_build_context`.
- `src/py/vertebra/framework/routing/grpc.py:43-146` — `grpc_unary_route` and `grpc_stream_route` timeout/cancel/error handling.
- `src/py/vertebra/framework/routing/grpc.py:201-209` — `_decode` request decoding.
- `src/py/tests/unit/extensions/grpc/test_routes.py:428-622` — existing ASGI assertions (`events[-1]["headers"]`).

## Symbol & Signature Contracts

- `src/py/vertebra/utils/grpc.py`:
  - `encode_lpm_frame(payload: bytes, *, compressed: bool = False) -> bytes`: when `compressed=True`, gzip-compress `payload` (`gzip.compress(payload)`) and pack header `(1, len(compressed_payload))`.
  - `decode_lpm_frames(data: bytes | bytearray | memoryview, *, max_message_bytes: int | None = None) -> list[bytes]`: when `compressed == 1`, decompress via `gzip.decompress` (mapping `OSError`/`EOFError`/`zlib.error` to `GrpcError(GrpcStatus.INTERNAL, "corrupt compressed gRPC frame")`) and check decompressed length against `max_message_bytes` (`GrpcError(GrpcStatus.RESOURCE_EXHAUSTED, ...)`).
- `src/py/vertebra/extensions/grpc/registry.py`:
  - Read `grpc-encoding` (accept `"identity"` or `"gzip"`; reject unsupported encoding with `GrpcStatus.UNIMPLEMENTED` when a frame has `compressed == 1` or unsupported `grpc-encoding` header) and `grpc-accept-encoding` in `_build_context` / `handle_asgi`.
  - In `_iter_lpm_frames`, decompress `compressed == 1` frames using `gzip.decompress` (validating encoding and enforcing `self._max_message_bytes` on both compressed wire length and decompressed length). When outbound response compression is negotiated (`"gzip"` in `grpc-accept-encoding` when enabled, or helper parameter), support `encode_lpm_frame(..., compressed=...)`.
  - In `handle_asgi`:
    - Validate HTTP method (`scope.get("method", "POST").upper() == "POST"` -> else `INVALID_ARGUMENT`/`UNIMPLEMENTED`), authentication, spec lookup, and codec BEFORE sending `http.response.start`.
    - When a pre-dispatch check fails, emit `http.response.start` (`status: 200`, `headers: [(b"content-type", response_ct)]`, `trailers: True`) followed by `_send_trailers(...)` so `events[-1]` remains `http.response.trailers` (preserving existing `test_routes.py` line 461 and line 608 assertions while keeping HTTP method/auth/codec failures free of body frames).
    - Wrap `_dispatch_spec` in `asyncio.timeout(ctx.timeout_seconds)` when `ctx.timeout_seconds is not None`; on `TimeoutError` when expired, call `_send_trailers(send, GrpcStatus.DEADLINE_EXCEEDED, "deadline exceeded")`.
    - Update `_send_trailers(self, send, status: GrpcStatus, details: str, *, status_details: bytes | None = None) -> None` to append `(b"grpc-status-details-bin", base64.b64encode(status_details).rstrip(b"="))` when `status_details` is non-None, and pass `status_details=exc.status_details` in `except GrpcError as exc:` handlers.
    - In `except Exception:`, log the traceback with `_logger.exception(...)` and send `_send_trailers(send, GrpcStatus.INTERNAL, "internal server error")` without exposing `str(exc)`.
- `src/py/vertebra/framework/routing/grpc.py`:
  - In `_decode(request: Request, request_type: type[RequestT], max_message_bytes: int) -> tuple[RequestT | None, tuple[GrpcStatus, str] | None]`: check `request.body` frame size/content against `max_message_bytes` before or during LPM decoding and return `(None, (GrpcStatus.RESOURCE_EXHAUSTED, _INBOUND_OVERSIZE))` when exceeded (`INVALID_ARGUMENT` otherwise).
  - Validate `grpc_timeout_seconds(timeout)` in a targeted `try/except ValueError:` block before `asyncio.timeout`, finishing with `GrpcStatus.INVALID_ARGUMENT` on malformed `grpc-timeout`.
  - Map `asyncio.CancelledError` in `grpc_unary_route` and non-peer-closed `grpc_stream_route` to `GrpcStatus.CANCELLED` (`"call cancelled"`) instead of `GrpcStatus.UNAVAILABLE`.

## Edge Cases & Error Semantics

- Compressed LPM payload that expands beyond `max_message_bytes` (zip bomb) raises `GrpcError(GrpcStatus.RESOURCE_EXHAUSTED, ...)` immediately after decompression (or bounded decompression).
- `grpc_unary_route` and `grpc_stream_route` with `timeout="bad-unit"` finish with `GrpcStatus.INVALID_ARGUMENT`, not `GrpcStatus.UNKNOWN`.
- Partial trailing LPM headers in `decode_lpm_frames` still raise `GrpcError(GrpcStatus.INTERNAL, "incomplete gRPC LPM header")` per `test_decode_lpm_frames_rejects_trailing_partial_header`.

## Public-Seam Test Blueprint

- In `src/py/tests/unit/extensions/grpc/test_routes.py`:
  - Test `encode_lpm_frame(..., compressed=True)` / `decode_lpm_frames` roundtrip and compressed oversize rejection (`RESOURCE_EXHAUSTED`).
  - Test `GrpcServiceRegistry` with `compressed=True` + `grpc-encoding: gzip`, `grpc-timeout` expiration (`grpc-status: 4`), `GrpcError(..., status_details=b"\x08\x05")` emitting `grpc-status-details-bin`, pre-dispatch `GET` rejection, and unhandled handler exception redacting `str(exc)` under `grpc-status: 13`.
  - Test `grpc_unary_route` and `grpc_stream_route` inbound `max_message_bytes` enforcement (`grpc-status: 8`), malformed `grpc-timeout` (`grpc-status: 3`), and task cancellation (`grpc-status: 1`).

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/utils/grpc.py src/py/vertebra/extensions/grpc/registry.py src/py/vertebra/framework/routing/grpc.py src/py/tests/unit/extensions/grpc/test_routes.py && uv run --no-sync mypy src/py/vertebra/utils/grpc.py src/py/vertebra/extensions/grpc/registry.py src/py/vertebra/framework/routing/grpc.py src/py/tests/unit/extensions/grpc/test_routes.py && uv run --no-sync pytest src/py/tests/unit/extensions/grpc/test_routes.py -q --tb=short
```

## Acceptance Criteria

- [x] Compressed LPM frames roundtrip via gzip and reject oversized decompressed payloads with `RESOURCE_EXHAUSTED`.
- [x] `GrpcServiceRegistry` enforces `grpc-timeout`, emits `grpc-status-details-bin`, checks method/auth/spec/codec before `http.response.start`, and redacts `INTERNAL` errors.
- [x] Native `grpc_unary_route` and `grpc_stream_route` enforce inbound `max_message_bytes`, map bad `grpc-timeout` to `INVALID_ARGUMENT`, and map `CancelledError` to `CANCELLED`.
- [x] `test_routes.py` passes with zero Ruff/Mypy errors.

## Notes & Discoveries

- Note `test_routes.py` lines 461 and 608 assert `events[-1]["headers"]` contains `b"grpc-status"`; keeping `http.response.trailers` as the last emitted event on pre-dispatch errors preserves compatibility with those assertions.
- `gzip.GzipFile.read(max_message_bytes + 1)` bounds zip-bomb decompression without allocating unbounded memory; an empty 0-byte compressed frame payload is rejected as `INTERNAL` (`"corrupt compressed gRPC frame"`).
- `make lint` was not run directly because concurrent `ch03` workers share the repository and `make lint` runs workspace-wide auto-fixes; scoped `ruff check`, `ruff format --check`, `mypy`, `pyright`, `check_extras.py`, `check_package_metadata.py`, and `review_setup validate` all passed with 0 errors. `test_a2a_grpc_ingress.py` requires unsetting sandbox HTTP proxy variables (`http_proxy`/`https_proxy`) for loopback `grpcio` calls (26/26 passed once unset). `.agents/bundles/knowledge/` was left untouched per `ch12` ownership.
