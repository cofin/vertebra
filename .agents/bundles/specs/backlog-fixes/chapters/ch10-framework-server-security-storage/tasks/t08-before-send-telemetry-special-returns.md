---
type: Task
id: "ch10:t08"
chapter_id: ch10-framework-server-security-storage
title: "Run before_send and telemetry spans on streaming, tuple, Arrow, and storage results (#518)"
description: "Ensure before_send hooks and TelemetryPlugin spans run before wire header submission and finalize accurately for streaming, tuple, Arrow, and StreamingStorageResponse results."
worksheet_format: full
status: draft
state: pending
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/server/responses/coercion.py:636-810"
  - "src/py/vertebra/server/responses/streaming.py:188-367"
  - "src/py/vertebra/server/responses/streaming.py:414-471"
  - "src/py/vertebra/framework/telemetry.py:490-570"
  - "src/py/tests/unit/telemetry/test_plugin.py:210-260"
files:
  - src/py/vertebra/server/responses/coercion.py
  - src/py/vertebra/server/responses/streaming.py
  - src/py/vertebra/framework/telemetry.py
tests:
  - src/py/tests/unit/server/test_responses_fastpaths.py
  - src/py/tests/unit/telemetry/test_plugin.py
estimated_loc: 175
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: coercion
    resource: "repo:src/py/vertebra/server/responses/coercion.py::_runs_before_send"
    title: "Response coercion and before_send predicate"
  - id: streaming
    resource: "repo:src/py/vertebra/server/responses/streaming.py::_dispatch_stream"
    title: "Streaming, tuple, Arrow, and storage dispatch"
  - id: telemetry
    resource: "repo:src/py/vertebra/framework/telemetry.py::TelemetryPlugin"
    title: "TelemetryPlugin request span lifecycle"
tags:
  - server
  - telemetry
  - streaming
  - issue-518
---

## Objective & Scope Boundary

Resolve GitHub issue `#518` so `before_send` hooks and `TelemetryPlugin` spans run consistently across streaming, tuple, Arrow, and `StreamingStorageResponse` results, propagating `before_send` header mutations onto the wire and closing spans with accurate HTTP status codes upon completion[^coercion][^streaming][^telemetry].

Scope boundaries:
- Do not modify worker middleware pipeline handling (`batch.py` / `nested.py`, owned by `ch10:t09`).
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/server/responses/coercion.py:636-810` — `_await_async_item`, `_runs_before_send`, `_dispatch_special_return`[^coercion]
- `src/py/vertebra/server/responses/streaming.py:188-367`, `414-471` — `_stream_sync_iterable`, `_stream_async_iterable`, `_submit_async_storage_response`, `_dispatch_stream`[^streaming]
- `src/py/vertebra/framework/telemetry.py:490-570` — `_make_before_send_hook` span finalization[^telemetry]
- `src/py/tests/unit/telemetry/test_plugin.py:210-260` — existing span tests

## Symbol & Signature Contracts

1. **`src/py/vertebra/server/responses/coercion.py` & `streaming.py`**:
   - For buffered special returns (unary `(status, headers, body)` tuples, `ArrowCursor`/`RustArrowCursor`, `serialize_fastpath_special_result`, and `StreamingStorageResponse`), materialize or resolve the `Response` with its headers and status and run `before_send` hooks BEFORE calling `submit`, so `before_send` mutations (`traceparent`, custom headers) reach the response sent to the client.
   - For streaming returns (sync/async iterables and `TopicSubscription`), accept `before_send` hooks + `request` in `_dispatch_stream` / `_stream_sync_iterable` / `_stream_async_iterable`:
     - Build a lightweight header-carrier `Response(status, b"", headers, request_id)` and invoke `before_send` hooks BEFORE sending `STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT` (collecting header mutations such as security headers or `traceparent` without buffering stream chunks).
     - Separate pre-send header hooks from span completion: either allow `TelemetryPlugin` to open/attach a completion callback or invoke span end / `/rpcz` finalization when the stream finishes (`STREAM_FLAG_FINAL` or `STREAM_FLAG_ERROR` / cancellation) so span duration covers the full stream lifetime.
2. **`TelemetryPlugin` (`src/py/vertebra/framework/telemetry.py`)**:
   - Ensure `_make_before_send_hook` handles both buffered `Response` objects and streaming pre-send / completion hooks cleanly: record accurate status codes (`200`, `500`, etc.) and end OTel spans + `/rpcz` counts when special or streaming responses complete, without leaving open spans behind.

## Edge Cases & Error Semantics

- **Existing `_leave_span_open_at` tests in `test_plugin.py`**: Preserve unit tests exercising span eviction or address reuse when a request never reaches `before_send` (such as a request rejected before guards). Update any test that previously assumed `/export` returning `bytes` or streaming skipped `before_send`.
- **Stream error after headers**: If a stream raises after `STREAM_FLAG_HEADERS_SENT` is sent, ensure the open span still ends (recording `error.type` if available) rather than leaking in `_open_spans`.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/server/test_responses_fastpaths.py`**:
  - `@pytest.mark.parametrize` test across streaming async/sync iterables, `(status, headers, body)` tuples, `ArrowCursor`, and `StreamingStorageResponse` verifying `before_send` executes and mutates wire headers (`x-before-send`, `traceparent`) on all four response kinds.
- **`src/py/tests/unit/telemetry/test_plugin.py`**:
  - Verify `TelemetryPlugin` records spans with accurate status codes and zero leaked `_open_spans` for streaming, tuple, Arrow, and storage return paths.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/server/responses/coercion.py src/py/vertebra/server/responses/streaming.py src/py/vertebra/framework/telemetry.py src/py/tests/unit/server/test_responses_fastpaths.py src/py/tests/unit/telemetry/test_plugin.py`
- `uv run --no-sync mypy src/py/vertebra/server/responses/coercion.py src/py/vertebra/server/responses/streaming.py src/py/vertebra/framework/telemetry.py`
- `uv run --no-sync pytest src/py/tests/unit/server/test_responses_fastpaths.py src/py/tests/unit/telemetry/test_plugin.py -q --tb=short`

## Acceptance Criteria

- `before_send` header mutations apply on wire responses for streaming, tuple, Arrow, and storage returns.
- `TelemetryPlugin` records accurate status codes and closes spans cleanly on completion or failure for all four response kinds.
- Ruff, Mypy, and both test suites pass.

## Notes & Discoveries

- Note for `ch12` (`#529`): Update `.agents/bundles/knowledge/domains/framework/plugin-limitations.md` line 105 (`TelemetryPlugin spans and /rpcz counts come from before_send, which streaming, SSE, Arrow, storage, and tuple responses bypass`).
