---
type: Task
id: "ch10:t09"
chapter_id: ch10-framework-server-security-storage
title: "Preserve streaming delivery and async generator cleanup through Python middleware (#519)"
description: "Keep streaming delivery intact when Python middleware mutates or wraps a stream Response placeholder and ensure abandoned or cancelled middleware streams always close the underlying async generator."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch10:t08"
read_set:
  - "src/py/vertebra/server/dispatch/batch.py:577-758"
  - "src/py/vertebra/server/mounts/nested.py:1-160"
  - "src/py/tests/unit/server/test_mount_pipeline.py:1-140"
  - "src/py/tests/unit/server/test_stream_backpressure.py:1-120"
files:
  - src/py/vertebra/server/dispatch/batch.py
  - src/py/vertebra/server/mounts/nested.py
tests:
  - src/py/tests/unit/server/test_mount_pipeline.py
  - src/py/tests/unit/server/test_stream_backpressure.py
estimated_loc: 150
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: ca739c62e
sources:
  - id: batch-mw
    resource: "repo:src/py/vertebra/server/dispatch/batch.py::_run_worker_middleware_request"
    title: "Worker middleware pipeline special-return sentinel handling"
  - id: nested-mount
    resource: "repo:src/py/vertebra/server/mounts/nested.py::MountedAppRunner"
    title: "Mounted Vertebra app streaming and middleware forwarding"
tags:
  - server
  - middleware
  - streaming
  - issue-519
completed_at: 2026-12-17T01:12:50Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve GitHub issue `#519` so streamed results passing through single or stacked Python middleware preserve progressive streaming when middleware inspects headers/status or wraps the stream sentinel. Close the underlying async generator (`aclose()`) whenever middleware replaces, drops, or cancels the stream[^batch-mw][^nested-mount].

Scope boundaries:
- Do not modify `coercion.py` or `streaming.py` `before_send` dispatch (owned by `ch10:t08`).
- Do not modify `/taskz` or Z-Pages handling in `batch.py` (owned by `ch10:t13`).
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/server/dispatch/batch.py:577-758` — `_compile_worker_middleware_pipeline`, `_run_worker_middleware_request`[^batch-mw]
- `src/py/vertebra/server/mounts/nested.py:1-160` — `MountedAppRunner` stream forwarding[^nested-mount]
- `src/py/tests/unit/server/test_mount_pipeline.py:1-140` — middleware pipeline tests
- `src/py/tests/unit/server/test_stream_backpressure.py:1-120` — stream backpressure and cleanup tests

## Symbol & Signature Contracts

1. **`src/py/vertebra/server/dispatch/batch.py` (`_compile_worker_middleware_pipeline`, `_run_worker_middleware_request`)**:
   - Tag special stream sentinel `Response` objects (using a lightweight identity map keyed by `request_id` or sentinel token). Track whether middleware constructed a replacement `Response` carrying the sentinel's stream marker or replaced it with a distinct body.
   - Preserve progressive streaming with updated status and headers when middleware returns the sentinel or a `Response` copying the sentinel without replacing its body.
   - Whenever middleware raises, short-circuits, or replaces the sentinel with a concrete non-streaming body, close any unconsumed `special_raw` generator via `_close_abandoned_stream(special_raw)` in `finally`.
2. **`src/py/vertebra/server/mounts/nested.py` (`MountedAppRunner`)**:
   - Apply the same abandoned-stream cleanup guarantee across mounted `Vertebra` sub-app middleware chains so cancelling or short-circuiting a mount middleware closes the child async generator cleanly.

## Edge Cases & Error Semantics

- **Stacked middleware**: If middleware A adds a response header via `Response(resp.status, resp.body, headers)` and middleware B mutates headers in place, both header sets reach the streamed wire response.
- **Explicit body replacement**: If middleware intentionally replaces a stream with a different concrete payload (e.g., `Response(403, b"forbidden")`), the generator is closed (`aclose()`) and the replacement response is submitted without streaming stale chunks.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/server/test_mount_pipeline.py`**:
  - Add `@pytest.mark.parametrize` tests over single and stacked Python middleware that (a) mutate headers in place, (b) construct a replacement `Response` preserving status/headers, or (c) short-circuit with an error response. Assert progressive streaming in (a)–(b) and async generator `.aclose()` execution in (c).
- **`src/py/tests/unit/server/test_stream_backpressure.py`**:
  - Verify cancelling an in-flight middleware-wrapped stream closes the underlying async generator cleanly without resource leaks.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/server/dispatch/batch.py src/py/vertebra/server/mounts/nested.py src/py/tests/unit/server/test_mount_pipeline.py src/py/tests/unit/server/test_stream_backpressure.py`
- `uv run --no-sync mypy src/py/vertebra/server/dispatch/batch.py src/py/vertebra/server/mounts/nested.py`
- `uv run --no-sync pytest src/py/tests/unit/server/test_mount_pipeline.py src/py/tests/unit/server/test_stream_backpressure.py -q --tb=short`

## Acceptance Criteria

- Streaming responses stay streamed through single and stacked Python middleware inspecting or wrapping headers/status.
- Dropped, replaced, or cancelled middleware streams always invoke `aclose()` / `close()` on the underlying generator.
- Ruff, Mypy, and both server test suites pass.

## Notes & Discoveries

- Note for `ch12` (`#529`): Update `.agents/bundles/knowledge/domains/server/server-runtime-limitations.md` line 175 (`Streamed results under Python middleware stay streamed only while middleware returns the placeholder Response object itself`) once this task lands.
