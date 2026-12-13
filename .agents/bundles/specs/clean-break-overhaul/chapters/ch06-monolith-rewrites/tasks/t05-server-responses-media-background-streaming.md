---
type: Task
id: "ch06:t05"
chapter_id: ch06-monolith-rewrites
title: "Extract server/responses/{media,background,streaming}.py from server/_responses.py"
description: "Create media, background, and streaming submodules under src/py/vertebra/server/responses/ preserving all ch01-ch05 response encoding, direct-submit, and streaming behavior."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/server/_responses.py:90-256"
  - "src/py/vertebra/server/_responses.py:504-886"
  - "src/py/vertebra/server/_responses.py:1075-1554"
files:
  - src/py/vertebra/server/responses/media.py
  - src/py/vertebra/server/responses/background.py
  - src/py/vertebra/server/responses/streaming.py
tests:
  - src/py/tests/unit/server/test_dispatch.py
estimated_loc: 240
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 7db01c75
sources:
  - id: server-responses
    resource: "repo:src/py/vertebra/server/_responses.py::ResponseContentType"
    title: "Response coercion, media, streaming, and background dispatch monolith"
tags:
  - refactoring
  - python
  - server
  - modularity
---

# Task ch06:t05 — Extract server/responses/{media,background,streaming}.py from server/_responses.py

## Objective & Scope Boundary

Create `media.py`, `background.py`, and `streaming.py` inside `src/py/vertebra/server/responses/` from the post-`ch05` state of `src/py/vertebra/server/_responses.py`[^server-responses]. Do not delete `server/_responses.py` yet (atomic switchover executes in `ch06:t07`). Preserve all upstream `ch01`–`ch05` additions and removals (MsgPack `type_encoders`, `_UnrenderableMediaTypeError`, `RawJsonResponse`/`RawMsgPackResponse`, `TopicSubscription`/`GrpcResponseStream`, and removal of dead `_guard_native_coro`).

## Bounded Read Manifest

- `src/py/vertebra/server/_responses.py:90-256` — `ResponseContentType`, media encoding helpers, worker executor lifecycle.
- `src/py/vertebra/server/_responses.py:504-886` — `BackgroundResponse`, `QueuedBackgroundTask`, completion callbacks, sync/async background submission.
- `src/py/vertebra/server/_responses.py:1075-1554` — header normalization, streaming extraction/coercion, sync/async iterable streaming, fastpath tuple submission, and `_dispatch_special_return`.

## Contracts & Edge Cases

- `src/py/vertebra/server/responses/media.py`:
  - Own `ResponseContentType`, `_encode_content_type_header`, `_build_response_content_type`, `_media_type_content_type`, `_encode_msgpack_body` (preserving `ch01` `type_encoders` cache), `_encode_text_body`, `_reject_body` (preserving `ch01` `_UnrenderableMediaTypeError`), `_apply_content_type`, `_is_valid_response_headers`, `_normalize_header_pairs`, and `_to_str_header_pairs`.
- `src/py/vertebra/server/responses/background.py`:
  - Own `get_worker_executor`, `shutdown_worker_executor`, `_is_background_response`, `_is_queued_background_task`, `_apply_background_overrides`, `_materialize_background_response`, `_run_or_schedule_coro`, `_await_coro_discard`, `_run_background_tasks_async`, `_run_background_tail_async`, `_run_background_tasks_sync`, `_notify_direct_submit_tail_async`, `_notify_direct_submit_async`, `_notify_direct_submit`, `_invoke_on_complete`, `_invoke_on_complete_async`, `_await_with_completion`, `_await_stream_then_background`, `_submit_background_response_sync`, and `_submit_background_response_async`.
- `src/py/vertebra/server/responses/streaming.py`:
  - Own `_is_async_storage_response`, `_is_stream_body`, `_extract_streaming_response`, `_extract_unary_tuple_response`, `_coerce_stream_chunk`, `_collect_sync_stream_bytes`, `_collect_async_stream_bytes`, `_stream_sync_iterable`, `_stream_async_iterable`, `_submit_fastpath_tuple`, `_submit_async_storage_response`, `_run_after_special_dispatch`, `_merge_special_response_headers`, `_make_special_middleware_sentinel`, and `_dispatch_special_return`.
- Ensure zero circular imports between `media.py`, `background.py`, `streaming.py`, and `coercion.py` (dependency direction: `media` -> `streaming` -> `background` -> `coercion`, passing callback references where `background`/`streaming` invoke `coercion` error submission).
- Zero inline `#` comments, sorted `__all__` tuples, Google-style docstrings.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Lint and format check | Run `ruff check` and `ruff format --check` on the three new files | Zero violations (respecting `BLE001` parity moved in `ch06:t07`) |
| Existing dispatch baseline | Run `src/py/tests/unit/server/test_dispatch.py` | Existing suite stays green prior to switchover |

## Verification

```bash
uv run --no-sync ruff check --ignore BLE001 src/py/vertebra/server/responses/media.py src/py/vertebra/server/responses/background.py src/py/vertebra/server/responses/streaming.py
uv run --no-sync ruff format --check src/py/vertebra/server/responses/media.py src/py/vertebra/server/responses/background.py src/py/vertebra/server/responses/streaming.py
uv run --no-sync pytest src/py/tests/unit/server/test_dispatch.py -q --tb=short
```

## Acceptance Criteria

- `media.py`, `background.py`, and `streaming.py` live under `src/py/vertebra/server/responses/` with acyclic imports, sorted `__all__` tuples, and zero inline `#` comments.
- All post-`ch05` media encoding, background execution, and streaming behaviors are preserved.

Keep the response module graph acyclic. Media owns shared response predicates and encoders. Background owns callbacks and the error stub. Streaming handles frames. Coercion coordinates background submission and stream dispatch.
