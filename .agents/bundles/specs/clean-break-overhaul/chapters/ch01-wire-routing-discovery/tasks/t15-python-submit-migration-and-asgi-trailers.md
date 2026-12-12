---
type: Task
id: "ch01:t15"
chapter_id: ch01-wire-routing-discovery
title: "Add Python submit delegates in _responses.py and migrate _mount_pipeline.py and _asgi/_runner.py"
description: "Provide thin submit_response and submit_response_raw delegates in server/_responses.py backed by submit_batch_raw, migrate _mount_pipeline.py and _asgi/_runner.py away from legacy PyO3 submit imports, route ASGI trailers through submit_stream_frame, and merge parameterized mount path_params into ASGI scopes."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch01:t05"
  - "ch01:t13"
read_set:
  - "src/py/vertebra/server/_responses.py:1-55"
  - "src/py/vertebra/server/_responses.py:1380-1420"
  - "src/py/vertebra/server/_mount_pipeline.py:1-125"
  - "src/py/vertebra/server/_asgi/_runner.py:1-60"
  - "src/py/vertebra/server/_asgi/_runner.py:575-660"
  - "src/py/tests/unit/server/test_asgi_scope_and_extensions.py:195-240"
  - "src/py/tests/unit/server/test_stream_trailers.py:1-84"
files:
  - src/py/vertebra/server/_responses.py
  - src/py/vertebra/server/_mount_pipeline.py
  - src/py/vertebra/server/_asgi/_runner.py
tests:
  - src/py/tests/unit/server/test_stream_trailers.py
  - src/py/tests/unit/server/test_asgi_scope_and_extensions.py
estimated_loc: 125
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: ea60b4a6
sources:
  - id: py-responses
    resource: "repo:src/py/vertebra/server/_responses.py::_await_async_item"
    title: "Response submission helpers"
  - id: py-transport
    resource: "repo:src/rs/vertebra-py/src/transport.rs::submit_stream_frame"
    title: "Native stream and trailer submission"
tags:
  - pyo3
  - transport
  - asgi
  - trailers
  - python
completed_at: 2026-12-12T22:51:36Z
blocked_reason: null
---

# Task ch01:t15 — Add Python submit delegates in _responses.py and migrate _mount_pipeline.py and _asgi/_runner.py

## Objective & Scope Boundary

Migrate `server/_responses.py`, `server/_mount_pipeline.py`, and `server/_asgi/_runner.py` off the four legacy PyO3 submit functions (`submit_results`, `submit_response`, `submit_response_raw`, `submit_raw_response`) so only `submit_batch_raw` and `submit_stream_frame` are imported from `vertebra._vertebra`[^py-transport][^py-responses]:

1. Define thin one-line Python delegates `submit_response` and `submit_response_raw` in `src/py/vertebra/server/_responses.py` forwarding to `submit_batch_raw`.
2. Switch `src/py/vertebra/server/_mount_pipeline.py` to import `submit_response` from `vertebra.server._responses`.
3. Switch `src/py/vertebra/server/_asgi/_runner.py` to import `submit_response` from `vertebra.server._responses` and `submit_stream_frame` from `vertebra._vertebra`, updating `_emit_trailers` to call `submit_stream_frame` instead of `_native_submit_raw_response`.
4. Ensure `AsgiRunner` preserves parameterized mount `path_params` decoded on `AsgiScope` (`#349`) and concrete matched `root_path` when computing mounted scopes (matching `/tenants/42` instead of literal `/tenants/{tenant_id:int}`).

Write zero inline `#` comments in Python; use PEP 585/604 types and Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/server/_responses.py:1-55` and `1380-1420` — `submit_response` import and `_submit_coerced` default `submit=submit_response`.
- `src/py/vertebra/server/_mount_pipeline.py:1-125` — `submit_response` import and `_serve` dispatch.
- `src/py/vertebra/server/_asgi/_runner.py:1-60` and `575-660` — `_native_submit_raw_response`, `_native_submit_response`, `_emit_trailers`, `handle_request` mount prefix stripping.
- `src/py/tests/unit/server/test_asgi_scope_and_extensions.py:195-240` — trailer monkeypatch test targeting `_native_submit_raw_response`.
- `src/py/tests/unit/server/test_stream_trailers.py:1-84` — trailer integration assertions.

## Contracts & Edge Cases

- In `src/py/vertebra/server/_responses.py`:
  - Remove `submit_response` import from `vertebra._vertebra`; import `submit_batch_raw` from `vertebra._vertebra`.
  - Define:
    - `def submit_response(response: Response) -> None: submit_batch_raw((response,))`
    - `def submit_response_raw(request_id: int, status: int, body: Buffer, headers_raw: Buffer | None = None) -> None:` calling `submit_batch_raw(((request_id, status, body, headers_raw),))` when `headers_raw is not None` else `submit_batch_raw(((request_id, status, body),))`.
- In `src/py/vertebra/server/_mount_pipeline.py`:
  - Import `submit_response` from `vertebra.server._responses` instead of `vertebra._vertebra`.
- In `src/py/vertebra/server/_asgi/_runner.py`:
  - Remove `_native_submit_raw_response` and `_native_submit_response` imports from `vertebra._vertebra`.
  - Import `submit_stream_frame as _native_submit_stream_frame` from `vertebra._vertebra` and `submit_response as _native_submit_response` from `vertebra.server._responses`.
  - In `_emit_trailers`: call `_native_submit_stream_frame(req_id, resp.status, STREAM_FLAG_STREAMING | STREAM_FLAG_TRAILERS | STREAM_FLAG_FINAL, resp.trailers, b"")` (preserving exact trailer pairs and flags).
  - For parameterized mounts (`self._prefix` containing `{`): derive concrete `root_path` from the request's normalized path and matched prefix segment count (such as `"/tenants/42"` instead of literal `"/tenants/{id:int}"`). Keep `scope["path_params"]` populated from `AsgiScope` index 16 (`#349`).

## Test Matrix

- Update `src/py/tests/unit/server/test_asgi_scope_and_extensions.py` (lines 205-214):
  - Monkeypatch `_native_submit_stream_frame` instead of `_native_submit_raw_response` and assert `(req_id, status, STREAM_FLAG_STREAMING | STREAM_FLAG_TRAILERS | STREAM_FLAG_FINAL, trailers, b"")`.
  - Add test verifying `AsgiScope` normalizes `path` (`"/users//42/"` -> `"/users/42"`), preserves `raw_path == b"/users//42/"`, and exposes parameterized mount `path_params` (`{"tenant_id": "42"}`) plus concrete `root_path == "/tenants/42"`.
- Run `src/py/tests/unit/server/test_stream_trailers.py` confirming end-to-end trailer delivery over `submit_stream_frame`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/server/_responses.py src/py/vertebra/server/_mount_pipeline.py src/py/vertebra/server/_asgi/_runner.py src/py/tests/unit/server/test_asgi_scope_and_extensions.py src/py/tests/unit/server/test_stream_trailers.py
uv run --no-sync mypy src/py/vertebra/server/_responses.py src/py/vertebra/server/_mount_pipeline.py src/py/vertebra/server/_asgi/_runner.py
uv run --no-sync pytest src/py/tests/unit/server/test_stream_trailers.py src/py/tests/unit/server/test_asgi_scope_and_extensions.py src/py/tests/unit/server/test_mount_pipeline.py -q --tb=short
```

## Acceptance Criteria

- `_responses.py`, `_mount_pipeline.py`, and `_asgi/_runner.py` import only `submit_batch_raw` and `submit_stream_frame` from `vertebra._vertebra`.
- `_emit_trailers` delivers trailer frames via `submit_stream_frame`.
- Parameterized mounts produce concrete `root_path` and populated `scope["path_params"]`.
- All targeted pytest, Ruff, and Mypy checks pass.
