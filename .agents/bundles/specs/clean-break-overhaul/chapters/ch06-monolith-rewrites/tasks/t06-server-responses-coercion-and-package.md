---
type: Task
id: "ch06:t06"
chapter_id: ch06-monolith-rewrites
title: "Extract server/responses/{coercion,__init__}.py from server/_responses.py"
description: "Create server/responses/coercion.py and server/responses/__init__.py preserving direct-submit types, submit_response/submit_response_raw delegates, _classify_return_type and _RETURN_KIND_* constants, before_send hooks, and Rust finalize.rs exports."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: characterization
depends_on:
  - "ch06:t05"
read_set:
  - "src/py/vertebra/server/_responses.py:1-89"
  - "src/py/vertebra/server/_responses.py:257-503"
  - "src/py/vertebra/server/_responses.py:888-1074"
files:
  - src/py/vertebra/server/responses/coercion.py
  - src/py/vertebra/server/responses/__init__.py
tests:
  - src/py/tests/unit/server/test_dispatch.py
estimated_loc: 245
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 7db01c75
sources:
  - id: server-responses
    resource: "repo:src/py/vertebra/server/_responses.py::_await_async_item"
    title: "Async and coerced response submission in _responses.py"
tags:
  - refactoring
  - python
  - server
  - modularity
---

# Task ch06:t06 — Extract server/responses/{coercion,__init__}.py from server/_responses.py

## Objective & Scope Boundary

Create `src/py/vertebra/server/responses/coercion.py` and `src/py/vertebra/server/responses/__init__.py` completing the `vertebra.server.responses` package[^server-responses]. Do not delete `server/_responses.py` yet (atomic switchover executes in `ch06:t07`).

## Bounded Read Manifest

- `src/py/vertebra/server/_responses.py:1-89` — imports, `__all__`, `_DIRECT_SUBMIT_TYPES`, `submit_response` and `submit_response_raw` delegates (from `ch01:t15`), bound `_DEFAULT_JSON_ENCODE`, `_classify_return_type` plus nine `_RETURN_KIND_*` constants and `_cached_return_kind` (from `ch04:t17`), and module constants.
- `src/py/vertebra/server/_responses.py:257-503` — `_AsyncErrorStub`, `_schedule_coros`, `_build_route_exception_context`, `_has_custom_not_found`, `_materialize_response`, `before_send` sync/async submission, exception submission, `_format_default_native_error`, `_coerce_response`, `_direct_submit_status`.
- `src/py/vertebra/server/_responses.py:888-1074` — `_submit_coerced`, `_await_async_item` (preserving `ch04` exact `dict`/`list` skip and capped `_cached_return_kind`), `_is_potential_special_return`, `_runs_before_send`.

## Contracts & Edge Cases

- `src/py/vertebra/server/responses/coercion.py`:
  - Own `submit_response`, `submit_response_raw` (post-`ch01:t15` one-line delegates backed by `submit_batch_raw`), `_AsyncErrorStub`, `_DIRECT_SUBMIT_TYPES` (including `TopicSubscription`, `GrpcResponseStream`, `RawJsonResponse`, `RawMsgPackResponse` from `ch01` and `ch03`), `_DEFAULT_JSON_ENCODE`, `_RETURN_KIND_RESPONSE`, `_RETURN_KIND_DIRECT_SUBMIT`, `_RETURN_KIND_PLAIN_JSON`, `_RETURN_KIND_BYTES`, `_RETURN_KIND_STR`, `_RETURN_KIND_OTHER`, `_RETURN_KIND_CACHE_MAX`, `_cached_return_kind`, `_classify_return_type` (from `ch04:t17`), `_schedule_coros`, `_build_route_exception_context`, `_has_custom_not_found`, `_materialize_response`, `_run_before_send_sync`, `_run_before_send_async`, `_submit_before_send_async`, `_submit_with_before_send`, `_submit_exception_async`, `_submit_exception`, `_format_default_native_error`, `_coerce_response`, `_direct_submit_status`, `_submit_coerced`, `_await_async_item`, `_is_potential_special_return`, and `_runs_before_send`.
  - Omit `_guard_native_coro` and any other helpers deleted in `ch05`.
- `src/py/vertebra/server/responses/__init__.py`:
  - Re-export all public and cross-module server symbols consumed across `vertebra.server.*`, `vertebra.testing.*`, `vertebra.supervisor._worker`, `vertebra.framework._exceptions`, `vertebra.extensions.*`, and `src/rs/vertebra-py/src/asgi/finalize.rs`: explicitly including `submit_response`, `submit_response_raw`, `submit_stream_frame`, `_format_default_native_error`, `_classify_return_type`, `_cached_return_kind`, `_RETURN_KIND_CACHE_MAX`, and all six `_RETURN_KIND_*` constants (`_RETURN_KIND_RESPONSE`, `_RETURN_KIND_DIRECT_SUBMIT`, `_RETURN_KIND_PLAIN_JSON`, `_RETURN_KIND_BYTES`, `_RETURN_KIND_STR`, `_RETURN_KIND_OTHER`).
  - Declare sorted `__all__` tuple matching the active post-`ch05` exports.
- Zero inline `#` comments, Google-style docstrings, strict `mypy` and `pyright` compliance.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Package imports and Rust/upstream hook attributes | Inspect `submit_response`, `submit_response_raw`, `submit_stream_frame`, `_format_default_native_error`, `_classify_return_type`, and `_RETURN_KIND_*` on `vertebra.server.responses` | All attributes exist and resolve cleanly |
| Strict typing | Run `mypy` and `pyright` on `src/py/vertebra/server/responses/` | Zero errors |
| Lint and format | Run `ruff check --ignore BLE001` and `ruff format --check` on `src/py/vertebra/server/responses/` | Zero errors |

## Verification

```bash
uv run --no-sync ruff check --ignore BLE001 src/py/vertebra/server/responses/
uv run --no-sync ruff format --check src/py/vertebra/server/responses/
uv run --no-sync mypy src/py/vertebra/server/responses/
uv run --no-sync pyright src/py/vertebra/server/responses/
```

## Acceptance Criteria

- `src/py/vertebra/server/responses/` contains `__init__.py`, `media.py`, `background.py`, `streaming.py`, and `coercion.py` passing `mypy` and `pyright`.
- `submit_response`, `submit_response_raw`, `submit_stream_frame`, `_format_default_native_error`, `_classify_return_type`, all six `_RETURN_KIND_*` constants, `_AsyncErrorStub`, `_DIRECT_SUBMIT_TYPES`, and `ResponseContentType` are exported from `vertebra.server.responses`.

Use the six return kinds in the implementation and the bounded _cached_return_kind LRU. Export the constants, keep the cache private and verify its bound via cache_info.
