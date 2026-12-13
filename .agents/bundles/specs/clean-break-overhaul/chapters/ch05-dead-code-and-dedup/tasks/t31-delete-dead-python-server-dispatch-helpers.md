---
type: Task
id: "ch05:t31"
chapter_id: ch05-dead-code-and-dedup
title: "Delete dead Python server helpers _guard_native_coro, scalar_query_converter, parse_lenient_bool_query, and _try_submit_native_special_return"
description: "Delete uncalled _guard_native_coro, scalar_query_converter, parse_lenient_bool_query, and _try_submit_native_special_return after verifying src/rs/vertebra-py/src/asgi/finalize.rs string lookups do not reference them, migrating test_background_response_and_direct_submit.py onto live dispatch seams."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-py/src/asgi/finalize.rs:165-270"
  - "src/rs/vertebra-py/src/asgi/finalize.rs:415-435"
  - "src/py/vertebra/server/_responses.py:55-75"
  - "src/py/vertebra/server/_responses.py:425-445"
  - "src/py/vertebra/server/_fastpath_core.py:35-50"
  - "src/py/vertebra/server/_fastpath_core.py:290-345"
  - "src/py/vertebra/server/_dispatch.py:65-85"
  - "src/py/vertebra/server/_dispatch.py:642-665"
  - "src/py/tests/unit/testing/test_background_response_and_direct_submit.py:20-40"
  - "src/py/tests/unit/testing/test_background_response_and_direct_submit.py:620-675"
  - "src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py:905-925"
files:
  - src/py/vertebra/server/_responses.py
  - src/py/vertebra/server/_fastpath_core.py
  - src/py/vertebra/server/_dispatch.py
tests:
  - src/py/tests/unit/testing/test_background_response_and_direct_submit.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
  - src/py/tests/unit/server/test_routing.py
estimated_loc: 80
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: d3a43871
sources:
  - id: py-finalize
    resource: "repo:src/rs/vertebra-py/src/asgi/finalize.rs::try_submit_native_special_checked"
    title: "Rust-to-Python string lookups into _dispatch and _responses"
  - id: server-responses
    resource: "repo:src/py/vertebra/server/_responses.py::_guard_native_coro"
    title: "Dead _guard_native_coro helper"
  - id: server-fastpath
    resource: "repo:src/py/vertebra/server/_fastpath_core.py::scalar_query_converter"
    title: "Dead scalar_query_converter helper"
  - id: server-dispatch
    resource: "repo:src/py/vertebra/server/_dispatch.py::_try_submit_native_special_return"
    title: "Dead _try_submit_native_special_return helper"
tags:
  - server
  - dead-code
  - pyo3-safety
---

# ch05:t31 — Delete Dead Python Server Helpers `_guard_native_coro`, `scalar_query_converter`, `parse_lenient_bool_query`, and `_try_submit_native_special_return`

## Objective & Scope Boundary

Delete four dead Python server helpers (`_guard_native_coro`, `scalar_query_converter`, its sole callee `parse_lenient_bool_query`, and `_try_submit_native_special_return`) and their `__all__` entries after confirming `src/rs/vertebra-py/src/asgi/finalize.rs` does not reference any of them via `getattr`[^py-finalize][^server-responses][^server-fastpath][^server-dispatch].

Preserve every attribute resolved by Rust in `finalize.rs`: `_is_background_response`, `_DIRECT_SUBMIT_TYPES`, `submit_response`, `_dispatch_special_return` on `vertebra.server._dispatch`, and `submit_stream_frame`, `_format_default_native_error` on `vertebra.server._responses`. Also preserve `resolve_scalar_query_converter` and `parse_bool_query` in `_fastpath_core.py`.

## Bounded Read Manifest

- `src/rs/vertebra-py/src/asgi/finalize.rs:165-270` and `415-435` — Exhaustive Rust-to-Python attribute lookups on `vertebra.server._dispatch` and `vertebra.server._responses`.
- `src/py/vertebra/server/_responses.py:55-75` and `425-445` — `__all__` and `_guard_native_coro`.
- `src/py/vertebra/server/_fastpath_core.py:35-50` and `290-345` — `__all__`, `resolve_scalar_query_converter`, dead `parse_lenient_bool_query`, and dead `scalar_query_converter`.
- `src/py/vertebra/server/_dispatch.py:65-85` and `642-665` — `__all__` and dead `_try_submit_native_special_return`.
- `src/py/tests/unit/testing/test_background_response_and_direct_submit.py:20-40` and `620-675` — Test calling `_try_submit_native_special_return` directly.
- `src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py:905-925` — Docstring citing `_try_submit_native_special_return`.

## Contracts & Edge Cases

- **`server/_responses.py`**: delete `_guard_native_coro` and remove `"_guard_native_coro"` from `__all__`. Keep `_format_default_native_error`, `submit_stream_frame`, `_dispatch_special_return`, `_DIRECT_SUBMIT_TYPES`, and `_is_background_response` intact.
- **`server/_fastpath_core.py`**: delete both `scalar_query_converter` and `parse_lenient_bool_query` (its sole caller was `scalar_query_converter` at line 336) and remove both `"scalar_query_converter"` and `"parse_lenient_bool_query"` from `__all__`. Keep `resolve_scalar_query_converter` and `parse_bool_query` intact.
- **`server/_dispatch.py`**: delete `_try_submit_native_special_return` and remove `"_try_submit_native_special_return"` from `__all__`. Keep `_is_background_response`, `_DIRECT_SUBMIT_TYPES`, `submit_response`, and `_dispatch_special_return` import/re-export intact for `finalize.rs`.
- **Tests**:
  - Update `src/py/tests/unit/testing/test_background_response_and_direct_submit.py:620-675` to exercise `BackgroundResponse` through the live `drive_native_batch` / `_dispatch_special_return` public seam rather than importing the deleted helper.
  - Update the stale docstring in `src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py:910` to reference `drive_native_batch` / `finalize.rs`.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| BackgroundResponse & direct submit | `src/py/tests/unit/testing/test_background_response_and_direct_submit.py` | Sync and async `BackgroundResponse` handlers execute and submit cleanly through live native dispatch. |
| Hot-path native dispatch & Rust `finalize.rs` lookups | `src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py` | `InertiaHttpResponse` and special returns route cleanly through `drive_native_batch` with zero `AttributeError`. |
| Scalar query converters | `src/py/tests/unit/server/test_routing.py` | `resolve_scalar_query_converter` tests pass unchanged. |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/server/_responses.py src/py/vertebra/server/_fastpath_core.py src/py/vertebra/server/_dispatch.py src/py/tests/unit/testing/test_background_response_and_direct_submit.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
uv run --no-sync mypy src/py/vertebra/server/_responses.py src/py/vertebra/server/_fastpath_core.py src/py/vertebra/server/_dispatch.py
uv run --no-sync pytest src/py/tests/unit/testing/test_background_response_and_direct_submit.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py src/py/tests/unit/server/test_routing.py -q --tb=short
```

## Acceptance Criteria

- [ ] `_guard_native_coro`, `scalar_query_converter`, `parse_lenient_bool_query`, and `_try_submit_native_special_return` are deleted from source and `__all__`.
- [ ] All attributes resolved by `src/rs/vertebra-py/src/asgi/finalize.rs` remain exported and tested.
- [ ] `ruff`, `mypy`, and all three test suites pass cleanly.

## Notes & Discoveries

Rust imports _DIRECT_SUBMIT_TYPES from _dispatch at runtime. Re-export it explicitly to prevent import cleanup from breaking native response classification.
