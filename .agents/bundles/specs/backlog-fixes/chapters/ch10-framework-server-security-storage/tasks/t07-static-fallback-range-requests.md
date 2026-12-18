---
type: Task
id: "ch10:t07"
chapter_id: ch10-framework-server-security-storage
title: "Support streamed HTTP Range (206/416) requests in Python static fallback (#517)"
description: "Parse single byte Range headers in StaticFilesPlugin and SPAPlugin Python fallback, emit Accept-Ranges and Content-Range, return 416 on invalid ranges, and stream requested byte ranges in chunks through a Response-compatible middleware carrier."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch10:t09"
read_set:
  - "src/py/vertebra/framework/frontend/static.py:368-520"
  - "src/py/vertebra/framework/frontend/static.py:710-765"
  - "src/py/vertebra/framework/middleware/pipeline.py:20-35"
  - "src/py/vertebra/server/dispatch/batch.py:635-758"
  - "src/py/tests/unit/framework/test_static_spa.py:1-160"
files:
  - src/py/vertebra/framework/frontend/static.py
  - src/py/vertebra/server/dispatch/batch.py
tests:
  - src/py/tests/unit/framework/test_static_spa.py
estimated_loc: 180
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: ca739c62e
sources:
  - id: static-fallback
    resource: "repo:src/py/vertebra/framework/frontend/static.py::_build_file_response"
    title: "Python fallback static file response builder"
  - id: static-tests
    resource: "repo:src/py/tests/unit/framework/test_static_spa.py"
    title: "StaticFilesPlugin and SPAPlugin unit tests"
tags:
  - framework
  - static
  - streaming
  - issue-517
completed_at: 2026-12-17T01:18:42Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve GitHub issue `#517` by supporting HTTP `Range` (`206 Partial Content`, `416 Range Not Satisfiable`) chunked streaming in `src/py/vertebra/framework/frontend/static.py` (`StaticFilesPlugin` and `SPAPlugin` Python fallback) instead of calling `served_path.read_bytes()`[^static-fallback].

Scope boundaries:
- Do not modify Rust static asset serving (`src/rs/vertebra-http/src/assets/`).
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.
- Record for `ch12` (`#529`): update `.agents/bundles/knowledge/domains/framework/plugin-limitations.md` lines 114 and 128 (`StaticFilesPlugin` and `SPAPlugin` Python fallback `Range` limitation).

## Bounded Read Manifest

- `src/py/vertebra/framework/frontend/static.py:368-520`, `710-765` — `_build_file_response`, `_StaticFilesMiddleware.__call__`, and `_SPAMiddleware.__call__`[^static-fallback]
- `src/py/vertebra/framework/middleware/pipeline.py:20-35` — `NextHandler` and `MiddlewareCallable` `Response` contract
- `src/py/vertebra/server/dispatch/batch.py:635-758` — `_WORKER_MW_SPECIAL` and `_run_worker_middleware_request` streaming sentinel dispatch
- `src/py/tests/unit/framework/test_static_spa.py:1-160` — static fallback unit tests[^static-tests]

## Contracts & Edge Cases

- **Byte range parsing (`_parse_byte_range(header_value: str, file_size: int)`)**:
  - Support single-range specs (`bytes=<start>-<end>`, `bytes=<start>-`, and suffix `bytes=-<suffix_len>`).
  - Return `416 Range Not Satisfiable` with `Content-Range: bytes */<file_size>` and empty body when `file_size == 0` with a `Range` header, or when `start > end`, `start >= file_size`, or suffix length is `0`.
  - When multi-range (`bytes=0-1,4-5`) or non-`bytes=` units appear, ignore the range and return `200 OK` with full body per RFC 9110 §14.1.2 (or return `200` on syntactically malformed multi-unit headers).
  - Always include `Accept-Ranges: bytes` on `200` and `206` responses (and on `HEAD`).
- **Chunked file streaming (`_stream_file_range(path, start, length, chunk_size=65536)`) & `Response`-compatible middleware carrier**:
  - Add `register_middleware_stream_response(status: int, headers: Sequence[tuple[str, str]], chunks: Iterable[bytes] | AsyncIterable[bytes], request_id: int) -> Response` in `src/py/vertebra/server/dispatch/batch.py`.
  - Inside `_run_worker_middleware_request` (when `_WORKER_MW_SPECIAL.get()` is active), `register_middleware_stream_response` constructs a sentinel `Response(status, b"", list(headers), request_id)`, appends `(sentinel, (status, list(headers), chunks), status)` to the active `_WORKER_MW_SPECIAL` `special_slot` (reusing `ch10:t09` sentinel identity tracking and abandoned-stream cleanup), and returns that `Response` sentinel. Outside `_run_worker_middleware_request` (when `_WORKER_MW_SPECIAL.get() is None`, such as direct middleware calls in unit tests), drain the bounded chunk iterator into `Response(status, b"".join(chunks), list(headers), request_id)` and close the iterator in `finally`.
  - `_build_file_response` always returns `Response` (via `register_middleware_stream_response` for `200`/`206` bodies, or direct `Response` for `304`/`HEAD`/`416`) and never returns a raw 3-tuple, so `_StaticFilesMiddleware.__call__`, `_SPAMiddleware.__call__` (`response.status`), outer middlewares, and `mypy` always receive a `Response`.
  - Ensure file descriptors close in a `finally` block even on early iterator close or error.
  - Handle `HEAD` with `Range` cleanly (`206`, `Content-Range`, `Content-Length: <range_len>`, empty body).

## Test Matrix

- **`src/py/tests/unit/framework/test_static_spa.py`**:
  - `@pytest.mark.parametrize` tests covering:
    - Full `GET` and `HEAD` (`200`, `Accept-Ranges: bytes`, chunked stream body).
    - Valid closed range (`bytes=0-4`), open-ended range (`bytes=5-`), and suffix range (`bytes=-4`) returning `206 Partial Content`, `Content-Range`, and exact `Content-Length`.
    - Out-of-bounds, inverted, zero-suffix, and empty-file ranges returning `416` with `Content-Range: bytes */<size>`.
    - Verifying `served_path.read_bytes()` is not used (large/chunked file read via bounded `read()` calls).

## Verification

- `uv run --no-sync ruff check src/py/vertebra/framework/frontend/static.py src/py/vertebra/server/dispatch/batch.py src/py/tests/unit/framework/test_static_spa.py`
- `uv run --no-sync mypy src/py/vertebra/framework/frontend/static.py src/py/vertebra/server/dispatch/batch.py`
- `uv run --no-sync pytest src/py/tests/unit/framework/test_static_spa.py -q --tb=short`

## Acceptance Criteria

- Python static fallback serves `206 Partial Content` and `416 Range Not Satisfiable` accurately with `Accept-Ranges: bytes` and `Content-Range`.
- File bodies stream in bounded chunks rather than calling `read_bytes()`.
- Ruff, Mypy, and `test_static_spa.py` pass.

## Notes & Discoveries

- Record for `ch12` (`#529`): update `.agents/bundles/knowledge/domains/framework/plugin-limitations.md` lines 114 and 128 since `StaticFilesPlugin` and `SPAPlugin` Python fallback now stream files in 64 KiB chunks and serve `206`/`416` HTTP `Range` responses.
- `AsyncIterable` passed to `register_middleware_stream_response` outside an active `_run_worker_middleware_request` (`_WORKER_MW_SPECIAL`) raises `TypeError` because the helper is synchronous; in-process `SyncTestClient` and `AsyncTestClient` drain synchronous iterators via `register_middleware_stream_response` and close them in `finally`.
- Full `make lint` and full chapter/repo suites were not run in this task; scoped `ruff check`, `ruff format --check`, `mypy`, `pyright`, `test_static_spa.py` (192 passed), and `test_dispatch.py` (258 total passed across both files) ran with `UV_CACHE_DIR=/tmp/uv-cache`.
