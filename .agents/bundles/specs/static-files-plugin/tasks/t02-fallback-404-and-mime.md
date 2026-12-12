---
type: Task
id: static-files-plugin:t02
chapter_id: null
title: Route fallback 404s through the exception policy and use one explicit MIME table
description: Replace the hard-coded static 404 response with NotFoundException and replace the mimetypes lookup with the spec's extension table, with Problem Details and direct-sidecar tests.
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: [static-files-plugin:t01]
read_set:
  - src/py/vertebra/framework/static.py
  - src/py/vertebra/framework/problem_details.py
  - src/py/vertebra/framework/_exceptions.py
  - src/py/tests/unit/framework/test_static_spa.py
files:
  - src/py/vertebra/framework/static.py
tests:
  - src/py/tests/unit/framework/test_static_spa.py
estimated_loc: 150
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: static-plugin
    resource: repo:src/py/vertebra/framework/static.py::StaticFilesPlugin
    title: "Native static files plugin and fallback middleware"
  - id: spa-plugin
    resource: repo:src/py/vertebra/framework/static.py::SPAPlugin
    title: "Native SPA plugin and fallback middleware"
  - id: problem-details
    resource: repo:src/py/vertebra/framework/problem_details.py::ProblemDetailsPlugin
    title: "RFC 9457 Problem Details plugin"
  - id: not-found
    resource: repo:src/py/vertebra/framework/_exceptions.py::NotFoundException
    title: "HTTP 404 exception"
  - id: static-tests
    resource: repo:src/py/tests/unit/framework/test_static_spa.py::test_static_fail_closed_protected_metadata_and_traversal
    title: "Static and SPA plugin unit tests"
tags: [static-files, spa, problem-details, mime]
---

# t02 — Fallback 404s and the Explicit MIME Table

## Objective & Scope Boundary

Make every 404 from `static.py` go through the app's exception policy, and serve `Content-Type` from the spec's extension table (spec R1-R4, R6, R7) [^static-plugin] [^spa-plugin].
Change only `framework/static.py` and `test_static_spa.py`. Public constructors, config fields, and the Rust offload spec stay unchanged.

## Bounded Read Manifest

- `src/py/vertebra/framework/static.py` — `_MIME_OVERRIDES`, `_mime_type_for`, `_not_found_response`, `_build_file_response`, `_StaticFilesMiddleware.__call__`, `_SPAMiddleware.__call__`.
- `src/py/vertebra/framework/problem_details.py` — `ProblemDetailsConfig.enable_for_all_http_exceptions`, `PROBLEM_DETAILS_MEDIA_TYPE` [^problem-details].
- `src/py/vertebra/framework/_exceptions.py` — `NotFoundException` [^not-found].
- `src/py/tests/unit/framework/test_static_spa.py` — existing fixtures and the blocked-path parametrize list [^static-tests].
- Spec section 2 "Extension Table" for the exact MIME values.

## Contracts & Edge Cases

- Delete `_not_found_response`. Each former call site raises `NotFoundException()`:
  - `_StaticFilesMiddleware.__call__` and `_SPAMiddleware.__call__` when `_validate_and_decode_rel_path` or `_resolve_safe_file` raises `_BlockedStaticPath` (use `raise NotFoundException() from exc`).
  - `_SPAMiddleware.__call__` when resolving the disk `index_file` is blocked.
  - `_build_file_response` when `stat()` or `read_bytes()` raises `OSError`.
- Exceptions raised in middleware already reach `handle_exception_async` in the test client and the worker. Do not add try/except around the middleware chain.
- Keep the `is_rust_offload_active()` check as the first statement in both middlewares.
- Replace `_MIME_OVERRIDES` with `_MIME_TYPES: Final[dict[str, str]]` holding the Python column of the spec table. `_mime_type_for` returns `_MIME_TYPES.get(path.suffix.lower(), "application/octet-stream")`. Remove `import mimetypes`.
- Sidecar negotiation keeps computing `Content-Type` from the logical path, so `app.js` served from `app.js.br` stays `application/javascript`.
- A direct request for `app.js.br` resolves the `.br` file itself. Its suffix maps to `application/octet-stream` and no `Content-Encoding` is set.
- Update the module and middleware docstrings if they mention plain-text 404s.

## Test Matrix

Add to `test_static_spa.py` (reuse the existing tmp-dir patterns; no mocks of the plugin):

| Test | Setup | Assertion |
| --- | --- | --- |
| Blocked path renders Problem Details | `StaticFilesPlugin` + `ProblemDetailsPlugin(ProblemDetailsConfig(enable_for_all_http_exceptions=True))`, `AsyncTestClient` | `/static/.litestar.json` and `/static/%2e%2e/secret.txt` return 404 with `content-type` `application/problem+json` and JSON `status == 404` |
| Excluded SPA prefix renders Problem Details | `SPAPlugin(SPAConfig(directory=dist, exclude_prefixes=("/api",)))` + the same plugin, `AsyncTestClient` | `GET /api/missing` with `Accept: text/html` returns 404 `application/problem+json`; body lacks the disk `index.html` marker |
| Blocked matches unmatched | `StaticFilesPlugin` only, `SyncTestClient` | `/static/tauri.conf.json` and `/no-such-route` have equal status, `content-type`, and body |
| Device names blocked through the plugin | A file named `CON` in the directory | Add `/static/CON` and `/static/nul.txt` to `test_static_fail_closed_protected_metadata_and_traversal`; both return 404 |
| Direct sidecar request | `app.js` plus `app.js.br` | `/static/app.js.br` with `Accept-Encoding: br` returns `application/octet-stream` and no `content-encoding`; `/static/app.js` with the same header returns the sidecar bytes, `content-encoding: br`, `content-type: application/javascript` |
| Extension table | One file per extension in the spec table plus `APP.JS` and `blob.xyz` | Parametrized over the table; each `content-type` equals the Python column; `APP.JS` is `application/javascript`; `blob.xyz` is `application/octet-stream` |
| Missing disk index | Existing `test_spa_missing_disk_index_file_returns_404` | Still 404 |

Existing tests, including `test_static_async_client_and_rust_offload_bypass`, stay green unchanged.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/static.py src/py/tests/unit/framework/test_static_spa.py
uv run --no-sync ruff format --check src/py/vertebra/framework/static.py src/py/tests/unit/framework/test_static_spa.py
uv run --no-sync mypy src/py/vertebra/framework/static.py
uv run --no-sync pytest src/py/tests/unit/framework/test_static_spa.py -q --tb=short
```

## Acceptance Criteria

- `static.py` contains no hard-coded 404 `Response` and no `mimetypes` import.
- Spec acceptance scenarios 1-5 pass through public client seams.
- With `VERTEBRA_RUST_OFFLOAD=1`, both middlewares still pass requests straight to `call_next`.

[^static-plugin]: repo:src/py/vertebra/framework/static.py::StaticFilesPlugin
[^spa-plugin]: repo:src/py/vertebra/framework/static.py::SPAPlugin
[^problem-details]: repo:src/py/vertebra/framework/problem_details.py::ProblemDetailsPlugin
[^not-found]: repo:src/py/vertebra/framework/_exceptions.py::NotFoundException
[^static-tests]: repo:src/py/tests/unit/framework/test_static_spa.py::test_static_fail_closed_protected_metadata_and_traversal
