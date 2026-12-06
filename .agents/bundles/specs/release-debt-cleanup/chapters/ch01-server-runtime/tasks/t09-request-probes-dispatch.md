---
type: Task
id: "ch01-server-runtime:t09"
chapter_id: ch01-server-runtime
title: "Drop request attribute probes in dispatch (PA-04)"
description: "Read request_id, method, and path directly from the native Request, and delete principal, security_context, and upload-hook attribute probes in the post-split server dispatch modules, server/worker.py, and server/_exception_policy.py."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch01-server-runtime:t08"
read_set:
  - "src/py/vertebra/server/_handler_spec.py::_iter_request_upload_resources"
  - "src/py/vertebra/server/_handler_spec.py::_close_request_uploads_sync"
  - "src/py/vertebra/server/_handler_spec.py::_close_request_uploads_async"
  - "src/py/vertebra/server/_handler_spec.py::_seed_post_guard_request_attrs"
  - "src/py/vertebra/server/_args.py::_resolve_standalone_seed"
  - "src/py/vertebra/server/_guards.py::_resolve_security_context_sync"
  - "src/py/vertebra/server/_guards.py::_resolve_security_context_async"
  - "src/py/vertebra/server/_responses.py::_AsyncErrorStub"
  - "src/py/vertebra/server/_exception_policy.py::_extract_request_id"
  - "src/py/vertebra/server/_exception_policy.py::_extract_request_context"
  - "src/py/vertebra/_vertebra.pyi::Request"
files:
  - src/py/vertebra/server/_dispatch.py
  - src/py/vertebra/server/_handler_spec.py
  - src/py/vertebra/server/_args.py
  - src/py/vertebra/server/_guards.py
  - src/py/vertebra/server/_responses.py
  - src/py/vertebra/server/worker.py
  - src/py/vertebra/server/_exception_policy.py
  - docs/changelog/index.md
  - CHANGELOG.md
  - src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py
  - src/py/tests/unit/server/test_runner.py
  - src/py/tests/unit/server/test_exception_policy.py
tests:
  - src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py
  - src/py/tests/unit/server/test_runner.py
  - src/py/tests/unit/server/test_exception_policy.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
  - src/py/tests/unit/server/test_worker_exceptions.py
  - src/py/tests/unit/test_benchmarks_cli.py
estimated_loc: 260
plan_revision: 1
plan_commit: 83450587
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
commit: null
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md
    title: "Scout findings 4 and 5"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Owner Approval Register row PA-04"
  - id: native-stub
    resource: src/py/vertebra/_vertebra.pyi
    title: "Native Request properties"
tags:
  - server
  - hot-path
  - security
  - public-api
---

# Drop request attribute probes in dispatch (PA-04)

## Objective & Scope Boundary

The native `Request` is a frozen pyclass with real `request_id`, `method`, and `path` properties and no `__dict__` [^native-stub]. Dispatch still reads them through `getattr(..., default)` and probes six upload attribute names plus `principal` and `security_context` on every guarded request [^scout]. Delete the probes. This is the server half of PA-04 [^root-spec]; `t10` covers the protocol adapters and `ch02-framework` covers framework reads. Class: `behavior_change`, public. This task runs after `t08`, on the module layout from `t12` and `t17`.

## Bounded Read Manifest

- `src/py/vertebra/server/_handler_spec.py`: `_seed_post_guard_request_attrs`, `_iter_request_upload_resources`, `_close_request_uploads_sync`, `_close_request_uploads_async`.
- `src/py/vertebra/server/_args.py::_resolve_standalone_seed`; `src/py/vertebra/server/_guards.py`: `_resolve_security_context_sync`, `_resolve_security_context_async`.
- Every `getattr(request, "request_id"` or `getattr(req, ...)` site in the split modules: `git grep -n 'getattr(req' src/py/vertebra/server`.
- `src/py/vertebra/server/worker.py`: `getattr(req, "method", "-")` and `getattr(req, "path", "-")` sites in `Worker._process_batch`.
- `src/py/vertebra/server/_exception_policy.py`: `_extract_request_id`, `_extract_request_context`.
- `src/py/vertebra/_vertebra.pyi::Request`.
- `test_dispatch_exceptions_and_guards.py` upload-hook test that sets `_uploads` or `close_uploads` on a fake request.

## Contracts & Edge Cases

- Request-shaped values on server paths are `Request` or `_AsyncErrorStub`. Both expose `request_id`, `method`, and `path`. Annotate helpers as `Request` or `Request | _AsyncErrorStub`.
- Replace `getattr(request, "request_id", 0)` with `request.request_id`. Same for `method` and `path`.
- `_extract_request_id(request)` returns `request.request_id`; `_extract_request_context` reads attributes directly. Keep `_extract_trace_id` header and OpenTelemetry reads, which touch foreign context.
- Before deleting upload probes, run `git grep -n "_uploads\|close_uploads\|aclose_uploads\|_form_files\|_multipart_files" src/py/vertebra`. If any framework module sets them, stop and record it under Root Spec Issues for `ch02-framework`.
- Delete `_iter_request_upload_resources`, `_close_request_uploads_sync`, `_close_request_uploads_async`, and their `finally` call sites when the search shows no producer.
- Delete `getattr(request, "principal", None)` and `getattr(request, "security_context", None)` fallbacks in `_seed_post_guard_request_attrs`, `_resolve_standalone_seed`, and `_resolve_security_context_*`. The security context comes from the guard and DI plan only. Fail closed: a missing context stays `None` and the guard denies.
- Keep `_reject_sync_guard_result`.
- Rewrite tests that use `SimpleNamespace` or fake request classes onto `Request.from_parts(...)`. Delete the upload-hook test.
- Add one entry to `docs/changelog/index.md` stating that server dispatch accepts only the native `Request` (PA-04), and mirror it in `CHANGELOG.md` if that file carries release notes.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Guarded route, guard allows | `Request.from_parts` | Handler runs, response submitted |
| Guarded route, guard denies | Same | 401 or 403 as today |
| Security context seed | Route with `SecurityContext` parameter | Context from the guard plan |
| Handler raises | Async handler | Error log carries method, path, request id |
| `_AsyncErrorStub` on error path | Async handler without request pin | Same log fields |

## Verification

```bash
make bench-micro
uv run --no-sync pytest src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py src/py/tests/unit/server/test_runner.py src/py/tests/unit/server/test_exception_policy.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py src/py/tests/unit/server/test_worker_exceptions.py src/py/tests/unit/test_benchmarks_cli.py -q --tb=short
make bench-micro
```

Run `make bench-micro` before the edit and after it, and record the `di_guard_invoke` and `params_extract_invoke` results in `verification_evidence`.

## Acceptance Criteria

- `git grep -nE 'getattr\(req(uest)?, "(request_id|method|path|principal|security_context)"' src/py/vertebra/server` returns no hits.
- The upload-hook helpers are deleted or carry a recorded producer.
- The listed tests pass and `make bench-micro` shows no regression in `di_guard_invoke` or `params_extract_invoke`.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md` — Scout findings 4 and 5.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Owner Approval Register row PA-04.
[^native-stub]: `src/py/vertebra/_vertebra.pyi` — Native Request properties.
