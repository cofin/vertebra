---
type: Task
id: "ch02-framework:t07"
chapter_id: ch02-framework
title: "Type request readers to native Request (PA-04)"
description: "Type framework request readers in params.py, procedures.py, _app.py, _router.py, _exceptions.py, and problem_details.py to vertebra._vertebra.Request, collapse header and body reader copies, drop principal and security_context probes, and move SimpleNamespace test doubles to Request.from_parts."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch02-framework:t01"
  - "ch02-framework:t02"
read_set:
  - "src/py/vertebra/framework/params.py::RequestParams"
  - "src/py/vertebra/framework/params.py::_lookup_header"
  - "src/py/vertebra/framework/params.py::_extract_raw_body_bytes"
  - "src/py/vertebra/framework/procedures.py::_coerce_procedure_payload"
  - "src/py/vertebra/framework/procedures.py::_build_proc_request_seeds"
  - "src/py/vertebra/framework/procedures.py::_resolve_proc_security_context"
  - "src/py/vertebra/framework/_app.py::Vertebra._register_procedure_and_mount"
  - "src/py/vertebra/framework/_router.py::_compile_path_extractor"
  - "src/py/vertebra/framework/_exceptions.py::create_debug_response"
  - "src/py/vertebra/framework/problem_details.py"
  - "src/py/vertebra/_vertebra.pyi::Request"
files:
  - src/py/vertebra/framework/params.py
  - src/py/vertebra/framework/procedures.py
  - src/py/vertebra/framework/_app.py
  - src/py/vertebra/framework/_router.py
  - src/py/vertebra/framework/_exceptions.py
  - src/py/vertebra/framework/problem_details.py
  - src/py/tests/unit/framework/test_params.py
  - src/py/tests/unit/framework/test_router_di.py
  - src/py/tests/unit/framework/test_app.py
  - src/py/tests/unit/framework/test_exceptions.py
  - src/py/tests/unit/framework/test_problem_details.py
  - CHANGELOG.md
tests:
  - src/py/tests/unit/framework/test_params.py
  - src/py/tests/unit/framework/test_router_di.py
  - src/py/tests/unit/framework/test_app.py
  - src/py/tests/unit/framework/test_exceptions.py
  - src/py/tests/unit/framework/test_problem_details.py
  - src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py
estimated_loc: 350
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T10:42:00Z"
last_verified_commit: 9dc90a5a
last_reviewed_commit: null
verification_evidence: "PA-04 native Request readers, params_extract_invoke 182.8k ops/s (+14.5%), 412 tests passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T10:42:00Z"
commit: 9dc90a5a
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Owner Approval Register and requirements R1-R9"
  - id: scout-framework
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-framework.md
    title: "Scout audit: Framework Package"
  - id: native-stub
    resource: src/py/vertebra/_vertebra.pyi
    title: "Native Request, Headers, JWTGuard, and RateLimiter stubs"
tags:
  - framework
  - request
  - hot-path
  - public-change
---

# Type request readers to native Request (PA-04)

## Objective & Scope Boundary

Class `behavior_change`, public (approved PA-04). Duck-typed request objects stop working in the framework [^root-spec] [^scout-framework] [^native-stub]. This task runs after `t01` and `t02`, before `t15` splits `params.py` into package `params/`, so request-probe cuts happen on `params.py` prior to moving files.

- **`params.py`:** type `request` as `Request` in `RequestParams.extract_and_validate` and `_decode_body`. Read `request.path_params`, `request.query`, `request.headers`, and `request.body_view` directly. Delete the `query_params` fallback, the `request.cookies` merge, and the `request.read()` branch. Narrow `_lookup_header`, `_build_header_map`, `_extract_cookies`, `_extract_raw_body_bytes`, and `_is_request_body_empty` to `Headers` and `Request`. `_parse_query_dict` and `_parse_query_multi_dict` take `str | None`.
- **`procedures.py`:** type `request` as `Request | None` in `_coerce_procedure_payload`, `_lookup_request_content_type`, `_build_proc_request_seeds`, and `_resolve_proc_security_context`. Delete the `request.principal` and `request.security_context` probes; the native `Request` has neither. Drop the redundant `req_ctx is not None` check where `req_ctx` is non-optional.
- **`_app.py`:** in the `_rpc_http_handler` closure of `Vertebra._register_procedure_and_mount`, drop the `hasattr` and `getattr` probes on the typed `request`.
- **`_router.py`:** in `_compile_path_extractor.extract`, read `request.path_params` and `request.path` directly. Keep the `path` fallback when matched names are missing.
- **`_exceptions.py` and `problem_details.py`:** narrow `create_debug_response`, `_extract_request_id`, `_extract_header`, and the `problem_details.py` request-id read to `Request | None`, after confirming every caller passes the native request. If a host-framework request reaches a site, keep that site and record it here.
- Content-type lookup uses one helper in `params.py` (which `t15` moves to `params/_request.py`), imported by `procedures.py`.
- `CHANGELOG.md`: add one entry stating that framework request readers accept only `vertebra._vertebra.Request` and that tests build requests with `Request.from_parts`.
- Knowledge: `git grep -n 'SimpleNamespace\|query_params\|request.read' .agents/bundles/knowledge` finds no framework request-reader wording today. Edit any hit that appears in present tense.

## Bounded Read Manifest

- Symbols in `read_set`
- `git grep -n 'extract_and_validate\|create_debug_response\|_coerce_procedure_payload' -- src/py/vertebra` for callers
- `src/py/tests/unit/framework/test_params.py` doubles near the `SimpleNamespace` uses

## Contracts & Edge Cases

- `procedures.py::_coerce_procedure_payload` keeps payload polymorphism (bytes, mappings, structs) for in-process callers.
- `Request.from_parts(method, path, body=..., headers=..., path_params=...)` builds every test request.
- `RequestPathAudience.__call__` stays out of scope (keep list).
- `ch01-server-runtime:t07` removes `vr_cls` from `create_exception_response`, `create_debug_response`, and `create_problem_details_response` under PA-01. This task leaves that parameter alone.
- Run `make bench-micro` before the change and after it, and record the `params_extract_invoke` and `di_guard_invoke` medians in `verification_evidence`. A regression beyond the `make bench-check BASELINE=pre-cleanup` threshold reverts the commit and blocks the task with the numbers.

## Test Matrix

| Case | Test |
| --- | --- |
| Path, query, header, cookie, and body extraction from `Request.from_parts` | `test_params.py` rewritten off `SimpleNamespace` |
| Empty body uses default or `None` | `test_params.py` |
| RPC JSON and gRPC content types | `test_router_di.py`, `test_app.py` |
| Procedure guard resolves `SecurityContext` from DI only | `test_dispatch_exceptions_and_guards.py` |
| Debug and problem-details responses read request id and accept header | `test_exceptions.py`, `test_problem_details.py` |

## Verification

```bash
make bench-micro
uv run --no-sync pytest src/py/tests/unit/framework/test_params.py src/py/tests/unit/framework/test_router_di.py src/py/tests/unit/framework/test_app.py src/py/tests/unit/framework/test_exceptions.py src/py/tests/unit/framework/test_problem_details.py src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework src/py/tests/unit/framework
make bench-micro
```

## Acceptance Criteria

- `git grep -n 'getattr(request' -- src/py/vertebra/framework/params.py src/py/vertebra/framework/procedures.py src/py/vertebra/framework/_app.py src/py/vertebra/framework/_router.py` returns no hits.
- No framework test builds a request from `SimpleNamespace`.
- `CHANGELOG.md` has the PA-04 entry.
- `make bench-micro` shows no regression beyond threshold in `params_extract_invoke` or `di_guard_invoke`.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Owner Approval Register and requirements R1-R9.
[^scout-framework]: `.agents/bundles/specs/release-debt-cleanup/research/scout-framework.md` — Scout audit: Framework Package.
[^native-stub]: `src/py/vertebra/_vertebra.pyi` — Native Request, Headers, JWTGuard, and RateLimiter stubs.
