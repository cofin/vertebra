---
type: Task
id: "ch03-exceptions-and-problem-details:t07"
chapter_id: ch03-exceptions-and-problem-details
title: "OKF knowledge chapters and user documentation for exceptions and Problem Details"
description: "Update framework and server OKF knowledge chapters and user-facing routing documentation to cover HTTPException, hierarchical exception_handlers, ProblemDetailsPlugin, after_exception, before_send, precompiled guards, and single-source-of-truth traceback logging."
worksheet_format: compact
status: draft
state: completed
priority: P2
verification_strategy: documentation_validation
depends_on:
  - "ch03-exceptions-and-problem-details:t06"
read_set:
  - ".agents/bundles/knowledge/domains/framework/routing-and-app.md:67-119"
  - ".agents/bundles/knowledge/domains/server/worker-and-protocols.md:92-120"
  - "docs/usage/routing-and-handlers.md:60-130"
  - "src/py/vertebra/framework/_exceptions.py:1-120"
  - "src/py/vertebra/framework/problem_details.py:1-120"
  - "src/py/vertebra/server/_exception_policy.py:1-120"
files:
  - .agents/bundles/knowledge/domains/framework/routing-and-app.md
  - .agents/bundles/knowledge/domains/server/worker-and-protocols.md
  - docs/usage/routing-and-handlers.md
tests: []
estimated_loc: 150
plan_revision: 1
plan_commit: a62dae6
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-11-30T17:04:00Z"
updated_at: "2026-11-30T17:04:00Z"
sources:
  - id: okf-routing-app
    resource: ".agents/bundles/knowledge/domains/framework/routing-and-app.md"
    title: "Framework routing and app OKF knowledge chapter"
  - id: okf-worker-protocols
    resource: ".agents/bundles/knowledge/domains/server/worker-and-protocols.md"
    title: "Server worker and protocols OKF knowledge chapter"
  - id: docs-routing
    resource: "docs/usage/routing-and-handlers.md"
    title: "User-facing routing and handlers guide"
tags:
  - documentation
  - okf
  - exceptions
  - problem-details
commit: 6d7a52db
---

# OKF knowledge chapters and user documentation for exceptions and Problem Details

## Objective & Scope Boundary

Update the two affected OKF knowledge chapters and the user-facing routing documentation in place so agents and developers have accurate, verified documentation for `HTTPException`, `WebSocketException`, hierarchical `exception_handlers`, `ProblemDetailsPlugin`, `after_exception`, `before_send`, `debug=True`, precompiled guard bindings, and single-source-of-truth exception logging.

**Out of scope**:
- CLI logging flags, `StructuredFormatter`, and Rust runtime logging docs (owned by `ch04-vtb-run-logging-and-runtime`).
- Production Python or Rust code changes.

## Bounded Read Manifest

- `.agents/bundles/knowledge/domains/framework/routing-and-app.md:67-119` — truth block, symbol table, and footnotes for framework app and routing.
- `.agents/bundles/knowledge/domains/server/worker-and-protocols.md:92-120` — truth block and worker/dispatch symbol table.
- `docs/usage/routing-and-handlers.md:60-130` — guards section and handler guide where exception handling belongs.
- `src/py/vertebra/framework/_exceptions.py:1-120` — final verified exception symbols and helper signatures.
- `src/py/vertebra/framework/problem_details.py:1-120` — final verified `ProblemDetailsPlugin` and `ProblemDetailsConfig` signatures.
- `src/py/vertebra/server/_exception_policy.py:1-120` — final verified `ExceptionDispatchContext` and traceback classification rules.

## Contracts & Edge Cases

- **`.agents/bundles/knowledge/domains/framework/routing-and-app.md`**:
  - Add `src/py/vertebra/framework/_exceptions.py` and `src/py/vertebra/framework/problem_details.py` to frontmatter `sources[]` and matching `[^id]:` footnotes.
  - Update the `<!-- truth: start --> ... <!-- truth: end -->` block (staying `<= 40` lines) and Section 1 table to document `HTTPException` subclasses, `WebSocketException`, `PermissionDeniedError` 403 alignment, hierarchical `exception_handlers` (status code then MRO, inner over outer), `ProblemDetailsPlugin` / `ProblemDetailsConfig`, `after_exception`, `before_send`, and `create_debug_response`.
- **`.agents/bundles/knowledge/domains/server/worker-and-protocols.md`**:
  - Add `src/py/vertebra/server/_exception_policy.py` to frontmatter `sources[]` and matching `[^id]:` footnote.
  - Update the truth block and Section 1 table to document `ExceptionDispatchContext`, precompiled guard bindings (`_GuardPlan`), upgraded `_AsyncErrorStub`, and centralized catch-block handling in `_dispatch.py` and `worker.py`. Document single-source-of-truth traceback suppression across mapped `< 500` errors, `WebSocketException`, mapped `>= 500` domain errors, and unmapped 500 crashes.
- **`docs/usage/routing-and-handlers.md`**:
  - Update the guards section to reflect precompiled `request`-scoped guard bindings and `PermissionDeniedError` / `PermissionDeniedException`.
  - Add an `## Exception Handling & RFC 9457 Problem Details` section with concise runnable examples using `Vertebra`, `HTTPException` / `NotFoundException`, hierarchical `exception_handlers`, `ProblemDetailsPlugin` / `ProblemDetailsConfig`, `after_exception`, `before_send`, and `debug=True`, plus a table summarizing the automatic traceback logging policy.
- **Formatting invariants**:
  - Zero standalone `---` rules in Markdown bodies.
  - Zero exclamation marks, zero broken relative links, and every OKF `sources[]` entry matched by a footnote.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| OKF bundle validation | `make review-check` | Passes with zero missing footnotes, broken links, or schema errors |
| Zensical docs build | `make docs` | Builds cleanly with zero broken references or docstring/CLI errors |
| Prose & design lint | `bb design check docs/usage/routing-and-handlers.md` | Passes with zero findings |

## Verification

- Initial: inspect `.agents/bundles/knowledge/domains/framework/routing-and-app.md`, `.agents/bundles/knowledge/domains/server/worker-and-protocols.md`, and `docs/usage/routing-and-handlers.md` to confirm `ProblemDetailsPlugin` and `_exception_policy.py` are absent before editing.
- Final: `make docs && make review-check && bb design check docs/usage/routing-and-handlers.md` exits `0`.

## Acceptance Criteria

- [ ] Maps to `CH03-R7` (`REQ-08`, `REQ-09`).
- [ ] Both OKF knowledge chapters cite `_exceptions.py`, `problem_details.py`, and `_exception_policy.py` with valid frontmatter `sources[]` and matching footnotes.
- [ ] `docs/usage/routing-and-handlers.md` documents `HTTPException`, hierarchical `exception_handlers`, `ProblemDetailsPlugin`, hooks, and the automatic traceback policy using `Vertebra`.
- [ ] `make docs`, `make review-check`, and `bb design check` exit `0`.

## Notes & Discoveries

- The three owned files are edited. The Final check did not exit `0`, so the task is not marked complete.
- `make docs` stops at `zensical build` with `Failed to spawn: zensical`. The `doc` dependency group is not installed in `.venv`, and the worker sandbox cannot install it. The docstring, diagram, and CLI reference stages before it pass.
- `make review-check` reports one error outside this job: `src/py/vertebra/framework/_app.py:129: class 'Vertebra' uses forbidden 'Vertebra*' prefix (PY-07)`. It reports nothing for the two OKF chapters.
- `bb design check docs/usage/routing-and-handlers.md` passes with no findings, and `src/py/tests/unit/docs` passes (20 tests).
- `make lint-all` fails in Mypy with 11 errors in four test files outside this job (`test_runner.py`, `test_hotpath_dispatch_and_freethreaded.py`, `test_queue_worker_and_scheduler.py`, and one more listed in the log).
- The three documentation examples were executed through `dispatch_batch` with a request double. Statuses, bodies, and log output match the guide.
- `Response` is not exported from `vertebra`, so the guide shows `before_send` hooks that return `None` and exception handlers that return plain values.
- In that run, a `dict` returned by an exception handler produced a response with no `content-type` header at the Python layer. Whether the Rust side adds one was not checked.
