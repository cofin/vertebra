---
type: Task
id: "ch11-tests-core:t09"
chapter_id: ch11-tests-core
title: "Rewrite server dispatch tests through public entry points"
description: "Replace Worker._process_batch, _handle_zpage_request, and dispatch private calls in server tests with public dispatch and z-page entry points where they exist."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch11-tests-core:t05"
read_set:
  - src/py/tests/unit/server/test_runner.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
  - src/py/vertebra/server/worker.py
  - src/py/vertebra/server/platform.py
files:
  - src/py/tests/unit/server/test_runner.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
tests:
  - src/py/tests/unit/server/test_runner.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
estimated_loc: 160
plan_revision: 2
plan_commit: a75234db
state_revision: 3
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T08:15:41Z"
last_verified_commit: 49d14084
last_reviewed_commit: 5883c08c
verification_evidence: "Fast Chapter Gate green (ruff, strict mypy 442/442 files, 15,999 collected, 374 passed, review_setup validate)"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T08:29:44Z"
commit: 49d14084
sources:
  - id: scout-tests-other
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md
    title: "Scout audit: Core, Agent, and Integration Tests"
  - id: platform
    resource: src/py/vertebra/server/platform.py
    title: "ZPagesRegistry and health probe public surface"
tags:
  - tests
  - private-coupling
  - server
---

# Rewrite server dispatch tests through public entry points

## Objective & Scope Boundary

`test_runner.py` calls `Worker._process_batch` five times and `_handle_zpage_request` three times. `test_hotpath_dispatch_and_freethreaded.py::test_native_batch_leaves_plain_struct_for_json_encoding` calls `_dispatch._try_submit_native_special_return`. Chapter 1 splits `_process_batch` and `_dispatch.py`, so these tests break on every internal move [^scout-tests-other].

Class: `behavior_change`, internal (tests only). Chapter 1 runs first; work against the names it leaves.

## Bounded Read Manifest

- `server/test_runner.py` call sites of `_process_batch`, `_handle_zpage_request`, `_run_inline_event_loop`, `_resolve_security_context_sync`
- `server/test_hotpath_dispatch_and_freethreaded.py::test_native_batch_leaves_plain_struct_for_json_encoding`
- `src/py/vertebra/server/platform.py::ZPagesRegistry`
- The public batch dispatch entry that chapter 1 keeps in `vertebra.server` (for example `partition_batch` and `dispatch_batch`)

## Contracts & Edge Cases

- Rewrite a call when a public entry reaches the same branch: z-page tests go through `ZPagesRegistry` or `HealthProbeServer` request handling; batch tests go through the public batch dispatch function and assert on submitted `Response` objects.
- `test_native_batch_leaves_plain_struct_for_json_encoding` asserts that a plain `msgspec.Struct` return is JSON-encoded. Drive it through the public dispatch entry and assert on the encoded response body.
- When no public entry reaches the branch, keep the private call and name it in the commit body with the reason.
- Do not add test-only hooks to production code.

## Test Matrix

| Test group | Expectation |
| --- | --- |
| rewritten `test_runner.py` tests | pass with unchanged response assertions |
| rewritten hot-path test | passes, asserting on the JSON body |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/server/test_runner.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py && uv run --no-sync ruff format --check src/py/tests/unit/server/test_runner.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
uv run --no-sync mypy src/py/tests/unit/server/test_runner.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
uv run --no-sync pytest src/py/tests/unit/server/test_runner.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py -q --tb=short
```

## Acceptance Criteria

- `git grep -c -E "\._process_batch\(|\._handle_zpage_request\(|_try_submit_native_special_return" -- src/py/tests/unit/server` returns only kept cases named in the commit body.

[^scout-tests-other]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md` — Scout audit: Core, Agent, and Integration Tests.
[^platform]: `src/py/vertebra/server/platform.py` — ZPagesRegistry and health probe public surface.
