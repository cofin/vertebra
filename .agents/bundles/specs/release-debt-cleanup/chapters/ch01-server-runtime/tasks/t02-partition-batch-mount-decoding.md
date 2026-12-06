---
type: Task
id: "ch01-server-runtime:t02"
chapter_id: ch01-server-runtime
title: "Simplify partition_batch mount decoding"
description: "Delete the unreachable negative handler id branch, the per-request compile fallback, and the path-prefix scan from partition_batch, and type its handler table as compiled HandlerSpec entries."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch01-server-runtime:t01"
read_set:
  - "src/py/vertebra/server/_dispatch.py::partition_batch"
  - "src/py/vertebra/server/_dispatch.py::compile_handler_table"
  - "src/rs/vertebra-http/src/routing.rs::MOUNT_HANDLER_BASE"
  - "src/rs/vertebra-py/src/request.rs"
files:
  - src/py/vertebra/server/_dispatch.py
  - src/py/tests/unit/server/test_runner.py
  - src/py/tests/unit/server/test_e2e.py
tests:
  - src/py/tests/unit/server/test_runner.py
  - src/py/tests/unit/server/test_e2e.py
  - src/py/tests/unit/framework/test_app.py
estimated_loc: 80
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T06:22:00Z"
last_verified_commit: 4c83b515
last_reviewed_commit: null
verification_evidence: "pytest 341 passed, ruff/mypy/pyright exit 0, zero negative handler_id in tests"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T06:22:00Z"
commit: 4c83b515
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md
    title: "Scout finding 6"
  - id: routing-rs
    resource: src/rs/vertebra-http/src/routing.rs
    title: "MOUNT_HANDLER_BASE mount id encoding"
tags:
  - server
  - hot-path
  - dispatch
---

# Simplify `partition_batch` mount decoding

## Objective & Scope Boundary

`partition_batch` decodes mount ids three ways and compiles handlers per request [^scout]. Rust encodes every mount as `MOUNT_HANDLER_BASE | idx` and `handler_id` is a `u64` [^routing-rs]. Keep only the bitmask decode. Class: `behavior_change`, internal (tests only).

## Bounded Read Manifest

- `src/py/vertebra/server/_dispatch.py::partition_batch` and `compile_handler_table`.
- `src/rs/vertebra-http/src/routing.rs` (`MOUNT_HANDLER_BASE` and the mount id helper).
- `src/rs/vertebra-py/src/request.rs` `handler_id` getter type.
- `test_runner.py` tests that call `partition_batch` with `handler_id=-1` or raw callables.

## Contracts & Edge Cases

- New signature: `partition_batch(batch: RequestBatch | Sequence[Request], handlers: Mapping[int, HandlerSpec], mount_runners: Sequence[tuple[str, Any, str]]) -> BatchDispatchPlan`.
- Replace `spec = handler_obj if isinstance(handler_obj, HandlerSpec) else compile_handler_spec(handler_obj)` with the table value.
- Delete the `if hid < 0:` branch.
- Delete the longest-prefix `path` scan. A request whose id is neither a handler nor a mount id goes to `unmatched`.
- Before deleting the scan, confirm with `git grep -n "Request.from_parts" src/py/vertebra` that no production code builds a mount request without a mount id. If one exists, keep the scan and record why in this worksheet.
- `compile_handler_table` keeps its `isinstance(fn, HandlerSpec)` check because callers pass user callables.
- Tests: wrap raw callables with `compile_handler_table(...)`. Rewrite mount tests to use `handler_id=0xFFFF_0000_0000_0000 | idx` built through `Request.from_parts(..., handler_id=...)`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Compiled handler | Table from `compile_handler_table` | Bucketed by `is_async` and `sync_to_thread` |
| Mount id | `handler_id = MOUNT_HANDLER_BASE \| 1` with two mounts | Routed to `mount_runners[1]` prefix |
| Out-of-range mount id | `handler_id = MOUNT_HANDLER_BASE \| 9` with two mounts | `unmatched` |
| Unknown id with mounts | `handler_id=999`, path under a mount prefix | `unmatched` (path no longer consulted) |

## Verification

```bash
make bench-micro
uv run --no-sync pytest src/py/tests/unit/server/test_runner.py src/py/tests/unit/server/test_e2e.py src/py/tests/unit/framework/test_app.py -q --tb=short
make bench-micro
```

Run `make bench-micro` before the edit and after it, and record the `dispatch_compiled_batch` results in `verification_evidence`.

## Acceptance Criteria

- `partition_batch` has no `isinstance`, `getattr`, or `compile_handler_spec` call.
- No test passes a negative `handler_id`.
- The listed tests pass and `make bench-micro` shows no regression in `dispatch_compiled_batch`.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md` — Scout finding 6.
[^routing-rs]: `src/rs/vertebra-http/src/routing.rs` — MOUNT_HANDLER_BASE mount id encoding.
