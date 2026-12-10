---
type: Task
id: "ch05-dead-code-deslop-and-hygiene:t08"
chapter_id: ch05-dead-code-deslop-and-hygiene
title: "Fold single-class private helpers onto A2ARequestHandler and A2AService"
description: "Move single-class private module functions onto A2ARequestHandler and A2AService as static methods below public methods and update direct test references."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/agent/a2a/sdk.py:505-580"
  - "src/py/vertebra/agent/a2a/sdk.py:730-934"
  - "src/py/vertebra/agent/a2a/service.py:1460-1596"
  - "src/py/tests/unit/agent/a2a/test_sdk.py:35-48"
  - "src/py/tests/unit/agent/a2a/test_sdk.py:325-345"
  - "src/py/tests/unit/agent/a2a/test_wire.py:95-125"
  - "src/py/tests/unit/agent/a2a/test_wire.py:275-282"
  - "src/py/tests/unit/agent/a2a/test_routes.py:584-615"
  - "src/py/tests/unit/agent/a2a/test_routes.py:744-755"
files:
  - src/py/vertebra/agent/a2a/sdk.py
  - src/py/vertebra/agent/a2a/service.py
tests:
  - src/py/tests/unit/agent/a2a/test_sdk.py
  - src/py/tests/unit/agent/a2a/test_wire.py
  - src/py/tests/unit/agent/a2a/test_routes.py
estimated_loc: 110
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-a2a-sdk
    resource: src/py/vertebra/agent/a2a/sdk.py
    title: "A2ARequestHandler protobuf boundary adapter"
  - id: src-a2a-service
    resource: src/py/vertebra/agent/a2a/service.py
    title: "A2AService task and SSE protocol coordinator"
tags:
  - deslop
  - python
  - a2a
completed_at: 2026-12-09T23:42:19Z
blocked_reason: null
---

# Task t08: Fold Single-Class Helpers in A2A SDK and Service

## Objective & Scope Boundary

Fold single-class standalone private helper functions onto `A2ARequestHandler` [^src-a2a-sdk] and `A2AService` [^src-a2a-service] below public methods for `REQ-14`. Leave multi-caller module-level helpers at module scope and update direct test references in `test_sdk.py`, `test_wire.py`, and `test_routes.py`. Do not refactor `for` loops in `test_routes.py`; task `t13` owns parametrize conversion afterward.

## Bounded Read Manifest

- `src/py/vertebra/agent/a2a/sdk.py:505-580` — private methods on `A2ARequestHandler`.
- `src/py/vertebra/agent/a2a/sdk.py:730-934` — module-level private helpers split between single-class and shared callers.
- `src/py/vertebra/agent/a2a/service.py:1460-1596` — existing `@staticmethod` helpers on `A2AService` and five trailing standalone `_helper` functions.
- `src/py/tests/unit/agent/a2a/test_sdk.py:35-48`, `325-345` — direct imports and calls to `_validate_a2a_version_headers`.
- `src/py/tests/unit/agent/a2a/test_wire.py:95-125`, `275-282` — calls to `sdk._message_from_wire`, `sdk._send_options`, `sdk._struct` (line 116), and `sdk._push_from_wire`.
- `src/py/tests/unit/agent/a2a/test_routes.py:584-615`, `744-755` — imports of `_scoped_owner` from `vertebra.agent.a2a.service`.

## Contracts & Edge Cases

- In `src/py/vertebra/agent/a2a/sdk.py`, move these seven single-class helpers onto `A2ARequestHandler` as `@staticmethod` methods below `_first_event`: `_validate_a2a_version_headers`, `_struct`, `_part_from_wire`, `_message_from_wire`, `_push_from_wire`, `_send_options`, and `_call_from_server_context`. Update calls inside instance methods to `self._...` and calls inside `@staticmethod` bodies to `A2ARequestHandler._...`.
- Keep shared helpers at module level in `sdk.py`: `_part_to_wire`, `_artifact_to_wire`, `_status_to_wire`, `_task_to_wire`, `_service_errors`, `_media_types`, and `_effective_capabilities`.
- In `src/py/vertebra/agent/a2a/service.py`, move all five trailing single-class helpers onto `A2AService` as `@staticmethod` methods below `_ends_stream`: `_scoped_owner`, `_execution_context`, `_public_push_config`, `_validate_history_length`, and `_status_frame`. Update all internal calls inside `A2AService` to `self._...`.
- Update `test_sdk.py` to call `A2ARequestHandler._validate_a2a_version_headers`. Update `test_wire.py` to call `sdk.A2ARequestHandler._message_from_wire` (lines 101, 279), `sdk.A2ARequestHandler._send_options` (line 101), `sdk.A2ARequestHandler._struct` (line 116), and `sdk.A2ARequestHandler._push_from_wire` (line 120). Update `test_routes.py` (lines 587, 748) to call `A2AService._scoped_owner`.
- Keep zero inline `#` comments in edited Python files.

## Test Matrix

| Case | File | Observable Assertion |
| :--- | :--- | :--- |
| A2A SDK handler and version header checks | `src/py/tests/unit/agent/a2a/test_sdk.py` | All handler operations and version header rejection tests pass via `A2ARequestHandler`. |
| A2A wire parity checks | `src/py/tests/unit/agent/a2a/test_wire.py` | Canonical wire parsing matches `A2ARequestHandler` protobuf helpers across messages, options, and push configs. |
| A2A HTTP routes and caller ownership | `src/py/tests/unit/agent/a2a/test_routes.py` | Caller scoping via `A2AService._scoped_owner` and all route tests pass unchanged. |

## Verification

Run the A2A unit suite and static checks:

```bash
uv run --no-sync pytest src/py/tests/unit/agent/a2a/ -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent/a2a/sdk.py src/py/vertebra/agent/a2a/service.py src/py/tests/unit/agent/a2a/test_sdk.py src/py/tests/unit/agent/a2a/test_wire.py src/py/tests/unit/agent/a2a/test_routes.py
uv run --no-sync mypy src/py/vertebra/agent/a2a/sdk.py src/py/vertebra/agent/a2a/service.py src/py/tests/unit/agent/a2a/test_sdk.py src/py/tests/unit/agent/a2a/test_wire.py src/py/tests/unit/agent/a2a/test_routes.py
uv run --no-sync pyright src/py/vertebra/agent/a2a/sdk.py src/py/vertebra/agent/a2a/service.py
```

## Acceptance Criteria

- [ ] All 7 single-class helpers in `sdk.py` live on `A2ARequestHandler` and all 5 in `service.py` live on `A2AService` below public methods.
- [ ] Shared multi-caller helpers in `sdk.py` remain at module level.
- [ ] `test_sdk.py`, `test_wire.py`, and `test_routes.py` reference the owning classes with zero dangling module imports.
- [ ] Full `src/py/tests/unit/agent/a2a/`, `ruff`, `mypy`, and `pyright` checks pass.

[^src-a2a-sdk]: `src/py/vertebra/agent/a2a/sdk.py` — A2ARequestHandler protobuf boundary adapter.
[^src-a2a-service]: `src/py/vertebra/agent/a2a/service.py` — A2AService task and SSE protocol coordinator.
