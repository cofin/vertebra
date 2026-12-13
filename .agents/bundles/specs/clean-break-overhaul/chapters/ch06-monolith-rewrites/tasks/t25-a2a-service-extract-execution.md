---
type: Task
id: "ch06:t25"
chapter_id: ch06-monolith-rewrites
title: "Extract agent/a2a/service/execution.py from service/core.py"
description: "Extract task execution, settlement, cancellation, agent card resolution, A2UI artifact builders, and push validation helpers out of agent/a2a/service/core.py into execution.py."
worksheet_format: compact
status: stable
state: in_progress
priority: medium
verification_strategy: characterization
depends_on:
  - "ch06:t24"
read_set:
  - "src/py/vertebra/agent/a2a/service/core.py::A2AService"
files:
  - src/py/vertebra/agent/a2a/service/core.py
  - src/py/vertebra/agent/a2a/service/execution.py
  - src/py/vertebra/agent/a2a/service/__init__.py
tests:
  - src/py/tests/unit/agent/a2a/test_service.py
  - src/py/tests/unit/agent/a2a/test_routes.py
estimated_loc: 220
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: a2a-service
    resource: "repo:src/py/vertebra/agent/a2a/service.py::A2AService"
    title: "A2A task execution, settlement, card, and A2UI builders"
tags:
  - refactoring
  - python
  - a2a
  - modularity
---

# Task ch06:t25 — Extract agent/a2a/service/execution.py from service/core.py

## Objective & Scope Boundary

Complete the `src/py/vertebra/agent/a2a/service/` split by moving message reservation, task execution, settlement polling, cancellation listeners, agent card resolution, A2UI artifact construction, and push-config validation out of `service/core.py` into `service/execution.py`[^a2a-service].

## Bounded Read Manifest

- `src/py/vertebra/agent/a2a/service/core.py::A2AService` — `resolve_agent_card`, `build_a2ui_data_part`, `build_a2ui_artifact`, `emit_a2ui_artifact`, `_validate_push_url`, `_begin_message`, `_cancellation_listener`, `_await_message`, `_await_settlement`, `_execute_settled_message`, `_run_message`, `_execute_message`, `_execution_context`, `_public_push_config`.

## Contracts & Edge Cases

- `src/py/vertebra/agent/a2a/service/execution.py`:
  - Own typed helpers operating on `service: A2AService` (`if TYPE_CHECKING:`): `resolve_agent_card`, `build_a2ui_data_part`, `build_a2ui_artifact`, `emit_a2ui_artifact`, `validate_push_url`, `begin_message`, `cancellation_listener`, `await_message`, `await_settlement`, `execute_settled_message`, `run_message`, `execute_message`, `execution_context`, and `public_push_config`.
- `src/py/vertebra/agent/a2a/service/core.py`:
  - Keep `A2AService` focused on state ownership, lifecycle (`close`/`aclose`), and public A2A 1.0 API entry points delegating to `streaming.py`, `execution.py`, and `v03.py`.
- Zero inline `#` comments, sorted `__all__` tuples, strict `mypy` and `pyright` compliance.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| A2A execution, settlement, A2UI, and card parity | Run `src/py/tests/unit/agent/a2a/test_service.py` | All tests pass |
| Static checks | Run `ruff check`, `mypy`, and `pyright` on `agent/a2a/service/` | Zero errors |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/a2a/service/
uv run --no-sync mypy src/py/vertebra/agent/a2a/service/
uv run --no-sync pyright src/py/vertebra/agent/a2a/service/
uv run --no-sync pytest src/py/tests/unit/agent/a2a/test_service.py src/py/tests/unit/agent/a2a/test_routes.py -q --tb=short
```

## Acceptance Criteria

- `agent/a2a/service/` contains `__init__.py`, `streaming.py`, `v03.py`, `execution.py`, and `core.py`.
- `A2AService` preserves explicit `__slots__` and all public and internal exports.
- All static checks and `test_service.py` pass.
