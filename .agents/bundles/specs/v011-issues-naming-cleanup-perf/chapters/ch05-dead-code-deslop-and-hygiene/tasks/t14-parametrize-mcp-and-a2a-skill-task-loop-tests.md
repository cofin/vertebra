---
type: Task
id: "ch05-dead-code-deslop-and-hygiene:t14"
chapter_id: ch05-dead-code-deslop-and-hygiene
title: "Convert literal for-loop tests to parametrize in MCP and A2A skill and task suites"
description: "Convert literal tuple for-loop test cases to @pytest.mark.parametrize in mcp/test_skills.py, mcp/test_tasks.py, and a2a/test_tasks.py."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/tests/unit/agent/mcp/test_skills.py:1533-1565"
  - "src/py/tests/unit/agent/mcp/test_tasks.py:140-161"
  - "src/py/tests/unit/agent/mcp/test_tasks.py:262-316"
  - "src/py/tests/unit/agent/a2a/test_tasks.py:292-308"
files: []
tests:
  - src/py/tests/unit/agent/mcp/test_skills.py
  - src/py/tests/unit/agent/mcp/test_tasks.py
  - src/py/tests/unit/agent/a2a/test_tasks.py
estimated_loc: 90
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-mcp-skills-test
    resource: src/py/tests/unit/agent/mcp/test_skills.py
    title: "MCP skill path validation and subscription tests"
  - id: src-mcp-tasks-test
    resource: src/py/tests/unit/agent/mcp/test_tasks.py
    title: "MCP task operations and queued execution tests"
  - id: src-a2a-tasks-test
    resource: src/py/tests/unit/agent/a2a/test_tasks.py
    title: "A2A task store settlement listener tests"
tags:
  - deslop
  - testing
  - python
  - mcp
completed_at: 2026-12-09T23:48:43Z
blocked_reason: null
---

# Task t14: Parametrize MCP and A2A Skill and Task Loop Tests

## Objective & Scope Boundary

Convert independent literal-tuple `for`-loop test cases into `@pytest.mark.parametrize` tests across `mcp/test_skills.py` [^src-mcp-skills-test], `mcp/test_tasks.py` [^src-mcp-tasks-test], and `a2a/test_tasks.py` [^src-a2a-tasks-test] under `REQ-14`. Leave stateful multi-step subscription loops (lines 307, 426, 430 of `mcp/test_skills.py`) and repeated idempotent cancellation loops (line 149 of `mcp/test_tasks.py`) untouched.

## Bounded Read Manifest

- `src/py/tests/unit/agent/mcp/test_skills.py:1533-1565` — `bad_path` literal tuple loop rejecting unsafe `SkillFile.from_content` paths (line 1545).
- `src/py/tests/unit/agent/mcp/test_tasks.py:140-161` — unsupported task operations loop (`"tasks/list"`, `"tasks/result"`, line 156).
- `src/py/tests/unit/agent/mcp/test_tasks.py:262-316` — `(mode, expected)` literal tuple loop in `test_task_queue_preserves_identity_key_and_protocol_error_distinction` (line 298).
- `src/py/tests/unit/agent/a2a/test_tasks.py:292-308` — `(task_id, owner_id)` not-found settlement listener loop (line 302).

## Contracts & Edge Cases

- In `src/py/tests/unit/agent/mcp/test_skills.py`, extract line 1545 into a dedicated `@pytest.mark.parametrize("bad_path", ["", "/abs.md", "../escape.md", "sub/../up.md", "a//b.md", "bad?q=1"])` test verifying `SkillFile.from_content(bad_path, "x")` raises `ValueError`.
- In `src/py/tests/unit/agent/mcp/test_tasks.py`:
  - Extract line 156 (`"tasks/list"`, `"tasks/result"`) into a dedicated `@pytest.mark.parametrize("operation", ["tasks/list", "tasks/result"])` test asserting error code `-32601`.
  - Parametrize `test_task_queue_preserves_identity_key_and_protocol_error_distinction` over `@pytest.mark.parametrize(("mode", "expected"), [("protocol", "failed"), ("application", "completed"), ("normal", "completed")])`, removing the internal `for mode, expected in ...` loop at line 298.
- In `src/py/tests/unit/agent/a2a/test_tasks.py`, extract line 302 into a dedicated `@pytest.mark.parametrize(("task_id", "owner_id"), [("idle", "bob"), ("unknown", "alice")])` test asserting `watch_settlement` raises `JSONRPCException` with `TASK_NOT_FOUND` and leaves listeners uninvoked.
- Keep zero inline `#` comments in edited Python files.

## Test Matrix

| Case | File | Observable Assertion |
| :--- | :--- | :--- |
| Invalid skill file paths | `src/py/tests/unit/agent/mcp/test_skills.py` | Pytest collects 6 separate parametrized cases for invalid paths and all pass. |
| Unsupported task methods and queued error modes | `src/py/tests/unit/agent/mcp/test_tasks.py` | Both unsupported methods (`-32601`) and all 3 queued modes collect individually and pass. |
| Missing or foreign task settlement watch | `src/py/tests/unit/agent/a2a/test_tasks.py` | Both unauthorized and unknown task cases collect individually and assert `TASK_NOT_FOUND`. |

## Verification

Run the three test files and static checks:

```bash
uv run --no-sync pytest src/py/tests/unit/agent/mcp/test_skills.py src/py/tests/unit/agent/mcp/test_tasks.py src/py/tests/unit/agent/a2a/test_tasks.py -q --tb=short
uv run --no-sync ruff check src/py/tests/unit/agent/mcp/test_skills.py src/py/tests/unit/agent/mcp/test_tasks.py src/py/tests/unit/agent/a2a/test_tasks.py
uv run --no-sync mypy src/py/tests/unit/agent/mcp/test_skills.py src/py/tests/unit/agent/mcp/test_tasks.py src/py/tests/unit/agent/a2a/test_tasks.py
```

## Acceptance Criteria

- [ ] All four targeted literal `for` loops are converted to `@pytest.mark.parametrize`.
- [ ] Stateful multi-step loops remain unchanged.
- [ ] Focused `pytest`, `ruff`, and `mypy` commands exit `0`.

[^src-mcp-skills-test]: `src/py/tests/unit/agent/mcp/test_skills.py` — MCP skill path validation and subscription tests.
[^src-mcp-tasks-test]: `src/py/tests/unit/agent/mcp/test_tasks.py` — MCP task operations and queued execution tests.
[^src-a2a-tasks-test]: `src/py/tests/unit/agent/a2a/test_tasks.py` — A2A task store settlement listener tests.
