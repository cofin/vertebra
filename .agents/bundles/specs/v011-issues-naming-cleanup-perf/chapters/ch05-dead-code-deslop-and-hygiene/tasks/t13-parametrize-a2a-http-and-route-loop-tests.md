---
type: Task
id: "ch05-dead-code-deslop-and-hygiene:t13"
chapter_id: ch05-dead-code-deslop-and-hygiene
title: "Convert literal for-loop tests to parametrize in A2A HTTP and route suites"
description: "Convert literal tuple for-loop test cases to @pytest.mark.parametrize in test_a2a_http_bindings.py and a2a/test_routes.py."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: characterization
depends_on:
  - "ch05-dead-code-deslop-and-hygiene:t08"
read_set:
  - "src/py/tests/unit/agent/test_a2a_http_bindings.py:24-40"
  - "src/py/tests/unit/agent/a2a/test_routes.py:31-68"
  - "src/py/tests/unit/agent/a2a/test_routes.py:145-176"
  - "src/py/tests/unit/agent/a2a/test_routes.py:228-251"
  - "src/py/tests/unit/agent/a2a/test_routes.py:876-898"
files: []
tests:
  - src/py/tests/unit/agent/test_a2a_http_bindings.py
  - src/py/tests/unit/agent/a2a/test_routes.py
estimated_loc: 95
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-a2a-http-bindings
    resource: src/py/tests/unit/agent/test_a2a_http_bindings.py
    title: "A2A tenant header and HTTP binding unit tests"
  - id: src-a2a-routes
    resource: src/py/tests/unit/agent/a2a/test_routes.py
    title: "A2A HTTP and JSON-RPC wire contract tests"
tags:
  - deslop
  - testing
  - python
  - a2a
completed_at: 2026-12-09T23:48:37Z
blocked_reason: null
---

# Task t13: Parametrize A2A HTTP Binding and Route Loop Tests

## Objective & Scope Boundary

Convert independent literal-tuple `for`-loop test cases into `@pytest.mark.parametrize` tests in `test_a2a_http_bindings.py` [^src-a2a-http-bindings] and `a2a/test_routes.py` [^src-a2a-routes] under `REQ-14`. Run after `t08` so `A2AService._scoped_owner` updates in `test_routes.py` are already settled. Leave setup loops (monkeypatching protobuf helpers at line 761) and sequential stateful loops (host cache repeat check at line 1036) untouched.

## Bounded Read Manifest

- `src/py/tests/unit/agent/test_a2a_http_bindings.py:24-40` — invalid `tenant_header` literal tuple loop (line 36).
- `src/py/tests/unit/agent/a2a/test_routes.py:31-68` — `(operation, path)` literal tuple loop inside `test_official_http_operations_keep_the_remote_trace` (line 40).
- `src/py/tests/unit/agent/a2a/test_routes.py:145-176` — `(path, body)` literal tuple loop for streaming extension support (line 154).
- `src/py/tests/unit/agent/a2a/test_routes.py:228-251` — `(verb, path, reason)` unsupported operation loop (line 242).
- `src/py/tests/unit/agent/a2a/test_routes.py:876-898` — `variant` non-canonical `GetTask` query loop (line 885).

## Contracts & Edge Cases

- In `src/py/tests/unit/agent/test_a2a_http_bindings.py`, split the invalid `tenant_header` loop (line 36) into a dedicated `@pytest.mark.parametrize("invalid", ["", "   ", "X-A2A-Tenant ", " X-A2A-Tenant", "X A2A", "X-Tenant:1", "X-Tenant\r\nBad", "X-Ü"])` test asserting `pytest.raises(ValueError, match="tenant_header")`. Keep valid `A2AConfig` default/disabled/custom assertions in `test_a2a_config_validates_tenant_header_token`.
- In `src/py/tests/unit/agent/a2a/test_routes.py`:
  - Parametrize `(operation, path)` on `test_official_http_operations_keep_the_remote_trace` alongside `binding` (`("SendMessage", "/message:send")`, `("SendStreamingMessage", "/message:stream")`).
  - Parametrize `(path, message_id)` for the streaming extension test (line 154) across JSON-RPC `/a2a` and REST `/rest/message:stream`.
  - Extract a dedicated `@pytest.mark.parametrize(("verb", "path_template", "reason"), [("POST", "/rest/red/tasks/{task_id}:subscribe", "UNSUPPORTED_OPERATION"), ("GET", "/rest/red/tasks/{task_id}/pushNotificationConfigs", "PUSH_NOTIFICATION_NOT_SUPPORTED"), ("GET", "/rest/red/extendedAgentCard", "UNSUPPORTED_OPERATION")])` test covering the three disabled-capability REST checks (line 242).
  - Parametrize `variant_field` (`{"history_length": 1}`, `{"historyLength": "1"}`) for non-canonical `GetTask` parity (line 885).
- Preserve all cleanup `finally: await service.aclose()` blocks and zero inline `#` comments.

## Test Matrix

| Case | File | Observable Assertion |
| :--- | :--- | :--- |
| Invalid `tenant_header` cases run individually | `src/py/tests/unit/agent/test_a2a_http_bindings.py` | Pytest collects 8 separate parametrized cases for invalid tokens and all pass. |
| A2A trace, streaming, disabled capabilities, and non-canonical params | `src/py/tests/unit/agent/a2a/test_routes.py` | Every converted case collects individually under `@pytest.mark.parametrize` and passes with zero regressions. |

## Verification

Run the A2A test files and static checks:

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_a2a_http_bindings.py src/py/tests/unit/agent/a2a/test_routes.py -q --tb=short
uv run --no-sync ruff check src/py/tests/unit/agent/test_a2a_http_bindings.py src/py/tests/unit/agent/a2a/test_routes.py
uv run --no-sync mypy src/py/tests/unit/agent/test_a2a_http_bindings.py src/py/tests/unit/agent/a2a/test_routes.py
```

## Acceptance Criteria

- [ ] Literal input-case `for` loops in `test_a2a_http_bindings.py` (L36) and `a2a/test_routes.py` (L40, L154, L242, L885) are converted to `@pytest.mark.parametrize`.
- [ ] Every original assertion and resource teardown remains intact.
- [ ] Focused `pytest`, `ruff`, and `mypy` commands exit `0`.

[^src-a2a-http-bindings]: `src/py/tests/unit/agent/test_a2a_http_bindings.py` — A2A tenant header and HTTP binding unit tests.
[^src-a2a-routes]: `src/py/tests/unit/agent/a2a/test_routes.py` — A2A HTTP and JSON-RPC wire contract tests.
