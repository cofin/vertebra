---
type: Task
id: "ch02:t08"
chapter_id: ch02-agent-protocols
title: "Add enable_rest toggle for A2A HTTP+JSON binding (#449)"
description: "Add enable_rest: bool = True to A2AConfig and omit HTTP+JSON routes and Agent Card transport interfaces in A2AHttpHandler and agent_to_a2a when False."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/agent/a2a/config.py:18-65"
  - "src/py/vertebra/agent/a2a/routes.py:83-90"
  - "src/py/vertebra/agent/a2a/routes.py:343-360"
  - "src/py/vertebra/agent/bridges/a2a.py:249-299"
  - "src/py/tests/unit/agent/a2a/test_routes.py::test_official_http_contract_and_caller_scope"
  - "src/py/tests/unit/agent/test_agent_bridges.py::test_agent_to_a2a_builds_card_deduplicates_skills_and_executes_turns"
files:
  - src/py/vertebra/agent/a2a/config.py
  - src/py/vertebra/agent/a2a/routes.py
  - src/py/vertebra/agent/bridges/a2a.py
tests:
  - src/py/tests/unit/agent/a2a/test_routes.py
  - src/py/tests/unit/agent/test_agent_bridges.py
estimated_loc: 95
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: a2a-config
    resource: repo:src/py/vertebra/agent/a2a/config.py::A2AConfig
    title: "A2AConfig service configuration"
  - id: a2a-routes
    resource: repo:src/py/vertebra/agent/a2a/routes.py::A2AHttpHandler
    title: "A2AHttpHandler route and interface bindings"
  - id: a2a-bridge
    resource: repo:src/py/vertebra/agent/bridges/a2a.py::agent_to_a2a
    title: "agent_to_a2a AgentCard builder"
tags:
  - a2a
  - rest
  - config
completed_at: 2026-12-16T00:45:31Z
blocked_reason: null
---

# Task ch02:t08 — Add enable_rest toggle for A2A HTTP+JSON binding (#449)

## Objective & Scope Boundary

Add `enable_rest: bool = True` to `A2AConfig`[^a2a-config] so deployments can disable the `HTTP+JSON` REST binding and advertise `JSONRPC` (plus `GRPC` if configured) only across `A2AHttpHandler`[^a2a-routes] and `agent_to_a2a`[^a2a-bridge]. Covers GitHub issue `#449` only.

## Bounded Read Manifest

- `src/py/vertebra/agent/a2a/config.py:18-65` (`A2AConfig`)
- `src/py/vertebra/agent/a2a/routes.py:83-90` (`_rest_prefix`) and `343-360` (`_interfaces`)
- `src/py/vertebra/agent/bridges/a2a.py:249-299` (`agent_to_a2a`)
- `src/py/tests/unit/agent/a2a/test_routes.py::test_official_http_contract_and_caller_scope`
- `src/py/tests/unit/agent/test_agent_bridges.py::test_agent_to_a2a_builds_card_deduplicates_skills_and_executes_turns`

## Contracts & Edge Cases

- In `A2AConfig` (`config.py`), add `enable_rest: bool = True` (`"""Expose and advertise the HTTP+JSON REST binding alongside JSON-RPC."""`).
- In `A2AHttpHandler.__init__` (`routes.py`), set `self._rest_prefix = None` whenever `not self.config.enable_rest`, even if `bindings.http_json_path` is non-`None`. This disables REST routes in `route_bindings()`, `mount()`, and `_resolve_rest()`, and omits `HTTP+JSON` from `_interfaces()`.
- In `agent_to_a2a` (`bridges/a2a.py`), add keyword `enable_rest: bool = True`, pass `enable_rest=enable_rest` to `A2AConfig(...)`, and include the `HTTP+JSON` `AgentInterface` in `supported_interfaces` only when `enable_rest` is `True`.

## Test Matrix

- Extend `src/py/tests/unit/agent/a2a/test_routes.py` with `@pytest.mark.parametrize("enable_rest", [True, False])`:
  - `enable_rest=True` serves `HTTP+JSON` endpoints and advertises `"HTTP+JSON"` in `supportedInterfaces`.
  - `enable_rest=False` with `A2ABindingsConfig(http_json_path="/rest")` excludes REST routes from `route_bindings()`, returns `404` on `/rest/...`, keeps JSON-RPC active, and advertises only `JSONRPC` in the Agent Card.
- Extend `src/py/tests/unit/agent/test_agent_bridges.py` verifying `agent_to_a2a(..., base_url=..., enable_rest=False)` omits `HTTP+JSON` from `supported_interfaces`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/a2a/config.py src/py/vertebra/agent/a2a/routes.py src/py/vertebra/agent/bridges/a2a.py src/py/tests/unit/agent/a2a/test_routes.py src/py/tests/unit/agent/test_agent_bridges.py && uv run --no-sync mypy src/py/vertebra/agent/a2a/config.py src/py/vertebra/agent/a2a/routes.py src/py/vertebra/agent/bridges/a2a.py src/py/tests/unit/agent/a2a/test_routes.py src/py/tests/unit/agent/test_agent_bridges.py && uv run --no-sync pytest src/py/tests/unit/agent/a2a/test_routes.py src/py/tests/unit/agent/test_agent_bridges.py -q --tb=short
```

## Acceptance Criteria

- Issue `#449` criteria pass: `enable_rest=False` disables HTTP+JSON endpoints and omits them from Agent Cards while `enable_rest=True` preserves existing defaults.
- `ruff`, `mypy`, and targeted pytest suites pass with zero errors.
