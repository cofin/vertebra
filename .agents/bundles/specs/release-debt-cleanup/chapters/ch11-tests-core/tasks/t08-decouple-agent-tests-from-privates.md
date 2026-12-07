---
type: Task
id: "ch11-tests-core:t08"
chapter_id: ch11-tests-core
title: "Rewrite MCP and A2A tests through public entry points"
description: "Replace private MCPCore handler calls and the A2A _handle_rest patch with calls through handle_payload and real HTTP+JSON requests."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch11-tests-core:t05"
read_set:
  - src/py/tests/unit/agent/test_mcp_core_and_plugin.py
  - src/py/tests/unit/agent/test_a2a_http_bindings.py
  - src/py/vertebra/agent/mcp/service.py
  - src/py/vertebra/agent/a2a/routes.py
files:
  - src/py/tests/unit/agent/test_mcp_core_and_plugin.py
  - src/py/tests/unit/agent/test_a2a_http_bindings.py
tests:
  - src/py/tests/unit/agent/test_mcp_core_and_plugin.py
  - src/py/tests/unit/agent/test_a2a_http_bindings.py
estimated_loc: 180
plan_revision: 2
plan_commit: a75234db
state_revision: 3
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T08:15:41Z"
last_verified_commit: dfe6b8a7
last_reviewed_commit: 5883c08c
verification_evidence: "Fast Chapter Gate green (ruff, strict mypy 442/442 files, 15,999 collected, 374 passed, review_setup validate)"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T08:29:44Z"
commit: dfe6b8a7
sources:
  - id: scout-tests-other
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md
    title: "Scout audit: Core, Agent, and Integration Tests"
  - id: mcp-service
    resource: src/py/vertebra/agent/mcp/service.py
    title: "MCPCore public handle and handle_payload entry points"
tags:
  - tests
  - private-coupling
  - agent
---

# Rewrite MCP and A2A tests through public entry points

## Objective & Scope Boundary

`test_mcp_core_and_plugin.py` calls about 25 private `MCPCore` methods such as `_handle_tools_call`, `_format_tool_output`, and `_combined_prompts_map`. Chapter 7 splits `MCPCore` into a package and renames these internals, so the tests should drive the public JSON-RPC entry instead [^scout-tests-other] [^mcp-service].

Class: `behavior_change`, internal (tests only).

## Bounded Read Manifest

- `src/py/vertebra/agent/mcp/service.py::MCPCore.handle_payload` and `::MCPCore.handle` (or their homes after chapter 7)
- Private call sites in `test_mcp_core_and_plugin.py`: `_handle_tools_call`, `_format_tool_output`, `_handle_skills_read_file`, `_handle_resources_read`, `_combined_prompts_map`, `_handle_tools_list`, `_handle_skills_list`, `_handle_skills_get`, `_handle_resources_templates_list`, `_handle_resources_list`
- `test_a2a_http_bindings.py::test_rest_endpoint_reads_router_matched_path_params` (patches `A2AHttpHandler._handle_rest`)

## Contracts & Edge Cases

| Private call | Public replacement |
| --- | --- |
| `_handle_tools_call`, `_format_tool_output` | `handle_payload` with a `tools/call` JSON-RPC frame; assert on the decoded `result.content` |
| `_handle_tools_list`, `_combined_prompts_map` | `tools/list` and `prompts/list` frames |
| `_handle_resources_list`, `_handle_resources_read`, `_handle_resources_templates_list` | `resources/list`, `resources/read`, `resources/templates/list` frames |
| `_handle_skills_list`, `_handle_skills_get`, `_handle_skills_read_file` | the matching `skills/*` frames |

- Add one small helper in the test file that encodes a frame, calls `handle_payload`, and decodes the reply. Do not add helpers to production code.
- The A2A test drives `A2AHttpHandler` with real `vertebra._vertebra.Request` objects and asserts on the response status and body for each `(method, template, params)` case, instead of capturing `_handle_rest` arguments.
- When a branch is reachable only through a private method, keep that call and name it in the commit body with the reason.
- Keep every existing assertion on output content; only the call path changes.

## Test Matrix

| Test group | Expectation |
| --- | --- |
| tools, prompts, resources, skills tests | pass through `handle_payload` with the same expected payloads |
| `test_rest_endpoint_reads_router_matched_path_params` cases | pass, asserting on HTTP responses |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/agent/test_mcp_core_and_plugin.py src/py/tests/unit/agent/test_a2a_http_bindings.py && uv run --no-sync ruff format --check src/py/tests/unit/agent/test_mcp_core_and_plugin.py src/py/tests/unit/agent/test_a2a_http_bindings.py
uv run --no-sync mypy src/py/tests/unit/agent/test_mcp_core_and_plugin.py src/py/tests/unit/agent/test_a2a_http_bindings.py
uv run --no-sync pytest src/py/tests/unit/agent/test_mcp_core_and_plugin.py src/py/tests/unit/agent/test_a2a_http_bindings.py -q --tb=short
```

## Acceptance Criteria

- `git grep -c -E "\._handle_[a-z_]+\(|\._format_tool_output\(|\._combined_prompts_map\(" -- src/py/tests/unit/agent/test_mcp_core_and_plugin.py` returns only the kept cases named in the commit body.
- `git grep -n "_handle_rest" -- src/py/tests/unit/agent/test_a2a_http_bindings.py` returns nothing.

[^scout-tests-other]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md` — Scout audit: Core, Agent, and Integration Tests.
[^mcp-service]: `src/py/vertebra/agent/mcp/service.py` — MCPCore public handle and handle_payload entry points.
