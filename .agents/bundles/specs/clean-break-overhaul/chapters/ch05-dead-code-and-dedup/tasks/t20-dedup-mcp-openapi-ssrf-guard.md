---
type: Task
id: "ch05:t20"
chapter_id: ch05-dead-code-and-dedup
title: "Migrate agent/mcp/openapi.py SSRF guard onto agent/core/_validation.py"
description: "Replace duplicated _parse_literal_ip, _is_blocked_ip, and _CGNAT_NETWORK in src/py/vertebra/agent/mcp/openapi.py with the shared SSRF IP guard helpers in agent/core/_validation.py."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch05:t19"
read_set:
  - "src/py/vertebra/agent/core/_validation.py:1-120"
  - "src/py/vertebra/agent/mcp/openapi.py:240-270"
  - "src/py/vertebra/agent/mcp/openapi.py:480-550"
  - "src/py/tests/unit/agent/mcp/test_composition_and_openapi.py:1-80"
files:
  - src/py/vertebra/agent/mcp/openapi.py
tests:
  - src/py/tests/unit/agent/mcp/test_composition_and_openapi.py
estimated_loc: 45
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 8fb8738f
sources:
  - id: mcp-openapi
    resource: "repo:src/py/vertebra/agent/mcp/openapi.py::_is_blocked_ip"
    title: "Third duplicated SSRF IP guard in agent/mcp/openapi.py"
  - id: agent-validation
    resource: "repo:src/py/vertebra/agent/core/_validation.py::match_allowed_host"
    title: "Shared SSRF IP guard helpers"
tags:
  - security
  - ssrf
  - mcp
  - deduplication
---

# ch05:t20 — Migrate `agent/mcp/openapi.py` SSRF Guard onto `agent/core/_validation.py`

## Objective & Scope Boundary

Remove the third copy of `_CGNAT_NETWORK`, `_parse_literal_ip`, and `_is_blocked_ip` in `src/py/vertebra/agent/mcp/openapi.py` by delegating to `parse_literal_ip`, `is_disallowed_ip`, and `resolve_os_host_ips` from `vertebra.agent.core._validation`[^mcp-openapi][^agent-validation].

## Bounded Read Manifest

- `src/py/vertebra/agent/core/_validation.py:1-120` — `is_disallowed_ip`, `parse_literal_ip`, and `resolve_os_host_ips` added in `ch05:t19`.
- `src/py/vertebra/agent/mcp/openapi.py:240-270` and `480-550` — Outbound OpenAPI host validation and local `_parse_literal_ip`, `_is_blocked_ip`, `_resolve_host_ips`.
- `src/py/tests/unit/agent/mcp/test_composition_and_openapi.py:1-80` — OpenAPI SSRF and composition tests.

## Contracts & Edge Cases

- Delete `_CGNAT_NETWORK`, `_parse_literal_ip`, and `_is_blocked_ip` from `src/py/vertebra/agent/mcp/openapi.py`.
- Import `is_disallowed_ip`, `parse_literal_ip`, and `resolve_os_host_ips` from `vertebra.agent.core._validation`.
- Preserve `OpenAPISecurityError` error type and exact error messaging on DNS failures (`OSError`) and disallowed IP literals/resolutions.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| OpenAPI SSRF blocking & DNS errors | `src/py/tests/unit/agent/mcp/test_composition_and_openapi.py` | Decimal/hex IPv4, CGNAT, 6to4, Teredo, loopback, and private DNS resolutions raise `OpenAPISecurityError`. |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/mcp/openapi.py
uv run --no-sync mypy src/py/vertebra/agent/mcp/openapi.py
uv run --no-sync pytest src/py/tests/unit/agent/mcp/test_composition_and_openapi.py -q --tb=short
```

## Acceptance Criteria

- [ ] Zero duplicated SSRF IP guard logic remains anywhere in `src/py/vertebra/agent/mcp/`.
- [ ] `ruff`, `mypy`, and `test_composition_and_openapi.py` pass cleanly.
