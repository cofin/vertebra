---
type: Task
id: "ch02:t17"
chapter_id: ch02-serializers-bridge-caches
title: "Replace ACP client, service, and proxy encode-decode roundtrips with to_json_builtins"
description: "Eliminate decode_json(encode_json_bytes(...)) roundtrips in agent/acp/client.py, service.py, and proxy.py using centralized to_json_builtins."
worksheet_format: compact
status: stable
state: completed
priority: medium
verification_strategy: characterization
depends_on:
  - "ch02:t04"
read_set:
  - "src/py/vertebra/agent/acp/client.py:775-783"
  - "src/py/vertebra/agent/acp/service.py:1300-1315"
  - "src/py/vertebra/agent/acp/proxy.py:270-282"
files:
  - src/py/vertebra/agent/acp/client.py
  - src/py/vertebra/agent/acp/service.py
  - src/py/vertebra/agent/acp/proxy.py
tests:
  - src/py/tests/unit/agent/acp/test_client_and_proxy.py
  - src/py/tests/unit/agent/acp/test_service.py
estimated_loc: 65
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 8a0d5302
sources:
  - id: acp-client
    resource: "repo:src/py/vertebra/agent/acp/client.py::_to_wire_dict"
    title: "ACP client wire dictionary helper"
  - id: acp-service
    resource: "repo:src/py/vertebra/agent/acp/service.py::_to_wire_dict"
    title: "ACP service wire dictionary helper"
  - id: acp-proxy
    resource: "repo:src/py/vertebra/agent/acp/proxy.py::ACPProxyMount"
    title: "ACP proxy MCP server injection"
tags:
  - acp
  - serializers
  - msgspec
completed_at: 2026-12-12T20:53:46Z
blocked_reason: null
---

## Objective & Scope Boundary

Replace all four `decode_json(encode_json_bytes(...))` roundtrips across `src/py/vertebra/agent/acp/client.py`, `service.py`, and `proxy.py` with centralized `to_json_builtins` (`#343`)[^acp-client][^acp-service][^acp-proxy].

Out of scope: `agent/acp/models.py` and `agent/acp/sessions.py` `gc=False` audit (`ch02:t25`).

## Bounded Read Manifest

- `src/py/vertebra/agent/acp/client.py:775-783` — `_to_wire_dict`.
- `src/py/vertebra/agent/acp/service.py:1300-1315` — `_to_wire_dict` and `_send_session_update`.
- `src/py/vertebra/agent/acp/proxy.py:270-282` — `_resolve_injected_mcp_servers`.

## Contracts & Edge Cases

1. **`src/py/vertebra/agent/acp/client.py`**[^acp-client]:
   - Replace `_to_wire_dict(value)` at line 783 with `return cast("dict[str, Any]", to_json_builtins(value))`. Remove unused `decode_json` / `encode_json_bytes` imports if no longer referenced in the module.
2. **`src/py/vertebra/agent/acp/service.py`**[^acp-service]:
   - Replace `_to_wire_dict(value)` at line 1304 with `return cast("dict[str, Any]", to_json_builtins(value))`.
3. **`src/py/vertebra/agent/acp/proxy.py`**[^acp-proxy]:
   - Replace `cast("dict[str, Any]", decode_json(encode_json_bytes(entry)))` (line 274) and `cast("dict[str, Any]", decode_json(encode_json_bytes(item)))` (line 279) with `cast("dict[str, Any]", to_json_builtins(entry))` and `cast("dict[str, Any]", to_json_builtins(item))`.
   - Ensure camelCase rename, `omit_defaults=True`, `datetime`, `UUID`, and `Enum` outputs remain byte-for-byte identical to the previous JSON roundtrip.

## Test Matrix

- `test_client_and_proxy.py` and `test_service.py`: existing ACP client, proxy injection, and service session-update suites pass unchanged, plus add a direct check confirming `_resolve_injected_mcp_servers` and `_to_wire_dict` omit default fields and preserve camelCase keys without calling `encode_json_bytes`/`decode_json`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/acp/client.py src/py/vertebra/agent/acp/service.py src/py/vertebra/agent/acp/proxy.py
uv run --no-sync ruff format --check src/py/vertebra/agent/acp/client.py src/py/vertebra/agent/acp/service.py src/py/vertebra/agent/acp/proxy.py
uv run --no-sync mypy src/py/vertebra/agent/acp/client.py src/py/vertebra/agent/acp/service.py src/py/vertebra/agent/acp/proxy.py
uv run --no-sync pytest src/py/tests/unit/agent/acp/test_client_and_proxy.py src/py/tests/unit/agent/acp/test_service.py -q --tb=short
```

## Acceptance Criteria

- Zero `decode_json(encode_json_bytes(...))` roundtrips remain in `agent/acp/{client,service,proxy}.py`.
- All ruff, mypy, and pytest checks exit `0`.
