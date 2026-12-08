---
type: Task
id: "ch07-agent:t10"
chapter_id: ch07-agent
title: "Turn the stdio bridge relay into a class"
description: "Replace the 322-line nested-closure _relay_stdio_session with a private relay class, fold its single-use helpers onto it, and narrow its JSON decode handlers."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch07-agent:t01"
read_set:
  - "src/py/vertebra/agent/mcp/bridge.py::_relay_stdio_session"
  - "src/py/vertebra/agent/mcp/bridge.py::_run_bridge_async"
  - "src/py/vertebra/agent/mcp/bridge.py::_extract_protocol_version"
  - "src/py/vertebra/agent/mcp/bridge.py::_consume_sse_stream"
  - "src/py/vertebra/agent/mcp/bridge.py::_iter_lines"
  - "src/py/vertebra/agent/mcp/bridge.py::_BridgeStreamReader"
files:
  - "src/py/vertebra/agent/mcp/bridge.py"
tests:
  - "src/py/tests/unit/cli/test_mcp_cli.py"
  - "src/py/tests/unit/agent/test_mcp_client_wire.py"
estimated_loc: 320
plan_revision: 2
plan_commit: a75234db
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T00:25:00Z"
last_verified_commit: f112e766
last_reviewed_commit: null
verification_evidence: "ruff/mypy/pyright + 60 stdio bridge tests"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T00:25:00Z"
commit: 5eef83ae
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification contract, and Owner Approval Register"
  - id: scout-agent
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-agent.md
    title: "Scout audit: Agent and Embeddings"
tags:
  - agent
  - mcp
  - readability
---

# Turn the stdio bridge relay into a class

## Objective & Scope Boundary

`mcp/bridge.py::_relay_stdio_session` is 322 lines of nested closures, and seven module helpers serve only it (scout section 3 and findings 20 and 22)[^scout-agent]. Restructure it inside the same module. Renaming the module belongs to `t23`. Class: `equivalent`, except decode narrowing, which is `behavior_change`, internal[^root-spec].

## Bounded Read Manifest

- `_relay_stdio_session`, `_run_bridge_async`, `_BridgeStreamReader`
- Module helpers `_streams_sse`, `_header_ci`, `_normalize_transport_response`, `_extract_protocol_version`, `_build_jsonrpc_error_frame`, `_consume_sse_stream`, `_iter_lines`
- `src/py/tests/unit/cli/test_mcp_cli.py` imports and its `monkeypatch.setattr("vertebra.agent.mcp.bridge.decode_json", ...)`

## Contracts & Edge Cases

- Add private `class _StdioRelay` holding the shared session state (transport, token source, protocol version, session id, output lock) as attributes. Each closure becomes a method of at most 80 lines.
- `_relay_stdio_session` becomes `await _StdioRelay(...).run()` or is deleted with `_run_bridge_async` calling the class.
- Move helpers used only by the relay onto it as private methods or static methods. Helpers that `PooledBridgeTransport` or tests also use stay at module level.
- Narrow `except Exception` around `decode_json` in `_extract_protocol_version` and in the relay's frame decode to `msgspec.DecodeError`. Keep `IndexError` coverage only if the code can index an empty list; the current `events[-1] if events else ...` cannot.
- `decode_json` stays imported at module level so the CLI test's `monkeypatch.setattr` target still exists.
- Public names in `__all__` keep their signatures.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| JSON response | Server returns JSON | Frame relayed to stdout. |
| SSE response | Server returns `text/event-stream` | Each event relayed in order. |
| Malformed body | Server returns non-JSON | Protocol version unset; relay continues. |
| Token refresh | 401 then success | Token invalidated and retried once. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/cli/test_mcp_cli.py src/py/tests/unit/agent/test_mcp_client_wire.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent/mcp/bridge.py
uv run --no-sync mypy src/py/vertebra/agent/mcp/bridge.py
```

## Acceptance Criteria

- No function or method in `mcp/bridge.py` exceeds 80 lines.
- `git grep -n "except Exception" src/py/vertebra/agent/mcp/bridge.py` returns nothing.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification contract, and Owner Approval Register.
[^scout-agent]: `.agents/bundles/specs/release-debt-cleanup/research/scout-agent.md` — Scout audit: Agent and Embeddings.
