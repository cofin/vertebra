---
type: Task
id: "ch02-composition-client-and-oauth-proxy:t04"
chapter_id: ch02-composition-client-and-oauth-proxy
title: "Add vtb ai mcp validate, inspect, call, and install CLI workflows"
description: "Add MCP readiness validator (OAuth RFC 9728, schema 2020-12, tool bounds, annotations, UI links) and CLI subcommands vtb ai mcp validate, inspect, call, and install under src/py/vertebra/cli/ai/mcp.py."
worksheet_format: full
status: stable
state: pending
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - ch02-composition-client-and-oauth-proxy:t02
  - ch02-composition-client-and-oauth-proxy:t03
read_set:
  - "src/py/vertebra/cli/ai/mcp.py:1-160"
  - "src/py/vertebra/agent/core/schema.py:1040-1120"
files:
  - src/py/vertebra/agent/mcp/validator.py
  - src/py/vertebra/cli/ai/mcp.py
tests:
  - src/py/tests/unit/cli/test_mcp_cli.py
estimated_loc: 220
plan_revision: 1
plan_commit: d9d180cf
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
completed_at: null
blocked_reason: null
sources:
  - id: src-cli-ai
    resource: src/py/vertebra/cli/ai/__init__.py
    title: "vtb ai CLI"
tags:
  - mcp
  - cli
---

# Task t04: Add vtb ai mcp validate, inspect, call, and install CLI workflows

## Objective & Scope Boundary

Add an MCP deployment readiness validator and local/remote debugging and host-registration CLI commands under `vtb ai mcp`.

## Bounded Read Manifest

- `src/py/vertebra/cli/ai/mcp.py:1-160`: Existing `vtb ai mcp` subcommands.
- `src/py/vertebra/agent/core/schema.py:1040-1120`: Existing `validate_tool_descriptions` helper.

## Symbol & Signature Contracts

- Add `validate_mcp_readiness(service, *, bindings=None)` returning structured `msgspec.Struct` findings in `src/py/vertebra/agent/mcp/validator.py`.
- Add `vtb ai mcp validate`, `vtb ai mcp inspect`, `vtb ai mcp call`, and `vtb ai mcp install` commands in `src/py/vertebra/cli/ai/mcp.py`.

## Edge Cases & Error Semantics

- Exit non-zero on validation errors or invalid `--args` JSON payloads.
- Support `--dry-run` on `vtb ai mcp install` so users can inspect config changes before writing host config files.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/cli/test_mcp_cli.py` covering `validate` pass/fail, local in-memory `inspect` and `call`, and `--dry-run` `install` for `claude`, `cursor`, `gemini`, and `vscode`.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/cli/test_mcp_cli.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent/mcp/validator.py src/py/vertebra/cli/ai/mcp.py
```

## Acceptance Criteria

- [ ] `vtb ai mcp validate`, `inspect`, `call`, and `install` pass unit tests and follow `@app_options` conventions.

## Notes & Discoveries

- Reuses `MCPClient(core)` for local `inspect`/`call` and `MCPClient(url)` for remote servers.
