---
type: Task
id: agent-runtime-and-protocols:ch06-mcp-extensions:t09
chapter_id: ch06-mcp-extensions
title: Verify MCP protocol and extension interoperability
description: Verify MCP protocol and extension interoperability with native verification.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: [agent-runtime-and-protocols:ch06-mcp-extensions:t04, agent-runtime-and-protocols:ch06-mcp-extensions:t05, agent-runtime-and-protocols:ch06-mcp-extensions:t06, agent-runtime-and-protocols:ch06-mcp-extensions:t07, agent-runtime-and-protocols:ch06-mcp-extensions:t08, agent-runtime-and-protocols:ch06-mcp-extensions:t10]
read_set: [src/py/vertebra/agent/mcp/models.py, src/py/vertebra/agent/mcp/service.py]
files: [src/py/tests/integration/agent/mcp_conformance_app.py, docs/usage/agent-protocols.md, docs/reference/agent.md, .agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md]
tests: []
estimated_loc: 550
plan_revision: 2
plan_commit: f0075cc4
claimed_by: null
claimed_at: null
commit: c4206e2e
sources:
  - id: published-mcp
    resource: https://modelcontextprotocol.io/specification/2026-07-28
    title: MCP 2026-07-28 specification
tags: [agent, mcp, tests]
last_verified_commit: c4206e2e
last_verified_at: "2026-11-29T02:53:38.051053+00:00"
verification_evidence: "MCP native TCP runner 0.2.0-alpha.12: 118 required successes, no failures, two signed-state warnings. Python and TypeScript client peer: eight scenarios with explicit rediscovery. Modern ASGI/WSGI fixtures pass."
---
# Verify MCP protocol and extension interoperability

## Objective & Scope Boundary

Implement the task's native MCP surface with explicit protocol and feature admission. [^published-mcp]

## Bounded Read Manifest

Read the chapter's pinned source table and the existing source and tests in the worksheet. [^published-mcp]

## Contracts & Edge Cases

Own integration fixtures under `src/py/tests/integration/agent/`, own bounded docs/OKF changes per chapter scope. Preserve their guard, storage, and adapter behavior checks. Prepare a real native MCP listening fixture using the existing App entrypoint and official SDK peer. Use an opt-in sandbox/loopback lane, temporary ports and isolated npm/Python programs. Official TCP verification command:

```sh
npx --yes @modelcontextprotocol/conformance@0.2.0-alpha.12 server --url "$VERTEBRA_MCP_TEST_URL" --requirements 2026-07-28
```

Use the pinned runner `list --requirements 2026-07-28` to assign the fixture's advertised capabilities and expected scenario data. Run SDK peer with `mcp==2.0.0` in a disposable venv, and official runner client fixture against Python and TypeScript adapters for discovery, tools, MRTR, and version negotiation. Match extension wire against exact upstream schema/examples where the harness has no corresponding feature. Record runnable command, revision and actual outcomes separately for legacy/core/extensions. Keep named failure scenarios and ownership whenever an official harness demands unrelated fixture data. No blanket skip baseline.

Fast gate uses the committed targeted MCP tests, Ruff and one TypeScript agent Vitest file with existing toolchain. At chapter gate run the four preexisting MCP Python suites plus new task files. Reserve the full test/review matrix and live-provider runs for finish.

## Test Matrix

Cover the task's real API, negotiated or disabled behavior, and negative cases specified above.

## Verification

```sh
.venv/bin/python -m pytest -q -p no:cacheprovider src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py src/py/tests/unit/agent/test_mcp_enterprise_tools.py
```

## Acceptance Criteria

The bounded public contract passes the chapter gate. Advertised capabilities match implemented and enabled operations.

[^published-mcp]: [MCP 2026-07-28 specification](https://modelcontextprotocol.io/specification/2026-07-28).
