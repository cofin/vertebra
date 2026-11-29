---
type: Task
id: agent-runtime-and-protocols:ch06-mcp-extensions:t10
chapter_id: ch06-mcp-extensions
title: Migrate MCP compatibility fixtures
description: Align existing adapter, legacy, and modern MCP fixtures to their selected wire dialect.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: [agent-runtime-and-protocols:ch06-mcp-extensions:t04, agent-runtime-and-protocols:ch06-mcp-extensions:t05, agent-runtime-and-protocols:ch06-mcp-extensions:t07, agent-runtime-and-protocols:ch06-mcp-extensions:t08]
read_set: [src/py/vertebra/agent/mcp/models.py, src/py/vertebra/agent/mcp/service.py]
files: [src/py/vertebra/agent/mcp/client.py, src/ts/vertebra-client/src/agent/index.ts]
tests: [src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py, src/py/tests/unit/agent/test_mcp_enterprise_tools.py, src/py/tests/unit/agent/test_mcp_client_wire.py]
estimated_loc: 550
plan_revision: 2
plan_commit: f0075cc4
claimed_by: null
claimed_at: null
commit: 44207739
last_verified_commit: 44207739
last_verified_at: "2026-11-29T01:55:34.739191+00:00"
verification_evidence: "46 MCP Skills, Apps, and client compatibility tests; Ruff"
sources:
  - id: published-mcp
    resource: https://modelcontextprotocol.io/specification/2026-07-28
    title: MCP 2026-07-28 specification
tags: [agent, mcp, tests]
---
# Migrate MCP compatibility fixtures

## Objective & Scope Boundary

Run existing adapter, Skills, Apps, Tasks, and subscriptions regressions through their explicitly selected wire contracts. Preserve legacy use cases and require dated metadata for 2026-07-28 callers. [^published-mcp] Disable automatic HTTP redirects on authenticated MCP requests.

## Bounded Read Manifest

Read the existing wire suites and the client HTTP transports in the worksheet.

## Contracts & Edge Cases

Modern requests carry both content types, required request metadata, routing fields, and explicit extension settings. Legacy tests use their selected sessions. Reject redirects without dialing a different resource.

## Test Matrix

Verify legacy session, native/adapter discovery, Skill manifest validation, Apps projection, Tasks promotion and denial, and response parsing. Test injected HTTPX clients with redirects enabled and confirm managed credentials do not follow the redirect.

## Verification

Run the affected MCP pytest files and Ruff within the chapter gate.

## Acceptance Criteria

All affected fixtures pass against the supported protocol eras and credentials stay at the requested authority.

[^published-mcp]: [MCP 2026-07-28 specification](https://modelcontextprotocol.io/specification/2026-07-28).
