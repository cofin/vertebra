---
type: Task
id: agent-runtime-and-protocols:ch06-mcp-extensions:t03
chapter_id: ch06-mcp-extensions
title: Extension registry and Apps capability
description: Extension registry and Apps capability with native verification.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set: [src/py/vertebra/agent/mcp/models.py, src/py/vertebra/agent/mcp/service.py]
files: [src/py/vertebra/agent/mcp/extensions.py, src/py/vertebra/agent/mcp/registry.py, src/py/vertebra/agent/mcp/__init__.py]
tests: [src/py/tests/unit/agent/test_mcp_extension_registration.py]
estimated_loc: 550
plan_revision: 2
plan_commit: f0075cc4
claimed_by: null
claimed_at: null
commit: 2a84cae9
last_verified_commit: 2a84cae9
last_verified_at: "2026-11-29T00:16:02.460906+00:00"
verification_evidence: "144 scoped core, Skills, extension and MRTR tests passed; Ruff and mypy"
sources:
  - id: published-mcp
    resource: https://modelcontextprotocol.io/specification/2026-07-28
    title: MCP 2026-07-28 specification
tags: [agent, mcp, tests]
---
# Extension registry and Apps capability

## Objective & Scope Boundary

Implement the task's native MCP surface with explicit protocol and feature admission. [^published-mcp]

## Bounded Read Manifest

Read the chapter's pinned source table and the existing source and tests in the worksheet. [^published-mcp]

## Contracts & Edge Cases

Own new `mcp/extensions.py`, `mcp/registry.py`, `mcp/__init__.py`, and new `test_mcp_extension_registration.py`. Define a frozen binding descriptor with external ID, exact revision/source, compatible protocol versions, advertised settings, method handlers, and explicit peer opt-in policy when required. Resolve capabilities and method availability per request rather than mutating shared registry configuration. Provide admission for complete adapters; legacy metadata-only registration cannot activate an experimental wire surface. Document application-owned client/identity and dynamic-handler seams. Use typed caller context; use explicit dependencies rather than a module-global registration. Prevent duplicate methods and reserved ID collisions. Implement stable Apps `io.modelcontextprotocol/ui` settings, resource MIME `text/html;profile=mcp-app`, `_meta.ui.resourceUri`, visibility, tool/text fallback, and app-only visibility enforced on direct calls when spec/policy requires. Retain existing resource/link validation, caller guard path, and independent WebMCP exposure. Explicit Apps from configured UI resources or configuration; configured settings and client capabilities control projection. Test known/unknown setting version, no opt-in, tool list and direct-call parity, and static registry registration while unconfigured.

## Test Matrix

Cover the task's real API, negotiated or disabled behavior, and negative cases specified above.

## Verification

```sh
.venv/bin/python -m pytest -q -p no:cacheprovider src/py/tests/unit/agent/test_mcp_extension_registration.py
```

## Acceptance Criteria

The bounded public contract passes the chapter gate. Advertised capabilities match implemented and enabled operations.

[^published-mcp]: [MCP 2026-07-28 specification](https://modelcontextprotocol.io/specification/2026-07-28).
