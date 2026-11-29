---
type: Task
id: agent-runtime-and-protocols:ch06-mcp-extensions:t01
chapter_id: ch06-mcp-extensions
title: Native MCP core and HTTP wire negotiation
description: Native MCP core and HTTP wire negotiation with native verification.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set: [src/py/vertebra/agent/mcp/models.py, src/py/vertebra/agent/mcp/service.py]
files: [src/py/vertebra/agent/mcp/service.py, src/py/vertebra/agent/mcp/models.py, src/py/vertebra/agent/mcp/protocol.py]
tests: [src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py, src/py/tests/unit/agent/test_mcp_core_and_plugin.py]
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
# Native MCP core and HTTP wire negotiation

## Objective & Scope Boundary

Implement the task's native MCP surface with explicit protocol and feature admission. [^published-mcp]

## Bounded Read Manifest

Read the chapter's pinned source table and the existing source and tests in the worksheet. [^published-mcp]

## Contracts & Edge Cases

Own `mcp/service.py`, `mcp/models.py`, new `mcp/protocol.py`, and the existing `test_mcp_protocol_sessions_and_sse.py` and `test_mcp_core_and_plugin.py` suites. Require the proper modern `params._meta` version/identity/capability contract and top-level `resultType:"complete"`; extension/MRTR disjoint result kinds survive. Place method-independent `ttlMs/cacheScope` and discover `supportedVersions` on the result; emit applicable reserved server metadata under `_meta` and preserve extension metadata. Separate modern and legacy encoding once at the dispatch boundary. Choose generic legacy initialize through actual negotiated version and existing issued session, preserve pre-2026 session behavior, prevent modern calls creating/reusing sessions, return 405 for modern GET/DELETE. Retain installed legacy versions in discovery's supported-set policy and incompatible-version errors. Both modern HTTP media types must appear in Accept per spec, and accepted notifications return 202 without body.

Own shared header table and strict parsing in `protocol.py`; standalone client re-export scope is t08. Validate missing, malformed, and body-mismatched version/method/name/declared Mcp-Param using HTTP 400 with -32020. Emit -32022 with supported/requested on unsupported versions. Honor namespaced tool input schema annotations and exact sentinel encoding, reject CR/LF/invalid encoded values, normalize header-name case only, cover duplicates/conflicting selections and presence vs. null. Parse once per POST. Keep SSE and request context isolation and request cancellation semantics. Avoid event-loop-dependent AnyIO operations during native eager coroutine prefix at the mount boundary owned by t07.

Publish the protocol helper interfaces for clients and skill bindings early. Own the only service integration points for t02–t06. Expose `MCPCore.register_binding(binding)` taking the typed t03 registration definition. Run a configured pre-dispatch policy, extension methods and request-local options through the same authorization/telemetry pipeline. Let task promotion and MRTR structured results return from the tool handler path before normal tool-output formatting. Keep tool guards and confirmation one-pass and enforce protocol era before invocation. Bind discovery and direct paths to the same extension settings; wire enabled built-ins through explicit config and injected backends. Make the core gate tests include registered/disabled/unknown bindings and ensure method claims are unique. Specialized implementation belongs to the following owners, which need no edits to `service.py`.

Verify existing session matrices and new modern wire fixtures under `test_mcp_protocol_sessions_and_sse.py`. Test supported/error headers, media negotiation/no-session semantics, ordinary/notification outcomes, request/caller isolation, official discovery fixtures and response cache scope across two principals.

## Test Matrix

Cover the task's real API, negotiated or disabled behavior, and negative cases specified above.

## Verification

```sh
.venv/bin/python -m pytest -q -p no:cacheprovider src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py src/py/tests/unit/agent/test_mcp_core_and_plugin.py
```

## Acceptance Criteria

The bounded public contract passes the chapter gate. Advertised capabilities match implemented and enabled operations.

[^published-mcp]: [MCP 2026-07-28 specification](https://modelcontextprotocol.io/specification/2026-07-28).
