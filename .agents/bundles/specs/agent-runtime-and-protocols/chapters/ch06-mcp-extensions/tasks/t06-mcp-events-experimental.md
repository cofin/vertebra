---
type: Task
id: agent-runtime-and-protocols:ch06-mcp-extensions:t06
chapter_id: ch06-mcp-extensions
title: MCP Events and opt-in draft extensions
description: MCP Events and opt-in draft extensions with native verification.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: [agent-runtime-and-protocols:ch06-mcp-extensions:t03]
read_set: [src/py/vertebra/agent/mcp/models.py, src/py/vertebra/agent/mcp/service.py]
files: [src/py/vertebra/agent/mcp/extensions.py, src/py/vertebra/agent/mcp/service.py, src/py/vertebra/agent/mcp/events.py, src/py/vertebra/agent/mcp/experimental/__init__.py, src/py/vertebra/agent/mcp/experimental/interceptors.py, src/py/vertebra/agent/mcp/experimental/variants.py, src/py/vertebra/agent/mcp/experimental/tool_annotations.py, src/py/vertebra/agent/mcp/experimental/files.py, src/py/vertebra/agent/mcp/experimental/resource_operations.py]
tests: [src/py/tests/unit/agent/test_mcp_event_binding.py, src/py/tests/unit/agent/test_mcp_experimental_bindings.py]
estimated_loc: 550
plan_revision: 2
plan_commit: f0075cc4
claimed_by: null
claimed_at: null
commit: ec33483d
last_verified_commit: ec33483d
last_verified_at: "2026-11-29T02:03:35.969802+00:00"
verification_evidence: "216 MCP unit tests; 8 final extension worksheet tests; Ruff, mypy, Pyright"
sources:
  - id: published-mcp
    resource: https://modelcontextprotocol.io/specification/2026-07-28
    title: MCP 2026-07-28 specification
tags: [agent, mcp, tests]
---
# MCP Events and opt-in draft extensions

## Objective & Scope Boundary

Implement the task's native MCP surface with explicit protocol and feature admission. [^published-mcp]

## Bounded Read Manifest

Read the chapter's pinned source table and the existing source and tests in the worksheet. [^published-mcp]

## Contracts & Edge Cases

Own new `mcp/events.py`, `mcp/experimental/` and targeted `test_mcp_event_binding.py` plus `test_mcp_experimental_bindings.py`. These can be separate worksheets with disjoint files. Events deliberately advertises only supported modes per event type. Implement Beta `io.modelcontextprotocol/events`, `events/list` and `events/poll` minimum, with `name,inputSchema,payloadSchema,delivery`, stable occurrence `eventId,name,timestamp,data,cursor`, peer capability and both source- and caller-scoped resume, typed gap and truncation. Add push `events/stream` through shared native broker only when an injected source implements it; feed workflow events explicitly. Webhook contracts only activate if a supplied verified receiver/signer/delivery backend implements the pinned handshake and lifecycle. Poll, push, and webhook are individually optional upstream. Test poll-only discovery and source authorization, concurrency, duplicate-event IDs, incompatible cursor, expiry/revocation, and disconnect unsubscribe without a remote system.

Separate experimental binding files and keep each default-off behind explicit pinned settings, an actual enabled backend, and version/revision agreement. Interceptors use the pinned provider/reference protocol and an application-ordered authorized policy pipeline for observe/validate/transform. Implement the selected subset with envelope, priority and change validation, and test denial and one dispatch execution. Variants use the pinned Go reference, server-selected deterministic tool/resource projection and the source's explicit selection mechanism, with unknown selection failure and no accidental scope widening. Tool Annotations have two draft IDs `io.modelcontextprotocol/trust-annotations` and `io.modelcontextprotocol/action-metadata`; implement evidence references/classification and annotation projection as shaped by their files. Preserve core ToolAnnotations semantics and treat peer-declared annotations as metadata. No replacement of runtime approvals. Files uses pinned `io.modelcontextprotocol/files`, `x-mcp-file`, file references, `upload_required` and verification before call. Provide an injected upload/download store, bounded blobs, signed scoped grants and verified byte length/digest. Use local in-memory backend fixtures. Filesystems provisional `io.modelcontextprotocol/resource-operations` covers `resources/stat/create/update/delete` with create-if-absent and compare-and-set revisions. Provide a scoped registered resource adapter, reject path escaping and stale writes and retain prohibited write capability by default. The Filesystems proposal defers search/range/glob; they need no claim. Gate operations by caller, app policy, compatibility, and backend. Where an upstream repo is a proposal, record implemented subset in capability and docs with exact source fixture; do not claim released conformance or invent an extension ID. Do not install every draft SDK as a runtime dependency.

## Test Matrix

Cover the task's real API, negotiated or disabled behavior, and negative cases specified above.

## Verification

```sh
.venv/bin/python -m pytest -q -p no:cacheprovider src/py/tests/unit/agent/test_mcp_event_binding.py src/py/tests/unit/agent/test_mcp_experimental_bindings.py
```

## Acceptance Criteria

The bounded public contract passes the chapter gate. Advertised capabilities match implemented and enabled operations.

[^published-mcp]: [MCP 2026-07-28 specification](https://modelcontextprotocol.io/specification/2026-07-28).
