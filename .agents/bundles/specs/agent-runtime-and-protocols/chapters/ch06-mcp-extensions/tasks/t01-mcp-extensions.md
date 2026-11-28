---
type: Task
id: agent-runtime-and-protocols:ch06-mcp-extensions:t01
chapter_id: ch06-mcp-extensions
title: Implement MCP 2026-07-28 and extensions
description: Implement MCP 2026-07-28 and extensions with public-interface regression coverage.
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set: [src/py/vertebra/agent/mcp/service.py, src/py/tests/unit/agent/test_mcp_core_and_plugin.py]
files: [src/py/vertebra/agent/mcp/service.py]
tests: [src/py/tests/unit/agent/test_mcp_core_and_plugin.py]
estimated_loc: 230
plan_revision: 1
plan_commit: 627c6942
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: implementation
    resource: src/py/vertebra/agent/mcp/service.py
    title: Existing implementation
tags: [agent, tests]
---
# Implement MCP 2026-07-28 and extensions

## Objective & Scope Boundary

Implement modern envelopes, required routing headers, stateless negotiation, MRTR and the explicit legacy session path across server and Python and TypeScript clients. Implement Apps, both stable auth extensions, pinned Tasks, Skills, Server Cards and Events, and gated experimental Interceptors, Variants, Tool Annotations, File Uploads and Filesystems. Verify each advertised feature against official fixtures.

## Bounded Read Manifest

Read the implementation and tests listed in frontmatter and the chapter specification. [^implementation]

## Contracts & Edge Cases

Preserve the existing public entry points and stored data compatibility. Use the typed interfaces described by the chapter and retain optional dependencies.

## Test Matrix

Exercise the chapter's positive and failure-path contracts through the listed public-interface tests. Verify buffered, streamed, cancellation, retry or resume behavior where the chapter exposes those modes.

## Verification

```sh
PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider src/py/tests/unit/agent/test_mcp_core_and_plugin.py
.venv/bin/ruff check src/py/vertebra/agent/mcp/service.py src/py/tests/unit/agent/test_mcp_core_and_plugin.py
```

## Acceptance Criteria

Regression fixtures exercise the behavior described in the objective. The targeted gate passes and the chapter documents its supported behavior.

[^implementation]: `src/py/vertebra/agent/mcp/service.py` — existing implementation.
