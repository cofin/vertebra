---
type: Task
id: agent-runtime-and-protocols:ch06-mcp-extensions:t05
chapter_id: ch06-mcp-extensions
title: MCP Skills beta wire projection
description: MCP Skills beta wire projection with native verification.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set: [src/py/vertebra/agent/mcp/models.py, src/py/vertebra/agent/mcp/service.py]
files: [pyproject.toml, uv.lock, src/py/vertebra/agent/mcp/skills.py, src/py/vertebra/agent/mcp/skills_binding.py]
tests: [src/py/tests/unit/agent/test_mcp_skills_wire.py]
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
# MCP Skills beta wire projection

## Objective & Scope Boundary

Implement the task's native MCP surface with explicit protocol and feature admission. [^published-mcp]

## Bounded Read Manifest

Read the chapter's pinned source table and the existing source and tests in the worksheet. [^published-mcp]

## Contracts & Edge Cases

Own `mcp/skills.py`, new `mcp/skills_binding.py`, and `test_mcp_skills_wire.py`. Use the existing filesystem/registered SkillCatalog and restrictions. Mount `skills/list`, `skills/get` and `resources/directory/read` from the pinned beta contract. Standard identity is the complete SKILL.md URI; preserve verbatim YAML frontmatter, list pagination, top-level cache policy, URI-scoped manifests with SHA-256 over raw fetched bytes and exact `size`, and `resources:"dynamic"` only when explicitly provided by a dynamic source. The existing literal body and relative `files` map remain internal or legacy. Read supporting files with `resources/read`; parse namespaced metadata and canonical paths, and verify access for all list/get/read/notifications. Include SKILL.md in manifest, nested skill rules, padded/binary/UTF-8 fixtures, directory pagination, symlink/root containment and changed-content digest failure. Keep tool model action registry skill provenance separate from fetched data and require established workflow authorization for execution. Reuse upstream beta samples.

## Test Matrix

Cover the task's real API, negotiated or disabled behavior, and negative cases specified above.

## Verification

```sh
.venv/bin/python -m pytest -q -p no:cacheprovider src/py/tests/unit/agent/test_mcp_skills_wire.py
```

## Acceptance Criteria

The bounded public contract passes the chapter gate. Advertised capabilities match implemented and enabled operations.

[^published-mcp]: [MCP 2026-07-28 specification](https://modelcontextprotocol.io/specification/2026-07-28).
