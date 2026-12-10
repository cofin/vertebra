---
type: Task
id: "ch02-ts-client-http-and-docs:t02"
chapter_id: ch02-ts-client-http-and-docs
title: "Add ACP Streamable HTTP profile, CLI docs, and OKF knowledge chapters"
description: "Support optional ACPConfig.enable_http_transport on ACPMount for HTTP+SSE sessions and update docs and OKF knowledge chapters for ACP and unified CLI entry points."
worksheet_format: full
status: stable
state: pending
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - ch02-ts-client-http-and-docs:t01
read_set:
  - "src/py/vertebra/agent/acp/routes.py:1-180"
  - "src/py/vertebra/agent/acp/models.py:295-330"
  - ".agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md:1-120"
  - ".agents/bundles/knowledge/domains/framework/cli.md:1-120"
files:
  - src/py/vertebra/agent/acp/routes.py
  - .agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md
  - .agents/bundles/knowledge/domains/framework/cli.md
  - docs/reference/cli.md
tests:
  - src/py/tests/unit/agent/acp/test_mount_ws.py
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
  - id: src-acp-routes
    resource: src/py/vertebra/agent/acp/routes.py
    title: "ACPMount ASGI handler"
tags:
  - acp
  - docs
  - okf
---

# Task t02: Add ACP Streamable HTTP profile, CLI docs, and OKF knowledge chapters

## Objective & Scope Boundary

Add optional Streamable HTTP (`POST` JSON-RPC + `GET` SSE) when `ACPConfig.enable_http_transport=True` (keeping `426 Upgrade Required` default) and refresh CLI docs and OKF knowledge chapters.

## Bounded Read Manifest

- `src/py/vertebra/agent/acp/routes.py:1-180`: `ACPMount._handle_http` and security checks.
- `src/py/vertebra/agent/acp/models.py:295-330`: `ACPConfig.enable_http_transport`.
- `.agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md:1-120`: Agent protocol knowledge chapter.
- `.agents/bundles/knowledge/domains/framework/cli.md:1-120`: CLI knowledge chapter.

## Symbol & Signature Contracts

- Extend `ACPMount._handle_http` to serve JSON-RPC `POST` and SSE `GET` when `self.service.config.enable_http_transport` is true, enforcing `allowed_hosts`, `allowed_origins`, and `require_authentication`.

## Edge Cases & Error Semantics

- Default `enable_http_transport=False` continues returning HTTP `426 Upgrade Required` with `Upgrade: websocket`.
- Reject disallowed `Host`/`Origin` with `403` and unauthenticated callers with `401` when `require_authentication=True`.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/agent/acp/test_mount_ws.py` with tests covering both `enable_http_transport=False` (`426`) and `enable_http_transport=True` (`POST` + `GET` SSE + security checks).

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/acp/test_mount_ws.py -q --tb=short
uv run --no-sync python -m tools.docs.generate_cli_docs --check
make docs
```

## Acceptance Criteria

- [ ] Optional Streamable HTTP profile passes unit tests and preserves default `426` behavior.
- [ ] CLI docs and OKF knowledge chapters are synchronized and `make docs` passes.

## Notes & Discoveries

- Keep HTTP transport strictly opt-in until the ACP Streamable HTTP RFD reaches final ratification.
