---
type: Task
id: "ch01-cli-and-acp-python:t01"
chapter_id: ch01-cli-and-acp-python
title: "Implement ACP server, WebSocket mount, client, proxy, bridges, and runtime approval hooks"
description: "Ship AgentRuntime extra_tools and approval_handler hooks, AgentServices, ACPConnection, ACPService, ACPMount, ACPClient, ACPProxyMount, stdio server/bridge, and protocol bridges."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/agent/runtime.py:295-470"
  - "src/py/vertebra/agent/plugin.py:1-360"
files:
  - pyproject.toml
  - src/py/vertebra/agent/services.py
  - src/py/vertebra/agent/stdio.py
  - src/py/vertebra/agent/runtime.py
  - src/py/vertebra/agent/telemetry.py
  - src/py/vertebra/agent/plugin.py
  - src/py/vertebra/agent/acp/__init__.py
  - src/py/vertebra/agent/acp/models.py
  - src/py/vertebra/agent/acp/connection.py
  - src/py/vertebra/agent/acp/sessions.py
  - src/py/vertebra/agent/acp/service.py
  - src/py/vertebra/agent/acp/stdio.py
  - src/py/vertebra/agent/acp/routes.py
  - src/py/vertebra/agent/acp/client.py
  - src/py/vertebra/agent/acp/proxy.py
  - src/py/vertebra/agent/acp/stdio_bridge.py
  - src/py/vertebra/agent/bridges/acp.py
tests:
  - src/py/tests/unit/agent/test_runtime.py
  - src/py/tests/unit/agent/acp/test_connection.py
  - src/py/tests/unit/agent/acp/test_service.py
  - src/py/tests/unit/agent/acp/test_mount_ws.py
  - src/py/tests/unit/agent/acp/test_client_and_proxy.py
estimated_loc: 300
plan_revision: 1
plan_commit: 1b548c13
state_revision: 1
claimed_by: null
claimed_at: null
commit: 1b548c13
completed_at: "2026-12-10T01:06:00Z"
blocked_reason: null
sources:
  - id: src-acp-service
    resource: src/py/vertebra/agent/acp/service.py
    title: "ACPService implementation"
tags:
  - acp
  - agent
---

# Task: Implement ACP server, WebSocket mount, client, proxy, bridges, and runtime approval hooks

Completed in commit `1b548c13`. Verified with `pytest src/py/tests/unit/agent/`, `ruff`, `mypy`, `pyright`, `check_extras.py`, `check_package_metadata.py`, and `scan_public_docstrings`.
