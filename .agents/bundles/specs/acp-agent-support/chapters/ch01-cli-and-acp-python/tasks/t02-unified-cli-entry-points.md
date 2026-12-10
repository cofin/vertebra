---
type: Task
id: "ch01-cli-and-acp-python:t02"
chapter_id: ch01-cli-and-acp-python
title: "Unify vtb run entry points, app options, and cli/ai command package"
description: "Consolidate vtb run --worker-only, --oneshot-job --payload, and --stdio; remove legacy worker/queue/mcp-serve commands; extract @app_options and @server_options; split cli/ai package with vtb ai bridge and vtb ai acp connect."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - ch01-cli-and-acp-python:t01
read_set:
  - "src/py/vertebra/cli/run.py:1-200"
  - "src/py/vertebra/cli/plugin_registry.py:420-470"
files:
  - src/py/vertebra/cli/__init__.py
  - src/py/vertebra/cli/_launch.py
  - src/py/vertebra/cli/dev.py
  - src/py/vertebra/cli/inspect_cmd.py
  - src/py/vertebra/cli/plugin_registry.py
  - src/py/vertebra/cli/queues.py
  - src/py/vertebra/cli/run.py
  - src/py/vertebra/cli/security.py
  - src/py/vertebra/cli/workers.py
  - src/py/vertebra/cli/ai/__init__.py
  - src/py/vertebra/cli/ai/a2a.py
  - src/py/vertebra/cli/ai/acp.py
  - src/py/vertebra/cli/ai/bridge.py
  - src/py/vertebra/cli/ai/mcp.py
  - src/py/vertebra/cli/ai/models.py
tests:
  - src/py/tests/unit/agent/acp/test_stdio.py
  - src/py/tests/unit/cli/test_ai_cli.py
  - src/py/tests/unit/cli/test_mcp_cli.py
  - src/py/tests/unit/cli/test_queues_cli.py
  - src/py/tests/unit/cli/test_run_with_workers.py
estimated_loc: 300
plan_revision: 1
plan_commit: d9d180cf
state_revision: 1
claimed_by: null
claimed_at: null
commit: d9d180cf
completed_at: "2026-12-10T01:07:00Z"
blocked_reason: null
sources:
  - id: src-cli-run
    resource: src/py/vertebra/cli/run.py
    title: "Unified vtb run command"
tags:
  - cli
  - acp
---

# Task: Unify vtb run entry points, app options, and cli/ai command package

Completed in commit `d9d180cf`. Verified with `pytest src/py/tests/unit/cli/ src/py/tests/unit/agent/acp/test_stdio.py`, `ruff`, `mypy`, and `pyright`.
