---
type: Task
id: python-optimization-cleanup:ch01:t02
chapter_id: ch01-implementation
title: "Complete Table of File Moves, Renames, Additions, and Removals"
description: "Complete Table of File Moves, Renames, Additions, and Removals"
status: draft
worksheet_format: compact
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - extensions/sqlspec/driver/_helpers.py
  - extensions/sqlspec/driver/helpers.py
  - extensions/sqlalchemy/dialects/_base.py
  - extensions/sqlalchemy/dialects/base.py
  - utils/_weak_cache.py
  - utils/weak_cache.py
  - embeddings/_pushdown.py
  - embeddings/pushdown.py
  - db/driver/vector_pushdown.py
  - agent/mcp/transports/_mixin.py
  - agent/mcp/transports/mixin.py
  - agent/mcp/client/http.py
  - cache/_types.py
  - cache/_memory.py
  - db/adapters/sqlite/core.py
  - db/adapters/sqlite/config.py
  - sqlite/__init__.py
  - cli/banner/__init__.py
  - cli/banner.py
  - cli/banner/renderer.py
  - agent/providers/_history.py
  - agent/providers/_http.py
  - agent/providers/_stream.py
  - agent/mcp/catalog_pages.py
  - agent/mcp/_core/base.py
  - cli/ai/commands.py
  - cli/ai/__init__.py
  - framework/cookies.py
  - app.core
  - security/__init__.py
  - framework/security/primitives.py
  - revocation.py
  - extensions/session_helpers.py
  - pyproject.toml
  - extensions/alchemy/native.py
  - extensions/sqlspec/native.py
files:
  - extensions/sqlspec/driver/_helpers.py
  - extensions/sqlspec/driver/helpers.py
  - extensions/sqlalchemy/dialects/_base.py
  - extensions/sqlalchemy/dialects/base.py
  - utils/_weak_cache.py
  - utils/weak_cache.py
  - embeddings/_pushdown.py
  - embeddings/pushdown.py
  - db/driver/vector_pushdown.py
  - agent/mcp/transports/_mixin.py
  - agent/mcp/transports/mixin.py
  - agent/mcp/client/http.py
  - cache/_types.py
  - cache/_memory.py
  - db/adapters/sqlite/core.py
  - db/adapters/sqlite/config.py
  - sqlite/__init__.py
  - cli/banner/__init__.py
  - cli/banner.py
  - cli/banner/renderer.py
  - agent/providers/_history.py
  - agent/providers/_http.py
  - agent/providers/_stream.py
  - agent/mcp/catalog_pages.py
  - agent/mcp/_core/base.py
  - cli/ai/commands.py
  - cli/ai/__init__.py
  - framework/cookies.py
  - app.core
  - security/__init__.py
  - framework/security/primitives.py
  - revocation.py
  - extensions/session_helpers.py
  - pyproject.toml
  - extensions/alchemy/native.py
  - extensions/sqlspec/native.py
tests: []
estimated_loc: 80
plan_revision: 1
plan_commit: b6e4ee5
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
generated:
  by: agent:bb-planner
  at: 2026-12-30T02:28:31Z
created_at: 2026-12-30T02:28:31Z
commit: 8c7737cec
tags: [feature]
sources:
  - id: plan-artifact
    resource: artifact://implementation_plan.md
    title: "Source implementation plan"
completed_at: 2026-12-30T05:33:00Z
---

# Complete Table of File Moves, Renames, Additions, and Removals

## Objective & Scope Boundary
Complete Table of File Moves, Renames, Additions, and Removals[^plan-artifact]

## Bounded Read Manifest
- `extensions/sqlspec/driver/_helpers.py`
- `extensions/sqlspec/driver/helpers.py`
- `extensions/sqlalchemy/dialects/_base.py`
- `extensions/sqlalchemy/dialects/base.py`
- `utils/_weak_cache.py`
- `utils/weak_cache.py`
- `embeddings/_pushdown.py`
- `embeddings/pushdown.py`
- `db/driver/vector_pushdown.py`
- `agent/mcp/transports/_mixin.py`
- `agent/mcp/transports/mixin.py`
- `agent/mcp/client/http.py`
- `cache/_types.py`
- `cache/_memory.py`
- `db/adapters/sqlite/core.py`
- `db/adapters/sqlite/config.py`
- `sqlite/__init__.py`
- `cli/banner/__init__.py`
- `cli/banner.py`
- `cli/banner/renderer.py`
- `agent/providers/_history.py`
- `agent/providers/_http.py`
- `agent/providers/_stream.py`
- `agent/mcp/catalog_pages.py`
- `agent/mcp/_core/base.py`
- `cli/ai/commands.py`
- `cli/ai/__init__.py`
- `framework/cookies.py`
- `app.core`
- `security/__init__.py`
- `framework/security/primitives.py`
- `revocation.py`
- `extensions/session_helpers.py`
- `pyproject.toml`
- `extensions/alchemy/native.py`
- `extensions/sqlspec/native.py`

## Contracts & Edge Cases
- Preserve public contracts and handle empty or invalid inputs explicitly.

## Test Matrix
| Case | Input | Expected |
| --- | --- | --- |
| Baseline | Valid input | Expected output |

## Verification
- Fast check: `make lint`
- Chapter check: `make test`

## Acceptance Criteria
- [ ] Implementation and public-seam tests pass.
