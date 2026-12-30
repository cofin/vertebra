---
type: Task
id: python-optimization-cleanup:ch01:t08
chapter_id: ch01-implementation
title: "Step 6: Internal Deduplication and File Folds"
description: "Consolidate the 3 `_running_loop_or_none` copies (`server/{loops,platform,channels}.py`) into `vertebra.utils.concurrency`."
status: draft
worksheet_format: compact
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - mysql_common.py
  - vertebra.utils.concurrency
  - server/mounts/runners.py
  - typing.py
  - utils/weak_cache.py
  - utils/schema.py
  - utils/serializers/_zero_copy.py
  - di/core.py
  - framework/params/declaration.py
  - framework/routing/router.py
  - router.py
  - openapi.py
  - asyncapi.py
  - extensions/web/fastpath_base.py
  - server/routing/compiled.py
  - duckdb/base.py
  - extensions/session_helpers.py
  - alchemy/native.py
  - sqlspec/native.py
  - extensions/sqlspec/statement.py
  - sqlspec/driver/projection.py
  - extensions/sqlalchemy/dialects/__init__.py
  - db/driver/vector_pushdown.py
  - db/arrow.py
  - db/driver/_common.py
  - classifiers/_transport.py
  - gcp/_transport.py
  - providers/_http.py
  - bots/_http.py
  - classifiers/typesafe.py
  - classifiers/_parsing.py
  - discord.py
  - agent/core/cursor.py
  - agent/stdio.py
  - zod.py
  - valibot.py
  - _json_schema.py
  - _emitter.py
  - AsyncAPIGenerator.generate
  - cli/run.py
  - cli/theme.py
  - cli/inspect_cmd.py
  - build/packaging/onefile.py
  - BuildConfig.load
  - npm.py
  - testrunner.py
  - typecheck.py
  - vertebra.utils.serializers
files:
  - mysql_common.py
  - vertebra.utils.concurrency
  - server/mounts/runners.py
  - typing.py
  - utils/weak_cache.py
  - utils/schema.py
  - utils/serializers/_zero_copy.py
  - di/core.py
  - framework/params/declaration.py
  - framework/routing/router.py
  - router.py
  - openapi.py
  - asyncapi.py
  - extensions/web/fastpath_base.py
  - server/routing/compiled.py
  - duckdb/base.py
  - extensions/session_helpers.py
  - alchemy/native.py
  - sqlspec/native.py
  - extensions/sqlspec/statement.py
  - sqlspec/driver/projection.py
  - extensions/sqlalchemy/dialects/__init__.py
  - db/driver/vector_pushdown.py
  - db/arrow.py
  - db/driver/_common.py
  - classifiers/_transport.py
  - gcp/_transport.py
  - providers/_http.py
  - bots/_http.py
  - classifiers/typesafe.py
  - classifiers/_parsing.py
  - discord.py
  - agent/core/cursor.py
  - agent/stdio.py
  - zod.py
  - valibot.py
  - _json_schema.py
  - _emitter.py
  - AsyncAPIGenerator.generate
  - cli/run.py
  - cli/theme.py
  - cli/inspect_cmd.py
  - build/packaging/onefile.py
  - BuildConfig.load
  - npm.py
  - testrunner.py
  - typecheck.py
  - vertebra.utils.serializers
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

# Step 6: Internal Deduplication and File Folds

## Objective & Scope Boundary
Consolidate the 3 `_running_loop_or_none` copies (`server/{loops,platform,channels}.py`) into `vertebra.utils.concurrency`.[^plan-artifact]

## Bounded Read Manifest
- `mysql_common.py`
- `vertebra.utils.concurrency`
- `server/mounts/runners.py`
- `typing.py`
- `utils/weak_cache.py`
- `utils/schema.py`
- `utils/serializers/_zero_copy.py`
- `di/core.py`
- `framework/params/declaration.py`
- `framework/routing/router.py`
- `router.py`
- `openapi.py`
- `asyncapi.py`
- `extensions/web/fastpath_base.py`
- `server/routing/compiled.py`
- `duckdb/base.py`
- `extensions/session_helpers.py`
- `alchemy/native.py`
- `sqlspec/native.py`
- `extensions/sqlspec/statement.py`
- `sqlspec/driver/projection.py`
- `extensions/sqlalchemy/dialects/__init__.py`
- `db/driver/vector_pushdown.py`
- `db/arrow.py`
- `db/driver/_common.py`
- `classifiers/_transport.py`
- `gcp/_transport.py`
- `providers/_http.py`
- `bots/_http.py`
- `classifiers/typesafe.py`
- `classifiers/_parsing.py`
- `discord.py`
- `agent/core/cursor.py`
- `agent/stdio.py`
- `zod.py`
- `valibot.py`
- `_json_schema.py`
- `_emitter.py`
- `AsyncAPIGenerator.generate`
- `cli/run.py`
- `cli/theme.py`
- `cli/inspect_cmd.py`
- `build/packaging/onefile.py`
- `BuildConfig.load`
- `npm.py`
- `testrunner.py`
- `typecheck.py`
- `vertebra.utils.serializers`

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
