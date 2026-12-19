---
type: Task
id: "t21"
chapter_id: ch03-shm-broker
title: "Expose selective eviction through the native binding"
description: "Expose selective eviction through the native binding for the shared-memory broker."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: regression_tdd
depends_on: ["ch03-shm-broker:t20","ch03-shm-broker:t14"]
read_set:
  - "src/rs/vertebra-py/src/broker/cache.rs:205-245"
  - "src/py/vertebra/_vertebra.pyi:1505-1532"
  - "src/rs/vertebra-core/src/broker/statement_cache.rs::ShmStatementCache"
  - "src/py/tests/unit/extensions/broker/test_shm_broker.py:78-123"
files: ["src/rs/vertebra-py/src/broker/cache.rs","src/py/vertebra/_vertebra.pyi"]
tests: ["src/py/tests/unit/extensions/broker/test_shm_broker.py"]
estimated_loc: 85
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: seam
    resource: "repo:src/rs/vertebra-py/src/broker/cache.rs::StatementCache"
    title: "Expose selective eviction through the native binding"
tags: [broker, databases]
---
# Expose selective eviction through the native binding

## Objective & Scope Boundary

Expose selective eviction through the native binding. Keep changes within the listed implementation and regression paths.[^seam]

## Bounded Read Manifest

- `src/rs/vertebra-py/src/broker/cache.rs:205-245`
- `src/py/vertebra/_vertebra.pyi:1505-1532`
- `src/rs/vertebra-core/src/broker/statement_cache.rs::ShmStatementCache`
- `src/py/tests/unit/extensions/broker/test_shm_broker.py:78-123`

## Contracts & Edge Cases

Bind StatementCache.invalidate(dialect_tag: int, raw_sql: bytes | None = None) -> int to the native u8 and optional bytes method. Mirror the signature in the stub and keep invalidate_all unchanged.

## Test Matrix

Insert identical SQL for two tags through the binding. Assert exact removal count, tag-only removal and no effect on other tags.

## Verification

Run the focused checks from the repository root.

```sh
make dev
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/broker/test_shm_broker.py
uv run --no-sync ruff check src/py/vertebra/_vertebra.pyi
```

## Acceptance Criteria

- [ ] Insert identical SQL for two tags through the binding.
- [ ] The listed checks pass without skipping the changed behavior.
