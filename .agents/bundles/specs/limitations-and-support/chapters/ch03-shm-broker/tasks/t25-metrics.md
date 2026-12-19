---
type: Task
id: "t25"
chapter_id: ch03-shm-broker
title: "Isolate partition snapshots and verify broker interoperability"
description: "Isolate partition snapshots and verify broker interoperability for the shared-memory broker."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: integration_acceptance
depends_on: ["t22", "t24"]
read_set:
  - "src/py/vertebra/extensions/broker/plugin.py:67-124"
  - "src/py/vertebra/extensions/broker/plugin.py:201-223"
  - "src/py/vertebra/extensions/broker/_config.py:62-96"
  - "src/py/tests/unit/extensions/broker/test_shm_broker.py:305-412"
  - "src/py/tests/unit/extensions/broker/test_shm_broker.py:551-610"
files: ["src/py/vertebra/extensions/broker/plugin.py"]
tests: ["src/py/tests/unit/extensions/broker/test_shm_broker.py"]
estimated_loc: 150
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: e08ebde4
sources:
  - id: seam
    resource: "repo:src/py/vertebra/extensions/broker/plugin.py::BrokerPlugin"
    title: "Isolate partition snapshots and verify broker interoperability"
tags: [broker, databases]
---
# Isolate partition snapshots and verify broker interoperability

## Objective & Scope Boundary

Isolate partition snapshots and verify broker interoperability. Keep changes within the listed implementation and regression paths.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/extensions/broker/plugin.py:67-124`
- `src/py/vertebra/extensions/broker/plugin.py:201-223`
- `src/py/vertebra/extensions/broker/_config.py:62-96`
- `src/py/tests/unit/extensions/broker/test_shm_broker.py:305-412`

- `src/py/tests/unit/extensions/broker/test_shm_broker.py:551-610`

## Contracts & Edge Cases

Share the partition projection between snapshot_metrics and the zpages provider. For a selected partition use only matching PoolMetrics. Zero unavailable global-only counters and all inactive counters. Preserve pool identity and configured capacity. Keep global reporting for unscoped plugins. Exercise real SQLite registration and v2 streaming after the coordinated rebuild.

Update unpartitioned metric test at `test_transport.py:155-182`, legacy `DuckDBError` at `test_shm_broker.py:395`, and run `src/py/tests/integration/extensions/test_multiprocess_pool_sharing.py`.

## Test Matrix

Compare active and inactive partitions with nonzero global activity in both outputs. Check a named SQLite query, transaction rollback and multi-region stream through the registry. Reject mismatched frames without side effects.

## Verification

Run the focused checks from the repository root.

```sh
for ext in core postgres mysql sqlite duckdb mssql oracle db2 sybase; do gmake dev-ext EXT=$ext; done
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/broker/
uv run --no-sync ruff check src/py/vertebra/extensions/broker/ src/py/tests/unit/extensions/broker/
```

## Acceptance Criteria

- [x] Compare active and inactive partitions with nonzero global activity in both outputs.
- [x] The listed checks pass without skipping the changed behavior.
