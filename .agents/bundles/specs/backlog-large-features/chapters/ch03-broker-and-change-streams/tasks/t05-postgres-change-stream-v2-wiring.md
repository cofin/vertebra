---
type: Task
id: "ch03:t05"
chapter_id: ch03-broker-and-change-streams
title: "Wire pgoutput v2 options through PostgresChangeConfig, AsyncPostgresChangeStreamSource, and driver.py (#400)"
description: "Add proto_version and streaming configuration fields to PostgresChangeConfig, forward them in AsyncPostgreSQLDriver._open_replication_stream, and verify v2 streaming commit and abort in Python replication tests."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch03:t04"
read_set:
  - "src/py/vertebra/db/adapters/postgres/change_stream.py:71-125"
  - "src/py/vertebra/db/adapters/postgres/change_stream.py:806-850"
  - "src/py/vertebra/db/adapters/postgres/change_stream.py:981-1110"
  - "src/py/vertebra/db/adapters/postgres/driver.py:350-375"
  - "src/py/tests/unit/db/adapters/postgres/test_change_stream.py:64-155"
  - "src/py/tests/unit/db/adapters/postgres/test_replication.py:745-815"
files:
  - src/py/vertebra/db/adapters/postgres/change_stream.py
  - src/py/vertebra/db/adapters/postgres/driver.py
tests:
  - src/py/tests/unit/db/adapters/postgres/test_change_stream.py
  - src/py/tests/unit/db/adapters/postgres/test_replication.py
estimated_loc: 110
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: deeff846a
sources:
  - id: pg-change-stream
    resource: "repo:src/py/vertebra/db/adapters/postgres/change_stream.py::AsyncPostgresChangeStreamSource"
    title: "PostgreSQL CDC change-stream source"
  - id: pg-driver
    resource: "repo:src/py/vertebra/db/adapters/postgres/driver.py::AsyncPostgreSQLDriver._open_replication_stream"
    title: "PostgreSQL driver replication stream opener"
tags:
  - postgres
  - pgoutput
  - change-stream
  - issue-400
completed_at: 2026-12-17T19:34:31Z
blocked_reason: null
---

# Task ch03:t05 — Wire pgoutput v2 options through PostgresChangeConfig, AsyncPostgresChangeStreamSource, and driver.py (#400)

## Objective & Scope Boundary

Expose `proto_version` and `streaming` on `PostgresChangeConfig`, forward them in `AsyncPostgreSQLDriver._open_replication_stream` [^pg-driver], and verify `stream_start`, `stream_stop`, `stream_commit` checkpoint acknowledgement, and `stream_abort` end-to-end in Python [^pg-change-stream] for GitHub issue `#400`.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/postgres/change_stream.py:71-125` (`PostgresChangeConfig`)
- `src/py/vertebra/db/adapters/postgres/change_stream.py:806-850` (`_open_fresh_stream`)
- `src/py/vertebra/db/adapters/postgres/change_stream.py:981-1110` (`_publish_record`, `_record_to_payload`)
- `src/py/vertebra/db/adapters/postgres/driver.py:350-375` (`_open_replication_stream`)
- `src/py/tests/unit/db/adapters/postgres/test_change_stream.py:64-155`
- `src/py/tests/unit/db/adapters/postgres/test_replication.py:745-815`

## Contracts & Edge Cases

1. **`src/py/vertebra/db/adapters/postgres/change_stream.py`**:
   - Add `proto_version: Literal[1, 2] = 1` and `streaming: bool = False` to `PostgresChangeConfig`.
   - In `PostgresChangeConfig.__post_init__`, validate `self.proto_version in (1, 2)` and raise `ImproperConfigurationError` when `self.streaming and self.proto_version != 2`.
   - Ensure `_publish_record` tracks `record.commit_end_lsn` for `"stream_commit"` identically to `"commit"` so `await source.acknowledge(commit_end_lsn)` checkpoints and acknowledges Postgres.
2. **`src/py/vertebra/db/adapters/postgres/driver.py`**:
   - Forward `proto_version=config.proto_version, streaming=config.streaming` to `client.open_replication(...)` in `AsyncPostgreSQLDriver._open_replication_stream`.
   - Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types.

## Test Matrix

- `src/py/tests/unit/db/adapters/postgres/test_change_stream.py`: Verify `PostgresChangeConfig` rejects `streaming=True` with `proto_version=1`, and verify `AsyncPostgresChangeStreamSource` yields `stream_start`, streamed `insert`, `stream_stop`, `stream_abort`, and `stream_commit` events while advancing checkpoints on `acknowledge(commit_end_lsn)`.
- `src/py/tests/unit/db/adapters/postgres/test_replication.py`: Add loopback `START_REPLICATION` v2 wire test via `AsyncPostgresClient.open_replication(..., proto_version=2, streaming=True)` exercising streaming commit and abort frames end-to-end.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/postgres/change_stream.py src/py/vertebra/db/adapters/postgres/driver.py src/py/tests/unit/db/adapters/postgres/test_change_stream.py src/py/tests/unit/db/adapters/postgres/test_replication.py && uv run --no-sync mypy src/py/vertebra/db/adapters/postgres/change_stream.py src/py/vertebra/db/adapters/postgres/driver.py src/py/tests/unit/db/adapters/postgres/test_change_stream.py src/py/tests/unit/db/adapters/postgres/test_replication.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/postgres/test_change_stream.py src/py/tests/unit/db/adapters/postgres/test_replication.py -q --tb=short
```

## Acceptance Criteria

- `PostgresChangeConfig(proto_version=2, streaming=True)` configures `open_replication` end-to-end and checkpoints `stream_commit` LSNs.
- Ruff, Mypy, `test_change_stream.py`, and `test_replication.py` pass with zero errors.
