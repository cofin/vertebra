---
type: Task
id: "ch02-mongodb:t34"
chapter_id: ch02-mongodb
title: "Add live sync and async document conformance tests"
description: "Add live MongoDB round-trip tests for commands, cursors, typed BSON, Arrow export, and bounded close with an open server cursor to test_driver_conformance.py."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "ch02-mongodb:t33"
read_set:
  - "src/py/tests/integration/db/test_driver_conformance.py:1550-1620"
files:
  - src/py/tests/integration/db/test_driver_conformance.py
tests:
  - src/py/tests/integration/db/test_driver_conformance.py
estimated_loc: 230
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-06T03:45:00Z"
sources:
  - id: conformance
    resource: src/py/tests/integration/db/test_driver_conformance.py::CacheConformanceSpec
    title: "Live sync and async cache round-trip tests"
  - id: crate-mongodb
    resource: https://crates.io/crates/mongodb/3.10.2
    title: "Client::shutdown waits on live cursors unless immediate"
tags:
  - testing
  - conformance
  - mongodb
---

# t34 — Add live sync and async document conformance tests

## Objective & Scope Boundary

Add live round-trip tests for `DOCUMENT_ENGINE_SPECS` to `test_driver_conformance.py`, modeled on the cache round-trip tests [^conformance]. They resolve configs through `_resolve_document_config` from `t33`.

## Bounded Read Manifest

- `src/py/tests/integration/db/test_driver_conformance.py:1550-1620` — `test_sync_cache_roundtrip_and_pipeline` and the async mirror.

## Contracts & Edge Cases

- Each test uses a unique collection name and drops it in `finally:`.
- Tests skip without `VERTEBRA_CONFORMANCE_MONGODB_DSN` or `VERTEBRA_CONFORMANCE_DOCKER=1`.
- The close test inserts three documents, opens `find(..., batch_size=1)`, reads one document, and closes the driver with the cursor still open. `mongodb` `3.10.2` `shutdown()` waits on live cursors without `immediate(true)` [^crate-mongodb].
- No inline `#` comments.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
| --- | --- | --- |
| `test_sync_document_roundtrip_and_arrow` | `ping`, `run_command({"insert": ...})`, `run_raw_command(encode_bson({"ping": 1}))`, `run_cursor_command`, `find` with `projection`, `sort`, `limit`, `find(raw=True)`, `aggregate` with `max_time_ms` and `allow_disk_use`, list methods | Expected documents; raw cursor yields `bytes` |
| Typed BSON live | `ObjectId`, `Decimal128`, `Int64`, UTC `datetime`, `UUID` | Values round-trip; `bson_size` matches |
| Arrow live | `find_arrow` with explicit schema, zero-row `find_arrow` | Exact columns in both cases |
| `test_async_document_roundtrip_and_arrow` (`anyio`) | Async mirror with `async for`, `aggregate_arrow`, `aclose()` | Same results |
| `test_close_with_open_cursor_returns_promptly` | Sync and async drivers close while a `batch_size=1` cursor is open | `close()` returns within `5` s (`time.monotonic`); cursor reads then raise `InterfaceError` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/integration/db/test_driver_conformance.py -k document -q --tb=short
uv run --no-sync ruff check src/py/tests/integration/db/test_driver_conformance.py
```

With Docker available, `/flow:finish` runs `make db-conformance ENGINE=mongodb`.

## Acceptance Criteria

- [ ] Live tests cover commands, cursors, raw cursors, aggregate options, list methods, typed BSON, and zero-row Arrow.
- [ ] Closing with an open server cursor returns within the bound.
- [ ] Tests skip cleanly without a DSN or Docker and pass `ruff check`.

[^conformance]: `src/py/tests/integration/db/test_driver_conformance.py::CacheConformanceSpec` — Live round-trip test pattern.
[^crate-mongodb]: https://crates.io/crates/mongodb/3.10.2
