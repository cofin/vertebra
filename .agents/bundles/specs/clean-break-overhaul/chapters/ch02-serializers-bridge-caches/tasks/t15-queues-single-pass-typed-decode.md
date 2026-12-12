---
type: Task
id: "ch02:t15"
chapter_id: ch02-serializers-bridge-caches
title: "Switch queue backends to single-pass typed decode_json"
description: "Replace two-pass msgspec.convert(decode_json(...), type=...) calls across framework/queues/_sql.py, _resp.py, and service.py with single-pass typed decode_json accepting Buffer|str directly."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch02:t04"
read_set:
  - "src/py/vertebra/framework/queues/_sql.py:68-89"
  - "src/py/vertebra/framework/queues/_resp.py:375-395"
  - "src/py/vertebra/framework/queues/_resp.py:555-586"
  - "src/py/vertebra/framework/queues/_resp.py:820-900"
  - "src/py/vertebra/framework/queues/service.py:1535-1555"
files:
  - src/py/vertebra/framework/queues/_sql.py
  - src/py/vertebra/framework/queues/_resp.py
  - src/py/vertebra/framework/queues/service.py
tests:
  - src/py/tests/unit/framework/test_queue_backends_and_channels.py
estimated_loc: 75
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 8a0d5302
sources:
  - id: queues-sql
    resource: "repo:src/py/vertebra/framework/queues/_sql.py::decode_envelope_bytes"
    title: "SQL queue envelope decoding helpers"
  - id: queues-resp
    resource: "repo:src/py/vertebra/framework/queues/_resp.py::RESPStreamQueueBackend"
    title: "RESP stream queue result and dead-letter decoding"
  - id: queues-service
    resource: "repo:src/py/vertebra/framework/queues/service.py::QueueService"
    title: "Queue service record hydration"
tags:
  - queues
  - serializers
  - msgspec
  - zero-copy
completed_at: 2026-12-12T20:56:52Z
blocked_reason: null
---

## Objective & Scope Boundary

Eliminate every two-pass `msgspec.convert(decode_json(...), type=...)` decode and redundant `.encode("utf-8")` / `bytes(...)` copy across `src/py/vertebra/framework/queues/_sql.py`, `_resp.py`, and `service.py` by using single-pass typed `decode_json(raw, type=...)` with zero-copy `Buffer | str` support (`#342`, `#343`)[^queues-sql][^queues-resp][^queues-service].

Out of scope: SQL queue adapter deduplication (`ch05`) and `queues/_sql.py` SQLite/Postgres driver edits (`ch03`, which builds on this task's single-pass `decode_envelope_bytes`/`decode_entry_envelope` edit without duplicating it).

## Bounded Read Manifest

- `src/py/vertebra/framework/queues/_sql.py:68-89` — `decode_envelope_bytes` and `decode_entry_envelope`.
- `src/py/vertebra/framework/queues/_resp.py:375-395, 555-586, 820-900` — `get_result`, `aget_result`, `list_dlq`, `replay_dlq`, `purge_dlq`, `_decode_envelope`.
- `src/py/vertebra/framework/queues/service.py:1535-1555` — task snapshot payload decoding.

## Contracts & Edge Cases

1. **`src/py/vertebra/framework/queues/_sql.py`**[^queues-sql]:
   - `decode_envelope_bytes(payload: Any) -> TaskEnvelope`: call `decode_json(payload, type=TaskEnvelope)` directly (passing `str`, `bytes`, `bytearray`, or `memoryview` without `.encode("utf-8")` or `msgspec.convert`).
   - `decode_entry_envelope`: call `env = decode_json(entry.payload, type=TaskEnvelope)`, preserving `except (msgspec.DecodeError, msgspec.ValidationError)` wrapping into `msgspec.DecodeError`.
2. **`src/py/vertebra/framework/queues/_resp.py`**[^queues-resp]:
   - `get_result` (line 382) and `aget_result` (line 391): call `decode_json(raw, type=TaskResultRecord)` directly (no `.encode("utf-8")` copy).
   - `list_dlq` (line 562), `replay_dlq` (line 576), and `purge_dlq` (line 827): call `decode_json(payload, type=DeadLetterEntry)` directly.
   - `_decode_envelope` (line 895): validate `if not payload_data:` raise `ValueError`, then call `env = decode_json(payload_data, type=TaskEnvelope)` directly.
3. **`src/py/vertebra/framework/queues/service.py`**[^queues-service]:
   - Lines 1538–1544: collapse the separate `(bytes, bytearray)` and `str` branches into `if isinstance(raw_payload, (bytes, bytearray, memoryview, str)) and raw_payload:` calling `env = decode_json(raw_payload, type=TaskEnvelope)` directly with zero intermediate copy.
   - Line 1549 (`raw_result`): accept `bytes | bytearray | memoryview` directly in `decode_json(raw_result)` without `bytes(raw_result)` copy on valid JSON.

## Test Matrix

- `test_queue_backends_and_channels.py`:
  - `decode_envelope_bytes` and `decode_entry_envelope` decode `bytes`, `bytearray`, `memoryview`, and `str` payloads directly into `TaskEnvelope` and raise `msgspec.DecodeError` on corrupt JSON or missing required fields.
  - RESP queue `get_result`, `list_dlq`, `replay_dlq`, and `_decode_envelope` decode `str` and `bytes` payloads into `TaskResultRecord`, `DeadLetterEntry`, and `TaskEnvelope` without intermediate dict conversion.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/queues/_sql.py src/py/vertebra/framework/queues/_resp.py src/py/vertebra/framework/queues/service.py src/py/tests/unit/framework/test_queue_backends_and_channels.py
uv run --no-sync ruff format --check src/py/vertebra/framework/queues/_sql.py src/py/vertebra/framework/queues/_resp.py src/py/vertebra/framework/queues/service.py
uv run --no-sync mypy src/py/vertebra/framework/queues/_sql.py src/py/vertebra/framework/queues/_resp.py src/py/vertebra/framework/queues/service.py
uv run --no-sync pytest src/py/tests/unit/framework/test_queue_backends_and_channels.py -q --tb=short
```

## Acceptance Criteria

- Zero `msgspec.convert(decode_json(...))` calls remain in `framework/queues/_sql.py`, `_resp.py`, or `service.py`.
- Zero redundant `.encode("utf-8")` or `bytes(...)` pre-copies remain before `decode_json`.
- All ruff, mypy, and pytest checks exit `0`.
