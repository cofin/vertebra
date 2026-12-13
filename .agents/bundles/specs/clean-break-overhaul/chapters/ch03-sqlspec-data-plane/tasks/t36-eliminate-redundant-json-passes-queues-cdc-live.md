---
type: Task
id: "ch03:t36"
chapter_id: ch03-sqlspec-data-plane
title: "Remove redundant JSON and MessagePack passes in postgres/change_stream.py and framework/live.py"
description: "Delete the throwaway encode_json_bytes pass in postgres/change_stream.py and short-circuit _encoding_changed(frame, canonical) in framework/live.py when StateDeltaFrame.value is an immutable scalar type while avoiding redundant re-encoding of canonical client frames."
worksheet_format: compact
status: stable
state: in_progress
priority: P1
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/postgres/change_stream.py:1095-1120"
  - "src/py/vertebra/framework/live.py:705-770"
  - "src/py/vertebra/framework/live.py:789-860"
  - "src/py/tests/unit/db/adapters/postgres/test_change_stream.py:1-120"
  - "src/py/tests/unit/framework/test_live_state.py:1-140"
files:
  - src/py/vertebra/db/adapters/postgres/change_stream.py
  - src/py/vertebra/framework/live.py
tests:
  - src/py/tests/unit/db/adapters/postgres/test_change_stream.py
  - src/py/tests/unit/framework/test_live_state.py
estimated_loc: 80
plan_revision: 4
plan_commit: adc70241
state_revision: 1
claimed_by: codex:clean-break-ch03
claimed_at: 2026-12-13T03:30:21Z
commit: null
sources:
  - id: pg-change-stream
    resource: "repo:src/py/vertebra/db/adapters/postgres/change_stream.py::AsyncPostgresChangeStreamSource"
    title: "PostgreSQL logical replication change stream"
  - id: live-state
    resource: "repo:src/py/vertebra/framework/live.py::LiveStateRoom"
    title: "LiveState room projection and delta frame encoding"
tags:
  - postgres-cdc
  - live-state
  - json
  - performance
---

# Task ch03:t36: Remove redundant JSON and MessagePack passes in `postgres/change_stream.py` and `framework/live.py`

## Objective & Scope Boundary

Eliminate two measured redundant JSON/MessagePack passes outside SQLSpec core: the throwaway `encode_json_bytes(payload)` call in PostgreSQL logical replication CDC and redundant `frame.encode()` re-encoding inside `_encoding_changed` and `handle_client_frame` in `LiveState`[^pg-change-stream][^live-state].

In scope:
- `src/py/vertebra/db/adapters/postgres/change_stream.py` (lines 1103–1112): remove the throwaway `encode_json_bytes(payload)` call inside `_record_to_payload`.
- `src/py/vertebra/framework/live.py` (lines 716, 754, 827–828, 850–856): keep `_encoding_changed(frame: StateDeltaFrame, canonical: bytes) -> bool` and short-circuit returning `False` when `isinstance(frame.value, _IMMUTABLE_DELTA_TYPES)`. Also avoid unnecessary re-encoding of unchanged canonical client frames in `handle_client_frame`.
- Regression tests verifying single-pass behavior across both test suites.

Out of scope:
- `src/py/vertebra/framework/queues/_sql.py::decode_envelope_bytes` (already owned by upstream `ch02:t15`).
- `sqlspec/events.py` and `_adk/_exec.py` JSON fixes (owned by `ch03:t32`).

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/postgres/change_stream.py:1095-1120`: `_record_to_payload` throwaway `encode_json_bytes(payload)`.
- `src/py/vertebra/framework/live.py:705-770`: `_publish_projected_frames` (line 716) and `_encode_for_caller` (line 754) calling `_encoding_changed(frame, canonical)`.
- `src/py/vertebra/framework/live.py:789-860`: `handle_client_frame` (lines 827–828) and `_encoding_changed(frame: StateDeltaFrame, canonical: bytes) -> bool` (lines 850–856).
- `src/py/tests/unit/db/adapters/postgres/test_change_stream.py:1-120`: Postgres CDC record payload tests.
- `src/py/tests/unit/framework/test_live_state.py:1-140`: `LiveState` delta and client frame tests.

## Contracts & Edge Cases

1. **`src/py/vertebra/db/adapters/postgres/change_stream.py`**:
   - Delete the throwaway `encode_json_bytes(payload)` statement at line 1111 so `_record_to_payload` builds and returns `payload` once (and remove any unused `encode_json_bytes` import if no other site in `change_stream.py` uses it).
2. **`src/py/vertebra/framework/live.py`**:
   - Define `_IMMUTABLE_DELTA_TYPES: Final = (type(None), bool, int, float, str, bytes)`.
   - Keep the exact live signature and contract:
     ```python
     def _encoding_changed(frame: StateDeltaFrame, canonical: bytes) -> bool:
         """Return True when a projector mutated ``frame`` in place relative to ``canonical``."""
         if isinstance(frame.value, _IMMUTABLE_DELTA_TYPES):
             return False
         try:
             return frame.encode() != canonical
         except Exception:
             _logger.exception("LiveStateRoom could not re-encode a delta frame that project_delta returned unchanged")
             return True
     ```
     Because `StateDeltaFrame` is a frozen struct whose header fields (`opcode`, `field`, `timestamp`, `actor`, `action`, `request_id`) are immutable primitives, returning the same `frame` object from `project_delta` cannot mutate `frame` in place whenever `frame.value` is an instance of `_IMMUTABLE_DELTA_TYPES`. Mutable values (`dict`, `list`, custom objects) continue checking `frame.encode() != canonical`.
   - In `handle_client_frame` (lines 806 and 827–828): when `self.state.apply_delta(frame)` accepts a client delta frame whose incoming `raw_bytes` already matches the canonical wire encoding (or is `bytes` decoded verbatim without normalization), avoid redundant re-encoding when safe; if `raw_bytes` may contain non-canonical MessagePack framing from untrusted clients, document and preserve canonical `frame.encode()` on untrusted input while reusing the single `encoded` buffer across history, `_publish_projected_frames`, and `_encode_for_caller`.

## Test Matrix

- `src/py/tests/unit/db/adapters/postgres/test_change_stream.py`:
  - Spy on `encode_json_bytes` during `_record_to_payload` and assert 0 throwaway calls while emitted CDC record fields remain identical.
- `src/py/tests/unit/framework/test_live_state.py`:
  - Spy on `StateDeltaFrame.encode` while calling `_encoding_changed(frame, canonical)` (and via `_publish_projected_frames` / `_encode_for_caller` with an identity `project_delta`) for immutable `frame.value` types (`None`, `bool`, `int`, `float`, `str`, `bytes`), asserting 0 re-encode calls and `False` return.
  - Verify mutable `dict` and `list` `frame.value` mutated in place by `project_delta` still invoke `frame.encode()`, return `True` from `_encoding_changed(frame, canonical)`, and raise `RuntimeError(_MUTATED_FRAME_MSG)`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/postgres/change_stream.py src/py/vertebra/framework/live.py src/py/tests/unit/db/adapters/postgres/test_change_stream.py src/py/tests/unit/framework/test_live_state.py
uv run --no-sync mypy src/py/vertebra/db/adapters/postgres/change_stream.py src/py/vertebra/framework/live.py
uv run --no-sync pytest src/py/tests/unit/db/adapters/postgres/test_change_stream.py src/py/tests/unit/framework/test_live_state.py -q --tb=short
```

## Acceptance Criteria

- [ ] `src/py/vertebra/db/adapters/postgres/change_stream.py::_record_to_payload` executes zero throwaway `encode_json_bytes` calls.
- [ ] `src/py/vertebra/framework/live.py::_encoding_changed(frame: StateDeltaFrame, canonical: bytes) -> bool` short-circuits returning `False` with zero `frame.encode()` calls when `isinstance(frame.value, _IMMUTABLE_DELTA_TYPES)`, while still detecting in-place mutations on mutable container values.
- [ ] `ruff check`, `mypy`, and both unit test suites pass.
