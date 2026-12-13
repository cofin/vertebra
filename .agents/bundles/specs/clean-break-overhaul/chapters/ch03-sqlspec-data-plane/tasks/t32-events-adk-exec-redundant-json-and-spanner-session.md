---
type: Task
id: "ch03:t32"
chapter_id: ch03-sqlspec-data-plane
title: "Fix redundant JSON passes in sqlspec/events.py and _adk/_exec.py and switch Spanner ADK session to Vertebra codecs"
description: "Eliminate triple notify payload encoding and double notify decoding in sqlspec/events.py while preserving encode_notify_payload/decode_notify_payload envelopes, decode raw buffers directly in _adk/_exec.py without string copies, switch spanner/adk/session.py to decode_json, and verify zero remaining sqlspec.utils.serializers imports across extensions/sqlspec."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch03:t22"
  - "ch03:t23"
  - "ch03:t24"
  - "ch03:t25"
  - "ch03:t26"
  - "ch03:t27"
read_set:
  - "src/py/vertebra/extensions/sqlspec/events.py:20-45"
  - "src/py/vertebra/extensions/sqlspec/events.py:190-235"
  - "src/py/vertebra/extensions/sqlspec/events.py:310-355"
  - "src/py/vertebra/extensions/sqlspec/events.py:605-650"
  - "src/py/vertebra/extensions/sqlspec/events.py:725-765"
  - "src/py/vertebra/extensions/sqlspec/events.py:895-1017"
  - "src/py/vertebra/extensions/sqlspec/_adk/_exec.py:1-30"
  - "src/py/vertebra/extensions/sqlspec/_adk/_exec.py:115-150"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/session.py:1-25"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/session.py:745-790"
  - "src/py/tests/unit/extensions/sqlspec/test_events.py:1-140"
  - "src/py/tests/unit/extensions/sqlspec/test_adk.py:1-140"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/session.py
  - src/py/vertebra/extensions/sqlspec/_adk/_exec.py
  - src/py/vertebra/extensions/sqlspec/events.py
tests:
  - src/py/tests/unit/extensions/sqlspec/test_events.py
  - src/py/tests/unit/extensions/sqlspec/test_adk.py
estimated_loc: 150
plan_revision: 4
plan_commit: adc70241
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: sqlspec-events
    resource: "repo:src/py/vertebra/extensions/sqlspec/events.py::ChangeFeedSyncEventsBackend"
    title: "SQLSpec CDC event backend notify framing"
  - id: adk-exec
    resource: "repo:src/py/vertebra/extensions/sqlspec/_adk/_exec.py::decode_json_dict"
    title: "Shared ADK JSON decode helpers"
  - id: spanner-adk-session
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/session.py"
    title: "Spanner ADK session store"
tags:
  - sqlspec
  - events
  - adk
  - json
  - performance
---

# Task ch03:t32: Fix redundant JSON passes in `sqlspec/events.py` and `_adk/_exec.py` and switch Spanner ADK session to Vertebra codecs

## Objective & Scope Boundary

Eliminate multi-pass JSON encoding and decoding in `extensions/sqlspec/events.py` while preserving the exact `encode_notify_payload` / `decode_notify_payload` envelope schema, remove buffer-to-`str` copy overhead in `_adk/_exec.py`, complete the final `sqlspec.utils.serializers` removal in `spanner/adk/session.py`, and verify zero `sqlspec.utils.serializers` imports remain anywhere under `src/py/vertebra/extensions/sqlspec/`[^sqlspec-events][^adk-exec][^spanner-adk-session].

In scope:
- Refactoring `extensions/sqlspec/events.py` to replace `sqlspec.utils.serializers` (`from_json`, `to_json`) with `vertebra.utils.serializers` (`encode_json`, `decode_json`). Add `_try_encode_notify_payload(event_id, payload, metadata, max_bytes) -> str | None` calling `encode_notify_payload(event_id, payload, metadata)` **once**, catching `EventChannelError` (raised by upstream `encode_notify_payload` whenever the serialized envelope exceeds `MAX_NOTIFY_BYTES` / 7999 bytes) to return `None`, and returning `None` when `len(encoded.encode("utf-8")) > max_bytes` (eliminating separate `measure_notify_payload` + `fits_notify_payload` + `encode_notify_payload` passes across sync `publish`, async `publish`, and `_plan_notify_batch`). Parse incoming notifications once in `_parse_notify_envelope` instead of calling `_decode_wakeup_event_id` and `_decode_inline_notify` back-to-back.
- Refactoring `decode_json_dict(value: Any, *, deserializer: Any = None) -> dict[str, Any]` (and sibling helpers) in `extensions/sqlspec/_adk/_exec.py` to replace `sqlspec.utils.serializers.from_json` with `vertebra.utils.serializers.decode_json` while preserving its `*, deserializer: Any = None` signature, `dict(value)` shallow copy, whitespace-only empty check, `{"value": parsed}` non-dict wrapping, and `hasattr(value, "items")` fallback, passing `bytes | bytearray | memoryview` straight into `decode_json` without `.decode("utf-8")` / `bytes(value)` copies when `deserializer is None or deserializer is decode_json`.
- Replacing `from_json` with `decode_json` in `src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/session.py` (lines 11, 752, 776).
- Adding single-encode / single-decode verification tests in `test_events.py` and buffer-input tests in `test_adk.py`.

Out of scope:
- Postgres change stream and `LiveState` JSON/MsgPack cleanup (owned by `ch03:t36`).

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/events.py:20-45`: `sqlspec.extensions.events` (`encode_notify_payload`, `decode_notify_payload`, `fits_notify_payload`, `measure_notify_payload`) and `sqlspec.utils.serializers` imports.
- `src/py/vertebra/extensions/sqlspec/events.py:190-235`: `ChangeFeedSyncEventsBackend.publish` calling `_exceeds_notify_ceiling` and `_encode_notify_frame`.
- `src/py/vertebra/extensions/sqlspec/events.py:310-355`: sync `dequeue` calling `_decode_wakeup_event_id` then `_decode_inline_notify`.
- `src/py/vertebra/extensions/sqlspec/events.py:605-650`: `ChangeFeedAsyncEventsBackend.publish` calling `_exceeds_notify_ceiling` and `_encode_notify_frame`.
- `src/py/vertebra/extensions/sqlspec/events.py:725-765`: async `dequeue` calling `_decode_wakeup_event_id` then `_decode_inline_notify`.
- `src/py/vertebra/extensions/sqlspec/events.py:895-1017`: `_exceeds_notify_ceiling`, `_decode_wakeup_event_id`, `_encode_notify_frame`, `_encode_wakeup_frame`, `_decode_inline_notify`, `_checkpoint_row_params`, and `_plan_notify_batch`.
- `src/py/vertebra/extensions/sqlspec/_adk/_exec.py:1-30`: imports.
- `src/py/vertebra/extensions/sqlspec/_adk/_exec.py:115-150`: `decode_json_dict` buffer-to-`str` copy path.
- `src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/session.py:1-25`: imports.
- `src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/session.py:745-790`: JSON decode sites.
- `src/py/tests/unit/extensions/sqlspec/test_events.py:1-140`: SQLSpec events backend tests.
- `src/py/tests/unit/extensions/sqlspec/test_adk.py:1-140`: ADK helper tests.

## Contracts & Edge Cases

1. **`sqlspec/events.py` single-pass notify framing**:
   - Define internal helper:
     ```python
     def _try_encode_notify_payload(
         event_id: str,
         payload: dict[str, Any],
         metadata: dict[str, Any] | None,
         max_bytes: int,
     ) -> str | None:
         """Encode one NOTIFY envelope preserving event_id, payload, and metadata, or return None if oversized."""
     ```
     Import `EventChannelError` from `sqlspec.exceptions` inside the existing `try:` block. Inside `_try_encode_notify_payload`, call `encoded = encode_notify_payload(event_id, payload, metadata)` **once** wrapped in `try: ... except EventChannelError: return None` (upstream `encode_notify_payload` raises `EventChannelError` whenever the envelope exceeds `MAX_NOTIFY_BYTES` = 7999 bytes), then return `None` when `len(encoded.encode("utf-8")) > max_bytes` and `encoded` otherwise. This preserves the exact `encode_notify_payload` / `decode_notify_payload` wire envelope schema (including `event_id`, `payload`, and `metadata`) and preserves spilling oversized payloads to `EventQueueStore` (or raising `ImproperConfigurationError` when no queue store is configured). Use `_try_encode_notify_payload` across sync `publish`, async `publish`, and `_plan_notify_batch` (`src/py/vertebra/extensions/sqlspec/events.py:994`) instead of calling `_exceeds_notify_ceiling` (`measure_notify_payload` + `fits_notify_payload`) followed by `_encode_notify_frame` (`encode_notify_payload`).
   - Replace `to_json` / `from_json` in `_encode_wakeup_frame`, `_checkpoint_row_params`, and dequeue helpers with `encode_json` / `decode_json` from `vertebra.utils.serializers`.
   - Add internal helper `_parse_notify_envelope(channel: str, raw_payload: str | bytes | bytearray | memoryview) -> tuple[str | None, EventMessage | None]` that decodes `raw_payload` via `decode_json(raw_payload)` **once** (no `.decode("utf-8")` copy):
     - If `isinstance(decoded, dict) and decoded.get("spilled_to_queue") is True` and `decoded.get("event_id") is not None`: return `(str(decoded["event_id"]), None)`.
     - Otherwise construct `EventMessage` directly from the decoded inline notify envelope dict (preserving exact `decode_notify_payload(channel, text)` field mapping for `event_id`, `channel`, `payload`, `metadata`, `status`, `attempts`, `available_at`, `created_at`, falling back to `decode_notify_payload` only when `decoded` is not a dict).
     - Replace back-to-back `_decode_wakeup_event_id` + `_decode_inline_notify` calls in both sync and async `dequeue`.
2. **`src/py/vertebra/extensions/sqlspec/_adk/_exec.py::decode_json_dict`**:
   - Preserve exact signature `def decode_json_dict(value: Any, *, deserializer: Any = None) -> dict[str, Any]:` used by callers across `_adk/session.py`, `spanner/adk/*`, and `bigquery/adk/*`.
   - If `value is None`: return `{}`.
   - If `isinstance(value, dict)`: return `dict(value)` (preserving shallow-copy isolation).
   - If `isinstance(value, bytes | bytearray | memoryview)`:
     - When `deserializer is None or deserializer is decode_json`: return `{}` when empty or ASCII-whitespace-only (using zero-copy `value.isspace()` for `bytes`/`bytearray` and byte scan on leading whitespace for `memoryview`), otherwise call `parsed = decode_json(value)` directly with zero `.decode("utf-8")` or `bytes(value)` copy and return `parsed if isinstance(parsed, dict) else {"value": parsed}`.
     - When a custom callable `deserializer` is supplied: decode `text = bytes(value).decode("utf-8")`, strip whitespace (returning `{}` if empty), call `parsed = deserializer(stripped)`, and return `parsed if isinstance(parsed, dict) else {"value": parsed}`.
   - If `isinstance(value, str)`: `stripped = value.strip()`; if empty return `{}`, else call `loader = deserializer if callable(deserializer) else decode_json`, `parsed = loader(stripped)`, and return `parsed if isinstance(parsed, dict) else {"value": parsed}`.
   - Otherwise preserve fallback: `return dict(value) if hasattr(value, "items") else {}`.
3. **Final import audit**: Because all upstream `sqlspec.utils.serializers` migration tasks (`ch03:t22`–`ch03:t27`) are direct prerequisites of `ch03:t32`, `rg -l "sqlspec\.utils\.serializers" src/py/vertebra/extensions/sqlspec` returns zero matches once `ch03:t32` finishes.

## Test Matrix

- `src/py/tests/unit/extensions/sqlspec/test_events.py`:
  - Spy on `encode_notify_payload`, `measure_notify_payload`, and `fits_notify_payload` during sync `publish`, async `publish`, and `publish_many`: assert exactly 1 call to `encode_notify_payload` and 0 calls to `measure_notify_payload` / `fits_notify_payload`, and confirm `decode_notify_payload` decodes the emitted frame with `event_id`, `payload`, and `metadata` intact.
  - Spy on `decode_json` during notification dequeue and assert exactly 1 JSON decode per wakeup or inline notification (down from 2).
  - Verify oversized payloads both above a custom `max_bytes < MAX_NOTIFY_BYTES` and above `MAX_NOTIFY_BYTES` (`> 7999` bytes, where `encode_notify_payload` raises `EventChannelError`) spill cleanly to `EventQueueStore` and publish a wakeup frame after 1 inline encode attempt, and raise `ImproperConfigurationError` when no queue store is configured.
- `src/py/tests/unit/extensions/sqlspec/test_adk.py`:
  - Verify `decode_json_dict(value, deserializer=...)` accepts `bytes`, `bytearray`, `memoryview`, `str`, `dict` (returning a fresh shallow copy), custom `Mapping`/`.items()` objects, `None`, empty and whitespace-only buffers/strings (`{}`), non-dict JSON values (`{"value": parsed}`), and custom `deserializer` callables.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/session.py src/py/vertebra/extensions/sqlspec/_adk/_exec.py src/py/vertebra/extensions/sqlspec/events.py src/py/tests/unit/extensions/sqlspec/test_events.py src/py/tests/unit/extensions/sqlspec/test_adk.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/session.py src/py/vertebra/extensions/sqlspec/_adk/_exec.py src/py/vertebra/extensions/sqlspec/events.py
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_events.py src/py/tests/unit/extensions/sqlspec/test_adk.py -q --tb=short
test -z "$(rg -l "sqlspec\.utils\.serializers" src/py/vertebra/extensions/sqlspec)"
```

## Acceptance Criteria

- [ ] `sqlspec/events.py::_try_encode_notify_payload(event_id, payload, metadata, max_bytes)` encodes once via `encode_notify_payload`, catches `EventChannelError` for `> 7999`-byte envelopes to spill cleanly, preserves `event_id`, `payload`, and `metadata` compatibility with `decode_notify_payload`, updates `_plan_notify_batch`, and decodes each notification once on dequeue.
- [ ] `src/py/vertebra/extensions/sqlspec/_adk/_exec.py::decode_json_dict` preserves `*, deserializer: Any = None`, `dict(value)` shallow copy, whitespace-only handling, `{"value": parsed}` wrapping, and `hasattr(value, "items")` fallback while decoding `bytes | bytearray | memoryview` directly via `decode_json` when `deserializer is None or deserializer is decode_json`.
- [ ] Zero `sqlspec.utils.serializers` imports remain anywhere in `src/py/vertebra/extensions/sqlspec/`.
- [ ] `ruff check`, `mypy`, `test_events.py`, and `test_adk.py` pass.
