---
type: Task
id: "ch02:t06"
chapter_id: ch02-serializers-bridge-caches
title: "Adopt msgspec.Raw in agent/core/jsonrpc.py & normalize dataclass queue keys"
description: "Decode JSON-RPC envelopes with deferred msgspec.Raw params in agent/core/jsonrpc.py, preserve msgspec.Raw results, remove gc=False on cyclic JSON-RPC structs, and normalize/validate dataclass queue identity arguments in framework/queues/_identity.py."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch02:t04"
read_set:
  - "src/py/vertebra/agent/core/jsonrpc.py:60-175"
  - "src/py/vertebra/agent/core/jsonrpc.py:222-360"
  - "src/py/vertebra/framework/queues/_identity.py:1-92"
  - "src/py/tests/unit/agent/core/test_jsonrpc.py:40-115"
  - "src/py/tests/unit/framework/test_queue_task_api_and_di.py:379-425"
files:
  - src/py/vertebra/agent/core/jsonrpc.py
  - src/py/vertebra/framework/queues/_identity.py
tests:
  - src/py/tests/unit/agent/core/test_jsonrpc.py
  - src/py/tests/unit/framework/test_queue_task_api_and_di.py
estimated_loc: 175
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 8a0d5302
sources:
  - id: agent-jsonrpc
    resource: "repo:src/py/vertebra/agent/core/jsonrpc.py::JSONRPCRouter"
    title: "JSON-RPC 2.0 router and envelope parser"
  - id: queue-identity
    resource: "repo:src/py/vertebra/framework/queues/_identity.py::arguments_identity"
    title: "Queue argument uniqueness identity helper"
tags:
  - msgspec
  - jsonrpc
  - queues
  - gc-safety
completed_at: 2026-12-12T20:49:25Z
blocked_reason: null
---

## Objective & Scope Boundary

Adopt `msgspec.Raw` in `src/py/vertebra/agent/core/jsonrpc.py` so `dispatch_payload` skips parsing `params` for unknown methods or invalid envelopes and supports `msgspec.Raw` results (`#345`)[^agent-jsonrpc]. Remove `gc=False` from `JSONRPCError`, `JSONRPCRequest`, and `JSONRPCResponse` (`#344`). Fix `src/py/vertebra/framework/queues/_identity.py` so dataclass arguments are normalized and checked for non-finite floats before hashing (`#339`)[^queue-identity].

Out of scope: Rust `classify_jsonrpc_frame` (`vertebra-py/src/agent.rs`) and queue backend `decode_json` migrations (`ch02:t15`).

## Bounded Read Manifest

- `src/py/vertebra/agent/core/jsonrpc.py:60-175` — `JSONRPCError`, `JSONRPCRequest`, `JSONRPCResponse`, `parse_request`.
- `src/py/vertebra/agent/core/jsonrpc.py:222-360` — `JSONRPCRouter.dispatch` and `dispatch_payload`.
- `src/py/vertebra/framework/queues/_identity.py:1-92` — `_validate_finite_floats` and `arguments_identity`.
- `src/py/tests/unit/agent/core/test_jsonrpc.py:40-115` — single, batch, notification, and error handling tests.
- `src/py/tests/unit/framework/test_queue_task_api_and_di.py:379-425` — `arguments_identity` validation and uniqueness tests.

## Contracts & Edge Cases

1. **`msgspec.Raw` envelope decoding & GC safety (`src/py/vertebra/agent/core/jsonrpc.py`)**[^agent-jsonrpc]:
   - Remove `gc=False` from `JSONRPCError`, `JSONRPCRequest`, and `JSONRPCResponse` (all three carry `Any` fields; keep `CallableShape` `gc=False` since its fields are flat tuples/frozensets of `str` and `bool`).
   - Add private `_RawJSONRPCEnvelope(msgspec.Struct, frozen=True)` with `jsonrpc: Any = None`, `method: Any = None`, `params: msgspec.Raw | msgspec.UnsetType = msgspec.UNSET`, `id: Any = msgspec.UNSET`.
   - In `JSONRPCRouter.dispatch_payload(raw_bytes: bytes, context: Any = None) -> bytes | None`:
     - Keep empty-payload check (`PARSE_ERROR`).
     - Inspect first non-whitespace byte (`stripped = raw_bytes.lstrip()`):
       - When `stripped.startswith(b"{")`: decode via `decode_json(raw_bytes, type=_RawJSONRPCEnvelope)` (catching `msgspec.DecodeError` -> `PARSE_ERROR`).
       - When `stripped.startswith(b"[")`: decode via `decode_json(raw_bytes, type=list[msgspec.Raw])` (catching `msgspec.DecodeError` -> `PARSE_ERROR`), rejecting empty list with `INVALID_REQUEST`, then decoding each batch element via `_parse_raw_envelope(raw_item)` inside `process_entry` (any non-object item maps to `INVALID_REQUEST` without failing the whole batch).
       - Otherwise validate JSON syntax via `decode_json(raw_bytes)` (raising `PARSE_ERROR` on invalid JSON, `INVALID_REQUEST` on valid non-object/non-array JSON like `"hello"` or `42`).
     - `_parse_raw_envelope` validates `id` (absent -> notification, `bool` or non-`(str, int, None)` -> `INVALID_REQUEST`), `jsonrpc == "2.0"`, non-empty `str` `method`.
     - If `self.has_method(method)` is `False`: return `None` for notifications or `METHOD_NOT_FOUND` response IMMEDIATELY without decoding `env.params` (`msgspec.Raw` stays unparsed).
     - When the method IS registered and `env.params is not msgspec.UNSET`: verify `env.params` is a JSON object or null when `require_object_params=True` (rejecting non-object JSON arrays/scalars with `INVALID_PARAMS`), and decode `decode_json(env.params)` right before invoking the handler.
   - Keep `parse_request(data, *, require_object_params=True)` public signature and behavior intact for direct callers (also supporting `isinstance(params, msgspec.Raw)` if a caller passes a `JSONRPCRequest` with raw params).
   - Keep `JSONRPCResponse` supporting `result: Any = None` including `msgspec.Raw` values passed directly through `encode_json_bytes`.
2. **Dataclass queue key normalization (`src/py/vertebra/framework/queues/_identity.py`)**[^queue-identity]:
   - Update `_validate_finite_floats(value: Any) -> None` (or a combined `_normalize_identity_value(value: Any) -> Any`) so it:
     - Rejects non-finite `float` and `Decimal` (`math.isfinite` / `value.is_finite()`) anywhere inside nested containers, `msgspec.Struct` (via `msgspec.inspect.is_struct`), `@dataclass` instances (via `is_dataclass_instance` and `dataclasses.fields`), `attrs` instances (via `is_attrs_instance`), and Pydantic `BaseModel` instances (via `PYDANTIC_INSTALLED`).
     - Normalize `@dataclass` instances (including nested dataclasses inside mappings and sequences) into field-name dictionaries sorted by `encode_json_sorted`. Equivalent dataclass arguments and field-matching dicts then produce identical keys. Any dataclass containing `float("nan")`, `float("inf")`, `-float("inf")`, or `Decimal("NaN")` raises `TaskIdentityError`.

## Test Matrix

- `test_jsonrpc.py`:
  - `dispatch_payload` skips decoding `params` for an unregistered method (verified by spying on `decode_json` or passing a large JSON `params` payload to an unknown method and verifying `METHOD_NOT_FOUND` without parsing `params`).
  - Batch payload mixing valid request, notification, invalid non-object entry, invalid `params` array, and unknown method produces exact JSON-RPC 2.0 responses.
  - `JSONRPCResponse` holding `result=msgspec.Raw(b'{"pre":1}')` serializes verbatim without double-encoding, and cyclic `JSONRPCRequest`/`JSONRPCResponse`/`JSONRPCError` instances collect under `gc.collect()`.
- `test_queue_task_api_and_di.py`:
  - `arguments_identity` accepts nested `@dataclass` arguments and produces identical SHA-256 keys across repeated calls and field-order-independent nested dicts.
  - `arguments_identity` raises `TaskIdentityError` when a `@dataclass` (top-level or nested inside a list/dict/dataclass) contains `math.nan`, `math.inf`, `-math.inf`, or `Decimal("NaN")`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/core/jsonrpc.py src/py/vertebra/framework/queues/_identity.py src/py/tests/unit/agent/core/test_jsonrpc.py src/py/tests/unit/framework/test_queue_task_api_and_di.py
uv run --no-sync ruff format --check src/py/vertebra/agent/core/jsonrpc.py src/py/vertebra/framework/queues/_identity.py src/py/tests/unit/agent/core/test_jsonrpc.py src/py/tests/unit/framework/test_queue_task_api_and_di.py
uv run --no-sync mypy src/py/vertebra/agent/core/jsonrpc.py src/py/vertebra/framework/queues/_identity.py src/py/tests/unit/agent/core/test_jsonrpc.py src/py/tests/unit/framework/test_queue_task_api_and_di.py
uv run --no-sync pytest src/py/tests/unit/agent/core/test_jsonrpc.py src/py/tests/unit/framework/test_queue_task_api_and_di.py -q --tb=short
```

## Acceptance Criteria

- `JSONRPCRouter.dispatch_payload` uses `msgspec.Raw` to defer `params` parsing until after method lookup and envelope validation.
- `JSONRPCError`, `JSONRPCRequest`, and `JSONRPCResponse` run with `gc=True`.
- `arguments_identity` traverses and normalizes dataclass (and Struct/attrs/Pydantic) arguments and rejects non-finite floats inside dataclasses with `TaskIdentityError`.
- All ruff, mypy, and pytest checks exit `0`.
