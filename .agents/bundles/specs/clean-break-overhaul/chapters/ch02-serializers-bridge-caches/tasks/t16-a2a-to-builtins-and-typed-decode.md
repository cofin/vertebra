---
type: Task
id: "ch02:t16"
chapter_id: ch02-serializers-bridge-caches
title: "Replace A2A encode-decode roundtrips with to_json_builtins & typed decode_json"
description: "Replace decode_json(encode_json_bytes(...)) in agent/a2a/models.py and service.py with to_json_builtins, switch agent/a2a/push.py to single-pass typed decode_json, and remove gc=False on cyclic A2A structs."
worksheet_format: compact
status: stable
state: completed
priority: medium
verification_strategy: characterization
depends_on:
  - "ch02:t04"
read_set:
  - "src/py/vertebra/agent/a2a/models.py:210-235"
  - "src/py/vertebra/agent/a2a/models.py:400-415"
  - "src/py/vertebra/agent/a2a/service.py:1680-1695"
  - "src/py/vertebra/agent/a2a/push.py:455-475"
files:
  - src/py/vertebra/agent/a2a/models.py
  - src/py/vertebra/agent/a2a/service.py
  - src/py/vertebra/agent/a2a/push.py
tests:
  - src/py/tests/unit/agent/a2a/test_models.py
  - src/py/tests/unit/agent/a2a/test_push.py
estimated_loc: 75
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 8a0d5302
sources:
  - id: a2a-models
    resource: "repo:src/py/vertebra/agent/a2a/models.py::AgentCard"
    title: "A2A AgentCard and wire models"
  - id: a2a-service
    resource: "repo:src/py/vertebra/agent/a2a/service.py::serialize_struct"
    title: "A2A service struct serialization helper"
  - id: a2a-push
    resource: "repo:src/py/vertebra/agent/a2a/push.py::PushNotificationDispatcher"
    title: "A2A push notification config store"
tags:
  - a2a
  - serializers
  - msgspec
  - gc-safety
completed_at: 2026-12-12T20:54:16Z
blocked_reason: null
---

## Objective & Scope Boundary

Eliminate JSON encode-decode roundtrips in `src/py/vertebra/agent/a2a/models.py` and `service.py` using centralized `to_json_builtins`, replace two-pass `msgspec.convert(decode_json(raw), dict[str, PushNotificationConfig])` in `agent/a2a/push.py` with single-pass typed `decode_json` (`#343`), and remove `gc=False` from `A2ASendOptions` and `A2ATaskPage` (`#344`)[^a2a-models][^a2a-service][^a2a-push].

Out of scope: other A2A modules (`grpc_routes.py`, `sdk.py`, `tasks.py` GC audit lives in `ch02:t25`).

## Bounded Read Manifest

- `src/py/vertebra/agent/a2a/models.py:210-235, 400-415` — `A2ASendOptions`, `A2ATaskPage`, and `AgentCard.to_dict`.
- `src/py/vertebra/agent/a2a/service.py:1680-1695` — `serialize_struct`.
- `src/py/vertebra/agent/a2a/push.py:455-475` — `_load_named_configs`.

## Contracts & Edge Cases

1. **`src/py/vertebra/agent/a2a/models.py`**[^a2a-models]:
   - Replace `card = cast("dict[str, Any]", decode_json(encode_json_bytes(self)))` at line 404 with `card = cast("dict[str, Any]", to_json_builtins(self))`. Keep `version` default and `tenant` cleanup unchanged.
   - Remove `gc=False` from `A2ASendOptions` (`metadata: dict[str, Any] | None`) and `A2ATaskPage` (`tasks: tuple[Task, ...]`).
2. **`src/py/vertebra/agent/a2a/service.py`**[^a2a-service]:
   - Replace `serialize_struct(obj)` body at line 1688 with `return cast("dict[str, Any]", to_json_builtins(obj))`.
3. **`src/py/vertebra/agent/a2a/push.py`**[^a2a-push]:
   - Replace line 467 with `return decode_json(raw, type=dict[str, PushNotificationConfig]) if raw is not None else {}` (single-pass C-level typed decode with zero intermediate untyped dict conversion).

## Test Matrix

- `test_models.py`: `AgentCard.to_dict()` matches exact camelCase JSON wire shape (omitting defaults and null `tenant`), and `A2ASendOptions`/`A2ATaskPage` report `__struct_config__.gc is True`.
- `test_push.py`: `_load_named_configs` with a backing `SyncCacheStore` round-trips `dict[str, PushNotificationConfig]` directly via typed `decode_json`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/a2a/models.py src/py/vertebra/agent/a2a/service.py src/py/vertebra/agent/a2a/push.py
uv run --no-sync ruff format --check src/py/vertebra/agent/a2a/models.py src/py/vertebra/agent/a2a/service.py src/py/vertebra/agent/a2a/push.py
uv run --no-sync mypy src/py/vertebra/agent/a2a/models.py src/py/vertebra/agent/a2a/service.py src/py/vertebra/agent/a2a/push.py
uv run --no-sync pytest src/py/tests/unit/agent/a2a/test_models.py src/py/tests/unit/agent/a2a/test_push.py src/py/tests/unit/agent/a2a/test_service.py -q --tb=short
```

## Acceptance Criteria

- Zero `decode_json(encode_json_bytes(...))` or `msgspec.convert(decode_json(...))` calls remain in `agent/a2a/{models,service,push}.py`.
- `A2ASendOptions` and `A2ATaskPage` run with `gc=True`.
- All ruff, mypy, and pytest checks exit `0`.
