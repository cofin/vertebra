---
type: Task
id: "ch06:t24"
chapter_id: ch06-monolith-rewrites
title: "Convert agent/a2a/service.py into service/{__init__,streaming,v03,core}.py"
description: "Convert agent/a2a/service.py into a same-name package extracting hub wire streaming and A2A 0.3 JSON-RPC handlers into dedicated submodules, keeping all exports intact, and retargeting test_routes.py and test_service.py monkeypatches to defining submodules."
worksheet_format: compact
status: stable
state: in_progress
priority: medium
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/agent/a2a/service.py:90-145"
  - "src/py/vertebra/agent/a2a/service.py:245-275"
  - "src/py/vertebra/agent/a2a/service.py:759-1035"
  - "src/py/vertebra/agent/a2a/service.py:1054-1225"
  - "src/py/vertebra/agent/a2a/service.py:1475-1713"
  - "src/py/tests/unit/agent/a2a/test_routes.py:720-738"
  - "src/py/tests/unit/agent/a2a/test_routes.py:1275-1342"
  - "src/py/tests/unit/agent/a2a/test_service.py:630-646"
  - "src/py/tests/unit/agent/a2a/test_service.py:710-720"
files:
  - src/py/vertebra/agent/a2a/service.py
  - src/py/vertebra/agent/a2a/service/__init__.py
  - src/py/vertebra/agent/a2a/service/streaming.py
  - src/py/vertebra/agent/a2a/service/v03.py
  - src/py/vertebra/agent/a2a/service/core.py
tests:
  - src/py/tests/unit/agent/a2a/test_service.py
  - src/py/tests/unit/agent/a2a/test_routes.py
estimated_loc: 255
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: a2a-service
    resource: "repo:src/py/vertebra/agent/a2a/service.py::A2AService"
    title: "A2A 1.0 and 0.3 task service monolith"
tags:
  - refactoring
  - python
  - a2a
  - modularity
---

# Task ch06:t24 — Convert agent/a2a/service.py into service/{__init__,streaming,v03,core}.py

## Objective & Scope Boundary

Convert `src/py/vertebra/agent/a2a/service.py` into a same-name package `src/py/vertebra/agent/a2a/service/` by extracting hub wire streaming (`streaming.py`) and A2A 0.3 JSON-RPC handlers (`v03.py`), retargeting test monkeypatches in `test_routes.py` and `test_service.py` to `service.streaming` and `service.v03`, and deleting `service.py`[^a2a-service]. Place `A2AService` in `core.py` (with execution/card/A2UI logic extracted in `ch06:t25`) and re-export all public and sibling-imported symbols (`HUB_WIRE`, `HubWireRequest`, `serialize_struct`) from `__init__.py`.

## Bounded Read Manifest

- `src/py/vertebra/agent/a2a/service.py:90-145` — `__all__`, error constants, `HUB_WIRE`, `get_owner_key`, `A2AService.__slots__`.
- `src/py/vertebra/agent/a2a/service.py:245-275` — `hub_broker` property calling `hub_transport_ready()` and `hub_stream_broker(...)`.
- `src/py/vertebra/agent/a2a/service.py:759-1035` — A2A 0.3 JSON-RPC methods (`handle_payload`, `handle_decoded`, `execute_task_flow`, `stream_message*`, `handle_message_*`, `handle_tasks_*`, `handle_push_*`, `handle_extended_card`).
- `src/py/vertebra/agent/a2a/service.py:1054-1225` and `:1475-1713` — frame replay, hub topic tracking, `HubWireRequest`, `serialize_struct`, and `_SettlementWake`.
- `src/py/tests/unit/agent/a2a/test_routes.py:720-738`, `src/py/tests/unit/agent/a2a/test_routes.py:1275-1342`, `src/py/tests/unit/agent/a2a/test_service.py:630-646`, and `src/py/tests/unit/agent/a2a/test_service.py:710-720` — `decode_json`, `encode_json_bytes`, `hub_transport_ready`, and `HubCapture(monkeypatch, service_module)` (`a2a_hub` fixture) monkeypatches.

## Contracts & Edge Cases

- `src/py/vertebra/agent/a2a/service/streaming.py`:
  - Own `HUB_WIRE`, `HubWireRequest`, `_SettlementWake`, `resolve_hub_broker` (housing the sole `hub_transport_ready()` and `hub_stream_broker(...)` lookup delegated from `A2AService.hub_broker`), and hub wire/replay helpers (`open_wire_stream`, `close_wire_stream`, `attach_wire_stream`, `publish_event`, `publish_wire`, `track_topic`, `decode_update`, `close_stream`, `replay_from`, `task_updates`, `follow_updates`, `poll_updates`, `message_frames`, `frames_as_bytes`).
- `src/py/vertebra/agent/a2a/service/v03.py`:
  - Own A2A 0.3 JSON-RPC handler helpers operating on `service: A2AService` (`handle_payload`, `handle_decoded`, `execute_task_flow`, `stream_message_hub`, `stream_message`, `stream_resubscribe`, `handle_message_send`, `handle_message_stream`, `handle_tasks_get`, `handle_tasks_list`, `handle_tasks_cancel`, `handle_tasks_resubscribe`, `handle_push_set`, `handle_push_get`, `handle_push_list`, `handle_push_delete`, `handle_extended_card`, `_v03_message`).
- `src/py/vertebra/agent/a2a/service/core.py`:
  - Own `get_owner_key`, `serialize_struct`, error constants, and `A2AService` (with explicit `__slots__`, delegating `hub_broker`, streaming, and v0.3 handlers while holding execution/card/A2UI logic until `ch06:t25`).
- `src/py/vertebra/agent/a2a/service/__init__.py`:
  - Re-export all 10 `__all__` symbols plus `HUB_WIRE`, `HubWireRequest`, and `serialize_struct` consumed by `agent/a2a/routes.py`, `agent/a2a/sdk.py`, `agent/bridges/mcp.py`, and `cli/ai/a2a.py`.
- Retarget monkeypatches in A2A tests to the defining submodules:
  - `src/py/tests/unit/agent/a2a/test_routes.py:729`: retarget `monkeypatch.setattr(service_module, "decode_json", counting)` to `vertebra.agent.a2a.service.v03` (where `handle_payload` decodes JSON).
  - `src/py/tests/unit/agent/a2a/test_routes.py:1281,1335`: retarget `monkeypatch.setattr(service_module, "hub_transport_ready", lambda: True)` to `vertebra.agent.a2a.service.streaming` (where `resolve_hub_broker` checks `hub_transport_ready`).
  - `src/py/tests/unit/agent/a2a/test_service.py:637-638` and `:715`: retarget `monkeypatch.setattr(service_module, "encode_json_bytes", counting_encode)`, `monkeypatch.setattr(service_module, "decode_json", counting_decode)`, and `HubCapture(monkeypatch, service_module)` at line `715` (the `a2a_hub` fixture used by the 5 hub tests at lines `719`, `731`, `756`, `788`, and `805`, where `HubCapture.__enter__` patches `hub_transport_ready` at `src/py/tests/unit/agent/_sse.py:99`) to `vertebra.agent.a2a.service.streaming` (where `publish_event`, `decode_update`, and `resolve_hub_broker` live; updating the line `14` import to `from vertebra.agent.a2a.service import streaming as service_module` retargets all three sites cleanly).
- Delete `src/py/vertebra/agent/a2a/service.py`. Zero inline `#` comments.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Caller import parity | Import `A2AService`, `HUB_WIRE`, `HubWireRequest`, `serialize_struct`, `get_owner_key` from `vertebra.agent.a2a.service` | All resolve identically with zero production caller changes |
| A2A service and routes suites | Run `test_service.py` and `test_routes.py` | All A2A 1.0, A2A 0.3, single-decode, hub wire, and push tests pass |
| Static checks | Run `ruff check`, `mypy`, and `pyright` on `agent/a2a/service/` | Zero errors |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/a2a/service/ src/py/tests/unit/agent/a2a/test_routes.py src/py/tests/unit/agent/a2a/test_service.py
uv run --no-sync mypy src/py/vertebra/agent/a2a/service/
uv run --no-sync pyright src/py/vertebra/agent/a2a/service/
uv run --no-sync pytest src/py/tests/unit/agent/a2a/test_service.py src/py/tests/unit/agent/a2a/test_routes.py -q --tb=short
```

## Acceptance Criteria

- `agent/a2a/service.py` is deleted and replaced by `agent/a2a/service/{__init__,streaming,v03,core}.py`.
- All public and sibling-imported symbols remain exported from `vertebra.agent.a2a.service`, and `test_routes.py` plus `test_service.py` retarget monkeypatches to `service.v03` and `service.streaming`.
- All static checks and both A2A test suites pass.

Keep shared ownership and serialization helpers in a dependency-free module to avoid circular imports.
