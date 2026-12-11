---
type: Task
id: "native-websocket-routes:ch01:t14"
chapter_id: ch01-native-routes
title: AsyncAPI channels and OpenAPI exclusion
description: Document WebSocket routes as AsyncAPI channels using receives and sends when set and the existing inference otherwise, keep the connection and DI parameters out of payloads, honour include_in_schema, and keep WebSocket routes out of OpenAPI.
status: draft
state: completed
priority: P2
verification_strategy: tdd
worksheet_format: compact
depends_on: ["native-websocket-routes:ch01:t03"]
read_set:
  - .agents/bundles/specs/native-websocket-routes/spec.md
  - src/py/vertebra/framework/asyncapi.py
  - src/py/vertebra/framework/openapi.py
  - src/py/tests/unit/framework/test_openapi_asyncapi_plugins.py
files:
  - src/py/vertebra/framework/asyncapi.py
  - src/py/vertebra/framework/openapi.py
  - src/py/tests/unit/framework/test_openapi_asyncapi_plugins.py
tests:
  - src/py/tests/unit/framework/test_openapi_asyncapi_plugins.py
estimated_loc: 110
plan_revision: 3
plan_commit: fca54f3a7
claimed_by: null
claimed_at: null
commit: 43b67e67b
last_verified_at: "2026-12-11T12:30:00Z"
last_verified_commit: ff02dbd79
verification_evidence: "test_openapi_asyncapi_plugins.py 31 passed; ruff, mypy clean"
sources:
  - id: asyncapi
    resource: repo:src/py/vertebra/framework/asyncapi.py::AsyncAPIPlugin
    title: "receive_route channel discovery and skipped annotations"
  - id: openapi
    resource: repo:src/py/vertebra/framework/openapi.py::OpenAPIPlugin
    title: "receive_route operation recording"
tags: [asyncapi, openapi, websocket]
---

## Objective & Scope Boundary

Meet the documentation half of R11 [^asyncapi]. `asyncapi.py` keeps its existing `from __future__ import annotations`; no new module adds one.

## Bounded Read Manifest

- `asyncapi.py`: `receive_route`, `_REALTIME_METHODS`, `_inspect_handler_schemas`, `_is_skipped_receive_annotation`, `_annotation_to_json_schema`.
- `openapi.py`: `receive_route` [^openapi].

## Contracts & Edge Cases

- `AsyncAPIPlugin.receive_route`:
  - Returns early when `include_in_schema` is false.
  - With `route.websocket.receives` or `sends` set, builds those schemas with `_annotation_to_json_schema` and skips payload inference. Path-parameter schemas stay.
  - Without them, keeps the existing inference, and skips `WebSocketConnectAuthorization` and DI-marker parameters as payload candidates in addition to `WebSocket`.
- `OpenAPIPlugin.receive_route` returns early for `WEBSOCKET` routes.

## Test Matrix

| Test | Asserts |
| --- | --- |
| `test_asyncapi_documents_native_route_with_message_types` | Address `/rooms/{room_id}`, int parameter schema, receive and send schemas |
| `test_asyncapi_native_route_without_types_has_no_dependency_payload` | `TypeDependency` parameter absent from payloads |
| `test_asyncapi_skips_excluded_websocket_route` | No channel |
| `test_openapi_omits_websocket_routes` | No path entry |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/asyncapi.py src/py/vertebra/framework/openapi.py src/py/tests/unit/framework/test_openapi_asyncapi_plugins.py
uv run --no-sync ruff format --check src/py/vertebra/framework/asyncapi.py src/py/vertebra/framework/openapi.py src/py/tests/unit/framework/test_openapi_asyncapi_plugins.py
uv run --no-sync mypy src/py/vertebra/framework/asyncapi.py src/py/vertebra/framework/openapi.py
uv run --no-sync pytest src/py/tests/unit/framework/test_openapi_asyncapi_plugins.py -q --tb=short
```

## Acceptance Criteria

- Matrix tests pass; existing AsyncAPI and OpenAPI tests pass unchanged.

## Notes & Discoveries

- `WebSocketConnectAuthorization` never produced an inferred payload because its schema does not build; the explicit skip keeps it out if that changes. `X | None` annotations unwrap before the skip check.

[^asyncapi]: repo:src/py/vertebra/framework/asyncapi.py::AsyncAPIPlugin
[^openapi]: repo:src/py/vertebra/framework/openapi.py::OpenAPIPlugin
