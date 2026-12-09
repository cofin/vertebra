---
type: Task
id: "ch01-naming-sweep:t20"
chapter_id: ch01-naming-sweep
title: "Remove Msgspec* prefixes across web extensions and rename Litestar MCP/store classes"
description: "Rename MsgspecJSON* and MsgspecView across Django, FastAPI, Starlette, and Flask, rename Litestar JSONRPCFrameAccelerator and ObjectStoreLitestarStore, and update HostBindingSpec keys and plugin tests."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: characterization
depends_on:
  - "ch01-naming-sweep:t08"
  - "ch01-naming-sweep:t17"
read_set:
  - "src/py/vertebra/extensions/django/__init__.py:15-190"
  - "src/py/vertebra/extensions/django/drf.py:15-95"
  - "src/py/vertebra/extensions/django/ninja.py:15-115"
  - "src/py/vertebra/extensions/django/fastpath.py:1-50"
  - "src/py/vertebra/extensions/fastapi/responses.py:1-47"
  - "src/py/vertebra/extensions/fastapi/fastpath.py:65-85"
  - "src/py/vertebra/extensions/starlette/responses.py:1-47"
  - "src/py/vertebra/extensions/flask/json_provider.py:1-85"
  - "src/py/vertebra/extensions/litestar/mcp/accelerator.py:1-45"
  - "src/py/vertebra/extensions/litestar/store.py:470-605"
  - "src/py/vertebra/server/_fastpath_core.py:50-75"
files:
  - src/py/vertebra/extensions/django/__init__.py
  - src/py/vertebra/extensions/django/drf.py
  - src/py/vertebra/extensions/django/fastpath.py
  - src/py/vertebra/extensions/django/ninja.py
  - src/py/vertebra/extensions/fastapi/__init__.py
  - src/py/vertebra/extensions/fastapi/config.py
  - src/py/vertebra/extensions/fastapi/fastpath.py
  - src/py/vertebra/extensions/fastapi/plugin.py
  - src/py/vertebra/extensions/fastapi/responses.py
  - src/py/vertebra/extensions/starlette/__init__.py
  - src/py/vertebra/extensions/starlette/responses.py
  - src/py/vertebra/extensions/flask/__init__.py
  - src/py/vertebra/extensions/flask/config.py
  - src/py/vertebra/extensions/flask/json_provider.py
  - src/py/vertebra/extensions/flask/plugin.py
  - src/py/vertebra/extensions/litestar/__init__.py
  - src/py/vertebra/extensions/litestar/mcp/__init__.py
  - src/py/vertebra/extensions/litestar/mcp/accelerator.py
  - src/py/vertebra/extensions/litestar/store.py
  - src/py/vertebra/server/_fastpath_core.py
tests:
  - src/py/tests/unit/extensions/django/test_plugin.py
  - src/py/tests/unit/extensions/fastapi/test_plugin.py
  - src/py/tests/unit/extensions/starlette/test_plugin.py
  - src/py/tests/unit/extensions/flask/test_plugin.py
  - src/py/tests/unit/extensions/litestar/test_mcp.py
  - src/py/tests/unit/extensions/litestar/test_plugin.py
estimated_loc: 165
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-django-drf
    resource: src/py/vertebra/extensions/django/drf.py
    title: "Django REST Framework JSON renderer and parser"
  - id: src-fastapi-resp
    resource: src/py/vertebra/extensions/fastapi/responses.py
    title: "FastAPI JSONResponse host binding"
  - id: src-litestar-store
    resource: src/py/vertebra/extensions/litestar/store.py
    title: "Litestar object-store KV adapter"
tags:
  - naming
  - python
  - web
  - extensions
---

# Task t20 — Remove Msgspec* prefixes across web extensions and rename Litestar MCP/store classes

## Objective & Scope Boundary

Remove all `Msgspec*` prefixes across Django [^src-django-drf], FastAPI [^src-fastapi-resp], Starlette, and Flask, rename Litestar `JSONRPCFrameAccelerator` -> `JSONRPCFrameClassifier` and `ObjectStoreLitestarStore` -> `ObjectKVStore` [^src-litestar-store], and update `SyncBrokerTransport`, `AsyncBrokerTransport`, and `SharedQueueBackend` assertions in `fastapi/test_plugin.py`. Leave `FastPath` -> `DirectRouteDispatcher` and `test_exports.py` for `t21`. Do not alter upstream `starlette.testclient.TestClient` or `litestar.testing.TestClient` imports in extension tests.

## Bounded Read Manifest

- `src/py/vertebra/extensions/django/{__init__,drf,ninja,fastpath}.py` — `MsgspecJSONRenderer`, `MsgspecJSONParser`, `NinjaMsgspecRenderer`, `NinjaMsgspecParser`, `MsgspecView`, and string import paths in `drf.py:31-32` and `ninja.py:90,94`.
- `src/py/vertebra/extensions/{fastapi,starlette}/responses.py` and `fastapi/{__init__,config,plugin,fastpath}.py`, `starlette/__init__.py` — `MsgspecJSONResponse`, `_MsgspecJSONResponseImpl`, `HostBindingSpec` keys, and response-class allowlist at `fastapi/fastpath.py:74`.
- `src/py/vertebra/extensions/flask/{__init__,config,json_provider,plugin}.py` — `MsgspecJSONProvider`, `_MsgspecJSONProviderMixin`, and `HostBindingSpec` key at `json_provider.py:76`.
- `src/py/vertebra/extensions/litestar/{__init__,store,mcp/__init__,mcp/accelerator}.py` — `JSONRPCFrameAccelerator`, `ObjectStoreLitestarStore`, `_ObjectStoreLitestarStoreImpl`, and `HostBindingSpec` key at `store.py:596`.
- `src/py/vertebra/server/_fastpath_core.py:50-75` — `MsgspecJSONResponse` host-response tuple entries at lines `61-62`.

## Contracts & Edge Cases

- Rename all 12 web extension classes with zero aliases:
  - `MsgspecJSONRenderer` -> `JSONRenderer` (update `_RENDERER_IMPORT_PATH` in `django/drf.py:31`)
  - `MsgspecJSONParser` -> `JSONParser` (update `_PARSER_IMPORT_PATH` in `django/drf.py:32`)
  - `NinjaMsgspecRenderer` -> `NinjaJSONRenderer` (update setting string in `django/ninja.py:90,94`)
  - `NinjaMsgspecParser` -> `NinjaJSONParser`
  - `MsgspecView` -> `StructuredView`
  - `MsgspecJSONResponse` -> `JSONResponse` (update `HostBindingSpec` dict key `"JSONResponse"` in `fastapi/responses.py:38` and `starlette/responses.py:38`, keep `host_attr="JSONResponse"`, deduplicate `fastapi/fastpath.py:74` set to `{"JSONResponse", "ORJSONResponse", "UJSONResponse"}`, update `server/_fastpath_core.py:61-62` to `("JSONResponse",)`)
  - `_MsgspecJSONResponseImpl` -> `_JSONResponseImpl`
  - `MsgspecJSONProvider` -> `JSONProvider` (update `HostBindingSpec` dict key `"JSONProvider"` in `flask/json_provider.py:76`, keep `host_attr="JSONProvider"`)
  - `_MsgspecJSONProviderMixin` -> `_JSONProviderMixin`
  - `JSONRPCFrameAccelerator` -> `JSONRPCFrameClassifier`
  - `ObjectStoreLitestarStore` -> `ObjectKVStore` (update `HostBindingSpec` dict key `"ObjectKVStore"` in `litestar/store.py:596` and `cast("ObjectKVStore", child)` at line `476`)
  - `_ObjectStoreLitestarStoreImpl` -> `_ObjectKVStoreImpl`
- Update `SyncSHMBrokerTransport` -> `SyncBrokerTransport` (lines `55`, `725`), `AsyncSHMBrokerTransport` -> `AsyncBrokerTransport` (lines `53`, `723`, `749`), `MsgspecView as DjangoMsgspecView` -> `StructuredView as DjangoStructuredView` (line `58`), and `SHMQueueBackend` -> `SharedQueueBackend` (lines `77`, `952`, `1055`) in `tests/unit/extensions/fastapi/test_plugin.py`.
- Alias upstream host response and JSON provider imports in tests to avoid Ruff `F811` redefinition errors once `MsgspecJSONResponse` -> `JSONResponse` and `MsgspecJSONProvider` -> `JSONProvider`:
  - `tests/unit/extensions/fastapi/test_plugin.py:38`: import `JSONResponse as StarletteJSONResponse` from `starlette.responses` and update upstream references (`623`, `829-830`, `1383`).
  - `tests/unit/extensions/starlette/test_plugin.py:33`: import `JSONResponse as StarletteJSONResponse` from `starlette.responses` and update upstream references (`465-466`, `491`, `601-612`, `912`, `940-941`).
  - `tests/unit/extensions/flask/test_plugin.py:29`: import `JSONProvider as FlaskJSONProvider` from `flask.json.provider` and update upstream `isinstance` check (`1208`).

## Test Matrix

- Django, FastAPI, Starlette, Flask, and Litestar plugin and MCP unit test suites.
- Ruff check across all five framework extension packages.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/django/test_plugin.py src/py/tests/unit/extensions/fastapi/test_plugin.py src/py/tests/unit/extensions/starlette/test_plugin.py src/py/tests/unit/extensions/flask/test_plugin.py src/py/tests/unit/extensions/litestar/test_mcp.py src/py/tests/unit/extensions/litestar/test_plugin.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions/django/ src/py/vertebra/extensions/fastapi/ src/py/vertebra/extensions/starlette/ src/py/vertebra/extensions/flask/ src/py/vertebra/extensions/litestar/
```

## Acceptance Criteria

- Zero occurrences of `Msgspec*`, `JSONRPCFrameAccelerator`, or `ObjectStoreLitestarStore` remain across web extensions or tests.
- All `HostBindingSpec` lazy subclass lookups (`JSONResponse`, `JSONProvider`, `ObjectKVStore`) resolve cleanly with host frameworks installed.
- All verification commands exit `0`.

[^src-django-drf]: `src/py/vertebra/extensions/django/drf.py` — Django REST Framework JSON renderer and parser.
[^src-fastapi-resp]: `src/py/vertebra/extensions/fastapi/responses.py` — FastAPI JSONResponse host binding.
[^src-litestar-store]: `src/py/vertebra/extensions/litestar/store.py` — Litestar object-store KV adapter.
