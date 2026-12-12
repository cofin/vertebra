---
type: Task
id: "ch02:t24"
chapter_id: ch02-serializers-bridge-caches
title: "Audit explicit gc=False structs & is_struct checks across vertebra.extensions"
description: "Remove gc=False from all 27 remaining cyclic-capable structs across apex, django, fastapi, flask, grpc, litestar, and starlette extensions and adopt msgspec.inspect.is_struct/is_struct_type."
worksheet_format: compact
status: stable
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch02:t01"
  - "ch02:t02"
read_set:
  - "src/py/vertebra/extensions/_web/wsgi_shared.py:25-35"
  - "src/py/vertebra/extensions/apex/bridge.py:32-48"
  - "src/py/vertebra/extensions/apex/bridge.py:146-176"
  - "src/py/vertebra/extensions/apex/openapi.py:39-66"
  - "src/py/vertebra/extensions/apex/session.py:56-98"
  - "src/py/vertebra/extensions/django/config.py:14-29"
  - "src/py/vertebra/extensions/django/fastpath.py:74-92"
  - "src/py/vertebra/extensions/django/router.py:40-56"
  - "src/py/vertebra/extensions/fastapi/config.py:10-28"
  - "src/py/vertebra/extensions/fastapi/dependencies.py:53-108"
  - "src/py/vertebra/extensions/fastapi/router.py:47-65"
  - "src/py/vertebra/extensions/flask/config.py:14-30"
  - "src/py/vertebra/extensions/flask/fastpath.py:27-45"
  - "src/py/vertebra/extensions/flask/mail.py:33-48"
  - "src/py/vertebra/extensions/flask/router.py:60-76"
  - "src/py/vertebra/extensions/grpc/proto.py:68-78"
  - "src/py/vertebra/extensions/grpc/registry.py:398-406"
  - "src/py/vertebra/extensions/grpc/registry.py:532-540"
  - "src/py/vertebra/extensions/grpc/status.py:62-98"
  - "src/py/vertebra/extensions/litestar/config.py:8-24"
  - "src/py/vertebra/extensions/litestar/fastpath.py:64-82"
  - "src/py/vertebra/extensions/litestar/mcp/a2a.py:18-32"
  - "src/py/vertebra/extensions/litestar/router.py:36-52"
  - "src/py/vertebra/extensions/starlette/config.py:10-26"
  - "src/py/vertebra/extensions/starlette/fastpath.py:50-68"
  - "src/py/vertebra/extensions/starlette/fastpath.py:220-230"
  - "src/py/vertebra/extensions/starlette/router.py:33-50"
files:
  - src/py/vertebra/extensions/_web/wsgi_shared.py
  - src/py/vertebra/extensions/apex/bridge.py
  - src/py/vertebra/extensions/apex/openapi.py
  - src/py/vertebra/extensions/apex/session.py
  - src/py/vertebra/extensions/django/config.py
  - src/py/vertebra/extensions/django/fastpath.py
  - src/py/vertebra/extensions/django/router.py
  - src/py/vertebra/extensions/fastapi/config.py
  - src/py/vertebra/extensions/fastapi/dependencies.py
  - src/py/vertebra/extensions/fastapi/router.py
  - src/py/vertebra/extensions/flask/config.py
  - src/py/vertebra/extensions/flask/fastpath.py
  - src/py/vertebra/extensions/flask/mail.py
  - src/py/vertebra/extensions/flask/router.py
  - src/py/vertebra/extensions/grpc/proto.py
  - src/py/vertebra/extensions/grpc/registry.py
  - src/py/vertebra/extensions/grpc/status.py
  - src/py/vertebra/extensions/litestar/config.py
  - src/py/vertebra/extensions/litestar/fastpath.py
  - src/py/vertebra/extensions/litestar/mcp/a2a.py
  - src/py/vertebra/extensions/litestar/router.py
  - src/py/vertebra/extensions/starlette/config.py
  - src/py/vertebra/extensions/starlette/fastpath.py
  - src/py/vertebra/extensions/starlette/router.py
tests:
  - src/py/tests/unit/extensions/grpc/test_routes.py
  - src/py/tests/unit/extensions/litestar/test_fastpath.py
estimated_loc: 80
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 8a0d5302
sources:
  - id: grpc-status
    resource: "repo:src/py/vertebra/extensions/grpc/status.py::GrpcContext"
    title: "gRPC context and method specification structs"
  - id: litestar-fastpath
    resource: "repo:src/py/vertebra/extensions/litestar/fastpath.py::CompiledRoute"
    title: "Litestar compiled fastpath route struct"
tags:
  - gc-safety
  - msgspec
  - extensions
  - grpc
completed_at: 2026-12-12T21:01:37Z
blocked_reason: null
---

## Objective & Scope Boundary

Remove explicit `gc=False` from all 27 remaining cyclic-capable structs across `src/py/vertebra/extensions/{apex,django,fastapi,flask,grpc,litestar,starlette}` (`#344`) and adopt `msgspec.inspect.is_struct` / `is_struct_type` in `src/py/vertebra/extensions/grpc/proto.py`, `src/py/vertebra/extensions/grpc/registry.py`, `src/py/vertebra/extensions/starlette/fastpath.py`, and `src/py/vertebra/extensions/_web/wsgi_shared.py` (`#345`)[^grpc-status][^litestar-fastpath].

Out of scope: `fastapi/fastpath.py` (`ch02:t12`), `broker/dbrpc.py` (`ch02:t07`), `alchemy/cache.py` (`ch02:t13`), `django/orm.py` (`ch02:t11`), `django/db/backends/__init__.py` (`ch02:t20`), and `sqlspec/*` (`ch02:t11`, `ch02:t20`).

## Bounded Read Manifest

Read only the targeted class headers and `isinstance`/`issubclass` lines listed in `read_set`.

## Contracts & Edge Cases

1. **Remove `gc=False` from the 27 audited cyclic-capable extension structs (`#344`)**:
   - `src/py/vertebra/extensions/apex/bridge.py:35` (`ApexIslandSpec`), `src/py/vertebra/extensions/apex/bridge.py:150` (`ApexOfflineMutation`), `src/py/vertebra/extensions/apex/bridge.py:167` (`ApexOfflineSyncResult` — holds `updated_context: ApexSessionContext`), `src/py/vertebra/extensions/apex/openapi.py:42` (`ORDSEndpointSpec`), `src/py/vertebra/extensions/apex/openapi.py:54` (`DualityViewSpec`), `src/py/vertebra/extensions/apex/session.py:59` (`ApexSessionContext`), `src/py/vertebra/extensions/apex/session.py:86` (`ApexHandoffClaims`).
   - `src/py/vertebra/extensions/django/config.py:17` (`VertebraConfig` — holds `mcp: MCPConfig | None`), `src/py/vertebra/extensions/django/fastpath.py:77` (`CompiledRoute`), `src/py/vertebra/extensions/django/router.py:43` (`RouteEntry`).
   - `src/py/vertebra/extensions/fastapi/config.py:12` (`VertebraConfig`), `src/py/vertebra/extensions/fastapi/dependencies.py:56` (`CompiledDependantNode`), `src/py/vertebra/extensions/fastapi/dependencies.py:93` (`CompiledDependantPlan`), `src/py/vertebra/extensions/fastapi/router.py:50` (`ExtractedRoute`).
   - `src/py/vertebra/extensions/flask/config.py:17` (`VertebraConfig`), `src/py/vertebra/extensions/flask/fastpath.py:30` (`CompiledRoute`), `src/py/vertebra/extensions/flask/mail.py:36` (`MailMessage`), `src/py/vertebra/extensions/flask/router.py:63` (`RouteEntry`).
   - `src/py/vertebra/extensions/grpc/status.py:65` (`GrpcContext`), `src/py/vertebra/extensions/grpc/status.py:84` (`GrpcMethodSpec`).
   - `src/py/vertebra/extensions/litestar/config.py:10` (`VertebraConfig`), `src/py/vertebra/extensions/litestar/fastpath.py:67` (`CompiledRoute`), `src/py/vertebra/extensions/litestar/mcp/a2a.py:21` (`LitestarA2AMount` — holds `agent_card`, `request_handler`, `config`), `src/py/vertebra/extensions/litestar/router.py:39` (`ExtractedRoute`).
   - `src/py/vertebra/extensions/starlette/config.py:12` (`VertebraConfig`), `src/py/vertebra/extensions/starlette/fastpath.py:53` (`CompiledRoute`), `src/py/vertebra/extensions/starlette/router.py:36` (`ExtractedRoute`).
2. **Adopt `is_struct` / `is_struct_type` (`#345`)**:
   - `src/py/vertebra/extensions/_web/wsgi_shared.py:29`, `src/py/vertebra/extensions/grpc/proto.py:73`, `src/py/vertebra/extensions/grpc/registry.py:401`, `src/py/vertebra/extensions/grpc/registry.py:535`: replace `isinstance(..., type) and issubclass(..., msgspec.Struct)` with `is_struct_type(...)`.
   - `src/py/vertebra/extensions/starlette/fastpath.py:224`: replace `isinstance(response, (dict, list, msgspec.Struct))` with `isinstance(response, (dict, list)) or is_struct(response)`.

## Test Matrix

- `test_routes.py` (gRPC) and `test_fastpath.py` (Litestar):
  - `GrpcContext`, `GrpcMethodSpec`, and `Litestar` `CompiledRoute` report `__struct_config__.gc is True` and collect cyclic metadata references under `gc.collect()`.
  - Existing gRPC and Litestar fastpath suites pass unchanged.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/_web/wsgi_shared.py src/py/vertebra/extensions/grpc/proto.py src/py/vertebra/extensions/grpc/registry.py src/py/vertebra/extensions/grpc/status.py src/py/vertebra/extensions/litestar/fastpath.py src/py/vertebra/extensions/starlette/fastpath.py
uv run --no-sync mypy src/py/vertebra/extensions/_web/wsgi_shared.py src/py/vertebra/extensions/grpc/status.py src/py/vertebra/extensions/litestar/fastpath.py src/py/vertebra/extensions/starlette/fastpath.py
uv run --no-sync pytest src/py/tests/unit/extensions/grpc/test_routes.py src/py/tests/unit/extensions/litestar/test_fastpath.py src/py/tests/unit/extensions/starlette/test_plugin.py src/py/tests/unit/extensions/flask/test_plugin.py src/py/tests/unit/extensions/apex/test_apex.py -q --tb=short
```

## Acceptance Criteria

- All 27 audited cyclic-capable extension structs run with `gc=True`.
- `grpc/proto.py`, `grpc/registry.py`, `starlette/fastpath.py`, and `_web/wsgi_shared.py` use `msgspec.inspect.is_struct` / `is_struct_type`.
- All ruff, mypy, and pytest checks exit `0`.
