# Planner Notes: ch06-host-frameworks

## Files Written

- `chapters/ch06-host-frameworks/spec.md`
- `chapters/ch06-host-frameworks/tasks/t01-remove-asgi-scope-guards.md`
- `chapters/ch06-host-frameworks/tasks/t02-litestar-own-type-guards.md`
- `chapters/ch06-host-frameworks/tasks/t03-web-own-type-guards.md`
- `chapters/ch06-host-frameworks/tasks/t04-asgi-fastpath-base.md`
- `chapters/ch06-host-frameworks/tasks/t05-wsgi-fastpath-base.md`
- `chapters/ch06-host-frameworks/tasks/t06-asgi-plugin-finalize-and-headers.md`
- `chapters/ch06-host-frameworks/tasks/t07-host-base-binder-helper.md`
- `chapters/ch06-host-frameworks/tasks/t08-host-base-binder-litestar.md`
- `chapters/ch06-host-frameworks/tasks/t09-litestar-autowire-once.md`
- `chapters/ch06-host-frameworks/tasks/t10-django-wrapper-dedup.md`
- `chapters/ch06-host-frameworks/tasks/t12-audit-litestar-queues.md`
- `chapters/ch06-host-frameworks/tasks/t14-audit-django-modules.md`
- `chapters/ch06-host-frameworks/tasks/t17-split-litestar-fastpath.md`
- `chapters/ch06-host-frameworks/tasks/t18-move-litestar-run-command.md`
- `chapters/ch06-host-frameworks/tasks/t19-split-grpc-package.md`
- `chapters/ch06-host-frameworks/tasks/t20-split-web-asgi-starlette.md`
- `chapters/ch06-host-frameworks/tasks/t21-layout-asgi-hosts.md`
- `chapters/ch06-host-frameworks/tasks/t22-layout-wsgi-and-other-hosts.md`
- `chapters/ch06-host-frameworks/tasks/t23-remove-host-missing-stand-ins.md`
- `chapters/ch06-host-frameworks/tasks/t24-split-sync-async-store-methods.md`
- `chapters/ch06-host-frameworks/tasks/t25-unify-flask-django-dispatch.md`
- `chapters/ch06-host-frameworks/tasks/t27-docs-and-changelog.md`

## Task Summaries

- t01: Delete `hasattr(scope, "get")` ternaries in seven fastpath and plugin files, collapse CORS narrowing and asserts, and remove redundant triple `method.upper()` on the Starlette fastpath.
- t02: Type Litestar `offload_middlewares` config; call `RouterTable.match_with_params` directly; delete `_fallback_match_with_params`, `_get_scope_state_cls`, and the duplicate `max_body_size` check at `litestar/fastpath.py:271`.
- t03: Add `OffloadToggles` protocol in `_web`; read own `MsgspecJSONResponse`, `ExtractedRoute.regex_pattern`, and `RouteCompiler._app` directly.
- t04: `AsgiFastPathBase` in `_web/fastpath_base.py` for Litestar, Starlette, and FastAPI `FastPath`; cache `self._app_router` in `__init__`/`bind_app` instead of per-request `getattr(self._app, "router", None)`.
- t05: `WsgiFastPathBase` in new `_web/wsgi_fastpath.py` for Flask and Django skeletons, caching the fallback callable in a `__slots__` attribute rather than invoking a subclass hook per request; dispatch bodies unchanged.
- t06: One `_finalize` per Starlette and FastAPI plugin; header helpers move to `_web/asgi_headers.py`.
- t07: `_web/host_bind.py` lazy binder; convert Starlette responses and security and Flask cache.
- t08: Convert seven Litestar modules to the binder.
- t09: One AutowirePlugin pre-run helper for the Litestar plugin and route compiler.
- t10: Pin each Django engine ping with a test first, then move `is_usable` and `_set_autocommit` into `DatabaseWrapperMixin` with Oracle `ping_sql`.
- t12: Reuse `backend.py::_ensure_utc` and `_parse_dt` in `shm_backend.py` and extract `_cas_task_record` across the six control-plane CAS methods (`config.py` audited clean).
- t14: Concrete R1-R4 cuts in `django/tasks.py`, `django/mail.py`, `django/channels.py`, and `django/db/backends/sqlite3/base.py` (other Django service modules audited clean; no `_web/host_bind.py` conversion needed).
- t17: Pure move of `litestar/fastpath.py` into `_handlers.py`, `_direct_plan.py`, `_responses.py`.
- t18: Pure move of the Litestar run command into `litestar/cli.py`.
- t19: Pure move of `grpc/__init__.py` into five modules.
- t20: Pure move of `_web/asgi_starlette.py` into `state.py`, `offload.py`, `vite.py`, `docs.py`.
- t21: R5 ordering, docstring sweep, and removal of ten underscore-prefixed private names from `litestar/{offload,router}.py::__all__` across Litestar, Starlette, FastAPI, `_web` (runs after `t05` for `_web/wsgi_fastpath.py`).
- t22: R5 ordering and docstring sweep for Django, Flask, gRPC, APEX (runs after `t07` for `flask/cache.py`).
- t23 (pending, PA-15 approved): Remove host-not-installed stand-ins, convert `fastapi/responses.py`, `flask/json_provider.py`, and `flask/sessions.py` to `_web/host_bind.py` lazy binding, and guard `_web/fastpath_base.py::_build_buffered_response_types` when FastAPI is absent.
- t24 (deferred, PA-16 declined): Deferred by user decision; `starlette/store.py` already exports `SyncCacheStore` and `AsyncCacheStore` (name collision) and mixed sync/async host stores match host-framework ergonomics.
- t25 (pending, PA-17 approved): Unify Flask WSGI and ASGI dispatch with Django (runs after `t23` on `CHANGELOG.md`).
- t27: CHANGELOG, docs, and knowledge chapter sync for moved paths.

## Audited Clean (No-Op Tasks Omitted)

- `fastapi/dependencies.py`, `litestar/{security,mcp,email}`, `flask/cache.py` (beyond `t07`), and `apex/` were audited clean with zero actionable R1-R4 cuts and require no separate audit worksheets.

## Root Spec Issues

- Scout correction: the Oracle `SELECT 1` risk does not hold at `a75234db`. `oracle/base.py::DatabaseWrapper.is_usable` already runs `SELECT 1 FROM DUAL`. Task `t10` pins this with a test before the dedupe.
- Public names found and kept, with no row needed: `litestar/openapi.py::build_docs_route_handlers` (in `__all__` and the Litestar knowledge chapter), and `StarletteOffloadMiddleware` and `FastAPIOffloadMiddleware` at their `plugin` paths. The scout proposed moving the middlewares to `middleware.py`; the plan keeps them in place.
- Not planned and no row: Litestar `offload.py::evaluate_cors_preflight` maps `None` to `(400, [])` (scout finding 15b). Changing it is a public behavior change. Add a row only if the owner wants it.

## Open Questions

- Micro-benchmark coverage: `host_fastpath_dispatch` (Starlette) covers `t01`, `t03`, `t04`, and `t06`. No micro case drives Litestar offload middleware (`t02`) or Flask and Django `FastPath.dispatch` (`t05`, `t25`); those rely on the chapter-end `make bench-check`.
