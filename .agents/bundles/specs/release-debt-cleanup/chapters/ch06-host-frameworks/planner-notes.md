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
- `chapters/ch06-host-frameworks/tasks/t11-audit-fastapi-dependencies.md`
- `chapters/ch06-host-frameworks/tasks/t12-audit-litestar-queues.md`
- `chapters/ch06-host-frameworks/tasks/t13-audit-litestar-security-mcp-email.md`
- `chapters/ch06-host-frameworks/tasks/t14-audit-django-modules.md`
- `chapters/ch06-host-frameworks/tasks/t15-audit-flask-cache.md`
- `chapters/ch06-host-frameworks/tasks/t16-audit-apex.md`
- `chapters/ch06-host-frameworks/tasks/t17-split-litestar-fastpath.md`
- `chapters/ch06-host-frameworks/tasks/t18-move-litestar-run-command.md`
- `chapters/ch06-host-frameworks/tasks/t19-split-grpc-package.md`
- `chapters/ch06-host-frameworks/tasks/t20-split-web-asgi-starlette.md`
- `chapters/ch06-host-frameworks/tasks/t21-layout-asgi-hosts.md`
- `chapters/ch06-host-frameworks/tasks/t22-layout-wsgi-and-other-hosts.md`
- `chapters/ch06-host-frameworks/tasks/t23-remove-host-missing-stand-ins.md`
- `chapters/ch06-host-frameworks/tasks/t24-split-sync-async-store-methods.md`
- `chapters/ch06-host-frameworks/tasks/t25-unify-flask-django-dispatch.md`
- `chapters/ch06-host-frameworks/tasks/t26-drop-private-names-from-all.md`
- `chapters/ch06-host-frameworks/tasks/t27-docs-and-changelog.md`

## Task Summaries

- t01: Delete `hasattr(scope, "get")` ternaries in seven fastpath and plugin files; collapse CORS narrowing and asserts.
- t02: Type Litestar `offload_middlewares` config; call `RouterTable.match_with_params` directly; delete `_fallback_match_with_params` and `_get_scope_state_cls`.
- t03: Add `OffloadToggles` protocol in `_web`; read own `MsgspecJSONResponse`, `ExtractedRoute.regex_pattern`, and `RouteCompiler._app` directly.
- t04: `AsgiFastPathBase` in `_web/fastpath_base.py` for Litestar, Starlette, and FastAPI `FastPath`.
- t05: `WsgiFastPathBase` in new `_web/wsgi_fastpath.py` for Flask and Django skeletons; dispatch bodies unchanged.
- t06: One `_finalize` per Starlette and FastAPI plugin; header helpers move to `_web/asgi_headers.py`.
- t07: `_web/host_bind.py` lazy binder; convert Starlette responses and security and Flask cache.
- t08: Convert seven Litestar modules to the binder.
- t09: One AutowirePlugin pre-run helper for the Litestar plugin and route compiler.
- t10: Pin each Django engine ping with a test first, then move `is_usable` and `_set_autocommit` into `DatabaseWrapperMixin` with Oracle `ping_sql`.
- t11: Audit and cut `fastapi/dependencies.py`.
- t12: Audit and cut Litestar queue backends; merge `_parse_dt`.
- t13: Audit and cut Litestar security, MCP, and email packages.
- t14: Audit and cut Django service modules; convert their lazy binding to the helper.
- t15: Audit and cut the rest of `flask/cache.py`.
- t16: Audit and cut `apex/`.
- t17: Pure move of `litestar/fastpath.py` into `_handlers.py`, `_direct_plan.py`, `_responses.py`.
- t18: Pure move of the Litestar run command into `litestar/cli.py`.
- t19: Pure move of `grpc/__init__.py` into five modules.
- t20: Pure move of `_web/asgi_starlette.py` into `state.py`, `offload.py`, `vite.py`, `docs.py`.
- t21: R5 ordering and docstring sweep for Litestar, Starlette, FastAPI, `_web`.
- t22: R5 ordering and docstring sweep for Django, Flask, gRPC, APEX.
- t23 (blocked, PA-15): Remove host-not-installed stand-ins.
- t24 (blocked, PA-16): Split mixed sync and async store and cache methods.
- t25 (blocked, PA-17): Unify Flask WSGI and ASGI dispatch with Django.
- t26 (pending): Remove underscore names from Litestar `offload.__all__` and `router.__all__`; no other edits.
- t27: CHANGELOG, docs, and knowledge chapter sync for moved paths.

## Root Spec Issues

- Scout correction: the Oracle `SELECT 1` risk does not hold at `83450587`. `oracle/base.py::DatabaseWrapper.is_usable` already runs `SELECT 1 FROM DUAL`. Task `t10` pins this with a test before the dedupe.
- Public names found and kept, with no row needed: `litestar/openapi.py::build_docs_route_handlers` (in `__all__` and the Litestar knowledge chapter), and `StarletteOffloadMiddleware` and `FastAPIOffloadMiddleware` at their `plugin` paths. The scout proposed moving the middlewares to `middleware.py`; the plan keeps them in place.
- Not planned and no row: Litestar `offload.py::evaluate_cors_preflight` maps `None` to `(400, [])` (scout finding 15b). Changing it is a public behavior change. Add a row only if the owner wants it.

## Open Questions

- PA-16 is marked "Decide". `flask/cache.py` `aget`/`aset` names may follow Django and Flask-Caching backend protocols. The owner should say whether PA-16 covers Flask cache or only the Starlette and FastAPI `CacheStore` `get_sync`/`set_sync` pair.
- Micro-benchmark coverage: `host_fastpath_dispatch` (Starlette) covers `t01`, `t03`, `t04`, and `t06`. No micro case drives Litestar offload middleware (`t02`) or Flask and Django `FastPath.dispatch` (`t05`, `t25`); those rely on the chapter-end `make bench-check`.
