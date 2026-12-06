---
type: Research
title: "Cleanup Scout: Host-Framework Extensions"
description: "Read-only scout audit of Host-Framework Extensions for over-checking, indirection, dead paths, duplication, and layout debt."
status: draft
tags:
  - research
  - cleanup
---

# Cleanup Scout: Host-Framework Extensions

Audit stopped early on coordinator instruction. Everything below is from files I actually read; sections I did not reach are marked "not audited". No commands were run that change state; no tests were run.

Scope root: src/py/vertebra/extensions/

## 1. Scope stats

| package | files | LOC |
|---|---|---|
| litestar | 35 | 8991 |
| django | 40 | 7856 |
| flask | 17 | 4160 |
| fastapi | 16 | 3492 |
| starlette | 15 | 2508 |
| apex | 5 | 1573 |
| grpc | 2 | 1158 |
| _web | 4 | 790 |
| total | 134 | 30528 |

Grep counts (whole scope): `getattr(` 732 (714 with a default), `hasattr(` 180, `isinstance(` 449, `callable(` 118, `except Exception/BaseException` 48, `suppress(` 49, `cast(` 101, `Any` 1259, runtime `assert` 3, `import_optional/ensure_module/module_available` 224, functions over 80 lines 28, files with a public def after a private one 38. Function-local imports: 0. `type: ignore`/`noqa`: 0. Dead top-level symbols: effectively none (see Keep list).

Top `getattr` files: litestar/fastpath.py 93, litestar/offload.py 92, _web/asgi_starlette.py 41, fastapi/dependencies.py 37, fastapi/fastpath.py 36. Top subjects: `app` 120, `handler` 47, `route` 44, `settings` 34 (mostly legitimate host objects).

## 2. Findings

| # | category | pattern | count | representative path:line | class | est. net LOC |
|---|---|---|---|---|---|---|
| 1 | over-check | `hasattr(scope, "get") else scope[...]` on ASGI scope. Both `dict` and our `AsgiScope` (src/py/vertebra/_vertebra.pyi:435) define `get`, so the else branch is unreachable; runs per request | 28 | litestar/fastpath.py:212,216,320,1067; django/fastpath.py:218,230,238,246; fastapi/plugin.py:105,114,116; starlette/fastpath.py:159,163 | equivalent | -30 |
| 2 | over-check | `getattr(cfg, "offload_*", True)` on our own frozen `VertebraConfig`, taken as `config: Any` | 15 | litestar/offload.py:65-68; _web/asgi_starlette.py:375-378,466,471; litestar/fastpath.py:665 | equivalent | -20 |
| 3 | over-check | getattr/hasattr on our own types | ~12 | litestar/fastpath.py:222 (`hasattr(table,"match_with_params")`, RouterTable has it at server/_routing.py:295), :717 (`getattr(entry,"injection_setup")`, declared at litestar/router.py:40); fastapi/router.py:120; flask/fastpath.py:182; _web/fastpath_base.py:36-45 (`import_optional` + `getattr` on our own `MsgspecJSONResponse`) | equivalent | -40 (also deletes `_fallback_match_with_params`, fastpath.py:1014-1025) |
| 4 | indirection / duplicate | `FastPath` skeleton (`__init__`, `router_table`, `compiled_routes`, `from_app`, `bind_app`, `dispatch` preamble) repeated in the three ASGI hosts | 3 x ~110 lines | starlette/fastpath.py:66-200; fastapi/fastpath.py:157-305; litestar/fastpath.py:105-288 | equivalent | -200 |
| 5 | duplicate | WSGI `FastPath` twin: `match`, `dispatch_wsgi`, `wrap_wsgi`, `wrap_asgi`, `dispatch_async` | 2 x ~130 | flask/fastpath.py:69-205; django/fastpath.py:153-322 | equivalent, except flask builds status as `"{n} OK"/"{n} ERROR"` (flask/fastpath.py:168) where django uses `http_status_line`, and flask drops query string and headers in `dispatch_async` (:133) | -110 |
| 6 | duplicate | `init_app` and `ensure_finalized` repeat the same extract/compile/attach block | 2 hosts x 2 | starlette/plugin.py:367-384 vs 393-411; fastapi/plugin.py:279-303 vs 337-360 | equivalent | -45 |
| 7 | duplicate | Two outer offload middlewares with separate header helpers (`_encode_asgi_headers` vs `_encode_str_headers`, `_append_missing_*`, `_set_content_length`, `_send_asgi_response` vs `send_asgi_direct`) | 2 | starlette/plugin.py:49-245 and 536-665; fastapi/plugin.py:49-186 | behavior_change if merged (starlette buffers and gzips, fastapi does not) | -100 for helpers only |
| 8 | indirection | Lazy host-base binding: `_XImpl` + lock + cache global + `type(...)` + module `__getattr__` + `__dir__` + `if TYPE_CHECKING: class X(...)`, hand-written per class in three different styles | ~14 classes, 12 modules | litestar/store.py:517-588; litestar/queues/shm_backend.py:1545-1605; starlette/responses.py:16-58; starlette/security.py:57-143; litestar/security/jwt.py:28-243; flask/cache.py:819-835 | equivalent with one shared helper in `_web` | -250 |
| 9 | stale / fallback | Stand-ins for "host framework not installed" inside the host's own extension | 9 classes (~308 lines) + 4 `SimpleNamespace` routes | litestar/fastpath.py:417-470; fastapi/responses.py:94-225; flask/sessions.py:33,146; flask/json_provider.py:25; _web/fastpath_base.py:71-127; fastapi/plugin.py:438-458; _web/asgi_starlette.py:516-535; litestar/plugin.py:596-615 | behavior_change: these extensions stop working without the host. Tests assert import with the host blocked (test_litestar_plugin.py:1034, test_starlette_plugin.py:709, test_fastapi_plugin.py:950) | -400 |
| 10 | duplicate | `is_usable` and `_set_autocommit` copied into five Django engine wrappers although `DatabaseWrapperMixin` exists | 5 | django/db/backends/postgresql/base.py:594-607; oracle/base.py:493-506; mysql/base.py:417-430; sqlite3/base.py:76-89; spanner/base.py:135-148 | equivalent | -55 |
| 11 | organization | Private names in `__all__`, imported across modules | 9 | litestar/offload.py:35-43; litestar/router.py:26; imported at litestar/fastpath.py:17-27 | equivalent (rename and move) | 0 |
| 12 | over-check | Repeated narrowing and asserts: `cors_active and plan is not None and plan.cors is not None` | 4 + 3 asserts | fastapi/plugin.py:117,119,134,158,171; starlette/plugin.py:187,196 | equivalent | -10 |
| 13 | duplicate | AutowirePlugin pre-run logic in two places | 2 | litestar/plugin.py:157-175; litestar/router.py:50-58 | equivalent | -10 |
| 14 | naming rule | Mixed sync/async on one class (`get_sync`, `aget`), against the `Sync*/Async*` rule | 32 defs | starlette/store.py:102,144,162; flask/cache.py:191,218,244,642 | behavior_change (public API) | 0 |
| 15 | pass-through | `_get_scope_state_cls()` returns a module global; litestar `evaluate_cors_preflight` wrapper only maps `None` to `(400, [])` | 2 | litestar/fastpath.py:469; litestar/offload.py:105-123 | first equivalent, second behavior_change | -20 |

## 3. File organization

- grpc/__init__.py (918 lines of implementation in a package init): split into `status.py` (GrpcStatus, GrpcError, GrpcContext, lines 59-107), `framing.py` (LPM encode/decode, 141-186), `registry.py` (GrpcServiceRegistry, 249-650), `proto.py` (ProtobufSchemaGenerator, 651-789), `plugin.py` (790-884).
- litestar/fastpath.py (1293): split into `fastpath.py` (CompiledRoute, FastPath, dispatch_handler_direct), `_handlers.py` (handler and layer introspection now in offload.py:126-203 plus fastpath.py:473-829), `_direct_plan.py` (832-1149), `_responses.py` (1152-1293). Module constants and classes currently sit between functions (409-470, 582-583).
- litestar/plugin.py (615): move `_build_litestar_run_command` (260 lines, with a 161-line nested `run_command`, 334-594) to `litestar/cli.py`.
- starlette/plugin.py: `StarletteOffloadMiddleware.__call__` is 188 lines with a 95-line nested `_wrapped_send`; move the middleware and header helpers to `starlette/middleware.py`. Same for fastapi/plugin.py, whose private helpers precede the public classes (49-84).
- _web/asgi_starlette.py (536, ten public defs after private ones): split into `_web/state.py`, `_web/offload.py`, `_web/vite.py`, `_web/docs.py`. The module docstring ("lazy-import helpers") no longer describes the contents.
- litestar/queues/shm_backend.py (1605) and backend.py (1247): not audited beyond outline. Both define `_parse_dt` (shm_backend.py:71, backend.py:106).

## 4. Keep list

- getattr/hasattr on Litestar v2/v3 handlers, apps and layers (litestar/offload.py:126-203, fastpath.py:473-829): two host major versions, genuinely duck-typed.
- getattr on Django `settings`, Flask `app.config`/`extensions`, Starlette `user_middleware`/`Mount`: host objects and user configuration.
- `import_optional` at module import: tests require clean import without the host. Only the runtime stand-ins in finding 9 are in question.
- Thin fastapi/starlette re-export modules (channels, queues, storage, openapi): drop-in public surface; a test forbids fastapi importing `vertebra.extensions.starlette` (test_fastapi_plugin.py:957).
- `getattr(driver, "pexpire", None)` at starlette/store.py:114,136,184,207: `pexpire` is declared only in `_valkey.pyi`; I found no Redis declaration, so the probe is real. Fix belongs in the driver.
- `_set_autocommit` and similar Django override hooks: called by Django, not dead.
- apex/session.py:287-331 probes on Oracle connections: third-party driver objects.
- `except Exception` around `get_type_hints` and user callables (litestar/fastpath.py:909, _web/wsgi_shared.py:55): user code can raise anything.
- Symbol-level dead code: a word-count pass over src, tools, docs and tests found only `build_docs_route_handlers` (litestar/openapi.py:34) with no non-test caller outside its own module.

## 5. Proposed tasks

1. **Remove unreachable scope and own-type guards** (findings 1, 2, 3, 12, 15a). Files: `{litestar,django,flask,fastapi,starlette}/fastpath.py`, `fastapi/plugin.py`, `litestar/offload.py`, `_web/asgi_starlette.py`, `_web/fastpath_base.py`. About 150 LOC. Check: `uv run --no-sync pytest src/py/tests/unit/server/test_litestar_direct_fastpath.py src/py/tests/unit/extensions/test_starlette_plugin.py src/py/tests/unit/extensions/test_fastapi_plugin.py -q --tb=short`
2. **Shared ASGI FastPath base in `_web/fastpath_base.py`** (finding 4). About 350 LOC. Same check as task 1 plus `test_litestar_plugin.py`.
3. **Shared WSGI FastPath base in `_web`** (finding 5). Files: `flask/fastpath.py`, `django/fastpath.py`. About 280 LOC. Check: `uv run --no-sync pytest src/py/tests/unit/extensions/test_flask_plugin.py src/py/tests/unit/extensions/test_django_plugin.py -q --tb=short`
4. **Single `_finalize` path and shared header helpers for the starlette and fastapi plugins** (findings 6, 7 helpers); move middlewares to `middleware.py`. About 300 LOC. Check: the starlette and fastapi plugin test files.
5. **One lazy host-base binder** (finding 8). Files: `litestar/{store,channels}.py`, `litestar/security/{jwt,ingress}.py`, `litestar/vite/plugin.py`, `litestar/email/backend.py`, `litestar/queues/shm_backend.py`, `starlette/{responses,security}.py`, `flask/cache.py`. About 400 LOC. Check: `uv run --no-sync pytest src/py/tests/unit/extensions/test_litestar_ecosystem_*.py src/py/tests/unit/extensions/test_drop_in_names_and_generics.py -q --tb=short`
6. **Decide and remove host-not-installed stand-ins** (finding 9); needs owner sign-off first. About 450 LOC plus the host-blocked tests.
7. **Litestar reorganization** (finding 11, 13, section 3): `_handlers.py`, `cli.py`, public names. About 900 LOC moved. Check: `test_litestar_plugin.py`, `test_litestar_direct_fastpath.py`, `src/py/tests/unit/server/test_litestar_rust_offload.py`.
8. **Django backend dedup** (finding 10). `django/db/backends/**/base.py`. About 80 LOC. Check: `test_django_plugin.py`; a live `make db-conformance ENGINE=...` run is slower than 60s.
9. **Split grpc/__init__.py**. About 920 LOC moved. Check: `uv run --no-sync pytest src/py/tests/unit/extensions/test_grpc_service.py -q --tb=short`

## 6. Risks

- Hot path: tasks 1 to 4 touch per-request dispatch. Finding 1 removes a `hasattr` per request, but the base-class refactors add a method hop; benchmark before and after.
- Tests pass `SimpleNamespace` fakes for apps (26 uses in test_fastapi_plugin.py, 22 in test_starlette_plugin.py, 29 in test_django_plugin.py). Any guard removed on `app` objects may break them; I kept app-object guards on the Keep list for that reason.
- Owner sign-off: finding 9 (support running without the host installed), finding 14 (public method renames), finding 5 (flask status-line and query/header behavior would change if unified to the django version), finding 7 full merge.
- Public API: private names in `__all__` (finding 11) may be imported by tests; 22 test import lines pull private names from this scope.
- django/db/backends/oracle/base.py:498-506 pings with `SELECT 1` without `FROM DUAL`; this fails on Oracle before 23ai and the `except Exception` hides it as "not usable". Unverified against a live database.

## Not audited

litestar/queues bodies (2850 LOC), fastapi/dependencies.py, django/{tasks,cache,mail,storage,channels}.py bodies, flask/cache.py beyond lines 150-260, litestar/security, litestar/mcp, litestar/email, apex beyond three snippets, stale-docstring and puffery wording sweep, and `cast()`/`Any` classification (counts only). Affected docs and knowledge chapters were not checked.
