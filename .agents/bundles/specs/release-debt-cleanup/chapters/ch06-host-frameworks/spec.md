---
type: Chapter
flow_id: release-debt-cleanup
chapter_id: ch06-host-frameworks
parent_flow: release-debt-cleanup
title: "Host-Framework Extensions"
description: "Remove unreachable guards, repeated FastPath skeletons, hand-written lazy host binding, and oversize modules across the Litestar, Django, Flask, FastAPI, Starlette, shared web, gRPC, and APEX extensions."
status: stable
state: planned
planning_status: complete
planning_quality: standard
planning_degraded_reason: null
depends_on_chapters:
  - ch01-server-runtime
  - ch02-framework
replan_trigger: null
plan_revision: 1
plan_commit: 83450587
state_revision: 1
current_task: ch06-host-frameworks:t01
last_verified_checkpoint: null
last_reviewed_commit: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
generated: { by: flow/0.36.0, at: "2026-12-06T02:10:00Z" }
verified: []
tags:
  - cleanup
  - debloat
  - extensions
  - litestar
  - django
  - flask
  - fastapi
  - starlette
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec requirements R1-R9 and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md
    title: "Scout audit: Host-Framework Extensions"
  - id: layout-pattern
    resource: .agents/bundles/knowledge/patterns/python/module-and-class-layout.md
    title: "Python module and class layout rules"
  - id: product-guidelines
    resource: .agents/bundles/product/product-guidelines.md
    title: "Naming, layout, and hot-path rules"
  - id: workflow
    resource: .agents/bundles/knowledge/workflow.md
    title: "Fast Chapter Gate and Makefile targets"
  - id: litestar-fastpath
    resource: src/py/vertebra/extensions/litestar/fastpath.py
    title: "Litestar direct fastpath and stand-in classes"
  - id: web-fastpath-base
    resource: src/py/vertebra/extensions/_web/fastpath_base.py
    title: "Shared Starlette and FastAPI fastpath helpers"
  - id: django-backends
    resource: src/py/vertebra/extensions/django/db/backends/__init__.py
    title: "DatabaseWrapperMixin shared by Django engine wrappers"
  - id: oracle-backend
    resource: src/py/vertebra/extensions/django/db/backends/oracle/base.py
    title: "Oracle Django wrapper with the is_usable ping"
  - id: litestar-knowledge
    resource: .agents/bundles/knowledge/domains/extensions/litestar.md
    title: "Litestar extension knowledge chapter"
---

# Host-Framework Extensions (`ch06-host-frameworks`)

<!-- truth: start -->
- Scope is `src/py/vertebra/extensions/{litestar,django,flask,fastapi,starlette,_web,grpc,apex}/`: 134 files and about 30,500 lines [^scout].
- ASGI scope objects are always a `dict` or native `AsgiScope`; both define `get`, so `hasattr(scope, "get")` guards are deleted [^scout].
- Our own `VertebraConfig`, `RouterTable`, `ExtractedRoute`, and `MsgspecJSONResponse` are read directly, without `getattr` defaults [^root-spec].
- Host objects stay duck-typed: Litestar v2 and v3 handlers, Django settings, Flask config, Starlette routes, and user callables [^scout].
- Litestar, Starlette, and FastAPI share one ASGI `FastPath` skeleton; Flask and Django share one WSGI skeleton [^web-fastpath-base].
- One helper in `_web/host_bind.py` binds implementation classes to lazily imported host bases [^scout].
- Extensions import cleanly without their host installed. Stand-ins that emulate the host are removed only after PA-15 is approved [^root-spec] [^litestar-fastpath].
- Django engine wrappers share `is_usable` and `_set_autocommit` through `DatabaseWrapperMixin`; Oracle keeps `SELECT 1 FROM DUAL` [^django-backends] [^oracle-backend].
- `grpc/__init__.py`, `litestar/fastpath.py`, `litestar/plugin.py`, and `_web/asgi_starlette.py` are split by concern as pure moves [^scout].
- Every documented import path and public `__all__` name keeps working unless a register row approves the change; underscore names in `__all__` are private [^root-spec].
- Hot-path tasks compare `make bench-micro` before and after, using the `host_fastpath_dispatch` case from `ch01-server-runtime:t20` where it covers the edited path [^workflow].
<!-- truth: end -->

## 1. Specification, Context & Provenance

Readers of the host-framework extensions meet the same `FastPath` class three times, five copies of one Django ping, and hand-written lazy binding in fourteen classes [^scout]. This chapter removes that debt and leaves each host package readable top to bottom. Supported behavior stays the same except where an Owner Approval Register row approves a change [^root-spec].

The chapter depends on `ch01-server-runtime`, which settles the server routing helpers these extensions import and adds the micro-benchmark cases. It starts once chapter 1's unblocked tasks are complete; chapter 1's blocked tasks do not hold it.

### 1.1 Scope Statistics

| Package | Files | Lines |
| --- | --- | --- |
| `litestar` | 35 | 8,991 |
| `django` | 40 | 7,856 |
| `flask` | 17 | 4,160 |
| `fastapi` | 16 | 3,492 |
| `starlette` | 15 | 2,508 |
| `apex` | 5 | 1,573 |
| `grpc` | 2 | 1,158 |
| `_web` | 4 | 790 |

### 1.2 Code Analysis & Seam Summary

| Seam | Location | Use in this chapter |
| --- | --- | --- |
| ASGI scope reads | `FastPath.dispatch` in each host `fastpath.py` | Guard removal (`t01`) |
| Offload toggles | `litestar/offload.py::offload_middlewares`, `_web/asgi_starlette.py::offload_asgi_middlewares` | Typed config (`t02`, `t03`) |
| ASGI `FastPath` skeleton | `starlette/fastpath.py::FastPath`, `fastapi/fastpath.py::FastPath`, `litestar/fastpath.py::FastPath` | Shared base (`t04`) [^litestar-fastpath] |
| WSGI `FastPath` skeleton | `flask/fastpath.py::FastPath`, `django/fastpath.py::FastPath` | Shared base (`t05`, `t25`) |
| Plugin finalize | `VertebraPlugin.init_app` and `ensure_finalized` in Starlette and FastAPI | One `_finalize` (`t06`) |
| Lazy host binding | module `__getattr__` in 16 modules | `_web/host_bind.py` (`t07`, `t08`, `t14`) |
| Django ping | `DatabaseWrapperMixin` and five `base.py` files | Mixin methods (`t10`) [^django-backends] |

### 1.3 Oracle Ping Check

The scout reported that `oracle/base.py` pings with `SELECT 1` and no `FROM DUAL` [^scout]. The current `oracle/base.py::DatabaseWrapper.is_usable` runs `SELECT 1 FROM DUAL` [^oracle-backend]. Task `t10` writes a parametrized test that pins each engine's ping SQL and runs it on the unchanged code first. The dedupe keeps Oracle's SQL through a `ping_sql` class attribute.

## 2. Requirements, Concrete Contracts & Architecture

This chapter applies root requirements R1 to R6 and R9 [^root-spec]. Every cut carries a class from the root Classification Contract.

| Finding | Pattern | Class | Task |
| --- | --- | --- | --- |
| 1 | `hasattr(scope, "get")` on ASGI scope | `equivalent` | `t01` |
| 2 | `getattr(cfg, "offload_*", True)` on our config | `equivalent` | `t02`, `t03` |
| 3 | Probes on our own types; `_fallback_match_with_params` | `equivalent` | `t02`, `t03` |
| 4 | Three ASGI `FastPath` skeletons | `equivalent` | `t04` |
| 5 | WSGI `FastPath` twins | `equivalent` skeleton; `behavior_change` public for Flask status and query | `t05`, `t25` |
| 6 | Repeated `init_app`/`ensure_finalized` block | `equivalent` | `t06` |
| 7 | Two sets of ASGI header helpers | `equivalent` for helpers | `t06` |
| 8 | Hand-written lazy host binding | `equivalent` | `t07`, `t08`, `t14` |
| 9 | Host-not-installed stand-ins | `behavior_change` public (PA-15) | `t23` |
| 10 | Five Django `is_usable`/`_set_autocommit` copies | `equivalent` | `t10` |
| 11 | Private names in `__all__` | `equivalent` | `t26` |
| 12 | Repeated CORS narrowing and asserts | `equivalent` | `t01` |
| 13 | AutowirePlugin pre-run twice | `equivalent` | `t09` |
| 14 | Mixed `get_sync`/`aget` methods | `behavior_change` public (PA-16) | `t24` |
| 15a | `_get_scope_state_cls` pass-through | `equivalent` | `t02` |
| 15b | Litestar `evaluate_cors_preflight` maps `None` | `behavior_change` public | Non-goal |

### 2.1 Shared Contracts

- New private modules: `_web/host_bind.py`, `_web/asgi_headers.py`, `_web/wsgi_fastpath.py`, `_web/{state,offload,vite,docs}.py`, `litestar/{_handlers,_direct_plan,_responses,cli}.py`, and `grpc/{status,framing,registry,proto,plugin}.py`.
- `_web` never imports a host extension package. FastAPI never imports `vertebra.extensions.starlette`.
- Each host module keeps its public `FastPath`, `VertebraPlugin`, and `*OffloadMiddleware` names at their current import paths.
- Tests that relied on a removed guard move to real types. No guard stays for a test.

### 2.2 Chapter Keep List

- `getattr` and `hasattr` on Litestar v2 and v3 handlers, apps, and layers in `litestar/offload.py` and the handler helpers of `litestar/fastpath.py`.
- `getattr` on Django `settings`, Flask `app.config` and `app.extensions`, and Starlette `user_middleware` and `Mount`.
- `import_optional` at module import. Every extension must import cleanly without its host.
- Thin FastAPI and Starlette re-export modules (`channels`, `queues`, `storage`, `openapi`).
- `getattr(driver, "pexpire", None)` in `starlette/store.py`. Only `_valkey.pyi` declares `pexpire`; the fix belongs in the driver.
- Django override hooks such as `_set_autocommit` and cache `aget`, which Django calls.
- `apex/session.py` probes on Oracle connection objects.
- `except Exception` around `get_type_hints` and user callables, such as in `litestar/fastpath.py::_compile_direct_signature_plan` and `_web/wsgi_shared.py::build_openapi_operation`.
- `except Exception` in Django `is_usable`, which Django calls as a liveness probe.
- `litestar/openapi.py::build_docs_route_handlers`. It is in `__all__` and the Litestar knowledge chapter, so it is public [^litestar-knowledge].
- The scope check in `litestar/security/ingress.py`, which reads a scope from user code.

### 2.3 Non-Goals / Out-of-Scope

- Merging `StarletteOffloadMiddleware` and `FastAPIOffloadMiddleware`. Starlette buffers and gzips while FastAPI does not, so a merge changes behavior.
- Moving either offload middleware into a `middleware.py` module. Both are in `plugin.__all__`, and `plugin` module paths are documented in `docs/reference/extensions.md`.
- Changing Litestar `offload.py::evaluate_cors_preflight`, which maps `None` to `(400, [])`. It is public, and the register has no row for it.
- Splitting `litestar/queues/backend.py` or `shm_backend.py`. Task `t12` records seams if either file stays above 1,000 lines.
- Moving test files to mirror the source layout. Chapter `ch10-tests-data` owns `src/py/tests/unit/extensions/`.
- Classifying every `cast()` and `Any`. Each task replaces `Any` only on our own types it touches.
- Adding a Redis `pexpire` declaration. That belongs to the driver chapters.

### 2.4 Failure Modes / Invariants

- A shared base or helper must not add a call frame inside `FastPath.dispatch` or offload middleware `__call__`. When it would, the code stays inline and the worksheet records it.
- A `make bench-micro` regression beyond the `make bench-check` threshold reverts the task commit and blocks the task with the measurement.
- Lazy-bound classes resolve to one cached class object per name, so `isinstance` keeps working.
- A missing host raises `MissingDependencyError` on first use, never at import.
- Splits keep type-only imports under `TYPE_CHECKING` and add no function-local imports.
- `sqlite3/base.py::DatabaseWrapper` keeps `DatabaseWrapperMixin` ahead of the Django SQLite base.

## 3. Documentation & OKF Knowledge Plan

`[0/8 files documented]`

| Target | Task | Change |
| --- | --- | --- |
| `CHANGELOG.md` | `t27`, `t23` to `t25` | Internal module moves; one entry per approved register row |
| `docs/reference/extensions.md` | `t27`, `t24` | Confirm gRPC and plugin paths; store and cache renames under PA-16 |
| `docs/usage/extensions.md` | `t27` | Confirm gRPC imports |
| `.agents/bundles/knowledge/domains/extensions/litestar.md` | `t27` | New Litestar private module paths [^litestar-knowledge] |
| `.agents/bundles/knowledge/domains/extensions/grpc.md` | `t27` | gRPC module split |
| `.agents/bundles/knowledge/domains/framework/subdomains.md` | `t27` | Moved `_web` paths |
| `.agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md` | `t27` | Shared `FastPath` bases |
| `.agents/bundles/knowledge/gotchas/pyo3-and-python-runtime.md` | `t27` | Moved fastpath paths |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Tasks | Verification Strategy | Canonical Check |
| --- | --- | --- | --- |
| R1 Boundary-only checks | `t01`, `t02`, `t03`, `t11` to `t16` | `characterization` | Host plugin test files |
| R2 No swallowed errors | `t11` to `t16` | `characterization` | Host plugin test files |
| R3 One implementation | `t04` to `t10`, `t12`, `t15`, `t25` | `characterization`, `regression_tdd` | Host plugin test files, new Django ping test |
| R4 Dead code removal | `t02`, `t11` to `t16`, `t23` | `characterization`, `regression_tdd` | `git grep` for removed names |
| R5 Readable files | `t21`, `t22`, `t26` | `static_validation` | Ordering check loop in each worksheet |
| R6 File size | `t17` to `t20` | `characterization` | `wc -l` and suite pass |
| R9 Docs in step | `t27`, `t23` to `t25` | `static_validation` | `git grep` for moved paths |
| PA-15 | `t23` | `regression_tdd` | Host-blocked use raises `MissingDependencyError` |
| PA-16 | `t24` | `regression_tdd` | Store and cache method tests |
| PA-17 | `t25` | `regression_tdd` | Flask status-line and query tests |

## 5. Implementation Plan

Ready at start: `t01`, `t07`, `t09`, `t10`, `t11`, `t16`, and `t19`. Tasks on the same file chain through `depends_on`. Splits (`t17` to `t20`) follow the logic cuts for their files, and layout tasks `t21` and `t22` follow all unblocked work in their packages.

Blocked tasks `t23` to `t25` run after the splits and edit the new paths, so pending approvals never stall the unblocked work. Each blocked task adds its own `CHANGELOG.md` line, so they run one per batch after `t27`.

| Task | Title | Est. LOC | Depends On |
| --- | --- | --- | --- |
| `t01` | Remove unreachable ASGI scope guards | 90 | — |
| `t02` | Type Litestar offload config and router lookups | 80 | `t01` |
| `t03` | Type shared web offload config and own lookups | 90 | `t01` |
| `t04` | Share one ASGI FastPath skeleton | 260 | `t02`, `t03` |
| `t05` | Share one WSGI FastPath skeleton | 200 | `t01`, `t03` |
| `t06` | Single finalize path and shared ASGI headers | 240 | `t01` |
| `t07` | Add one lazy host-base binder | 220 | — |
| `t08` | Convert Litestar modules to the host binder | 260 | `t07` |
| `t09` | Run AutowirePlugin pre-init in one place | 40 | — |
| `t10` | Move Django wrapper ping into the mixin | 110 | — |
| `t11` | Audit and cut `fastapi/dependencies.py` | 120 | — |
| `t12` | Audit and cut Litestar queue backends | 200 | `t08` |
| `t13` | Audit and cut Litestar security, MCP, email | 180 | `t08` |
| `t14` | Audit and cut Django service modules | 220 | `t07`, `t10` |
| `t15` | Audit and cut the Flask cache module | 150 | `t07` |
| `t16` | Audit and cut the Oracle APEX extension | 120 | — |
| `t17` | Split `litestar/fastpath.py` into private modules | 900 | `t02`, `t04` |
| `t18` | Move the Litestar run command to `cli.py` | 280 | `t09` |
| `t19` | Split `grpc/__init__.py` into modules | 920 | — |
| `t20` | Split `_web/asgi_starlette.py` by concern | 560 | `t03`, `t06` |
| `t26` | Drop private names from Litestar `__all__` tuples | 12 | `t02`, `t09`, `t17` |
| `t21` | Reorder Litestar, Starlette, FastAPI, `_web` modules | 600 | `t04`, `t06`, `t08`, `t11`, `t12`, `t13`, `t17`, `t18`, `t20`, `t26` |
| `t22` | Reorder Django, Flask, gRPC, APEX modules | 600 | `t05`, `t10`, `t14`, `t15`, `t16`, `t19` |
| `t27` | Sync docs and knowledge for host extensions | 80 | `t21`, `t22` |
| `t23` | Remove host-not-installed stand-in classes | 450 | `t21`, `t22`, `t27` |
| `t24` | Rename mixed sync and async store methods | 300 | `t15`, `t21`, `t22`, `t27` |
| `t25` | Unify Flask fast-path dispatch with Django | 160 | `t05`, `t22`, `t27` |

### Guard and Type Cuts

- [ ] t01 — Remove unreachable ASGI scope guards (tasks/t01-remove-asgi-scope-guards.md)
- [ ] t02 — Type Litestar offload config and router lookups (tasks/t02-litestar-own-type-guards.md)
- [ ] t03 — Type shared web offload config and own lookups (tasks/t03-web-own-type-guards.md)

### Shared Bases and Helpers

- [ ] t04 — Share one ASGI FastPath skeleton (tasks/t04-asgi-fastpath-base.md)
- [ ] t05 — Share one WSGI FastPath skeleton (tasks/t05-wsgi-fastpath-base.md)
- [ ] t06 — Single finalize path and shared ASGI headers (tasks/t06-asgi-plugin-finalize-and-headers.md)
- [ ] t07 — Add one lazy host-base binder (tasks/t07-host-base-binder-helper.md)
- [ ] t08 — Convert Litestar modules to the host binder (tasks/t08-host-base-binder-litestar.md)
- [ ] t09 — Run AutowirePlugin pre-init in one place (tasks/t09-litestar-autowire-once.md)
- [ ] t10 — Move Django wrapper ping into the mixin (tasks/t10-django-wrapper-dedup.md)

### Audits of Unread Modules

- [ ] t11 — Audit and cut fastapi/dependencies.py (tasks/t11-audit-fastapi-dependencies.md)
- [ ] t12 — Audit and cut Litestar queue backends (tasks/t12-audit-litestar-queues.md)
- [ ] t13 — Audit and cut Litestar security, MCP, email (tasks/t13-audit-litestar-security-mcp-email.md)
- [ ] t14 — Audit and cut Django service modules (tasks/t14-audit-django-modules.md)
- [ ] t15 — Audit and cut the Flask cache module (tasks/t15-audit-flask-cache.md)
- [ ] t16 — Audit and cut the Oracle APEX extension (tasks/t16-audit-apex.md)

### File Splits and Layout

- [ ] t17 — Split litestar/fastpath.py into private modules (tasks/t17-split-litestar-fastpath.md)
- [ ] t18 — Move the Litestar run command to cli.py (tasks/t18-move-litestar-run-command.md)
- [ ] t19 — Split grpc/__init__.py into modules (tasks/t19-split-grpc-package.md)
- [ ] t20 — Split _web/asgi_starlette.py by concern (tasks/t20-split-web-asgi-starlette.md)
- [ ] t26 — Drop private names from Litestar __all__ tuples (tasks/t26-drop-private-names-from-all.md)
- [ ] t21 — Reorder Litestar, Starlette, FastAPI, and _web modules (tasks/t21-layout-asgi-hosts.md)
- [ ] t22 — Reorder Django, Flask, gRPC, and APEX modules (tasks/t22-layout-wsgi-and-other-hosts.md)

### Docs

- [ ] t27 — Sync docs and knowledge for host extensions (tasks/t27-docs-and-changelog.md)

### Owner-Approval Tasks

- [ ] t23 — Remove host-not-installed stand-in classes, PA-15 (tasks/t23-remove-host-missing-stand-ins.md)
- [!] t24 — Rename mixed sync and async store methods, PA-16 (tasks/t24-split-sync-async-store-methods.md)
- [ ] t25 — Unify Flask fast-path dispatch with Django, PA-17 (tasks/t25-unify-flask-django-dispatch.md)

### Fast Chapter Gate (`< 60s`)

Run once per `/flow:implement` batch:

```bash
uv run --no-sync ruff check src/py/vertebra/extensions src/py/tests/unit/extensions src/py/tests/unit/server
uv run --no-sync pytest src/py/tests/unit/extensions/test_litestar_plugin.py src/py/tests/unit/extensions/test_starlette_plugin.py src/py/tests/unit/extensions/test_fastapi_plugin.py src/py/tests/unit/extensions/test_flask_plugin.py src/py/tests/unit/extensions/test_django_plugin.py src/py/tests/unit/extensions/test_drop_in_names_and_generics.py src/py/tests/unit/server/test_litestar_direct_fastpath.py src/py/tests/unit/server/test_litestar_rust_offload.py -q --tb=short
```

Batches that touch `grpc/`, `apex/`, or Litestar ecosystem modules add the matching file from each worksheet's `## Verification`. Hot-path tasks `t01` to `t06` and `t25` also run `make bench-micro` before and after and record the case each worksheet names. Full Mypy and Pyright run at `/flow:finish`. `/flow:finish` runs `make check` and `make bench-check`.

## 6. Current State & Remaining Plan Snapshot

- **Status / State:** `draft` / `planned` (`planning_status: complete`, `plan_revision: 1`).
- **Depends On:** `ch01-server-runtime`.
- **Completed Tasks:** 0 of 27; 3 blocked on owner approval (`t23`, `t24`, `t25`).
- **Current Task:** `ch06-host-frameworks:t01`.
- **Last Reviewed Commit:** none.

Provenance: [^product-guidelines], [^layout-pattern].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec requirements R1-R9 and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md` — Scout audit: Host-Framework Extensions.
[^layout-pattern]: `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` — Python module and class layout rules.
[^product-guidelines]: `.agents/bundles/product/product-guidelines.md` — Naming, layout, and hot-path rules.
[^workflow]: `.agents/bundles/knowledge/workflow.md` — Fast Chapter Gate and Makefile targets.
[^litestar-fastpath]: `src/py/vertebra/extensions/litestar/fastpath.py` — Litestar direct fastpath and stand-in classes.
[^web-fastpath-base]: `src/py/vertebra/extensions/_web/fastpath_base.py` — Shared Starlette and FastAPI fastpath helpers.
[^django-backends]: `src/py/vertebra/extensions/django/db/backends/__init__.py` — DatabaseWrapperMixin shared by Django engine wrappers.
[^oracle-backend]: `src/py/vertebra/extensions/django/db/backends/oracle/base.py` — Oracle Django wrapper with the is_usable ping.
[^litestar-knowledge]: `.agents/bundles/knowledge/domains/extensions/litestar.md` — Litestar extension knowledge chapter.
