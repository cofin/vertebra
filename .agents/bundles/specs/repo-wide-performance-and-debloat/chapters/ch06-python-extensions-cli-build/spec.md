---
type: Spec
parent_flow: repo-wide-performance-and-debloat
chapter_id: ch06-python-extensions-cli-build
title: "Chapter 06: Non-SQLSpec Extensions, Lazy CLI & Build Pipeline"
description: "Optimize and consolidate Litestar, FastAPI, Starlette, Flask, Django, Alchemy, Broker, SQLAlchemy, gRPC, and APEX extensions (-8.1k to -10.6k net LOC), make vtb CLI startup lazy (3-10x), and harden build packaging (-2.6k to -3.4k LOC)."
status: stable
state: planned
planning_quality: standard
planning_degraded_reason: null
planning_status: complete
depends_on_chapters:
  - ch04-python-core-server-pipeline
  - ch05-sqlspec-and-python-db
replan_trigger: null
plan_revision: 3
plan_commit: f9db7db3
current_task: null
last_verified_checkpoint: null
last_reviewed_commit: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:59:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: repo-audit
    resource: ../../research/repo-wide-performance-and-debloat_20261219.md
    title: "Repo-wide performance, correctness, and non-breaking debloat audit"
  - id: web-threadpool
    resource: repo:src/py/vertebra/extensions/web/threadpool.py
    title: "ASGI threadpool sniffio lookup on every invocation"
  - id: web-wsgi
    resource: repo:src/py/vertebra/extensions/web/wsgi_fastpath.py
    title: "Shared WSGI/ASGI fastpath dispatcher Request and body copies"
  - id: litestar-plan
    resource: repo:src/py/vertebra/extensions/litestar/_direct_plan.py
    title: "Litestar direct signature plan and uncached concurrency import"
  - id: litestar-fastpath
    resource: repo:src/py/vertebra/extensions/litestar/fastpath.py
    title: "Litestar direct handler AsyncExitStack and upload cleanup overhead"
  - id: fastapi-fastpath
    resource: repo:src/py/vertebra/extensions/fastapi/fastpath.py
    title: "FastAPI fastpath unconditional query parsing"
  - id: fastapi-plugin
    resource: repo:src/py/vertebra/extensions/fastapi/plugin.py
    title: "FastAPI offload middleware closure allocation and double CORS"
  - id: starlette-store
    resource: repo:src/py/vertebra/extensions/starlette/store.py
    title: "Starlette CacheStore unlocked OrderedDict 3.14t race"
  - id: flask-fastpath
    resource: repo:src/py/vertebra/extensions/flask/fastpath.py
    title: "Flask fastpath plain-WSGI dict crash and converter dict copy"
  - id: flask-channels
    resource: repo:src/py/vertebra/extensions/flask/channels.py
    title: "Flask channels 10Hz subscriber busy-wait loop"
  - id: django-router
    resource: repo:src/py/vertebra/extensions/django/router.py
    title: "Django compiled router linear scan and double coercion"
  - id: django-backends
    resource: repo:src/py/vertebra/extensions/django/db/backends/__init__.py
    title: "Django wrapper lease overwrite, schema_editor mutation, and SQL scanner"
  - id: alchemy-native
    resource: repo:src/py/vertebra/extensions/alchemy/native.py
    title: "AlchemyPlugin global before_send lock and uncached sessionmaker"
  - id: broker-transport
    resource: repo:src/py/vertebra/extensions/broker/transport.py
    title: "Broker transport double lock, missing L1 cache, and pin_session race"
  - id: sa-store
    resource: repo:src/py/vertebra/extensions/sqlalchemy/store.py
    title: "SQLAlchemyStore per-call AST construction and module loading"
  - id: grpc-registry
    resource: repo:src/py/vertebra/extensions/grpc/registry.py
    title: "gRPC unary RPC two-task and four-closure dispatch overhead"
  - id: apex-bridge
    resource: repo:src/py/vertebra/extensions/apex/bridge.py
    title: "APEX offline sync 20k OrderedDict deep-copy and lost-update race"
  - id: cli-registry
    resource: repo:src/py/vertebra/cli/plugin_registry.py
    title: "vtb CLI eager app load, singleton bleed, and id() reuse"
  - id: build-onefile
    resource: repo:src/py/vertebra/build/packaging/onefile.py
    title: "OnefileBuilder full-binary read, double tar pass, and non-atomic write"
  - id: build-spa
    resource: repo:src/py/vertebra/build/spa.py
    title: "Static SPA export per-worker and per-SW Bun subprocess fan-out"
tags:
  - extensions
  - performance
  - debloat
  - cli
  - build
  - sqlalchemy
  - grpc
  - apex
---

# Chapter 06: Extensions, Lazy CLI & Build

<!-- truth: start -->
- **Chapter ID**: `ch06-python-extensions-cli-build` (`parent_flow: repo-wide-performance-and-debloat`, 10 compact tasks `ch06:t01`..`ch06:t10`).
- **Chapter dependencies**: `ch04-python-core-server-pipeline`, `ch05-sqlspec-and-python-db`, plus explicit task edge `ch06:t06 -> ch01:t07` on `extensions/alchemy/native.py`.
- **Zero breaking changes**: Preserve every public class, re-export, typed signature, SQLAlchemy dialect entrypoint, `vtb` CLI command/flag (`PY-15`), and wheel isolation invariant.
- **Performance targets**: +25-80% across framework/extension fastpaths, +35-60% unary gRPC, +40-80% APEX offline sync, and 3-10x faster `vtb` CLI startup without eager user-app imports.
- **Non-breaking LOC targets**: `-8,100` to `-10,600` net LOC across non-SQLSpec extensions (`-20-33%` in `fastapi`/`starlette`/`flask`, `-20-25%` in `alchemy`, `-15-20%` in `broker`, `-1.8k-2.2k` in `django`, `-1.0k-1.3k` in `litestar`, `-1.5k-2.0k` in `sqlalchemy`) and `-2,620` to `-3,415` LOC across `cli/` + `build/`.
- **Owned exclusions (do not edit)**: `cli/ai/models.py`, `build/_vite.py`, and `extensions/django/db/backends/oracle/base.py` remain owned by `ch01`.
- **Concurrency shape**: 7 tasks (`t01`, `t02`, `t05`, `t07`, `t08`, `t09`, `t10`) run immediately in parallel; 3 tasks (`t03`, `t04`, `t06`) follow on critical-path depth 2.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Chapter Scope & Performance/Debloat Impact

Non-SQLSpec extensions (`64,365` LOC), `cli/` (`13,548` LOC), and `build/` (`16,623` LOC) contain high-leverage per-request allocations, event-loop stalls, 3.14t races, eager CLI imports, and duplicated cross-framework code[^repo-audit]. This chapter accelerates every web, database, RPC, and packaging surface while reducing production code by `10,720` to `14,015` net lines without breaking public contracts[^repo-audit].

### 1.2 Audited Source Findings

| Subsystem | Key Defects & Bottlenecks | Source Citation |
|---|---|---|
| Shared `web/` | Per-call `sniffio` lookup in `threadpool.py`; redundant `Request.from_parts` and byte copies in `wsgi_fastpath.py`; duplicated ASGI/WSGI/cache/sync-bridge helpers | [^web-threadpool][^web-wsgi] |
| Litestar | Per-call `import_optional("litestar.concurrency")`; unconditional `AsyncExitStack` and `close_scope_upload_files`; special-result checks before plain JSON | [^litestar-plan][^litestar-fastpath] |
| FastAPI & Starlette | Unconditional `parse_qsl` and `SimpleCookie`; per-request `_tracked_send` closures; double CORS evaluation; unlocked `OrderedDict` race in `starlette/store.py` | [^fastapi-fastpath][^fastapi-plugin][^starlette-store] |
| Flask & Django | Flask plain-WSGI `dict` crash, converter dict copy, 10Hz busy-wait, per-call `ThreadPoolExecutor`, cache TOCTOU; Django linear router, double coercion, channel/cache TOCTOU, lease overwrite, `schema_editor` mutation, shared `ArrowManager._records`, 4 hand-rolled SQL scanners | [^flask-fastpath][^flask-channels][^django-router][^django-backends] |
| Alchemy & Broker | `AlchemyPlugin` app-global `before_send` lock and uncached sessionmaker; event-loop blocking in `alchemy/{broker,storage}.py`; broker double locks, missing L1 statement cache, `pin_session` race, `WeakKeyDictionary` iteration, rollback ID collisions | [^alchemy-native][^broker-transport] |
| SQLAlchemy, gRPC & APEX | Per-call `SQLAlchemyStore` ASTs; unhoisted `Vector` processors; `SyncBrokerPool` double lock; cursor leak outside greenlet; Spanner full-SQL uppercase; Sybase N+1 index queries; gRPC 2-task unary wrapper and unbounded health queue; APEX 20k `OrderedDict` copy/race and unlocked `AsyncHttpClient` | [^sa-store][^grpc-registry][^apex-bridge] |
| CLI & Build | Eager 11-module CLI imports and unconditional `VertebraEnv.from_env()`; singleton bleed and `id()` reuse; unshielded worker probe stop; unlocked theme registries; non-atomic writes; onefile full-file read and zstd double tar; SPA Bun fan-out; HMR unreferenced task and lock gap | [^cli-registry][^build-onefile][^build-spa] |

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Functional & Performance Requirements

- **R6.1 — Shared `extensions/web/` Primitives (`ch06:t01`)**: Cache `sniffio.current_async_library_cvar` in `web/threadpool.py`[^web-threadpool], remove redundant `Request.from_parts` and byte copies in `web/wsgi_fastpath.py`[^web-wsgi], and extract `web/{sync_bridge,cache_codec,cache_store,asgi_plugin,asgi_mcp,wsgi_offload}.py`.
- **R6.2 — Litestar Fastpath & Queue/Security Consolidation (`ch06:t02`)**: Cache `litestar.concurrency` executor lookup, prioritize plain JSON serialization before special-response checks[^litestar-plan], skip `AsyncExitStack` and `close_scope_upload_files` when unused[^litestar-fastpath], and remove `1,000-1,300` duplicated LOC across `extensions/litestar/`.
- **R6.3 — FastAPI, Starlette & Flask Fastpaths + Consolidation (`ch06:t03`)**: Guard FastAPI `parse_qsl` behind compiled flags[^fastapi-fastpath], replace `SimpleCookie`, remove per-request `_tracked_send` closures and double CORS[^fastapi-plugin], replace `src/py/vertebra/extensions/starlette/store.py` unlocked `OrderedDict`[^starlette-store] and `src/py/vertebra/extensions/flask/cache.py::CacheBackend` with shared `src/py/vertebra/extensions/web/cache_store.py`, fix Flask plain-WSGI crash, dict copy[^flask-fastpath], 10Hz channel busy-wait[^flask-channels], per-call `ThreadPoolExecutor`, and cache TOCTOU, achieving `-20-33%` LOC in `fastapi`/`starlette`/`flask`.
- **R6.4 — Django Fastpath, Concurrency & Backend Consolidation (`ch06:t04`)**: Add static dict fast-path and single coercion in `django/{router,fastpath}.py`[^django-router], cache `django/tasks.py` module imports, fix `django/channels.py` TOCTOU/leak, `django/cache.py` `incr` TOCTOU, `ArrowManager._records` sharing, and `django/db/backends/__init__.py` lease overwrite, `schema_editor` mutation, and `cached_pid()`[^django-backends], and replace 4 hand-rolled SQL scanners (`-1,800` to `-2,200` LOC).
- **R6.5 — Broker L1 Cache, Single-Lock Checkout & Base Unification (`ch06:t05`)**: Add bounded process-local L1 statement cache, zero-alloc `active_lease_count`, single-lock acquire/release, direct non-blocking `AsyncBrokerTransport` calls, `pin_session` double-check lock, `WeakKeyDictionary` snapshot[^broker-transport], sequential rollback request IDs, and `_BaseBrokerTransport`/`_BaseBrokerStream` consolidation (`-650` to `-850` LOC).
- **R6.6 — Alchemy ADR-011 Teardown & Async Safety (`ch06:t06`)**: Migrate `AlchemyPlugin` off app-global `before_send` lock to ADR-011 route-scoped teardown atop `ch01:t07` and `ch04:t04`'s multi-plugin `src/py/vertebra/server/dispatch/handlers.py::_route_captures_response_status` seam by implementing `AlchemyPlugin.route_requires_session_teardown`, wiring teardown via `di_context.add_teardown` matching `SQLSpecPlugin`, and updating `src/py/tests/unit/extensions/alchemy/test_native_alchemy_plugin.py` internal hook assertions (`_active_sessions`, `_before_send`); cache `create_session_maker()`[^alchemy-native], offload blocking sync calls in `alchemy/{broker,storage}.py`, fast-path `_encode_msgpack_column_value` and `msgspec_model_deserializer`, use `active_lease_count` in `in_use`, and unify Sync/Async pairs (`-1,100` to `-1,400` LOC).
- **R6.7 — SQLAlchemy Core, Pool, Adapter & Dialect Dedup (`ch06:t07`)**: Pre-compile `SQLAlchemyStore` `bindparam` ASTs[^sa-store], hoist `Vector` dialect processors and fast codecs, collapse `SyncBrokerPool._do_get` double lock, add `SQLAlchemyAsyncCursor.close()` non-greenlet fallback, fix Spanner `_is_readonly_statement` and Sybase N+1 index reflection, and deduplicate dialect mixins (`-1,500` to `-2,000` LOC).
- **R6.8 — gRPC Unary Fastpath & APEX Concurrency (`ch06:t08`)**: Eliminate 2-task unary RPC wrapper and bound `GrpcHealthService` watch queue (`+35-60%`, `-300` to `-420` LOC)[^grpc-registry]; replace 20k `OrderedDict` copy/race in `apex/bridge.py` with locked delta overlays[^apex-bridge], use direct msgspec decode/encode in `apex/session.py`, and lock lazy `AsyncHttpClient` init in `apex/{gateway,openapi}.py` (`+40-80%`, `-200` to `-300` LOC).
- **R6.9 — Lazy `vtb` CLI Startup & Concurrency Hardening (`ch06:t09`)**: Switch `cli/__init__.py` and `VertebraExtensionGroup` to lazy subcommand loading and defer `VertebraEnv.from_env()` on non-launch commands (`3-10x` faster startup)[^cli-registry]; fix `plugin_registry.py` singleton bleed and `id(plugin)` reuse, `workers.py` unshielded probe stop, `theme.py` 3.14t locks, atomic writes in `ai/install.py`/`js.py`/`inspect_cmd.py`, and trim `cli/` duplication.
- **R6.10 — Build Packaging, SPA Batching & HMR Hardening (`ch06:t10`)**: Fix `OnefileBuilder` atomic output replace, 48-byte trailer seek with streaming SHA-256, and single-pass zstd tar[^build-onefile]; batch `export_static_spa` Bun runs[^build-spa]; fix `HmrEventRouter._broadcast` task GC reference and loop lock; trim `build/` duplication (combining with `t09` for `-2,620` to `-3,415` LOC).

### 2.2 Shared Contracts & Interfaces

Define shared interfaces once here and reference them by name across task worksheets:

- **`vertebra.extensions.web.sync_bridge.run_coro_sync[T](coro: Coroutine[Any, Any, T]) -> T`**: Runs `coro` directly via `run_async` when no event loop is active, or submits to a shared bounded daemon `ThreadPoolExecutor` (`max_workers=4`, lazily initialized under lock) when called inside a running loop.
- **`vertebra.extensions.web.cache_codec`**: Exposes `encode_framed_value(value, serializer, *, allow_none_sentinel=False, response_encoder=None) -> bytes` and `decode_framed_value(raw, serializer, *, response_decoder=None) -> Any` with explicit pickle opt-in validation and ASCII integer counter framing.
- **`vertebra.extensions.web.cache_store.LockedCacheStoreAdapter`**: Wraps `SyncCacheStore` / `AsyncCacheStore` or optional Valkey/Redis drivers with a `threading.Lock`-guarded bounded local L1 cache (zero unlocked `OrderedDict` mutation under 3.14t) and unified TTL helpers.
- **`vertebra.extensions.web.asgi_plugin`**: Exposes `TrackedAsgiSend` (slotted callable tracking `started` and optional single-pass CORS header injection without per-request closures) and `BaseAsgiOffloadMiddleware` / `wrap_asgi_lifespan` shared by FastAPI and Starlette.
- **`vertebra.extensions.web.asgi_mcp.mount_asgi_mcp_routes(app, *, webmcp_config, ...)`**: Shared WebMCP/MCP ASGI route mounter for FastAPI and Starlette.
- **`vertebra.extensions.web.wsgi_offload`**: Shared WSGI CORS/OpenAPI/compression offload spec and evaluator used by Flask and Django.
- **`_BaseBrokerTransport.active_lease_count` (`int` property)**: Returns `int(self._native.active_leases_count())` or `len(self._active_leases)` under lock without constructing a full `BrokerMetrics` snapshot.
- **`VertebraExtensionGroup._LAZY_SUBCOMMANDS`**: Mapping `cmd_name -> (module_path, attr_name)` resolved on demand in `get_command()` while `list_commands()` merges known built-in names without importing subcommand modules.

### 2.3 Non-Goals / Out-of-Scope

- Do not modify `src/py/vertebra/cli/ai/models.py`, `src/py/vertebra/build/_vite.py`, or `src/py/vertebra/extensions/django/db/backends/oracle/base.py` (owned by `ch01`).
- Do not modify `extensions/sqlspec/` (owned by `ch05`) or companion PyO3 `.pyi`/extension relocation paths.
- Do not add new top-level `vtb` CLI commands or remove existing flags (`PY-15`).
- Do not run slow whole-repo gates (`make check`, `make lint-all`, `*-wheel-check`, `db-conformance`) inside chapter checks.

### 2.4 Failure Modes / Invariants

- **Free-threaded 3.14t/3.15t safety**: Zero unlocked `OrderedDict` or module-list mutations (`starlette/store.py`, `apex/bridge.py`, `cli/theme.py`, `django/db/backends/__init__.py`).
- **Cancellation & cleanup safety**: `cli/workers.py` shields both `runner.stop()` and `probe_server.stop()`; `alchemy/native.py` rolls back and closes sessions on both normal errors and `CancelledError`; `SQLAlchemyAsyncCursor.close()` never leaks cursors when called outside a greenlet.
- **No event-loop blocking**: `AsyncSessionBroker` and `ObjectStoreBackend.*_async` offload blocking sync transport or filesystem I/O via `run_sync`.
- **Atomic file writes**: `onefile.py`, `ai/install.py`, `js.py`, and `inspect_cmd.py` write to a same-directory temp file and commit via `os.replace()`.
- **Backward compatibility**: All existing `__all__` symbols, class names, method signatures, and type annotations pass strict `mypy` and `ruff`.

## 3. Documentation & OKF Knowledge Plan

Tracking `[0/5 files documented]` — every OKF knowledge chapter below is owned by `ch08:t09` (cross-chapter present-tense OKF knowledge sync); `ch06` tasks do not edit `.agents/bundles/knowledge/`:

- [ ] `.agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md` (`ch08:t09`) — Document `AlchemyPlugin` ADR-011 route-scoped teardown, cached sessionmaker, and pre-compiled `SQLAlchemyStore` ASTs.
- [ ] `.agents/bundles/knowledge/domains/data/broker-and-shm-leases.md` (`ch08:t09`) — Document broker process-local L1 statement cache, single-lock checkout, and direct non-blocking async SHM ops.
- [ ] `.agents/bundles/knowledge/domains/framework/cli.md` (`ch08:t09`) — Document lazy `vtb` subcommand loading, deferred `VertebraEnv.from_env()`, and context-scoped plugin isolation.
- [ ] `.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md` (`ch08:t09`) — Document batched `export_static_spa` Bun execution and `HmrEventRouter` lifecycle locking.
- [ ] `.agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md` (`ch08:t09`) — Document 48-byte trailer seek, streaming SHA-256 verification, single-pass zstd tar, and atomic writes in `OnefileBuilder`.

## 4. Requirement-to-Task Traceability Matrix

| Req | Task ID | Verification Strategy | Targeted Test Seam |
|---|---|---|---|
| R6.1 | `ch06:t01` | `behavior_tdd` | `tests/unit/extensions/web/test_web_shared_primitives.py` |
| R6.2 | `ch06:t02` | `behavior_tdd` | `tests/unit/extensions/litestar/test_{fastpath,plugin,queues,security}.py` |
| R6.3 | `ch06:t03` | `regression_tdd` | `tests/unit/extensions/{fastapi,starlette,flask}/test_plugin.py` |
| R6.4 | `ch06:t04` | `regression_tdd` | `tests/unit/extensions/django/test_{plugin,cache,tasks,orm,*_backend}.py` |
| R6.5 | `ch06:t05` | `regression_tdd` | `tests/unit/extensions/broker/test_{transport,stream,shm_broker,lease_broker}.py` |
| R6.6 | `ch06:t06` | `behavior_tdd` | `tests/unit/extensions/alchemy/test_{native_alchemy_plugin,cache,storage,exports}.py` |
| R6.7 | `ch06:t07` | `behavior_tdd` | `tests/unit/extensions/sqlalchemy/test_{pool,types,async_adapter,dialects,*_dialect}.py` |
| R6.8 | `ch06:t08` | `behavior_tdd` | `tests/unit/extensions/grpc/test_*.py` + `tests/unit/extensions/apex/test_*.py` |
| R6.9 | `ch06:t09` | `behavior_tdd` | `tests/unit/cli/test_{cli,plugin_registry,run_with_workers,cli_theme,cli_dev,cli_inspect,cli_js,ai_cli,convert_engine}.py` |
| R6.10 | `ch06:t10` | `regression_tdd` | `tests/unit/build/{packaging/test_onefile,packaging/test_standalone,test_spa_export,test_orchestrator,codegen/test_watch}.py` |

## 5. Implementation Plan

- [ ] `ch06:t01` — Extract shared `extensions/web/` primitives and optimize `threadpool.py` and `wsgi_fastpath.py` (`tasks/t01-shared-web-extension-primitives.md`)
- [ ] `ch06:t02` — Accelerate Litestar direct plans/fastpath and consolidate Litestar extension modules (`tasks/t02-litestar-fastpath-and-extension-debloat.md`)
- [ ] `ch06:t03` — Optimize and consolidate FastAPI, Starlette, and Flask fastpaths, stores, channels, and offload (`tasks/t03-fastapi-starlette-flask-fastpath-and-consolidation.md`)
- [ ] `ch06:t04` — Optimize Django router/fastpath/tasks, fix channels/cache/db/models bugs, and replace 4 SQL scanners (`tasks/t04-django-fastpath-concurrency-and-backend-debloat.md`)
- [ ] `ch06:t05` — Add broker L1 statement cache, single-lock checkout, non-blocking async ops, and stream dedup (`tasks/t05-broker-l1-cache-locking-and-stream-dedup.md`)
- [ ] `ch06:t06` — Migrate AlchemyPlugin to ADR-011 teardown, fix async blocking, fast-path codecs, and unify Sync/Async (`tasks/t06-alchemy-route-scoped-teardown-and-unification.md`)
- [ ] `ch06:t07` — Pre-compile SQLAlchemyStore ASTs, hoist Vector processors, fix pool/adapter/Spanner/Sybase, and dedup dialects (`tasks/t07-sqlalchemy-store-types-pool-and-dialect-dedup.md`)
- [ ] `ch06:t08` — Optimize gRPC unary fastpath and health watch queue, and fix APEX copy/race and client locks (`tasks/t08-grpc-unary-fastpath-and-apex-concurrency.md`)
- [ ] `ch06:t09` — Switch vtb CLI to lazy subcommand loading, defer user-app load, and fix CLI concurrency/atomicity (`tasks/t09-lazy-cli-startup-and-cli-safety.md`)
- [ ] `ch06:t10` — Harden OnefileBuilder seek/single-pass zstd/atomic writes, batch SPA Bun runs, and fix HMR router (`tasks/t10-build-packaging-spa-batching-and-hmr-hardening.md`)

### Fast Chapter Gate (`< 60s`)

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/web src/py/vertebra/extensions/litestar src/py/vertebra/extensions/fastapi src/py/vertebra/extensions/starlette src/py/vertebra/extensions/flask src/py/vertebra/extensions/django src/py/vertebra/extensions/alchemy src/py/vertebra/extensions/broker src/py/vertebra/extensions/sqlalchemy src/py/vertebra/extensions/grpc src/py/vertebra/extensions/apex src/py/vertebra/cli src/py/vertebra/build
uv run --no-sync mypy src/py/vertebra/extensions/web src/py/vertebra/extensions/alchemy src/py/vertebra/extensions/broker src/py/vertebra/extensions/grpc src/py/vertebra/extensions/apex src/py/vertebra/cli/__init__.py src/py/vertebra/cli/plugin_registry.py src/py/vertebra/build/packaging/onefile.py src/py/vertebra/build/spa.py
uv run --no-sync pytest src/py/tests/unit/extensions/web src/py/tests/unit/extensions/litestar/test_fastpath.py src/py/tests/unit/extensions/fastapi src/py/tests/unit/extensions/starlette src/py/tests/unit/extensions/flask src/py/tests/unit/extensions/django/test_plugin.py src/py/tests/unit/extensions/alchemy src/py/tests/unit/extensions/broker src/py/tests/unit/extensions/sqlalchemy/test_pool.py src/py/tests/unit/extensions/grpc/test_grpc_discovery.py src/py/tests/unit/extensions/apex src/py/tests/unit/cli/test_cli.py src/py/tests/unit/cli/test_plugin_registry.py src/py/tests/unit/build/packaging/test_onefile.py src/py/tests/unit/build/test_spa_export.py -q --tb=short
```

## 6. Current State & Remaining Plan Snapshot

- **State**: `planned` (`status: stable`, `plan_revision: 3`, `plan_commit: f9db7db3`).
- **Next step**: Execute Wave 1 (`ch06:t01`, `ch06:t02`, `ch06:t05`, `ch06:t07`, `ch06:t08`, `ch06:t09`, `ch06:t10`) in parallel once `ch04` and `ch05` complete, then run Wave 2 (`ch06:t03`, `ch06:t04`, `ch06:t06`) and verify the Fast Chapter Gate plus CLI import latency probes (`make bench-micro`); all 5 listed OKF knowledge chapters sync in `ch08:t09`.

[^repo-audit]: `../../research/repo-wide-performance-and-debloat_20261219.md`
[^web-threadpool]: `src/py/vertebra/extensions/web/threadpool.py`
[^web-wsgi]: `src/py/vertebra/extensions/web/wsgi_fastpath.py`
[^litestar-plan]: `src/py/vertebra/extensions/litestar/_direct_plan.py`
[^litestar-fastpath]: `src/py/vertebra/extensions/litestar/fastpath.py`
[^fastapi-fastpath]: `src/py/vertebra/extensions/fastapi/fastpath.py`
[^fastapi-plugin]: `src/py/vertebra/extensions/fastapi/plugin.py`
[^starlette-store]: `src/py/vertebra/extensions/starlette/store.py`
[^flask-fastpath]: `src/py/vertebra/extensions/flask/fastpath.py`
[^flask-channels]: `src/py/vertebra/extensions/flask/channels.py`
[^django-router]: `src/py/vertebra/extensions/django/router.py`
[^django-backends]: `src/py/vertebra/extensions/django/db/backends/__init__.py`
[^alchemy-native]: `src/py/vertebra/extensions/alchemy/native.py`
[^broker-transport]: `src/py/vertebra/extensions/broker/transport.py`
[^sa-store]: `src/py/vertebra/extensions/sqlalchemy/store.py`
[^grpc-registry]: `src/py/vertebra/extensions/grpc/registry.py`
[^apex-bridge]: `src/py/vertebra/extensions/apex/bridge.py`
[^cli-registry]: `src/py/vertebra/cli/plugin_registry.py`
[^build-onefile]: `src/py/vertebra/build/packaging/onefile.py`
[^build-spa]: `src/py/vertebra/build/spa.py`
