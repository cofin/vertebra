---
type: Spec
parent_flow: backlog-fixes
chapter_id: ch09-sqlspec-sqlalchemy-host-extensions
title: "SQLSpec, SQLAlchemy, and Host Extensions Backlog Fixes"
description: "Resolve 11 SQLSpec, SQLAlchemy, FastAPI, Starlette, Flask, Litestar, Django, and Email backlog issues (#500-#510) across 13 worksheets in one stacked PR."
status: draft
state: completed
planning_status: complete
depends_on_chapters:
  - ch01-cli-and-logging
  - ch04-postgres-and-oracle
  - ch05-duckdb-sqlite-bigquery-spanner-databricks
  - ch08-queues-broker-shm-cache-pubsub
replan_trigger: null
current_task: null
planning_quality: standard
planning_degraded_reason: null
kind: Spec
parent_prd: null
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
last_reviewed_commit: e6d18d3b0
created_at: "2026-12-15T22:55:00Z"
tags:
  - sqlspec
  - sqlalchemy
  - fastapi
  - starlette
  - flask
  - litestar
  - django
  - email
sources:
  - id: sqlspec-native
    resource: "repo:src/py/vertebra/extensions/sqlspec/native.py::SQLSpecPlugin"
    title: "Native SQLSpecPlugin DI providers, bindings, and pool lifecycle"
  - id: sqlspec-plugin
    resource: "repo:src/py/vertebra/extensions/sqlspec/plugin.py::_BaseProxyConfig"
    title: "SQLSpec ProxySyncConfig and ProxyAsyncConfig initialization"
  - id: sqlspec-provider
    resource: "repo:src/py/vertebra/extensions/sqlspec/provider/_common.py::_BaseSQLSpecProvider"
    title: "SQLSpec SHM host provider base and result normalization"
  - id: sqlspec-proxy
    resource: "repo:src/py/vertebra/extensions/sqlspec/proxy/_sync.py::ProxySyncDriver"
    title: "SQLSpec proxy sync/async driver execution and exception mapping"
  - id: sqlspec-spanner-driver
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py::SpannerSyncDriver"
    title: "SQLSpec Spanner sync/async driver dialect and statement config reuse"
  - id: sqlspec-mysql-core
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/mysql/core.py::driver_profile"
    title: "MySQL SQLSpec driver profile and type coercions"
  - id: sqlspec-sqlite-core
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/sqlite/core.py::driver_profile"
    title: "SQLite SQLSpec driver profile and type coercions"
  - id: sa-sqlite
    resource: "repo:src/py/vertebra/extensions/sqlalchemy/dialects/sqlite.py::_SQLiteDialectMixin"
    title: "SQLAlchemy SQLite +vtb/+vtb_async dialect mixin"
  - id: sa-types
    resource: "repo:src/py/vertebra/extensions/sqlalchemy/types.py::PgVector"
    title: "SQLAlchemy PgVector slotted UserDefinedType"
  - id: fastapi-fastpath
    resource: "repo:src/py/vertebra/extensions/fastapi/fastpath.py::DirectRouteDispatcher"
    title: "FastAPI direct route dispatcher and Dependant solver"
  - id: starlette-plugin
    resource: "repo:src/py/vertebra/extensions/starlette/plugin.py::VertebraPlugin"
    title: "Starlette VertebraPlugin init_app and finalize lifecycle"
  - id: cli-init
    resource: "repo:src/py/vertebra/cli/__init__.py::_build_cli"
    title: "Root vtb Click CLI command registration"
  - id: litestar-plan
    resource: "repo:src/py/vertebra/extensions/litestar/_direct_plan.py::compile_direct_signature_plan"
    title: "Litestar direct signature plan compilation and execution"
  - id: django-storage
    resource: "repo:src/py/vertebra/extensions/django/storage.py::DjangoStorage"
    title: "Django object storage path and timestamp helpers"
  - id: django-tasks
    resource: "repo:src/py/vertebra/extensions/django/tasks.py::TaskBackend"
    title: "Django TaskBackend and _SHARED_RESULTS alias tracking"
  - id: email-ses
    resource: "repo:src/py/vertebra/framework/email/ses.py::SESEmailTransport"
    title: "SES REST email transport and raw MIME encoding"
  - id: email-providers
    resource: "repo:src/py/vertebra/framework/email/providers.py::WebhookVerifier"
    title: "REST transactional email transports and webhooks"
  - id: pyproject
    resource: "repo:pyproject.toml"
    title: "Python package dependencies including sqlspec floor"
---

# Chapter 9: SQLSpec, SQLAlchemy, and Host Extensions

<!-- truth: start -->
- Resolves all 11 SQLSpec, SQLAlchemy, host-framework, and email backlog issues (`#500`–`#510`) across 13 worksheets (`ch09:t01`–`ch09:t13`) targeting one stacked PR after `ch04`, `ch05`, and `ch08`.
- Issues `#501` (`provider/*` and `proxy/*`) and `#503` (MySQL/SQLite/`pyproject.toml`/`uv.lock` and Spanner/`Proxy*Config`) split into two tasks each (`t02`/`t03` and `t05`/`t06`) so every task stays at or below 240 LOC and keeps ready tasks on separate files.
- Shared `ch09` test and source files (`test_proxy.py`, `t05 -> t06`) are ordered via `depends_on` (`t02 -> t03 -> t06`, `t05 -> t06`), while `ch09:t09` isolates Flask CLI work to `cli/flask.py`, `cli/__init__.py`, `cli/inspect_cmd.py`, and regenerated `docs/reference/cli.md` without touching `ch01`-owned CLI Python files.
- Verified pre-existing implementations in `#508` (`DjangoStorage.path` / `get_modified_time`) and `#510` (`SESEmailTransport` raw MIME) are extended for missing local `get_created_time` / `get_accessed_time` and missing Postmark/Brevo/SparkPost email transports plus full test coverage.
- Shared OKF limitation chapters (`.agents/bundles/knowledge/domains/extensions/*.md` and `framework/framework-extension-limitations.md`), `AGENTS.md`, and `CHANGELOG.md` are updated in `ch12-packaging-and-docs` (`#529`).
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Scope & Verified Baseline

This chapter covers issues `#500`–`#510` across `extensions/sqlspec/`, `extensions/sqlalchemy/`, `extensions/fastapi/`, `extensions/starlette/`, `cli/`, `extensions/litestar/`, `extensions/django/`, and `framework/email/`. Direct inspection of HEAD `468b320` established the live state:

- `SQLSpecPlugin` registers `replica_session_key`, `replica_connection_key`, and an opt-in `routing_session_key`, but lacks `replica_pool_key` registration/lifecycle, read/write routing middleware, header/cookie routing controls, and sticky-primary-after-write session selection (`#500`)[^sqlspec-native].
- `SQLSpecSyncProvider`/`SQLSpecAsyncProvider` and `ProxySyncDriver`/`ProxyAsyncDriver` diverge from native drivers on `RETURNING` rows from `execute()`, `select_one*` column metadata, empty `ArrowResult` schemas, `execute_many` row counts, `StackExecutionError` context, and non-map exception propagation (`#501`)[^sqlspec-provider][^sqlspec-proxy].
- `SyncSQLiteDialect` and `AsyncSQLiteDialect` omit `AUTOCOMMIT` isolation-level handling, and `PgVector` uses `__slots__` without `adapt()`, causing `type_descriptor(PgVector(dim))` / `_PGVectorCast` to lose `dimensions` (`#502`)[^sa-sqlite][^sa-types].
- `mysql/core.py` and `sqlite/core.py` allocate `lambda value: value` per `driver_profile()` call, `SpannerSyncDriver`/`SpannerAsyncDriver` replace `StatementConfig` per session on dialect check, `Proxy*Config` passes `_statement_cache_holder` without copying `driver_features`, and `pyproject.toml` pins `sqlspec>=0.76.1` (`#503`)[^sqlspec-mysql-core][^sqlspec-sqlite-core][^sqlspec-spanner-driver][^sqlspec-plugin][^pyproject].
- `vertebra.extensions.fastapi.fastpath` and `dependencies.py` mark `Header`, `Cookie`, list `Query`, security dependencies (`SecurityScopes`), and custom `APIRoute` handler wrappers as ineligible for the fast path (`#504`)[^fastapi-fastpath].
- `vertebra.extensions.starlette.plugin.VertebraPlugin.init_app()` returns early whenever `_vertebra_initialized` is truthy without re-finalizing newly added routes or middleware (`#505`)[^starlette-plugin].
- `cli/` integrates Litestar, SQLSpec, and Alchemy commands while Flask lacks a `vtb flask` command group (`FLASK_APP` / `app.cli` discovery) and `vtb info` / `vtb routes` inspection (`#506`)[^cli-init].
- `vertebra.extensions.litestar._direct_plan` encodes responses with `encode_json_bytes` instead of precompiled custom core-schema serializers and does not resolve `TypeVar` bindings on generic `Controller` subclasses (`#507`)[^litestar-plan].
- `DjangoStorage` already implements `path()` for `file://` and `get_modified_time()`, while `get_created_time()` and `get_accessed_time()` raise `NotImplementedError` even for local `file://` stores (`#508`)[^django-storage].
- `vertebra.extensions.django.tasks._SHARED_RESULTS` keeps an unbounded `dict` of dynamic alias keys (`#509`)[^django-tasks].
- `SESEmailTransport` already builds raw MIME payloads for attachments and custom headers (`#510` part 1)[^email-ses], while `EmailBackendType` and `framework/email/providers.py` omit Postmark, Brevo, and SparkPost transactional transports (`#510` part 2)[^email-providers].

### 1.2 Chapter Dependencies

`ch09-sqlspec-sqlalchemy-host-extensions` depends on `ch04-postgres-and-oracle` (`#458`, `#462`), `ch05-duckdb-sqlite-bigquery-spanner-databricks` (`#470`), and `ch08-queues-broker-shm-cache-pubsub` (`#501` broker parity). `ch12-packaging-and-docs` depends on `ch09` to align core/server wheel boundaries (`#552`) and update limitation chapters (`#529`).

## 2. Requirements, Concrete Contracts & Architecture

### Requirements

- **`R9.1` (`#500`, `ch09:t01`)**: Add `replica_pool_key` (`<pool_key>_replica`) provider/lifespan tracking from `config.replica_groups` and opt-in request-scoped read/write routing middleware (`enable_routing_middleware`, `default_routing_mode: Literal["primary", "auto"]`, `routing_header`, `primary_pin_cookie`, `RoutingContext`) to `SQLSpecPlugin`, registering zero hooks and zero extra providers when routing is off[^sqlspec-native].
- **`R9.2` (`#501`, `ch09:t02`, `ch09:t03`)**: Align provider RPC framing and proxy driver execution with native SQLSpec drivers for `RETURNING` results, `select_one*` columns, empty `ArrowResult` schemas, `execute_many` row counts, `StackExecutionError`, and exception preservation, verified by side-by-side parity tests[^sqlspec-provider][^sqlspec-proxy].
- **`R9.3` (`#502`, `ch09:t04`)**: Add `AUTOCOMMIT` isolation-level methods to `_SQLiteDialectMixin` and preserve `dimensions` / `column_name` across `PgVector.adapt()` (and sibling slotted vector types)[^sa-sqlite][^sa-types].
- **`R9.4` (`#503`, `ch09:t05`, `ch09:t06`)**: Replace per-call `lambda` coercions in `mysql/core.py` and `sqlite/core.py` with module-level `_identity`, conditionally bump `sqlspec>=0.76.2` in `pyproject.toml` (`[dependency-groups].test`) and `uv.lock` when resolvable, avoid per-session `StatementConfig` replacement in Spanner drivers, and copy `driver_features` minus `_statement_cache_holder` in `Proxy*Config`[^sqlspec-mysql-core][^sqlspec-sqlite-core][^sqlspec-spanner-driver][^sqlspec-plugin][^pyproject].
- **`R9.5` (`#504`, `ch09:t07`)**: Compile `Header`, `Cookie`, repeated/list `Query`, FastAPI security dependencies (`SecurityScopes` / OAuth/APIKey/HTTP schemes), and custom route handler wrappers on the FastAPI fast path[^fastapi-fastpath].
- **`R9.6` (`#505`, `ch09:t08`)**: Re-finalize compiled routes, fastpath dispatcher, and offload plan when `Starlette` `VertebraPlugin.init_app` runs on an already-initialized app without duplicating middleware or mounted routes[^starlette-plugin].
- **`R9.7` (`#506`, `ch09:t09`)**: Add `vtb flask` CLI integration (`FLASK_APP` / factory discovery, lazy `vertebra.extensions.flask` imports, `app.cli` command forwarding, `routes`), Flask `vtb info` / `vtb routes` support, and regenerated `docs/reference/cli.md` without editing `ch01`-owned CLI Python files[^cli-init].
- **`R9.8` (`#507`, `ch09:t10`)**: Resolve `TypeVar` bindings on generic Litestar `Controller` subclasses and precompile custom Pydantic `__get_pydantic_core_schema__` response encoders on `_direct_plan`[^litestar-plan].
- **`R9.9` (`#508`, `ch09:t11`)**: Support local `path()` (`file://` / `local://`) and `get_created_time()` / `get_accessed_time()` / `get_modified_time()` from local stat metadata and object metadata, keeping clear `NotImplementedError` for unsupported remote stores[^django-storage].
- **`R9.10` (`#509`, `ch09:t12`)**: Bound `_SHARED_RESULTS` in `extensions/django/tasks.py` as an LRU `OrderedDict` with explicit `close()` / `clear_shared_results()` eviction[^django-tasks].
- **`R9.11` (`#510`, `ch09:t13`)**: Verify SES raw MIME attachment and custom header handling, and add Postmark, Brevo, and SparkPost REST email transports plus webhook verifiers matching `EmailTransport`[^email-ses][^email-providers].

### Non-Goals

- Do not edit `ch01`-owned CLI files (`cli/plugin_registry.py`, `cli/run.py`, `cli/dev.py`, `cli/workers.py`, `cli/banner/renderer.py`) or `ch12` wheel/doc files (`src/rs/vertebra-http/pyproject.toml`, `.agents/bundles/knowledge/**`, `CHANGELOG.md`, `AGENTS.md`).
- Do not create standalone `test_*remediation*.py` or `test_*audit*.py` files; extend existing canonical test modules with `@pytest.mark.parametrize` and zero inline `#` comments.
- Do not require live cloud SES, Postmark, Brevo, SparkPost, or Spanner endpoints in unit suites; test via local HTTP/driver doubles.

### Failure Modes

- **Sticky-primary cookie/state leakage across requests**: `SQLSpecPlugin` must track sticky-primary state on the request `DIContext` / response hook rather than process-global state so concurrent requests stay isolated[^sqlspec-native].
- **Stale `_statement_cache_holder` pinning**: When `ProxySyncConfig`/`ProxyAsyncConfig` receives an explicit `statement_config` or `derive_pool`, mutating `config.driver_features` directly or leaving `_statement_cache_holder` attached leaks dead holders across pool closes (`#503`)[^sqlspec-plugin].
- **Custom handler / security bailout regressions in FastAPI**: Fast-path security dependencies raising `HTTPException` with custom headers (`WWW-Authenticate`) must serialize identically to FastAPI rather than bypassing 401/403 status and headers (`#504`)[^fastapi-fastpath].
- **Host import boundary violation**: `cli/flask.py` may import `flask` lazily via `ensure_module`, while `vertebra.extensions.flask` remains isolated from sibling framework extensions and `vertebra.cli` (`#506`)[^cli-init].

### Alternatives Considered

| Decision | Selected Shape | Alternatives Rejected | Trade-Off (Module Depth, Locality, Adapter Count) |
| --- | --- | --- | --- |
| Native `SQLSpecPlugin` Read Routing (`#500`) | Request-scoped routing state inside `SQLSpecPlugin` (`native.py`) with `replica_pool_key` and sticky-primary write hook[^sqlspec-native] | (B) Separate ASGI routing middleware package; (C) Per-adapter routing wrappers inside `adapters/*/config.py` | **Depth:** high (single coordinator in `SQLSpecPlugin`); **Locality:** confined to `native.py` (`0` adapter edits); **Adapters:** `0` extra middleware classes or per-engine shims, unlike (B) and (C). |
| Proxy vs Native Parity (`#501`) | Normalize response metadata, `RETURNING` rows, empty Arrow schemas, and full exception round-trip across `_BaseSQLSpecProvider`[^sqlspec-provider] and `_BaseProxyDriverMixin`[^sqlspec-proxy] | (B) Reconstruct results per driver method in `ProxySyncDriver`/`ProxyAsyncDriver` only; (C) Wrap native drivers in a generic RPC reflection proxy | **Depth:** high (protocol invariants enforced at provider/proxy boundary); **Locality:** `6` files split across `t02`/`t03`; **Adapters:** `0` runtime proxies, avoiding silent column/error loss in (B). |
| Flask CLI Integration (`#506`) | Add `vtb flask` group in `cli/flask.py` mounted in `cli/__init__.py` plus `url_map` extraction in `cli/inspect_cmd.py`[^cli-init] | (B) Modify `cli/plugin_registry.py` and `cli/run.py` directly; (C) Ship a standalone `vtb-flask` entrypoint script | **Depth:** high (`vtb` owns discovery, `app.cli` commands, and inspection cleanly); **Locality:** `0` edits to `ch01`-owned CLI files; **Adapters:** `1` focused CLI module, avoiding cross-chapter merge conflicts of (B). |

## 3. Documentation & OKF Knowledge Plan

Checklist status: `[0/2 deferred to ch12-packaging-and-docs]`

| Target | Planned Update | Owning Chapter |
| --- | --- | --- |
| `.agents/bundles/knowledge/domains/extensions/{sqlspec,sqlalchemy,alchemy}-limitations.md` & `framework/framework-extension-limitations.md` | Clear resolved limits (`#500`–`#510`: native read routing, `PgVector.adapt`, `sqlspec>=0.76.2`, Starlette `init_app`, FastAPI fastpath, Litestar generic controllers, Django storage timestamps) | `ch12-packaging-and-docs` |
| `.agents/bundles/knowledge/domains/framework/distributed-queues-and-email.md` | Document Postmark, Brevo, and SparkPost email transports (`#510`) | `ch12-packaging-and-docs` |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Issue | Task ID | Target Code Seams | Verification Command |
| --- | --- | --- | --- | --- |
| `R9.1` Native read routing & replica pool keys | `#500` | `ch09:t01` | `extensions/sqlspec/native.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py -q --tb=short` |
| `R9.2` Provider parity & framing | `#501` | `ch09:t02` | `extensions/sqlspec/provider/{_common,_sync,_async}.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_proxy.py -q --tb=short` |
| `R9.2` Proxy vs native parity suite | `#501` | `ch09:t03` | `extensions/sqlspec/proxy/{_common,_sync,_async}.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_proxy.py -q --tb=short` |
| `R9.3` SQLite `AUTOCOMMIT` & `PgVector` dimensions | `#502` | `ch09:t04` | `extensions/sqlalchemy/{dialects/sqlite.py,types.py}` | `uv run --no-sync pytest src/py/tests/unit/extensions/sqlalchemy/test_dialects.py src/py/tests/unit/extensions/sqlalchemy/test_types.py -q --tb=short` |
| `R9.4` Config lambdas & conditional `sqlspec>=0.76.2` | `#503` | `ch09:t05` | `extensions/sqlspec/adapters/{mysql,sqlite}/core.py`, `pyproject.toml`, `uv.lock` | `uv lock --check && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_mysql.py src/py/tests/unit/extensions/sqlspec/adapters/test_sqlite.py -q --tb=short` |
| `R9.4` Spanner config reuse & proxy cache holder | `#503` | `ch09:t06` | `extensions/sqlspec/{adapters/spanner/{driver,config}.py,plugin.py}` | `uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py src/py/tests/unit/extensions/sqlspec/test_proxy.py src/py/tests/unit/extensions/sqlspec/test_cache_hit.py -q --tb=short` |
| `R9.5` FastAPI headers, cookies, lists, security, custom handlers | `#504` | `ch09:t07` | `extensions/fastapi/{dependencies,fastpath,router}.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/fastapi/test_plugin.py -q --tb=short` |
| `R9.6` Starlette `init_app` re-finalize | `#505` | `ch09:t08` | `extensions/starlette/plugin.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/starlette/test_plugin.py -q --tb=short` |
| `R9.7` Flask CLI integration | `#506` | `ch09:t09` | `cli/{flask.py,__init__.py,inspect_cmd.py}`, `docs/reference/cli.md` | `uv run --no-sync pytest src/py/tests/unit/extensions/flask/test_plugin.py -q --tb=short && uv run --no-sync python -m tools.docs.generate_cli_docs --check` |
| `R9.8` Litestar custom schemas & generic controllers | `#507` | `ch09:t10` | `extensions/litestar/{_direct_plan,router}.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/litestar/test_fastpath.py src/py/tests/unit/extensions/litestar/test_router.py -q --tb=short` |
| `R9.9` Django storage `path()` & file times | `#508` | `ch09:t11` | `extensions/django/storage.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/django/test_storage.py -q --tb=short` |
| `R9.10` Django tasks `_SHARED_RESULTS` bound | `#509` | `ch09:t12` | `extensions/django/tasks.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/django/test_tasks.py -q --tb=short` |
| `R9.11` SES attachments & new email transports | `#510` | `ch09:t13` | `framework/email/{base,providers,__init__}.py` | `uv run --no-sync pytest src/py/tests/unit/framework/test_email_providers.py -q --tb=short` |

## 5. Implementation Plan

### Tasks

- [x] [e6d18d3] `ch09:t01` — Add read routing, sticky primary after write, and replica pool keys to native `SQLSpecPlugin` (`#500`)
- [x] [e6d18d3] `ch09:t02` — Align SQLSpec provider results, empty Arrow schemas, and exception payloads (`#501` part 1)
- [x] [e6d18d3] `ch09:t03` — Enforce proxy vs native driver parity and add side-by-side parity tests (`#501` part 2; depends on `ch09:t02`)
- [x] [e6d18d3] `ch09:t04` — Support `AUTOCOMMIT` on SQLite dialect and preserve `PgVector` dimensions in `adapt()` (`#502`)
- [x] [e6d18d3] `ch09:t05` — Eliminate per-call config lambdas in MySQL/SQLite and bump `sqlspec>=0.76.2` (`#503` part 1)
- [x] [e6d18d3] `ch09:t06` — Stop Spanner session `StatementConfig` churn and strip proxy `_statement_cache_holder` (`#503` part 2; depends on `ch09:t03`, `ch09:t05`)
- [x] [e6d18d3] `ch09:t07` — Support headers, cookies, list queries, security dependencies, and custom handlers on FastAPI fast path (`#504`)
- [x] [e6d18d3] `ch09:t08` — Re-finalize compiled Starlette routes and middleware on `VertebraPlugin.init_app` (`#505`)
- [x] [e6d18d3] `ch09:t09` — Add `vtb flask` CLI integration and Flask inspection support (`#506`)
- [x] [e6d18d3] `ch09:t10` — Support custom core-schema return encoders and generic `Controller` subclasses in Litestar direct plan (`#507`)
- [x] [e6d18d3] `ch09:t11` — Support local `path()` and accessed/created/modified timestamps on `DjangoStorage` (`#508`)
- [x] [e6d18d3] `ch09:t12` — Bound and evict `_SHARED_RESULTS` alias keys in `extensions/django/tasks.py` (`#509`)
- [x] [e6d18d3] `ch09:t13` — Verify SES raw MIME attachments and add Postmark, Brevo, and SparkPost email transports (`#510`)

### Chapter Verification Checkpoint

After completing `ch09:t01` through `ch09:t13`, run the chapter-scoped Ruff, Mypy, and pytest suite across `src/py/vertebra/extensions/`, `src/py/vertebra/cli/flask.py`, `src/py/vertebra/framework/email/`, and their unit test modules before committing and moving to `ch12-packaging-and-docs`.

## 6. Current State & Remaining Plan Snapshot

Chapter `ch09-sqlspec-sqlalchemy-host-extensions` is planned (`status: draft`, `state: planned`, `planning_status: complete`, `plan_revision: 1`, `plan_commit: "468b320"`). All 13 task worksheets (`ch09:t01`–`ch09:t13`) are ready for execution once `ch04`, `ch05`, and `ch08` close.
