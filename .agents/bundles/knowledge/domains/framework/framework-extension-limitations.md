---
type: Gotcha
title: Framework Extension Limitations
description: Operational boundaries across Django driver-free DatabaseWrapper backends, Flask-Caching extra requirements, Starlette/FastAPI init_app idempotency, SharedQueue macOS 31-byte POSIX SHM hashing, and optional host import gates.
status: stable
tags:
  - framework
  - extensions
  - django
  - flask
  - starlette
  - fastapi
  - shm
  - limitations
generated:
  by: flow/0.30.1
  at: "2026-11-17T05:50:00Z"
verified:
  - by: agent:flow-executor
    at: "2026-11-17T05:50:00Z"
    commit: 5a833832
sources:
  - id: django-mysql-base
    resource: repo:src/py/vertebra/extensions/django/db/backends/mysql/base.py
    title: Driver-free Django MySQL BaseDatabaseWrapper subclass
  - id: django-oracle-base
    resource: repo:src/py/vertebra/extensions/django/db/backends/oracle/base.py
    title: Driver-free Django Oracle BaseDatabaseWrapper subclass
  - id: django-spanner-base
    resource: repo:src/py/vertebra/extensions/django/db/backends/spanner/base.py
    title: Django Spanner BaseDatabaseWrapper requiring django-google-spanner
  - id: flask-cache-py
    resource: repo:src/py/vertebra/extensions/flask/cache.py
    title: Lazy FlaskCachingBackend subclassing flask_caching BaseCache
  - id: starlette-plugin-py
    resource: repo:src/py/vertebra/extensions/starlette/plugin.py
    title: Starlette VertebraPlugin.init_app idempotency guard
  - id: fastapi-plugin-py
    resource: repo:src/py/vertebra/extensions/fastapi/plugin.py
    title: FastAPI VertebraPlugin.init_app idempotency guard
  - id: queue-ring-rs
    resource: repo:src/rs/vertebra-py/src/queue_ring.rs
    title: SharedQueue POSIX shared-memory path hashing and bounds
  - id: pyproject-toml
    resource: repo:pyproject.toml
    title: Optional host extra dependencies for framework extensions
  - id: litestar-vite-plugin-py
    resource: repo:src/py/vertebra/extensions/litestar/vite/plugin.py
    title: Slotted BundlerVitePlugin(VitePlugin) exposing client_aliases
  - id: litestar-direct-plan-py
    resource: repo:src/py/vertebra/extensions/litestar/_direct_plan.py
    title: Litestar direct signature plan body decoder and JSON encoding path
  - id: fastapi-fastpath-py
    resource: repo:src/py/vertebra/extensions/fastapi/fastpath.py
    title: FastAPI direct route response serializer and TypeAdapter fallback
  - id: router-generic-controller-py
    resource: repo:src/py/vertebra/framework/routing/router.py::Controller
    title: Generic Controller[T] TypeVar substitution and constructor factory wrapper
---

# Framework Extension Limitations

<!-- truth: start -->
- Django `mysql`, `oracle`, and `spanner` `DatabaseWrapper` subclasses bind `vertebra.db.dbapi` without injecting `sys.modules` driver shims (`MySQLdb`, `oracledb`, `psycopg`); `spanner` still requires `django-google-spanner` (`django_spanner.base`) via `ensure_module`, and live host database conformance requires external database or emulator instances [^django-mysql-base] [^django-oracle-base] [^django-spanner-base].
- `vertebra.extensions.flask.cache.FlaskCachingBackend` subclasses `flask_caching.backends.base.BaseCache` lazily on attribute lookup and raises `MissingDependencyError` unless the app installs `flask-caching` [^flask-cache-py].
- `VertebraPlugin.init_app(app)` in Starlette and FastAPI tracks `app.state._vertebra_initialized` to avoid stacking duplicate lifespan wrappers or ASGI middleware; repeat calls in Starlette skip re-mounting health/docs/MCP routes while refreshing state and re-running `_finalize`, and FastAPI skips duplicate lifespan/middleware installation while re-applying `default_response_class` and `_finalize` (calling `ensure_finalized(app)` during lifespan when routes are added dynamically) [^starlette-plugin-py] [^fastapi-plugin-py].
- `SharedQueue` hashes logical ring names into 22-byte `/vtbq_<16-hex>` paths to stay under macOS's 31-byte POSIX `shm_open` limit (`#[cfg(unix)]`), defaults to `capacity=4096` and `slot_bytes=8192` (configurable via settings or `shm://` query parameters), caps record keys at `MAX_RECORD_KEY_BYTES` (`256`), and relies on 64-bit hash uniqueness across concurrent ring names; oversized payloads spill to `spill_dir` or auxiliary SHM segments only when `slot_bytes >= 64` (`SPILL_MIN_SLOT_BYTES`), raising on smaller slots [^queue-ring-rs].
- Framework extensions (`litestar`, `starlette`, `fastapi`, `flask`, `django`) keep host imports under `TYPE_CHECKING` and load them lazily via `ensure_module`, raising `MissingDependencyError` that names the host package when it is absent; Vertebra declares no extras for host frameworks [^pyproject-toml].
- `vertebra.extensions.litestar.vite.plugin.create_vite_plugin` binds the slotted `BundlerVitePlugin(VitePlugin)` subclass lazily via `ensure_module("litestar_vite", package="litestar-vite")` with no Vertebra `vite` extra, raising `MissingDependencyError` when `litestar-vite` is not installed [^litestar-vite-plugin-py].
- `src/py/vertebra/extensions/litestar/_direct_plan.py` builds cached `_PydanticBodyDecoder` request decoders and `_LitestarCompiledHandlerPlan.response_encoder` serializers (`_build_response_encoder` via `get_pydantic_serializer` or `get_pydantic_type_adapter(ret_hint).dump_json`) for `BaseModel`, Pydantic dataclasses, and custom `__get_pydantic_core_schema__` types, falling back to `encode_json_bytes` only when `ret_hint` is untyped or not a Pydantic schema type [^litestar-direct-plan-py].
- In `src/py/vertebra/extensions/fastapi/fastpath.py`, real `FastAPI` routes with return annotations populate `route.response_field` (`_build_response_serializer` uses `response_field._type_adapter`), so the `get_pydantic_type_adapter(return_annotation)` response serializer branch applies only when `response_field is None` and `response_model is None`; `is_bypass_eligible` now supports security dependencies and `SecurityScopes` while excluding routes with custom middleware, custom exception handlers, unsupported params, or unsupported response models [^fastapi-fastpath-py].
- Generic `Controller[T]` specialization in `src/py/vertebra/framework/routing/router.py` removes `__wrapped__` from specialized method wrappers and uses a factory wrapper (`_create_controller`) for specialized constructor DI (`Provider`), while `litestar/_direct_plan.py` substitutes resolved controller `TypeVar` bindings and falls back (`returns None`) whenever any parameter or return hint retains an unresolved `TypeVar` [^router-generic-controller-py] [^litestar-direct-plan-py].
<!-- truth: end -->

## Operational Boundaries

- **Driver-Free Django Database Backends**: [`vertebra.extensions.django.db.backends.mysql`](../../../../../src/py/vertebra/extensions/django/db/backends/mysql/base.py)[^django-mysql-base] and [`oracle`](../../../../../src/py/vertebra/extensions/django/db/backends/oracle/base.py)[^django-oracle-base] subclass Django's `BaseDatabaseWrapper` directly with `_MySQLIntrospection`, `_OracleIntrospection`, and `MySQLCursorWrapper` (`%s` to `?` placeholder translation) so Django does not import `MySQLdb` or `oracledb`. [`spanner`](../../../../../src/py/vertebra/extensions/django/db/backends/spanner/base.py)[^django-spanner-base] requires `django_spanner.base` (`django-google-spanner`) in `__init__` with no fallback base, and `postgresql` / `sqlite3` subclass Django's built-in wrappers. Unit suites verify `get_connection` and wrapper behavior without live external database servers.
- **`flask-caching` Requirement**: [`FlaskCachingBackend`](../../../../../src/py/vertebra/extensions/flask/cache.py)[^flask-cache-py] binds `flask_caching.backends.base.BaseCache` inside `__getattr__`. Installing `flask` alone without `flask-caching` allows importing `vertebra.extensions.flask.cache.CacheBackend`, but resolving `FlaskCachingBackend` raises `MissingDependencyError` naming `flask-caching`.
- **`init_app` Idempotency Scope**: In Starlette [`VertebraPlugin.init_app`](../../../../../src/py/vertebra/extensions/starlette/plugin.py)[^starlette-plugin-py], repeat calls skip re-mounting health, docs, and MCP routes once `app.state._vertebra_initialized` is set while refreshing state, lifespan/middleware attachment, and `_finalize(...)`. In FastAPI [`VertebraPlugin.init_app`](../../../../../src/py/vertebra/extensions/fastapi/plugin.py)[^fastapi-plugin-py], lifespan wrapping and `_install_asgi_middleware` run only once while `default_response_class` and `_finalize(...)` re-evaluate on subsequent calls (and `ensure_finalized(app)` tracks route signatures during lifespan).
- **`SharedQueue` Platform & Spill Limits**: [`queue_ring.rs`](../../../../../src/rs/vertebra-py/src/queue_ring.rs)[^queue-ring-rs] targets Unix `shm_open` (`#[cfg(unix)]`) and maps any ring name to `/vtbq_<digest:016x>` via `stable_hash64`. Names are bounded below macOS's 31-byte limit, record keys are capped at `256` bytes, oversized payloads spill to `spill_dir` files or auxiliary SHM segments when `slot_bytes >= 64` (raising on smaller slots or full rings), and hash collisions between unrelated logical names would alias the same segment.
- **Optional Host Import Gates**: Every framework extension package isolates host imports behind `TYPE_CHECKING` and `ensure_module` without importing sibling framework extensions or `vertebra.extensions.alchemy`; calling an adapter without its host wheel installed fails with `MissingDependencyError`.
- **`BundlerVitePlugin` Lazy Binding**: [`create_vite_plugin`](../../../../../src/py/vertebra/extensions/litestar/vite/plugin.py)[^litestar-vite-plugin-py] loads `litestar_vite` via `ensure_module("litestar_vite", package="litestar-vite")` and dynamically subclasses `litestar_vite.VitePlugin` as `BundlerVitePlugin` with `__slots__ = ("client_aliases",)` so `isinstance(plugin, VitePlugin)` stays `True` without modifying `litestar_vite.ViteConfig`.

Current framework extension capabilities live in [Framework Extensions: Litestar, Starlette, FastAPI, Flask, and Django](../extensions/litestar.md) and [Distributed Queues, Cron Leader Election & Transactional Email](distributed-queues-and-email.md).

[^django-mysql-base]: `src/py/vertebra/extensions/django/db/backends/mysql/base.py` — Driver-free Django MySQL `BaseDatabaseWrapper` subclass.
[^django-oracle-base]: `src/py/vertebra/extensions/django/db/backends/oracle/base.py` — Driver-free Django Oracle `BaseDatabaseWrapper` subclass.
[^django-spanner-base]: `src/py/vertebra/extensions/django/db/backends/spanner/base.py` — Django Spanner `BaseDatabaseWrapper` requiring `django-google-spanner`.
[^flask-cache-py]: `src/py/vertebra/extensions/flask/cache.py` — Lazy `FlaskCachingBackend` subclassing `flask_caching.backends.base.BaseCache`.
[^starlette-plugin-py]: `src/py/vertebra/extensions/starlette/plugin.py` — Starlette `VertebraPlugin.init_app` idempotency guard.
[^fastapi-plugin-py]: `src/py/vertebra/extensions/fastapi/plugin.py` — FastAPI `VertebraPlugin.init_app` idempotency guard.
[^queue-ring-rs]: `src/rs/vertebra-py/src/queue_ring.rs` — `SharedQueue` POSIX shared-memory path hashing and capacity bounds.
[^pyproject-toml]: `pyproject.toml` — Optional host extra dependencies for framework extensions.
[^litestar-vite-plugin-py]: `src/py/vertebra/extensions/litestar/vite/plugin.py` — Slotted `BundlerVitePlugin(VitePlugin)` exposing `client_aliases`.
[^litestar-direct-plan-py]: `src/py/vertebra/extensions/litestar/_direct_plan.py` — Litestar direct signature plan body decoder and JSON encoding path.
[^fastapi-fastpath-py]: `src/py/vertebra/extensions/fastapi/fastpath.py` — FastAPI direct route response serializer and TypeAdapter fallback.
[^router-generic-controller-py]: `src/py/vertebra/framework/routing/router.py::Controller` — Generic `Controller[T]` `TypeVar` substitution and constructor factory wrapper.
