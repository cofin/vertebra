---
type: Task
id: "ch09:t01"
chapter_id: ch09-sqlspec-sqlalchemy-host-extensions
title: "Add read routing and replica pool keys in native SQLSpecPlugin (#500)"
description: "Add replica_pool_key registration/lifespan handling, configurable read/write routing helpers, and sticky-primary-after-write semantics to vertebra.extensions.sqlspec.native.SQLSpecPlugin."
worksheet_format: full
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/extensions/sqlspec/native.py:58-170"
  - "src/py/vertebra/extensions/sqlspec/native.py:244-328"
  - "src/py/vertebra/extensions/sqlspec/native.py:367-410"
  - "src/py/vertebra/extensions/sqlspec/native.py:428-544"
  - "src/py/vertebra/extensions/sqlspec/native.py:714-759"
  - "src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py:660-710"
  - "src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py:1298-1308"
  - "src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py:1550-1665"
files:
  - src/py/vertebra/extensions/sqlspec/native.py
tests:
  - src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py
estimated_loc: 185
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: e6d18d3b0
sources:
  - id: sqlspec-native
    resource: "repo:src/py/vertebra/extensions/sqlspec/native.py::SQLSpecPlugin"
    title: "Native SQLSpecPlugin DI providers and lifecycle"
tags:
  - sqlspec
  - read-routing
  - replicas
  - di
completed_at: 2026-12-17T00:13:24Z
blocked_reason: null
---

# Task ch09:t01 — Add read routing and replica pool keys in native SQLSpecPlugin (#500)

## Objective & Scope Boundary

Add read-replica pool key registration (`replica_pool_key`) and opt-in request-scoped read/write routing middleware bridged to `sqlspec.utils.routing.RoutingContext` in `SQLSpecPlugin` (`src/py/vertebra/extensions/sqlspec/native.py`)[^sqlspec-native], mirroring upstream `sqlspec.extensions.litestar.plugin` without importing Litestar. Covers GitHub issue `#500` only.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/native.py:58-170` (`_DEPENDENCY_KEY_FIELDS`, `_ConfigBinding`, `_ActiveSessionHandle`)
- `src/py/vertebra/extensions/sqlspec/native.py:244-328` (`SQLSpecPlugin.on_app_init`)
- `src/py/vertebra/extensions/sqlspec/native.py:367-410` (`SQLSpecPlugin._startup`, `_shutdown`)
- `src/py/vertebra/extensions/sqlspec/native.py:428-544` (`_resolve_binding`, `_validate_multi_config`)
- `src/py/vertebra/extensions/sqlspec/native.py:714-759` (`_make_session_provider`)
- `src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py:660-710,1298-1308,1550-1665`

## Symbol & Signature Contracts

1. **`_DEPENDENCY_KEY_FIELDS` and `_ConfigBinding` (`src/py/vertebra/extensions/sqlspec/native.py`)**:
   - Add `"replica_pool_key"` to `_DEPENDENCY_KEY_FIELDS` and `replica_pool_key: str` to `_ConfigBinding`, derived in `_resolve_binding` from `ext.get("replica_pool_key")` or `"db_replica_pool"` when `pool_key == "db_pool"`, else `f"{pool_key}_replica"` (mirroring upstream `sqlspec.extensions.litestar.plugin`).
   - Keep `routing_session_key: str | None` strictly opt-in (`ext.get("routing_session_key") or None`); do not auto-register `"db_routing"` when unconfigured.
   - Parse and validate routing policy fields on `_ConfigBinding` matching upstream `sqlspec`: `default_routing_mode: Literal["primary", "auto"]` (default `"auto"`, raising `ImproperConfigurationError` for any other value), `enable_routing_middleware: bool`, `routing_header: str | None`, `primary_pin_cookie: str | None`, and `primary_pin_secret: bytes | None` via `sqlspec.utils.routing.validate_routing_middleware_settings(...)`. Compute `uses_request_routing: bool` via `sqlspec.extensions._web_common.uses_request_routing(...)` (True only when `enable_routing_middleware` is True and the binding has replicas, `supports_read_routing`, `routing_header`, `primary_pin_cookie`, or `default_routing_mode != "auto"`).
2. **`SQLSpecPlugin.on_app_init`, `_startup`, and `_shutdown` (`src/py/vertebra/extensions/sqlspec/native.py`)**:
   - When `not binding.disable_di`, register an app-scoped provider for `binding.replica_pool_key` returning `state.get(binding.replica_pool_key, state.get(binding.pool_key))` (falling back to primary pool when no replicas are configured, or `None` for `NoPoolSyncConfig` / `NoPoolAsyncConfig` where `supports_pooling=False`).
   - In `_startup`, after `binding.config.create_pool()` succeeds (for `binding.manage_lifespan and binding.supports_pooling`), if `getattr(binding.config, "has_replicas", False)`: read `replica_groups = getattr(binding.config, "replica_groups", None)` and store `state[binding.replica_pool_key] = replica_groups.get("default", replica_groups)` when `replica_groups` is present. Pop `binding.replica_pool_key` on startup rollback and in `_shutdown`.
   - Keep routing opt-in: when `not any(binding.uses_request_routing for binding in self._bindings)`, append no middleware to `app_config.middleware`, no `before_send` hooks, no `after_exception` hooks, and no extra providers.
3. **Conditional HTTP Routing Middleware (`_SQLSpecRoutingMiddleware` in `src/py/vertebra/extensions/sqlspec/native.py`)**:
   - When one or more bindings have `uses_request_routing=True`, append a single `_SQLSpecRoutingMiddleware` (implementing `MiddlewareProtocol`: `async def __call__(self, request: Request, call_next: NextHandler) -> Response`) to `app_config.middleware`.
   - Before `call_next(request)`, start from `payload = RoutingContext.current() or RoutingContextPayload()`. For each routing-enabled binding, if `default_routing_mode == "primary"` and `payload.get(bind_key) is None`, apply `RoutingEntry("primary")`; then extract `request.headers.get(target.routing_header)` (when configured) and `request.headers.get("cookie")` (when `primary_pin_cookie` is configured) and update `payload` via `sqlspec.utils.routing.apply_request_routing_hints(...)`.
   - Run `async with RoutingContext.scope(payload): response = await call_next(request)`. Upstream `SyncRoutingSession` / `AsyncRoutingSession` returned by `provide_routing_session` call `RoutingContext.mark_write(bind_key)` on writes, keeping subsequent operations in that request sticky on primary.
   - Inside the scope after `call_next(request)` returns, for each routing-enabled binding with `primary_pin_cookie` set, if `entry := RoutingContext.get_entry(bind_key)` has `entry.pinned_by_write`, append a `Set-Cookie` header via `response.append_header("set-cookie", ...)` carrying `sign_primary_pin(primary_pin_secret, bind_key=bind_key, causal_token=entry.causal_token)` when `primary_pin_secret` is configured or `entry.causal_token or "1"` otherwise.

## Edge Cases & Error Semantics

- `_validate_multi_config` must reject duplicate `replica_pool_key` values across configs with `ImproperConfigurationError` naming `replica_pool_key` and `bind_key`.
- When `binding.config` has no replicas (`has_replicas is False`) or `supports_pooling is False` (`NoPool*Config`), `replica_pool_key` falls back cleanly to `state.get(binding.pool_key)` (`None` for no-pool configs) and `provide_replica_session` / `provide_routing_session` fall back to primary without committing replica-only sessions.
- With routing off, `SQLSpecPlugin.on_app_init(AppConfig())` leaves `config.middleware`, `config.before_send`, and `config.after_exception` empty and does not register `"db_routing"`, keeping `test_plugin_registers_no_app_hooks_and_holds_no_lock` and `src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py:678` passing.
- Keep `litestar` and `sqlspec.extensions.litestar` absent from `native.py` imports so the existing Litestar isolation test continues passing.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py` with `@pytest.mark.parametrize("is_async", [False, True])`:
  - `SQLSpecPlugin` registers `replica_pool_key` (`db_replica_pool` when `pool_key == "db_pool"`, and `<pool_key>_replica` such as `analytics_pool_replica` for `bind_key="analytics"`), populates `app.state[replica_pool_key]` from `config.replica_groups` on startup (with `NoPool*Config` falling back to `None`), and clears it on shutdown/rollback.
  - With routing off, `on_app_init` registers zero middleware, zero `before_send`/`after_exception` hooks, and no `"db_routing"` provider.
  - With routing enabled (`routing_session_key` + `enable_routing_middleware=True`), `default_routing_mode` (`"auto"` vs `"primary"`), `routing_header`, and `primary_pin_cookie` bind `RoutingContext`, writes pin subsequent reads in the same request to primary, and responses emit the `Set-Cookie` pin header (signed when `primary_pin_secret` is set).
  - Duplicate `replica_pool_key` across configs or invalid `default_routing_mode` raises `ImproperConfigurationError`, and `native.py` imports cleanly with `litestar` blocked.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/native.py src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/native.py src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py -q --tb=short
```

## Acceptance Criteria

- Issue `#500` criteria pass: `SQLSpecPlugin` exposes replica pool keys, read/write routing helpers, and sticky-primary-after-write semantics.
- Existing Litestar isolation tests and all `test_native_sqlspec_plugin.py` cases pass with zero lint or Mypy errors.

## Notes & Discoveries

- Verified against `.agents/bundles/knowledge/domains/extensions/sqlspec-limitations.md:170-176` (`No Routing Middleware`, `No Replica Pool or Type Keys`), which `ch12` will update after this task lands.
