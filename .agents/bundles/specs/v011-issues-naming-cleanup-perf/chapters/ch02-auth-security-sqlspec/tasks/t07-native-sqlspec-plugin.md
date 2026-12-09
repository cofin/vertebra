---
type: Task
id: "ch02-auth-security-sqlspec:t07"
chapter_id: ch02-auth-security-sqlspec
title: "Native SQLSpecPlugin lifecycle, DI v3 providers, and transaction hooks"
description: "Implement native SQLSpecPlugin(InitPlugin, CLIPlugin) in vertebra.extensions.sqlspec.native with zero Litestar imports (#307)."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/extensions/alchemy/native.py:60-256"
  - "src/py/vertebra/extensions/alchemy/native.py:312-624"
  - "src/py/vertebra/extensions/sqlspec/plugin.py:34-63"
  - "src/py/vertebra/extensions/sqlspec/plugin.py:253-257"
  - "src/py/vertebra/extensions/sqlspec/plugin.py:490-575"
  - "src/py/vertebra/extensions/sqlspec/_driver/config.py:637-750"
  - "src/py/vertebra/framework/_plugins.py:93-136"
  - "src/py/vertebra/framework/_config.py:68-105"
files:
  - src/py/vertebra/extensions/sqlspec/native.py
tests:
  - src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py
estimated_loc: 290
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-alchemy-native
    resource: src/py/vertebra/extensions/alchemy/native.py
    title: "Native AlchemyPlugin blueprint"
  - id: src-sqlspec-plugin
    resource: src/py/vertebra/extensions/sqlspec/plugin.py
    title: "SQLSpec constants and proxy config contract"
  - id: src-sqlspec-config
    resource: src/py/vertebra/extensions/sqlspec/_driver/config.py
    title: "SyncAdapterConfig and AsyncAdapterConfig contract"
  - id: src-plugins
    resource: src/py/vertebra/framework/_plugins.py
    title: "InitPlugin and CLIPlugin base classes"
tags:
  - sqlspec
  - plugins
  - di
  - database
completed_at: 2026-12-09T21:17:07Z
blocked_reason: null
---

# Task t07 — Native SQLSpecPlugin lifecycle, DI v3 providers, and transaction hooks

## Objective & Scope Boundary

Create `src/py/vertebra/extensions/sqlspec/native.py` implementing native `SQLSpecPlugin(InitPlugin, CLIPlugin)` mirroring `AlchemyPlugin` [^src-alchemy-native] without importing `litestar`, `sqlspec.extensions.litestar`, or any private `sqlspec.*` module (`#307`, `REQ-04`). Add core lifecycle, DI, transaction finalization, and Litestar-free subprocess tests in `src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py`.

Out of scope: `extensions/sqlspec/cli.py` (`t08`), `extensions/sqlspec/plugin.py` / `__init__.py` export updates (`t09`), and OpenAPI schema hooks. Keep zero inline `#` comments and use only public `sqlspec` imports (`sqlspec`, `sqlspec.config`, `sqlspec.utils.config_tools`).

## Bounded Read Manifest

- `src/py/vertebra/extensions/alchemy/native.py:60-256` — `AlchemyPlugin.__slots__`, `on_app_init`, `_bind_app`, `_startup`, and `_shutdown`.
- `src/py/vertebra/extensions/alchemy/native.py:312-624` — multi-config validation, DI v3 provider builders, `before_send` + `on_direct_submit`, and `after_exception` hooks.
- `src/py/vertebra/extensions/sqlspec/plugin.py:34-63`, `253-257`, `490-575` — `SQLSPEC_STATE_KEY`, `SQLSpec` base imports, and `ProxyAsyncConfig` sync `create_pool` delegation [^src-sqlspec-plugin].
- `src/py/vertebra/extensions/sqlspec/_driver/config.py:637-750` — `SyncAdapterConfig` / `AsyncAdapterConfig` `provide_session` and `provide_connection` seams [^src-sqlspec-config].
- `src/py/vertebra/framework/_plugins.py:93-136` — `InitPlugin` and `CLIPlugin` protocols [^src-plugins].
- `src/py/vertebra/framework/_config.py:68-105` — `AppConfig` hooks (`on_startup`, `on_shutdown`, `before_send`, `after_exception`, `on_app_ready`, `dependencies`, `state`).

## Symbol & Signature Contracts

### `src/py/vertebra/extensions/sqlspec/native.py`

Export `__all__ = ("SQLSpecPlugin",)`.

1. Config input alias (PEP 695 `type`):
   ```python
   type SQLSpecConfigInput = (
       SyncDatabaseConfig[Any, Any, Any]
       | AsyncDatabaseConfig[Any, Any, Any]
       | NoPoolSyncConfig[Any, Any]
       | NoPoolAsyncConfig[Any, Any]
   )
   type CommitMode = Literal["manual", "autocommit", "autocommit_include_redirect"]
   ```
2. Private frozen `_ConfigBinding(msgspec.Struct, frozen=True, kw_only=True)` (omitting `gc=False` because `config: Any` holds mutable database configs and pools):
   - Holds `config: Any`, `is_async: bool`, `supports_pooling: bool`, `supports_transactions: bool`, `session_key: str`, `connection_key: str`, `pool_key: str`, `commit_mode: CommitMode`, `extra_commit_statuses: frozenset[int]`, `extra_rollback_statuses: frozenset[int]`, `disable_di: bool`, `manage_lifespan: bool`.
   - Method `should_commit(self, status_code: int) -> bool`:
     - Returns `False` when `self.commit_mode == "manual"` or `status_code in self.extra_rollback_statuses`.
     - Returns `True` when `status_code in self.extra_commit_statuses`.
     - Returns `200 <= status_code < 300` for `"autocommit"` and `200 <= status_code < 400` for `"autocommit_include_redirect"`.
3. Per-config extension option resolution (`_resolve_binding`):
   - Reads `vertebra_ext = cfg.extension_config.get("vertebra")` and `litestar_ext = cfg.extension_config.get("litestar")` (each treated as empty mapping when absent), letting `"vertebra"` keys override `"litestar"` keys per field.
   - Default keys: `"db_session"`, `"db_connection"`, `"db_pool"` when `bind_key in (None, "", "default", "primary")`, else `f"{bind_key}_session"`, `f"{bind_key}_connection"`, `f"{bind_key}_pool"`.
   - Resolves `commit_mode` (default `"autocommit"`, validating against `("manual", "autocommit", "autocommit_include_redirect")` and raising `ImproperConfigurationError` on invalid values).
   - Resolves `extra_commit_statuses` and `extra_rollback_statuses` as integer `frozenset`s; raises `ImproperConfigurationError` if any status code appears in both sets.
   - Resolves `disable_di = bool(ext.get("disable_di", False))` and `manage_lifespan = bool(ext.get("manage_lifespan", not disable_di))`.
   - Multi-config validation enforces unique `session_key`, `connection_key`, and `pool_key` across all configs, raising `ImproperConfigurationError` on collisions.
4. `class SQLSpecPlugin(InitPlugin, CLIPlugin)`:
   - `__init__(self, config: SQLSpecConfigInput | SQLSpec | Sequence[SQLSpecConfigInput], *, loader: Any = None, observability_config: Any = None) -> None`:
     - Accepts a `SQLSpec` instance (reading `tuple(config.configs.values())`), a single SQLSpec config, or a non-empty sequence of SQLSpec configs.
     - Raises `ImproperConfigurationError` when empty or when any item is not a `SyncDatabaseConfig | AsyncDatabaseConfig | NoPoolSyncConfig | NoPoolAsyncConfig`.
     - Populates `self._sqlspec` (`SQLSpec(loader=loader, observability_config=observability_config)` + `add_config` when not passed a `SQLSpec` container).
   - Properties:
     - `config -> tuple[SQLSpecConfigInput, ...]`
     - `sqlspec -> SQLSpec`
   - `on_app_init(self, app_config: AppConfig) -> AppConfig`:
     - Stores `app_config.state["sqlspec"] = self._sqlspec` and `app_config.state["sqlspec_plugin"] = self`.
     - Appends `self._bind_app` to `app_config.on_app_ready` (deduplicated).
     - Registers app-scoped DI providers (`setdefault`) for `SQLSpec` and `"sqlspec"`.
     - Appends `self._startup` to `app_config.on_startup` and `self._shutdown` to `app_config.on_shutdown`.
     - Selects default sync and async config indices (`bind_key in (None, "default", "primary")`, else first matching kind).
     - For each binding with `disable_di is False`:
       - Registers app-scoped pool provider under `binding.pool_key` reading `self._resolve_state().get(binding.pool_key)`.
       - Registers request-scoped session generator provider under `binding.session_key` (and default type-keyed `driver_type` alias when `driver_type is not Any`).
       - Registers request-scoped connection provider under `binding.connection_key` injecting `Annotated[Any, Dependency(key=binding.session_key)]` and returning `session.connection` so both share one connection and transaction. Also registers a default type-keyed `connection_type` alias when `connection_type is not Any`.
       - Appends `before_send` hook (with `.on_direct_submit` attached) and `after_exception` hook to `app_config`.
   - `on_cli_init(self, cli: click.Group) -> None`:
     - Calls `ensure_module("vertebra.extensions.sqlspec.cli").register_sqlspec_cli(cli)`.
   - `async def _startup(self) -> None`:
     - For each binding with `manage_lifespan and supports_pooling`: call `pool = cfg.create_pool()`, await `pool` only when `inspect.isawaitable(pool)` holds, and store `state[binding.pool_key] = pool` only when `pool is not None`. This supports both async configs and `ProxyAsyncConfig` wrappers whose sync `create_pool()` returns `None`.
   - `async def _shutdown(self) -> None`:
     - Pop every lingering `_ActiveSessionHandle` across `self._active_sessions`, roll back (if `supports_transactions`), and exit each context manager.
     - In reverse binding order, for each binding with `manage_lifespan and supports_pooling`: pop `binding.pool_key` from `state`, call `result = cfg.close_pool()`, and await `result` only when `inspect.isawaitable(result)` holds.

## Edge Cases & Error Semantics

- **HTTP DI teardown precedes `before_send`**: In Vertebra dispatch, `DIContext("request")` exits before `before_send` or `on_direct_submit` runs. Therefore, for HTTP requests (`request is not None`), the session generator enters `cfg.provide_session()` (`__aenter__`/`__enter__`), stores `_ActiveSessionHandle` in `active_sessions[request.request_id]`, and only rolls back/exits inside `except BaseException:`. Normal HTTP finalization happens in `before_send`, `before_send.on_direct_submit`, `after_exception`, or `_shutdown`.
- **Non-HTTP `DIContext("request")` (`request is None`)**: The generator enters `cfg.provide_session()` directly and exits it in `finally`. On clean exit, it commits when `supports_transactions and commit_mode != "manual"`, rolling back on commit failure, `"manual"` mode, or exceptions.
- **Commit failure fallback**: Define module-level `logger = logging.getLogger(__name__)`. If `commit()` raises during finalization, attempt `rollback()`, log any secondary rollback failure via `logger.warning("SQLSpec session rollback failed after commit error", exc_info=True)` before re-raising the original commit error, and always exit the context manager in `finally`.
- **Zero private SQLSpec hooks**: Always use public `cfg.provide_session()`, `cfg.create_pool()`, `cfg.close_pool()`, `session.commit()`, `session.rollback()`, and `session.connection`. Never call `_prepare_driver`, `_mark_closed`, or `_auto_begin_on_write`.
- **Sync session thread safety**: Register sync session and connection providers with `sync_to_thread=False` (matching `AlchemyPlugin`) so sync SQLite connections remain on one thread through `before_send`.

## Public-Seam Test Blueprint

Create `src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py`:

- **Protocol & config validation**: Verify `isinstance(plugin, InitPluginProtocol)` and `isinstance(plugin, CLIPluginProtocol)`; single config, multi-config, and `SQLSpec` container construction; rejection of empty config, invalid object, colliding keys, invalid `commit_mode`, and shared commit/rollback status codes with `ImproperConfigurationError`.
- **Extension config resolution**: Verify `extension_config["vertebra"]` overrides `extension_config["litestar"]` per key while inheriting unset keys from `"litestar"`.
- **Sync & async HTTP DI and transaction lifecycle**: Using `SyncTestClient` (`SQLiteSyncConfig`) and `AsyncTestClient` (`SQLiteAsyncConfig` and upstream `SqliteConfig` / `AiosqliteConfig`), verify:
  - Injection by `NamedDependency`, `TypeDependency[SQLiteSyncDriver]` / `SQLiteAsyncDriver`, `db_connection` sharing `db_session.connection is db_connection`, and `TypeDependency[SQLSpec]`.
  - `autocommit` commits on `200`/`201` and rolls back on `400`/`500` and unhandled exceptions.
  - `autocommit_include_redirect` commits on `302`.
  - `manual` rolls back uncommitted writes unless handler calls `commit()`.
  - `before_send.on_direct_submit` commits on `200` and rolls back on `500`.
  - Non-HTTP `DIContext(app.dependency_registry, "request", parent=app.dependency_context)` commits on clean exit and rolls back on raised exception.
  - `on_shutdown` removes `pool_key` from `app.state` and closes managed pools.
  - `ProxyAsyncConfig` wrapping a config without `create_pool` (returning sync `None`) completes `_startup` and `_shutdown` without `TypeError`, leaving `pool_key` absent from `app.state`.
  - When `commit()` raises and secondary `rollback()` also raises, verify `logger.warning(..., exc_info=True)` logs the secondary rollback failure while re-raising the original commit error and exiting the session context manager.
- **Litestar-free subprocess check**: Spawn `subprocess.run([sys.executable, "-c", ...])` blocking `sys.modules["litestar"] = None` and `sys.modules["sqlspec.extensions.litestar"] = None`, import `SQLSpecPlugin` from `vertebra.extensions.sqlspec.native`, boot `Vertebra(plugins=[SQLSpecPlugin(SQLiteSyncConfig(path=":memory:", share_pool=False))])`, and serve a query request with HTTP `200`.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/native.py src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/native.py src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py
uv run --no-sync pyright src/py/vertebra/extensions/sqlspec/native.py
```

## Acceptance Criteria

- [ ] `SQLSpecPlugin(InitPlugin, CLIPlugin)` lives in `src/py/vertebra/extensions/sqlspec/native.py` with zero `litestar`, `sqlspec.extensions.litestar`, or private `sqlspec.*` imports.
- [ ] Single config, multi-config, and `SQLSpec` containers wire pools, DI v3 providers, and transaction finalization across `before_send`, `on_direct_submit`, `after_exception`, and non-HTTP `DIContext("request")`.
- [ ] Subprocess test with `sys.modules["litestar"] = None` passes cleanly.
- [ ] All verification commands pass with zero errors and zero inline `#` comments.

## Notes & Discoveries

- Native `SQLiteSyncDriver` executes in autocommit unless `session.begin()` starts a transaction, whereas upstream `SqliteConfig` opens implicit transactions on DML. Test both explicit `begin()` on `SQLiteSyncConfig` and implicit transactions on upstream `SqliteConfig` to prove rollback works for both adapter styles.

[^src-alchemy-native]: `src/py/vertebra/extensions/alchemy/native.py` — Native AlchemyPlugin blueprint.
[^src-sqlspec-plugin]: `src/py/vertebra/extensions/sqlspec/plugin.py` — SQLSpec constants and proxy config contract.
[^src-sqlspec-config]: `src/py/vertebra/extensions/sqlspec/_driver/config.py` — SyncAdapterConfig and AsyncAdapterConfig contract.
[^src-plugins]: `src/py/vertebra/framework/_plugins.py` — InitPlugin and CLIPlugin base classes.
