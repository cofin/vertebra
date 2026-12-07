---
okf_version: "0.2"
kind: task
flow_id: native-http-and-data-ergonomics
task_id: t07
title: Native AlchemyPlugin, Service/Filter Providers, RFC 9457 Errors, and vtb db CLI
state: completed
sources:
  - id: alchemy_init
    path: ../../../../../src/py/vertebra/extensions/alchemy/__init__.py
  - id: alchemy_plugin
    path: ../../../../../src/py/vertebra/extensions/alchemy/plugin.py
  - id: alchemy_cache
    path: ../../../../../src/py/vertebra/extensions/alchemy/cache.py
commit: 2b3d486a
---

# t07: Native AlchemyPlugin, Service/Filter Providers, RFC 9457 Errors, and vtb db CLI

## Scope

Deliver `#272` and full Advanced Alchemy `1.13.0b5` parity on native `Vertebra`[^alchemy_init][^alchemy_plugin][^alchemy_cache]:
- Add `AlchemyAsyncConfig` / `AlchemySyncConfig` (`extensions/alchemy/config.py`) subclassing `advanced_alchemy.config.SQLAlchemyAsyncConfig` / `SQLAlchemySyncConfig` with URL normalization (including `routing_config`), multi-URL broker guard, and lifespan engine/session_maker creation and disposal.
- Add `AlchemyPlugin(InitPlugin, CLIPlugin, OpenAPISchemaPlugin)` (`extensions/alchemy/native.py`) with dual named+type DI registration, `resolve_cursor_defaults`, user-precedence type encoders (`FileObject`, optional `pgproto.UUID`/`uuid_utils.UUID`), and dual HTTP (`before_send`/`after_exception` keyed by `request_id` with `threading.Lock`) + non-HTTP (`request is None` generator teardown for `@task`/CLI/procedures) request-scoped session lifecycle calling `reset_routing_context()` and `finalize_*_session()`.
- Add `create_service_provider`, `create_service_dependencies`, and `create_filter_dependencies` (`extensions/alchemy/providers.py`) reusing `advanced_alchemy.utils.dependencies` + `QueryParameter` across all repository/read/query services and `ServiceGroup`.
- Add RFC 9457 Problem Details exception handlers (`extensions/alchemy/exceptions.py`: `NotFoundError`->404, `InvalidCursorError`->400, `DuplicateKeyError`/`IntegrityError`->409, `ForeignKeyError`->configurable 409/422, non-integrity `RepositoryError`->500 sanitized).
- Add `vtb db` CLI (`extensions/alchemy/cli.py`) mounting all 19 `advanced_alchemy.cli.add_migration_commands` (including `shell`) with Vertebra Alembic dialect registration; align `plugin.py` (`framework="vertebra"`, zero-arg env/pyproject) and `cache.py` (`CursorPagination` zero-copy projection).

## Verification

- `uv run --no-sync pytest src/py/tests/unit/extensions/alchemy/ -v`

[^alchemy_init]: `src/py/vertebra/extensions/alchemy/__init__.py`
[^alchemy_plugin]: `src/py/vertebra/extensions/alchemy/plugin.py`
[^alchemy_cache]: `src/py/vertebra/extensions/alchemy/cache.py`
