---
type: Task
id: "ch02-auth-security-sqlspec:t08"
chapter_id: ch02-auth-security-sqlspec
title: "Native SQLSpec CLI registration and import-boundary checks"
description: "Implement vertebra.extensions.sqlspec.cli wrapping sqlspec.cli.add_migration_commands and add AST import-boundary assertions for native SQLSpecPlugin (#307)."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch02-auth-security-sqlspec:t07"
read_set:
  - "src/py/vertebra/extensions/alchemy/cli.py:1-142"
  - "src/py/vertebra/cli/plugin_registry.py:139-170"
  - "src/py/tests/unit/extensions/alchemy/test_native_alchemy_plugin.py:792-825"
  - "src/py/tests/unit/extensions/test_import_boundaries.py:104-179"
files:
  - src/py/vertebra/extensions/sqlspec/cli.py
tests:
  - src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py
  - src/py/tests/unit/extensions/test_import_boundaries.py
estimated_loc: 180
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-alchemy-cli
    resource: src/py/vertebra/extensions/alchemy/cli.py
    title: "Native vtb db CLI registration blueprint"
  - id: src-cli-registry
    resource: src/py/vertebra/cli/plugin_registry.py
    title: "VertebraGroup and VertebraEnv CLI integration"
  - id: src-import-tests
    resource: src/py/tests/unit/extensions/test_import_boundaries.py
    title: "SQLSpec and extension AST import-boundary checks"
tags:
  - sqlspec
  - cli
  - boundaries
completed_at: 2026-12-09T21:29:01Z
blocked_reason: null
---

# Task t08 — Native SQLSpec CLI registration and import-boundary checks

## Objective & Scope Boundary

Create `src/py/vertebra/extensions/sqlspec/cli.py` mounting all `sqlspec.cli` migration and ADK commands onto the Vertebra CLI without importing `litestar`, mirroring `src/py/vertebra/extensions/alchemy/cli.py` [^src-alchemy-cli] (`#307`, `REQ-04`). Extend `test_native_sqlspec_plugin.py` with CLI tests and add AST import-boundary checks in `src/py/tests/unit/extensions/test_import_boundaries.py` [^src-import-tests].

Out of scope: modifying `extensions/sqlspec/plugin.py` or `extensions/sqlspec/__init__.py` (owned by `t09`) or modifying `AlchemyPlugin` CLI. Keep zero inline `#` comments.

## Bounded Read Manifest

- `src/py/vertebra/extensions/alchemy/cli.py:1-142` — `get_alchemy_plugin`, `db_group`, `--config` / `--validate-config` option callbacks, and `VertebraEnv` resolution.
- `src/py/vertebra/cli/plugin_registry.py:139-170` — `VertebraGroup` Click subclass [^src-cli-registry].
- `src/py/tests/unit/extensions/alchemy/test_native_alchemy_plugin.py:792-825` — `CliRunner` test pattern against `root_cli` and standalone `db_group`.
- `src/py/tests/unit/extensions/test_import_boundaries.py:104-179` — existing AST import checks for `vertebra.extensions.sqlspec`.

## Symbol & Signature Contracts

### `src/py/vertebra/extensions/sqlspec/cli.py`

Export `__all__ = ("get_sqlspec_plugin", "register_sqlspec_cli", "sqlspec_group")`.

1. Private Click group subclass `_SQLSpecCLIGroup(VertebraGroup)`:
   - Overrides `command(self, *args: Any, **kwargs: Any)` to pop `aliases` before delegating to `super().command(...)`. Records any string aliases in `self._command_aliases: dict[str, str]` mapping each alias to its canonical command name.
   - Overrides `get_command(self, ctx: click.Context, cmd_name: str) -> click.Command | None` to resolve `self._command_aliases.get(cmd_name, cmd_name)` before delegating to `super().get_command(...)`.
   - This prevents `click.Command.__init__` from raising `TypeError: got an unexpected keyword argument 'aliases'` when `sqlspec.cli.add_migration_commands` attaches commands to a plain `click.Group` subclass.
2. `def get_sqlspec_plugin(app: Any) -> SQLSpecPlugin | None`:
   - Looks up `SQLSpecPlugin` via `app.plugins.get(SQLSpecPlugin)` first, then falls back to `app.state.get("sqlspec_plugin")`, returning `None` when absent.
3. `@click.group(cls=_SQLSpecCLIGroup, name="sqlspec") def sqlspec_group() -> None`:
   - Import `add_migration_commands` from `sqlspec.cli` and import `discover_config_from_pyproject` and `resolve_config_sync` from `sqlspec.utils.config_tools` (their public export module in `sqlspec 0.75.1`; `sqlspec.cli.__all__` does not export them).
   - Add private helper `_resolve_config_paths(raw_paths: str) -> list[Any]` that splits `raw_paths` on `","`, strips whitespace, skips empty segments, calls `resolve_config_sync(segment)`, and flattens non-string `Sequence` results into a list of SQLSpec config instances.
   - Attach `--config` / `-c` (`envvar="SQLSPEC_CONFIG"`) and `--validate-config` options via callbacks populating `ctx.obj` (preserving any `VertebraEnv` under `state["app"]`).
   - Resolve `state["configs"]` in order:
     1. Explicit `--config` / `SQLSPEC_CONFIG` path string via `_resolve_config_paths(config_path)`.
     2. App plugin configs from `list(plugin.config)` via `get_sqlspec_plugin(env.app)` when a `VertebraEnv` is active.
     3. `discovered_path = discover_config_from_pyproject()` (returns `str | None` from `[tool.sqlspec]`). When `discovered_path` is a non-empty string, resolve it through `_resolve_config_paths(discovered_path)` (never assigning the raw string directly into `state["configs"]`).
     4. Empty list `[]` if none configured (allowing `--help` and `show-config` to exit cleanly).
   - Call `add_migration_commands(cast("Any", sqlspec_group))` at module initialization.
4. `def register_sqlspec_cli(cli: click.Group) -> None`:
   - Registers `sqlspec_group` as `"sqlspec"` if `"sqlspec"` is not already in `cli.commands`.
   - Also registers `sqlspec_group` as `"db"` only when `"db"` is not already in `cli.commands` (so SQLSpec-only apps support both `vtb sqlspec` and `vtb db`, while apps using `AlchemyPlugin` keep `AlchemyPlugin`'s `vtb db` alongside `vtb sqlspec`).

## Edge Cases & Error Semantics

- **Click `aliases` kwarg**: `sqlspec.cli._safe_group_command` passes `aliases=[...]` to `group.command(...)`, which defers `TypeError` until decorator invocation on plain `click.Group`. `_SQLSpecCLIGroup` handles and routes aliases cleanly.
- **Coexistence with `AlchemyPlugin`**: When `Vertebra(plugins=[AlchemyPlugin(...), SQLSpecPlugin(...)])` initializes CLI commands, `vtb db` remains Alchemy's group and `vtb sqlspec` serves SQLSpec commands without collision.
- **Missing `sqlspec` dependency**: Guard imports from `sqlspec.cli` and `sqlspec.utils.config_tools` with `MissingDependencyError("sqlspec", install_package="sqlspec")`.
- **Import purity**: Zero imports of `litestar`, `sqlspec.extensions.litestar`, or any private `sqlspec.*` module.

## Public-Seam Test Blueprint

1. In `src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py`:
   - Verify `sqlspec_group.commands` mounts upstream migration commands (`show-config`, `upgrade`, `downgrade`, `create-migration`, `init`, `stamp`, `verify`, `adk`).
   - Invoke `root_cli` via `CliRunner` with `--app mod:app sqlspec show-config` and `--app mod:app db show-config` on a `SQLSpecPlugin`-only app (`SQLiteSyncConfig` with `migration_config={"enabled": True}`), asserting exit code `0` and bind key visibility.
   - Verify coexistence on an app carrying both `AlchemyPlugin` and `SQLSpecPlugin`: `vtb db` resolves Alchemy's `db_group` and `vtb sqlspec` resolves `sqlspec_group`.
   - Verify standalone `sqlspec_group` invocation with `--config mod:db_cfg show-config`, and verify pyproject discovery feeds the returned dotted path string from `discover_config_from_pyproject()` through `resolve_config_sync` into config instances.
2. In `src/py/tests/unit/extensions/test_import_boundaries.py` [^src-import-tests]:
   - Add `test_native_sqlspec_plugin_and_cli_have_zero_litestar_imports` parsing `native.py` and `cli.py` ASTs and asserting zero static or dynamic (`ensure_module` / `import_optional` / `import_string`) references to `litestar` or `sqlspec.extensions.litestar`.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py src/py/tests/unit/extensions/test_import_boundaries.py src/py/tests/unit/db/test_import_boundaries.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/cli.py src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py src/py/tests/unit/extensions/test_import_boundaries.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/cli.py src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py src/py/tests/unit/extensions/test_import_boundaries.py
uv run --no-sync pyright src/py/vertebra/extensions/sqlspec/cli.py
```

## Acceptance Criteria

- [x] `src/py/vertebra/extensions/sqlspec/cli.py` exports `get_sqlspec_plugin`, `register_sqlspec_cli`, and `sqlspec_group` with zero `litestar` imports.
- [x] All `sqlspec.cli.add_migration_commands` subcommands mount cleanly onto `sqlspec_group` and `vtb` CLI without Click `aliases` errors.
- [x] `test_import_boundaries.py` enforces zero `litestar` and zero private `sqlspec.*` imports in `native.py` and `cli.py`.
- [x] All verification commands pass with zero errors and zero inline `#` comments.

## Notes & Discoveries

- Verified against installed `sqlspec 0.75.1`: `add_migration_commands` registers 12 commands (`adk`, `create-migration`, `downgrade`, `dump-schema`, `fix`, `init`, `show-config`, `show-current-revision`, `squash`, `stamp`, `upgrade`, `verify`) and expects `ctx.obj["configs"]` to hold a list of SQLSpec config instances.
- Verified `_SQLSpecCLIGroup` intercepts Click `aliases=["make-migration"]` from `sqlspec.cli._safe_group_command` and routes `make-migration` to `create-migration` cleanly.
- Verified cross-test CLI isolation when running `test_native_alchemy_plugin.py` and `test_native_sqlspec_plugin.py` in both orders (42/42 passed in each order) and verified Litestar-free CLI import with `sys.modules["litestar"] = None`.
- Targeted `ruff format --check`, `ruff check`, `mypy`, `pyright`, and `pytest` (248 passed) were run on the declared task files/tests; repo-wide `make lint` is deferred to the end-of-chapter verifier due to concurrent edits across other files in the working tree.

[^src-alchemy-cli]: `src/py/vertebra/extensions/alchemy/cli.py` — Native vtb db CLI registration blueprint.
[^src-cli-registry]: `src/py/vertebra/cli/plugin_registry.py` — VertebraGroup and VertebraEnv CLI integration.
[^src-import-tests]: `src/py/tests/unit/extensions/test_import_boundaries.py` — SQLSpec and extension AST import-boundary checks.
