---
type: Task
id: "ch01-vertebra-app-plugins-and-cli:t11"
chapter_id: ch01-vertebra-app-plugins-and-cli
title: "Fix VertebraGroup.group_class, Entry-Point Deduplication, and Error Diagnostics"
description: "Set VertebraGroup.group_class = VertebraGroup, re-export canonical CLIPlugin/CLIPluginProtocol, deduplicate vertebra.cli entry-point scanning with warning/debug logging, surface app-load errors on missing commands and _require_context_env, and migrate CLI tests."
worksheet_format: full
status: draft
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch01-vertebra-app-plugins-and-cli:t02"
read_set:
  - "src/py/vertebra/cli/plugin_registry.py:1-100"
  - "src/py/vertebra/cli/plugin_registry.py:160-325"
  - "src/py/vertebra/cli/plugin_registry.py:375-525"
  - "src/py/vertebra/cli/plugin_registry.py:575-730"
  - "src/py/tests/unit/cli/test_cli.py:1-80"
  - "src/py/tests/unit/cli/test_cli_commands.py:33-85"
files:
  - src/py/vertebra/cli/plugin_registry.py
tests:
  - src/py/tests/unit/cli/test_cli.py
  - src/py/tests/unit/cli/test_cli_commands.py
estimated_loc: 160
plan_revision: 2
plan_commit: a62dae6
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-11-30T17:02:00Z"
updated_at: "2026-11-30T17:35:00Z"
sources:
  - id: vtb-cli-plugins
    resource: src/py/vertebra/cli/plugin_registry.py::VertebraExtensionGroup
    title: "CLIPluginProtocol, VertebraEnv discovery, and entry-point commands"
tags:
  - cli
  - plugins
  - regression
  - vertebra-app
commit: 713518f2
---

# t11: Fix VertebraGroup.group_class, Entry-Point Deduplication, and Error Diagnostics

## Objective & Scope Boundary

Fix the four CLI plugin defects in `src/py/vertebra/cli/plugin_registry.py` and migrate `test_cli.py` and `test_cli_commands.py` to `Vertebra`:

1. Re-export `CLIPlugin` and `CLIPluginProtocol` from `vertebra.framework._plugins` so `isinstance` checks are identical across framework and CLI imports.
2. Set `VertebraGroup.group_class = VertebraGroup` so `@root_cli.group()` on `VertebraExtensionGroup` creates a plain `VertebraGroup` subgroup instead of a nested `VertebraExtensionGroup`, preserving `app`/`env`/`ctx` injection without duplicating root `_prepare` discovery.
3. Deduplicate `discover_entry_point_commands` on `VertebraExtensionGroup` (scan `vertebra.cli` once per group) and log `logger.warning` + `logger.debug(..., exc_info=True)` on plugin load errors instead of silently suppressing exceptions.
4. Record app-loading exceptions during `_prepare` (`self._app_load_error` and `self._app_load_target`) so `--help` keeps working on a broken app, while `get_command` (when a requested command is not found) and `_require_context_env` raise `CLIError` with the original syntax or import cause.

Out of scope: modifying `cli/__init__.py` or adding `vtb info`/`routes`/`schema` (`t14`).

## Bounded Read Manifest

- `src/py/vertebra/cli/plugin_registry.py:1-100,160-325,375-525,575-730`
- `src/py/tests/unit/cli/test_cli.py:1-80` and `src/py/tests/unit/cli/test_cli_commands.py:33-85`

## Symbol & Signature Contracts

### `src/py/vertebra/cli/plugin_registry.py`

- Replace inline `CLIPluginProtocol` and `CLIPlugin` definitions with imports from `vertebra.framework._plugins` and retain both in `__all__`.
- `VertebraGroup`: annotate `group_class: type[click.Group]` and set `VertebraGroup.group_class = VertebraGroup` immediately after the class definition so `@group.group()` creates an exact `VertebraGroup` rather than `type(self)` (`VertebraExtensionGroup`).
- `VertebraExtensionGroup`:
  - Track `self._entry_points_loaded: bool = False`, `self._app_load_error: Exception | None = None`, and `self._app_load_target: str | None = None`.
  - In `_prepare(self, ctx)`: call `discover_entry_point_commands(self)` only when `not self._entry_points_loaded` (setting `self._entry_points_loaded = True` immediately).
  - When `VertebraEnv.from_env(candidate_path, app_dir)` raises `Exception as exc`: record `self._app_load_error = exc` and `self._app_load_target = candidate_path`, and log `logger.debug("Deferred application load error for %r: %s", candidate_path, exc, exc_info=True)` instead of bare `contextlib.suppress`.
  - In `get_command(self, ctx: click.Context, cmd_name: str) -> click.Command | None`: call `self._prepare(ctx)` and `cmd = super().get_command(ctx, cmd_name)`. If `cmd is None and self._app_load_error is not None`, raise `CLIError(f"Failed to load application {self._app_load_target!r}: {self._app_load_error}", exit_code=EXIT_CONFIG_ERROR) from self._app_load_error`.
- `discover_entry_point_commands(cli_group, *, group="vertebra.cli") -> list[str]`:
  - Guard against duplicate calls on a group that already loaded the same `group` name via a `_loaded_entry_point_groups: set[str]` attribute on `cli_group`.
  - Replace `with contextlib.suppress(Exception):` inside the entry-point loop with `try ... except Exception as exc:` emitting `logger.warning("Failed to load CLI entry-point plugin %r from group %r: %s", ep.name, group, exc)` and `logger.debug("Entry-point plugin %r load traceback", ep.name, exc_info=True)`.
- `_require_context_env(ctx)`: if `VertebraEnv.from_env(app_path, app_dir)` fails with a non-`CLIError` exception (such as `SyntaxError` or `ImportError`), raise `CLIError(f"Failed to load application {app_path or resolved!r}: {exc}", exit_code=EXIT_CONFIG_ERROR) from exc`.

## Edge Cases & Error Semantics

- On a `VertebraExtensionGroup` root, a nested subgroup created via `@root_group.group()` has `type(sub) is VertebraGroup` and `not isinstance(sub, VertebraExtensionGroup)`, and its subcommands still receive injected `app`, `env`, and `ctx`.
- Invoking `VertebraExtensionGroup` multiple times (`list_commands`, `get_command`, `make_context`, `format_help`) calls `importlib.metadata.entry_points(group="vertebra.cli")` once.
- A broken entry point raising `ImportError("missing dep")` logs a warning and allows healthy commands and plugins to load cleanly.
- Running `vtb --help` or `vtb init` in a directory whose `app.py` has a syntax error still works (exit 0), whereas running a missing plugin-registered command or app-dependent command raises `CLIError` containing the `SyntaxError` details.

## Public-Seam Test Blueprint

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Subgroup class & injection | `@ext_group.group() def sub(): ...; @sub.command() def ping(app, env): ...` | `type(sub) is VertebraGroup` and `not isinstance(sub, VertebraExtensionGroup)` (fails before fix); `ping` receives `app` and `env` |
| Single entry-point scan | Monkeypatch `importlib.metadata.entry_points` with call counter; invoke CLI help + command | `entry_points(group="vertebra.cli")` invoked once |
| Broken entry-point warning | Entry point whose `.load()` raises `RuntimeError("boom")` | Warning logged with plugin name and `"boom"`; CLI still runs healthy commands |
| Broken app error on plugin command | Directory with invalid syntax `app.py`; invoke `--help` vs plugin command name vs app-dependent command | `--help` exits 0; plugin command name and app-dependent command exit non-zero with `SyntaxError` message instead of `"No such command"` |
| `vtb init` scaffolding | `runner.invoke(cli, ["init", str(tmp_path / "demo")])` | Generated `app.py` imports and instantiates `Vertebra` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/cli/test_cli.py src/py/tests/unit/cli/test_cli_commands.py -q
uv run --no-sync ruff check src/py/vertebra/cli/plugin_registry.py src/py/tests/unit/cli/test_cli.py src/py/tests/unit/cli/test_cli_commands.py
uv run --no-sync mypy src/py/vertebra/cli/plugin_registry.py src/py/vertebra/cli/init.py src/py/vertebra/cli/workers.py
uv run --no-sync pyright src/py/vertebra/cli/plugin_registry.py src/py/vertebra/cli/init.py src/py/vertebra/cli/workers.py
```

## Acceptance Criteria

- All regression tests for `VertebraGroup.group_class`, single-pass entry-point scanning, error logging, `get_command` / `_require_context_env` app-load diagnostics, and `vtb init` pass.
- Zero `App` references remain in `test_cli.py` and `test_cli_commands.py`.
- Ruff, Mypy, and Pyright pass cleanly.

## Notes & Discoveries

- `_collect_app_plugins` in `plugin_registry.py:505` already checks `getattr(plugins_attr, "cli", None)`, so it consumes `PluginRegistry.cli` once `Vertebra.plugins` is a `PluginRegistry`.
- `cli/init.py` and `cli/workers.py` `App -> Vertebra` renames land in `t02`, so `t11` verifies them alongside `plugin_registry.py`.
- Annotated `VertebraGroup.group_class: type[click.Group] | type[type] | None = None` (matching Click's invariant `Group.group_class` attribute type) before assigning `VertebraGroup.group_class = VertebraGroup` so Pyright passes without `# pyright: ignore` comments.
- Tracked per-context preparation in `ctx.meta["_vertebra_prepared"]` and reset `_app_load_error` / `_app_load_target` per fresh `click.Context` so deferred load errors from an earlier broken-app invocation never leak across subsequent CLI invocations on a shared root `VertebraExtensionGroup`.
- Skipped repo-wide `make lint` auto-fix during parallel worker execution to avoid mutating files owned by concurrent tasks; ran targeted `ruff check`, `ruff format --check`, `mypy`, `pyright`, and `pytest` across all owned and verification targets (all passed).
