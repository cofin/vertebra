---
type: Task
id: "ch06:t09"
chapter_id: ch06-python-extensions-cli-build
title: "Make vtb CLI lazy and harden CLI concurrency and atomic writes"
description: "Switch cli/__init__.py and VertebraExtensionGroup to lazy subcommand loading, defer VertebraEnv.from_env() on non-launch commands (3-10x faster startup), fix workers/plugin_registry/theme/atomic writes, and trim cli/ duplication (excludes cli/ai/models.py)."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/cli/__init__.py
  - src/py/vertebra/cli/plugin_registry.py
  - src/py/vertebra/cli/workers.py
  - src/py/vertebra/cli/theme.py
  - src/py/vertebra/cli/run.py
  - src/py/vertebra/cli/dev.py
  - src/py/vertebra/cli/launch.py
  - src/py/vertebra/cli/inspect_cmd.py
  - src/py/vertebra/cli/js.py
  - src/py/vertebra/cli/ai/install.py
files:
  - src/py/vertebra/cli/__init__.py
  - src/py/vertebra/cli/plugin_registry.py
  - src/py/vertebra/cli/workers.py
  - src/py/vertebra/cli/theme.py
  - src/py/vertebra/cli/run.py
  - src/py/vertebra/cli/dev.py
  - src/py/vertebra/cli/launch.py
  - src/py/vertebra/cli/inspect_cmd.py
  - src/py/vertebra/cli/js.py
  - src/py/vertebra/cli/doctor.py
  - src/py/vertebra/cli/build.py
  - src/py/vertebra/cli/ai/_helpers.py
  - src/py/vertebra/cli/ai/install.py
  - src/py/vertebra/cli/ai/inspect.py
  - src/py/vertebra/cli/ai/send.py
  - src/py/vertebra/cli/_convert/rewriter.py
  - src/py/vertebra/cli/_convert/visitors.py
tests:
  - src/py/tests/unit/cli/test_cli.py
  - src/py/tests/unit/cli/test_plugin_registry.py
  - src/py/tests/unit/cli/test_run_with_workers.py
  - src/py/tests/unit/cli/test_cli_theme.py
  - src/py/tests/unit/cli/test_cli_dev.py
  - src/py/tests/unit/cli/test_cli_inspect.py
  - src/py/tests/unit/cli/test_cli_js.py
  - src/py/tests/unit/cli/test_ai_cli.py
  - src/py/tests/unit/cli/test_convert_engine.py
estimated_loc: 520
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:59:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch06-spec
    resource: ../spec.md
    title: "Chapter 06 specification"
  - id: cli-init
    resource: repo:src/py/vertebra/cli/__init__.py
    title: "CLI eager 11-submodule import on _build_cli()"
  - id: cli-registry
    resource: repo:src/py/vertebra/cli/plugin_registry.py
    title: "VertebraExtensionGroup eager VertebraEnv.from_env(), singleton bleed, and id(plugin) reuse"
  - id: cli-workers
    resource: repo:src/py/vertebra/cli/workers.py
    title: "execute_worker_cli unshielded runner.stop() and probe_server.stop()"
  - id: cli-theme
    resource: repo:src/py/vertebra/cli/theme.py
    title: "CLI theme unlocked _STARTUP_BLOCKS/_SHUTDOWN_BLOCKS and console writes on 3.14t"
  - id: cli-inspect
    resource: repo:src/py/vertebra/cli/inspect_cmd.py
    title: "vtb schema --output non-atomic file write"
  - id: cli-js
    resource: repo:src/py/vertebra/cli/js.py
    title: "vtb js pyproject.toml non-atomic write"
  - id: cli-ai-install
    resource: repo:src/py/vertebra/cli/ai/install.py
    title: "vtb ai install host MCP config non-atomic write"
tags:
  - cli
  - startup
  - concurrency
  - atomicity
  - debloat
---

# ch06:t09 — Lazy vtb CLI & Concurrency

## Objective & Scope Boundary

Deliver `3-10x` faster `vtb` CLI startup by loading subcommands lazily and deferring user-app imports on non-launch/non-app commands, fix concurrency, singleton-bleed, and atomic-write defects across `cli/`, and consolidate CLI duplication without adding new top-level commands (`PY-15`)[^ch06-spec]. Do NOT edit `src/py/vertebra/cli/ai/models.py` (owned by `ch01`).

## Bounded Read Manifest

- `src/py/vertebra/cli/{__init__,plugin_registry,workers,theme,run,dev,launch,inspect_cmd,js,doctor,build}.py`
- `src/py/vertebra/cli/ai/{_helpers,install,inspect,send}.py`
- `src/py/vertebra/cli/_convert/{rewriter,visitors}.py`

## Contracts & Edge Cases

1. **Lazy subcommand loading (`cli/__init__.py`, `cli/plugin_registry.py`)**:
   - Replace eager 11-module `ensure_module` calls in `_build_cli()` with a declarative `_LAZY_SUBCOMMANDS` mapping on `VertebraExtensionGroup` (`run`, `dev`, `js`, `init`, `info`, `routes`, `schema`, `shell`, `ai`, `queues`, `build`, `convert`, `doctor`)[^cli-init].
   - Load each subcommand module only when `get_command(ctx, cmd_name)` requests it, caching the wrapped command while `list_commands(ctx)` returns all registered + lazy names without importing unrelated modules.
2. **Deferred `VertebraEnv.from_env()` (`cli/plugin_registry.py`)**:
   - Do not import or execute user application code in `make_context()` or `get_command()` for built-in commands that do not require an app (`run`, `dev`, `build`, `init`, `convert`, `doctor`, `js`, `ai`, `--version`)[^cli-registry].
   - Load `VertebraEnv.from_env()` only when: (a) a command callback explicitly requests injected `app` or `env` (`info`, `routes`, `schema`, `shell`, `queues`, or plugin command), (b) `get_command()` fails to find a built-in/entry-point command and falls back to app CLI plugins / Flask `app.cli`, or (c) `format_help()` is invoked with an explicit `--app` / `--app-dir` or discoverable app plugins (keep `vtb --help` fast when no user app is explicitly required if appropriate, while preserving plugin help discovery tests in `test_plugin_registry.py`).
3. **Singleton bleed & `id(plugin)` reuse fixes (`cli/plugin_registry.py`)**:
   - Store per-invocation `_app_load_error`, `_app_load_target`, and app-registered plugin commands on `ctx.meta` rather than mutating the module-level `cli` singleton attributes (`self._prepared`, `self._app_load_error`, `self.commands`) across separate invocations[^cli-registry].
   - Replace `_registered_plugin_ids: set[int]` (`id(plugin)`) with `weakref.WeakSet[Any]` (plus a tiny fallback list for non-weakrefable objects) so GC address reuse never silently drops new plugins[^cli-registry].
4. **Shielded worker probe teardown (`cli/workers.py`)**:
   - Wrap `await runner.stop()` and `await probe_server.stop()` in `shield_cleanup(...)` inside nested `try`/`finally` blocks so `probe_server.stop()` always releases its listening socket even if `runner.stop()` raises or receives `CancelledError`[^cli-workers].
5. **3.14t theme locks (`cli/theme.py`)**:
   - Protect `_STARTUP_BLOCKS` and `_SHUTDOWN_BLOCKS` mutations and snapshot reads with `_BLOCKS_LOCK = threading.Lock()`, and guard `Console._write_line` / `Console.raw` writes under a write lock for free-threaded 3.14t safety[^cli-theme].
6. **Atomic CLI file writes (`cli/launch.py`, `cli/ai/install.py`, `cli/js.py`, `cli/inspect_cmd.py`)**:
   - Add a shared `write_text_atomic(path: Path, text: str)` helper (same-directory temp file + `flush` + `os.replace`, unlinking temp file on error) and route `cli/ai/install.py`[^cli-ai-install], `cli/js.py`[^cli-js], and `cli/inspect_cmd.py`[^cli-inspect] through it.
7. **CLI debloat**: Trim duplicated option-validation, table-formatting, and AST visitor boilerplate across `cli/{run,dev,launch,inspect_cmd,js,doctor,build,ai/_helpers,ai/inspect,ai/send,_convert/rewriter,_convert/visitors}.py` while preserving every `vtb` command and flag.

## Test Matrix

| Scenario | Assertion |
|---|---|
| Fresh Python subprocess running `vtb --version` / `vtb doctor --help` / `vtb build --help` | Does not import `vertebra.cli.run`, `vertebra.cli.convert`, or user `app.py`; import time drops >=3x |
| Two consecutive `CliRunner` invocations with different `--app` plugins on singleton `cli` | Second invocation sees zero leaked commands or stale `_app_load_error` from first |
| Plugin registered, garbage-collected, new plugin created at reused memory address | `WeakSet` tracking registers new plugin without skipping |
| `execute_worker_cli` when `runner.stop()` raises or task is cancelled | `probe_server.stop()` still runs under `shield_cleanup` |
| Concurrent threads calling `register_startup_block` / `render_startup_blocks` / `console.info` | Zero list mutation errors or interleaved partial writes |
| Crash simulated mid-write in `vtb ai install`, `vtb js add`, `vtb schema --output` | Existing target file remains intact; no stray temp files left behind |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/cli
uv run --no-sync mypy src/py/vertebra/cli/__init__.py src/py/vertebra/cli/plugin_registry.py src/py/vertebra/cli/workers.py src/py/vertebra/cli/theme.py src/py/vertebra/cli/ai/install.py src/py/vertebra/cli/js.py src/py/vertebra/cli/inspect_cmd.py
uv run --no-sync pytest src/py/tests/unit/cli/test_cli.py src/py/tests/unit/cli/test_plugin_registry.py src/py/tests/unit/cli/test_run_with_workers.py src/py/tests/unit/cli/test_cli_theme.py src/py/tests/unit/cli/test_cli_dev.py src/py/tests/unit/cli/test_cli_inspect.py src/py/tests/unit/cli/test_cli_js.py src/py/tests/unit/cli/test_ai_cli.py src/py/tests/unit/cli/test_convert_engine.py -q --tb=short
```

## Acceptance Criteria

- [ ] `cli/__init__.py` and `VertebraExtensionGroup` lazily load subcommands and defer `VertebraEnv.from_env()` on non-launch commands.
- [ ] `plugin_registry.py` eliminates singleton bleed and `id(plugin)` reuse; `workers.py` shields `probe_server.stop()`; `theme.py` is 3.14t lock-safe.
- [ ] `ai/install.py`, `js.py`, and `inspect_cmd.py` use atomic temp-file + `os.replace()` writes; `cli/ai/models.py` is untouched.
- [ ] All targeted CLI tests pass and startup import probe confirms >=3x speedup.

[^ch06-spec]: `../spec.md`
[^cli-init]: `src/py/vertebra/cli/__init__.py`
[^cli-registry]: `src/py/vertebra/cli/plugin_registry.py`
[^cli-workers]: `src/py/vertebra/cli/workers.py`
[^cli-theme]: `src/py/vertebra/cli/theme.py`
[^cli-inspect]: `src/py/vertebra/cli/inspect_cmd.py`
[^cli-js]: `src/py/vertebra/cli/js.py`
[^cli-ai-install]: `src/py/vertebra/cli/ai/install.py`
