---
type: Task
id: "ch01:t08"
chapter_id: ch01-cli-and-logging
title: "Close logging test gaps and sync generated CLI docs (#441)"
description: "Render '-' for tri-state default=None CLI flags in generate_cli_docs, regenerate docs/reference/cli.md, update docs/getting-started/configuration.md, and add Rich rendering tests."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: documentation_validation
depends_on:
  - "ch01:t03"
  - "ch01:t05"
  - "ch01:t07"
read_set:
  - "tools/docs/generate_cli_docs.py:244-282"
  - "docs/reference/cli.md:94-113"
  - "docs/getting-started/configuration.md:40-62"
  - "src/py/tests/unit/tools/test_cli_docs.py:27-121"
  - "src/py/tests/unit/cli/test_cli_logging.py:195-211"
  - "src/py/tests/unit/cli/test_cli_dev.py:141-175"
files:
  - tools/docs/generate_cli_docs.py
  - docs/reference/cli.md
  - docs/getting-started/configuration.md
tests:
  - src/py/tests/unit/cli/test_cli_logging.py
  - src/py/tests/unit/cli/test_cli_dev.py
  - src/py/tests/unit/tools/test_cli_docs.py
estimated_loc: 135
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: cli-docs-gen
    resource: "repo:tools/docs/generate_cli_docs.py::_format_default"
    title: "Click CLI reference Markdown generator"
  - id: cli-docs-ref
    resource: "repo:docs/reference/cli.md"
    title: "Generated CLI reference documentation"
  - id: config-docs
    resource: "repo:docs/getting-started/configuration.md"
    title: "Getting-started configuration guide"
  - id: cli-docs-tests
    resource: "repo:src/py/tests/unit/tools/test_cli_docs.py"
    title: "CLI documentation generator tests"
tags:
  - testing
  - docs
  - cli
  - issue-441
completed_at: 2026-12-16T01:42:43Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve GitHub issue `#441` by closing the logging unit test and generated-doc gaps recorded for the logging suite. Fix tri-state `default=None` flag rendering in `tools/docs/generate_cli_docs.py` and regenerate `docs/reference/cli.md`. Document `vtb dev` TUI access-log defaults and direct `VERTEBRA_ACCESS_LOG` formats in `docs/getting-started/configuration.md`, and add tests asserting Rich/plain terminal output for `rich_tracebacks=False` and `vtb dev` startup failures.

Scope boundaries:
- Do not edit `.agents/bundles/knowledge/**`, `AGENTS.md`, or `CHANGELOG.md` (reserved for `ch12-packaging-and-docs`).

## Bounded Read Manifest

- `tools/docs/generate_cli_docs.py:244-282` — `_render_options_table`, `_format_default`[^cli-docs-gen]
- `docs/reference/cli.md:94-113` — `vtb run` and `vtb dev` options tables[^cli-docs-ref]
- `docs/getting-started/configuration.md:40-62` — `## Logging` access-log and `pyproject.toml` documentation[^config-docs]
- `src/py/tests/unit/tools/test_cli_docs.py:27-121` — `render_cli_reference` and `--check` tests[^cli-docs-tests]
- `src/py/tests/unit/cli/test_cli_logging.py:195-211` — `test_configure_logging_rich_tracebacks_flag`
- `src/py/tests/unit/cli/test_cli_dev.py:141-175` — `test_dev_configures_parent_logging`

## Contracts & Edge Cases

1. **`tools/docs/generate_cli_docs.py`**:
   - Update `_format_default(default: object, *, is_flag: bool, has_secondary: bool = False) -> str` (or pass `opt.secondary_opts` from `_render_options_table`): when `default is None` and `has_secondary` is `True` (tri-state `--flag/--no-flag` options such as `--access-log/--no-access-log` and `--with-workers/--no-workers`), return `"-"` instead of ``"`False`"``. Keep ``"`False`"`` for standard boolean flags (`is_flag=True` with no `secondary_opts` and `default=None`).
   - Regenerate `docs/reference/cli.md` with `uv run --no-sync python -m tools.docs.generate_cli_docs`.
2. **`docs/getting-started/configuration.md`**:
   - Under `## Logging`, document:
     - `vtb dev` interactive TUI mode enables access logging automatically when `stderr` is a TTY (unless `--no-tui`, `--no-access-log`, `[tool.vertebra.logging]`, or `VERTEBRA_ACCESS_LOG` overrides it) and defaults `VERTEBRA_ACCESS_LOG_FORMAT` to `tty` unless `VERTEBRA_LOG_FORMAT=json` or `VERTEBRA_ACCESS_LOG_FORMAT` is set.
     - `VERTEBRA_ACCESS_LOG` also accepts a format name (`tty`, `json`, `common`, `combined`) or custom format pattern directly.
     - Validated `[tool.vertebra.logging]` keys (`level`, `format`, `json_format`, `access_log_enabled`, `access_log_format`, `queue_capacity`, `overflow_policy`) and `VERTEBRA_RICH_TRACEBACKS` / `VERTEBRA_TRACEBACKS_SHOW_LOCALS`.
3. **Test coverage (`test_cli_logging.py`, `test_cli_dev.py`, `test_cli_docs.py`)**:
   - In `test_cli_logging.py`: test actual rendered `RichHandler` stream output (`StringIO`) with `rich_tracebacks=False` vs `rich_tracebacks=True` (verifying plain traceback vs Rich boxed traceback characters `"╭"` / `"╰"`), plus all documented `LoggingConfig` defaults and `configure_logging_from_env` traceback env options.
   - In `test_cli_dev.py`: test `vtb dev` startup failure with `--log-format rich` (without `--log-format plain`) verifying Rich startup diagnostic output and `EXIT_STARTUP_FAILURE` (`78`).
   - In `test_cli_docs.py`: assert `--access-log`, `--no-access-log` and `--with-workers`, `--no-workers` tables show `|` ``-`` `|` default (not `` `False` ``), and verify `python -m tools.docs.generate_cli_docs --check` passes against `docs/reference/cli.md`.

## Test Matrix

- `test_cli_logging.py`: `rich_tracebacks=False` emits plain traceback without Rich box borders; `rich_tracebacks=True` emits boxed traceback; `tracebacks_show_locals=True` renders locals.
- `test_cli_dev.py`: `vtb dev` startup failure with Rich format emits traceback and exits `78`.
- `test_cli_docs.py`: tri-state flags render `-` default and `generate_cli_docs --check` exits `0`.

## Verification

- `uv run --no-sync python -m tools.docs.generate_cli_docs --check`
- `uv run --no-sync ruff check tools/docs/generate_cli_docs.py src/py/tests/unit/cli/test_cli_logging.py src/py/tests/unit/cli/test_cli_dev.py src/py/tests/unit/tools/test_cli_docs.py`
- `uv run --no-sync mypy tools/docs/generate_cli_docs.py`
- `uv run --no-sync pytest src/py/tests/unit/cli/test_cli_logging.py src/py/tests/unit/cli/test_cli_dev.py src/py/tests/unit/tools/test_cli_docs.py -q --tb=short`

## Acceptance Criteria

- `uv run --no-sync python -m tools.docs.generate_cli_docs --check` exits `0` with `docs/reference/cli.md` showing `-` for tri-state `default=None` options.
- `docs/getting-started/configuration.md` documents `vtb dev` TUI access-log defaults, direct `VERTEBRA_ACCESS_LOG` format values, and traceback env vars.
- Rich `rich_tracebacks=False` vs `True` rendering and `vtb dev` Rich startup failure tests pass.
