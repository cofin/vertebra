---
type: Task
id: "ch01:t02"
chapter_id: ch01-cli-and-logging
title: "Parse booleans strictly and validate logging settings (#437)"
description: "Use strict boolean parsing for pyproject and env logging flags, honor VERTEBRA_RICH_TRACEBACKS and VERTEBRA_TRACEBACKS_SHOW_LOCALS, and validate log format and level values."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch01:t03"
read_set:
  - "src/py/vertebra/cli/launch.py:124-133"
  - "src/py/vertebra/cli/launch.py:207-267"
  - "src/py/vertebra/cli/logging_setup.py:70-144"
  - "src/py/vertebra/telemetry/logger.py:42-90"
  - "src/py/vertebra/utils/config_tools.py:26-28"
  - "src/py/vertebra/utils/config_tools.py:242-251"
files:
  - src/py/vertebra/cli/launch.py
  - src/py/vertebra/cli/logging_setup.py
  - src/py/vertebra/telemetry/logger.py
tests:
  - src/py/tests/unit/cli/test_cli_logging.py
  - src/py/tests/unit/cli/test_cli_banner.py
  - src/py/tests/unit/telemetry/test_logger.py
estimated_loc: 125
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: cli-launch
    resource: "repo:src/py/vertebra/cli/launch.py::load_logging_pyproject_config"
    title: "CLI launch logging config loader and ServerLaunchEnv"
  - id: cli-logging
    resource: "repo:src/py/vertebra/cli/logging_setup.py::configure_logging_from_env"
    title: "CLI logging env configuration"
  - id: telemetry-logger
    resource: "repo:src/py/vertebra/telemetry/logger.py::LoggingConfig"
    title: "Telemetry LoggingConfig.from_pyproject"
  - id: config-tools
    resource: "repo:src/py/vertebra/utils/config_tools.py::TRUE_VALUES"
    title: "Shared boolean token sets"
tags:
  - cli
  - logging
  - validation
  - issue-437
completed_at: 2026-12-16T01:05:18Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve GitHub issue `#437` so logging configuration across `pyproject.toml`, `VERTEBRA_*` environment variables, and CLI flags parses booleans strictly, honors traceback environment variables, and rejects unsupported log formats and levels early.

Scope boundaries:
- Do not modify `src/py/vertebra/utils/config_tools.py` or `src/py/vertebra/cli/run.py` in this task (preserve strict 3-file boundary; `ServerLaunchEnv.__post_init__` + `server_options` validate CLI and resolved options).
- Preserve `ServerLaunchEnv.to_environ` behavior when `access_log` is `None` (inherited `VERTEBRA_ACCESS_LOG` stays intact).

## Bounded Read Manifest

- `src/py/vertebra/cli/launch.py:124-133,207-267` — `server_options`, `load_logging_pyproject_config`, `ServerLaunchEnv.__post_init__`[^cli-launch]
- `src/py/vertebra/cli/logging_setup.py:70-144` — `configure_logging`, `configure_logging_from_env`[^cli-logging]
- `src/py/vertebra/telemetry/logger.py:42-90` — `LoggingConfig.from_pyproject`[^telemetry-logger]
- `src/py/vertebra/utils/config_tools.py:26-28,242-251` — `TRUE_VALUES`, `FALSE_VALUES`[^config-tools]

## Symbol & Signature Contracts

1. **Strict boolean parsing**:
   - Define `_parse_strict_bool(value: object, *, field: str) -> bool` (in `cli/launch.py`, `cli/logging_setup.py`, and `telemetry/logger.py` or using `TRUE_VALUES`/`FALSE_VALUES` from `vertebra.utils.config_tools` without creating circular/upward imports).
   - Accept `bool` directly; accept `str` matching `TRUE_VALUES` (`1`, `true`, `yes`, `on`, `t`, `y`) or `FALSE_VALUES` (`0`, `false`, `no`, `off`, `f`, `n`) case-insensitively after `.strip()`; reject any other string or non-bool type with `ValueError(f"Invalid boolean value for {field}: {value!r}")`.
   - Apply `_parse_strict_bool` to `json_format` and `access_log_enabled` in both `load_logging_pyproject_config` (`cli/launch.py`) and `LoggingConfig.from_pyproject` (`telemetry/logger.py`), and to `VERTEBRA_RICH_TRACEBACKS` and `VERTEBRA_TRACEBACKS_SHOW_LOCALS` in `configure_logging_from_env` (`cli/logging_setup.py`).
2. **Traceback environment variables (`src/py/vertebra/cli/logging_setup.py`)**:
   - In `configure_logging_from_env`, read `VERTEBRA_RICH_TRACEBACKS` (default `False`) and `VERTEBRA_TRACEBACKS_SHOW_LOCALS` (default `False`) via strict boolean parsing and pass `rich_tracebacks=` and `tracebacks_show_locals=` to `configure_logging`.
3. **Format & level validation**:
   - Valid log formats: `VALID_LOG_FORMATS = frozenset({"auto", "plain", "json", "rich"})`.
   - Valid log levels: `VALID_LOG_LEVELS = frozenset({"trace", "debug", "info", "warn", "warning", "error", "critical"})`.
   - Import `TRACE_LEVEL` (`5`, registered via `logging.addLevelName(5, "TRACE")` in `telemetry/logger.py` by `ch01:t03`) into `cli/logging_setup.py`, and map `"trace"` -> `TRACE_LEVEL` (`5`) and `"warn"` -> `logging.WARNING` consistently in both `cli/logging_setup.py` and `telemetry/logger.py`.
   - Validate `format` and `level` in:
     - `load_logging_pyproject_config` (`cli/launch.py`): raise `CLIError(..., exit_code=EXIT_CONFIG_ERROR)` on invalid `level`, `format`, or boolean string.
     - `ServerLaunchEnv.__post_init__` (`cli/launch.py`): validate `log_level` and `log_format` when not `None`, raising `ValueError` (which `run.py` and `dev.py` convert to `CLIError(..., exit_code=EXIT_CONFIG_ERROR)`).
     - `server_options` (`cli/launch.py`): restrict `--log-level` using `click.Choice(["trace", "debug", "info", "warn", "warning", "error", "critical"], case_sensitive=False)` (with `default=None`).
     - `configure_logging` (`cli/logging_setup.py`): raise `ValueError` for unsupported `log_format` or unknown `level` instead of silently falling back to `plain`/`INFO` (`ch01:t06` wraps `resolve_logging_options` and `configure_logging` in `run.py` and `dev.py` to exit with `EXIT_CONFIG_ERROR`).
     - `LoggingConfig.from_pyproject` and `LoggingConfig.__post_init__` (`telemetry/logger.py`): validate `log_format` against `VALID_LOG_FORMATS` and `level` against `VALID_LOG_LEVELS`, raising `ValueError` on invalid input.

## Edge Cases & Error Semantics

- `"false"`, `"False"`, `"0"`, `"off"`, `"no"` in `[tool.vertebra.logging]` `json_format` or `access_log_enabled` evaluate to `False`, never `True`.
- `"trace"` resolves to `TRACE_LEVEL` (`5`) in both `cli/logging_setup.py` and `telemetry/logger.py` so stdlib formatters emit `"TRACE"` rather than `"Level 5"`.
- Empty strings for `format = ""`, `level = ""`, or `access_log_format = ""` in `load_logging_pyproject_config`: keep existing `test_load_logging_pyproject_config` contract where empty strings are treated as omitted (`{}`), while non-empty invalid values like `format = "yaml"` or `level = "bogus"` raise `CLIError(..., exit_code=EXIT_CONFIG_ERROR)`.
- Invalid `VERTEBRA_RICH_TRACEBACKS="maybe"` in `configure_logging_from_env` raises `ValueError`.
- `LoggingConfig(level="info")` lowercase input normalizes (`self.level.upper()` or case-insensitive check) without breaking existing `LoggingConfig(level="INFO")` callers.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/cli/test_cli_logging.py`**:
  - Parametrize `configure_logging_from_env` with `VERTEBRA_RICH_TRACEBACKS` and `VERTEBRA_TRACEBACKS_SHOW_LOCALS` (`"1"`, `"true"`, `"false"`, `"0"`), verify `level="trace"` sets `root.level == 5` and formats `"TRACE"`, and verify invalid bool/format/level raise `ValueError`.
- **`src/py/tests/unit/cli/test_cli_banner.py`**:
  - Extend `test_load_logging_pyproject_config` (and add error cases) verifying `"false"` string values evaluate to `False` and invalid `format`, `level`, or boolean strings raise `CLIError` with `exit_code == EXIT_CONFIG_ERROR`, plus `ServerLaunchEnv` rejecting unknown `log_format` / `log_level`.
- **`src/py/tests/unit/telemetry/test_logger.py`**:
  - Parametrize `LoggingConfig.from_pyproject` for string `"false"` -> `False`, invalid `json_format` / `access_log_enabled` strings, and invalid `format` / `level` raising `ValueError`.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/cli/launch.py src/py/vertebra/cli/logging_setup.py src/py/vertebra/telemetry/logger.py src/py/tests/unit/cli/test_cli_logging.py src/py/tests/unit/cli/test_cli_banner.py src/py/tests/unit/telemetry/test_logger.py`
- `uv run --no-sync mypy src/py/vertebra/cli/launch.py src/py/vertebra/cli/logging_setup.py src/py/vertebra/telemetry/logger.py`
- `uv run --no-sync pytest src/py/tests/unit/cli/test_cli_logging.py src/py/tests/unit/cli/test_cli_banner.py src/py/tests/unit/telemetry/test_logger.py -q --tb=short`

## Acceptance Criteria

- String `"false"` in `pyproject.toml` (`json_format = "false"`, `access_log_enabled = "false"`) evaluates to `False`.
- `VERTEBRA_RICH_TRACEBACKS` and `VERTEBRA_TRACEBACKS_SHOW_LOCALS` configure `RichHandler` in `configure_logging_from_env`.
- Unknown `format` or `level` values and invalid `--log-level` flags fail fast with explicit errors.
- All modified tests and Mypy/Ruff checks pass.

## Notes & Discoveries

- `test_load_logging_pyproject_config` in `src/py/tests/unit/cli/test_cli_banner.py` expects empty strings `level = ""` and `format = ""` to be omitted; only non-empty invalid strings should raise.
- `test_cli.py` also exercises `--log-format yaml` (expects exit code 2); adding `click.Choice` on `--log-level` keeps Click exit code 2 behavior consistent.
- `ch01:t03` had parameterized `test_cli_logging.py::test_configure_logging_aligns_root_and_handler_levels` and `test_logger.py::test_logging_config_resolved_log_format` with `"text"` prior to `VALID_LOG_FORMATS` enforcement; `"text"` remains accepted by low-level `LogHandler`, while `configure_logging` and `LoggingConfig` now reject `"text"` against `VALID_LOG_FORMATS = {"auto", "plain", "json", "rich"}` and those two tests were updated accordingly.
- Full-repo `make lint` was skipped to avoid auto-fixing unrelated dirty files in the shared working tree; targeted `ruff check`, `ruff format --check`, `mypy`, `pyright`, and `pytest` passed across all 6 touched files.
