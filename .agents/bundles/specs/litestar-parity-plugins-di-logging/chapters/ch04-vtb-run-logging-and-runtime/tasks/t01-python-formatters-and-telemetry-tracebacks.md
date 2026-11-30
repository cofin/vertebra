---
type: Task
id: "ch04-vtb-run-logging-and-runtime:t01"
chapter_id: ch04-vtb-run-logging-and-runtime
title: "Fix Python StructuredFormatter, JsonFormatter, configure_logging, and telemetry.LogHandler tracebacks"
description: "Format exc_info and stack_info as plain Python tracebacks in StructuredFormatter and telemetry.LogHandler, disable boxed Rich tracebacks by default, add preserve_user_handlers and configure_logging_from_env, and support log_format on LoggingConfig."
worksheet_format: compact
status: draft
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/cli/_logging.py:1-96"
  - "src/py/vertebra/telemetry/logger.py:47-115"
  - "src/py/vertebra/telemetry/logger.py:223-259"
  - "src/py/tests/unit/cli/test_cli_logging.py:1-119"
  - "src/py/tests/unit/telemetry/test_telemetry_and_platform.py:72-132"
files:
  - src/py/vertebra/cli/_logging.py
  - src/py/vertebra/telemetry/logger.py
tests:
  - src/py/tests/unit/cli/test_cli_logging.py
  - src/py/tests/unit/telemetry/test_telemetry_and_platform.py
estimated_loc: 130
plan_revision: 1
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
updated_at: "2026-11-30T17:02:00Z"
commit: 448f508d
sources:
  - id: vtb-cli-logging
    resource: src/py/vertebra/cli/_logging.py::configure_logging
    title: "CLI logging formatters and root logger setup"
  - id: vtb-telemetry-logger
    resource: src/py/vertebra/telemetry/logger.py::LogHandler
    title: "Telemetry LogHandler and LoggingConfig"
tags:
  - logging
  - telemetry
  - python
---

# Fix Python `StructuredFormatter`, `JsonFormatter`, `configure_logging`, and `telemetry.LogHandler` Tracebacks

## Objective & Scope Boundary

Restore exception tracebacks in `StructuredFormatter` and `telemetry.LogHandler`, switch `configure_logging` to plain Python tracebacks by default (`rich_tracebacks=False`), and add `preserve_user_handlers` plus `configure_logging_from_env()` for safe worker initialization.[^vtb-cli-logging][^vtb-telemetry-logger]

Out of scope: CLI command flags (`run.py`, `dev.py`), `ServerLaunchEnv` (`_launch.py`), and worker process entrypoints (`supervisor/_worker.py`).

## Bounded Read Manifest

- `src/py/vertebra/cli/_logging.py:1-96`
- `src/py/vertebra/telemetry/logger.py:47-115`
- `src/py/vertebra/telemetry/logger.py:223-259`
- `src/py/tests/unit/cli/test_cli_logging.py:1-119`
- `src/py/tests/unit/telemetry/test_telemetry_and_platform.py:72-132`

## Contracts & Edge Cases

- `src/py/vertebra/cli/_logging.py`:
  - Export `__all__ = ("JsonFormatter", "StructuredFormatter", "configure_logging", "configure_logging_from_env")`.
  - `StructuredFormatter.format(self, record: logging.LogRecord) -> str`:
    - Build base line `f"{ts} | {level} | {record.name} | {record.getMessage()}"`.
    - When `record.exc_info` is truthy and `record.exc_info[1] is not None`: populate `record.exc_text = record.exc_text or self.formatException(record.exc_info)` and append `f"\n{record.exc_text}"`.
    - When `record.stack_info`: append `f"\n{self.formatStack(record.stack_info)}"`.
  - `JsonFormatter.format(self, record: logging.LogRecord) -> str`:
    - Keep existing `ts`, `level`, `logger`, `msg`, `exception` keys.
    - When `record.stack_info`: add `entry["stack_info"] = self.formatStack(record.stack_info)`.
    - For optional extra fields `("request_id", "method", "path", "trace_id", "span_id")`: include any non-None attribute attached to `record`.
  - `configure_logging(*, level: str = "info", mode: str = "dev", log_format: str = "auto", tracebacks_show_locals: bool = False, rich_tracebacks: bool = False, preserve_user_handlers: bool = False) -> None`:
    - When `preserve_user_handlers=True` and `any(not isinstance(h, logging.NullHandler) for h in root.handlers)`: return immediately without modifying `root.handlers` or `root.level`.
    - Otherwise clear `root.handlers`, set `root.setLevel(log_level)`, and install `RichHandler` (with `rich_tracebacks=rich_tracebacks`, default `False`), `JsonFormatter`, or `StructuredFormatter` on `sys.stderr`.
  - `configure_logging_from_env(*, preserve_user_handlers: bool = True) -> None`:
    - Read `VERTEBRA_LOG_LEVEL` (default `"info"`), `VERTEBRA_LOG_FORMAT` (default `"auto"`), and `VERTEBRA_DEV` (`"1"` or `"true"` -> `mode="dev"`, else `mode="prod"`), then call `configure_logging(...)`.
- `src/py/vertebra/telemetry/logger.py`:
  - `LogHandler.emit(self, record: logging.LogRecord) -> None`:
    - When `record.exc_info` is truthy and `record.exc_info[1] is not None`: format using `self.formatter.formatException(record.exc_info)` when `self.formatter is not None`, otherwise `"".join(traceback.format_exception(*record.exc_info)).rstrip("\n")`, and set `payload["exception"]`.
    - When `record.stack_info`: set `payload["stack_info"] = self.formatter.formatStack(record.stack_info)` if `self.formatter` is present, else `str(record.stack_info)`.
  - `LoggingConfig`:
    - Keep all existing fields, types, and `from_pyproject` defaults intact.
    - Add `log_format: str = "auto"` field (read from `[tool.vertebra.logging]` `format` key if provided, otherwise `"json"` when `json_format` is explicitly `true`, `"plain"` when `json_format` is explicitly `false`, else `"auto"`).
    - Do not add a separate `from_pyproject_overrides` method; CLI launch code reads `[tool.vertebra.logging]` through `read_pyproject_section` in `t02` to avoid importing `vertebra._vertebra` at CLI startup.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| `StructuredFormatter` with `exc_info` | `LogRecord` carrying `sys.exc_info()` from `ValueError("boom")` | Output contains header line plus `Traceback (most recent call last):` and `ValueError: boom` |
| `StructuredFormatter` with `stack_info` | `LogRecord` with `stack_info="Stack (most recent call last):\n  ..."` | Output appends stack trace lines after header |
| `JsonFormatter` with `stack_info` and extra context | `LogRecord` with `stack_info` and `method="GET"`, `path="/items"`, `request_id=42` | Decoded JSON includes `stack_info`, `method`, `path`, `request_id` |
| `configure_logging` default `rich_tracebacks` | `configure_logging(level="info", mode="dev")` | Installs `RichHandler` with `handler.rich_tracebacks is False` |
| `configure_logging` `preserve_user_handlers=True` | Root logger already has custom `StreamHandler` at `ERROR` | Handler list and root level stay unchanged |
| `configure_logging` `preserve_user_handlers=True` with only `NullHandler` | Root logger has `[NullHandler()]` | Replaces with Vertebra handler and applies requested level |
| `configure_logging_from_env` | `VERTEBRA_LOG_LEVEL=debug`, `VERTEBRA_LOG_FORMAT=json` | Installs `JsonFormatter` at `logging.DEBUG` when root has no user handlers |
| `telemetry.LogHandler` with `exc_info` and `stack_info` | `logger.exception("boom")` + `stack_info=True` | Drained JSON payload contains `"exception"` with traceback and `"stack_info"` |
| `LoggingConfig.from_pyproject` `format` key | `[tool.vertebra.logging]` with `format = "plain"` vs absent section | Explicit `format` sets `log_format="plain"`; absent section preserves existing defaults with `log_format="auto"` |

## Verification

- Initial: Add the new assertions in `test_cli_logging.py` and `test_telemetry_and_platform.py`, then run `uv run --no-sync pytest src/py/tests/unit/cli/test_cli_logging.py src/py/tests/unit/telemetry/test_telemetry_and_platform.py -k "formatter or logging or log_handler or structlog" -q` and confirm failure before edits.
- Final: Run `uv run --no-sync pytest src/py/tests/unit/cli/test_cli_logging.py src/py/tests/unit/telemetry/test_telemetry_and_platform.py -q` and `uv run --no-sync ruff check src/py/vertebra/cli/_logging.py src/py/vertebra/telemetry/logger.py src/py/tests/unit/cli/test_cli_logging.py src/py/tests/unit/telemetry/test_telemetry_and_platform.py` and confirm exit `0`.

## Acceptance Criteria

- [ ] Maps to R1 (`REQ-10`).
- [ ] `StructuredFormatter` and `telemetry.LogHandler` emit full plain Python tracebacks for `exc_info` and preserve `stack_info`.
- [ ] `configure_logging` defaults `rich_tracebacks=False`, respects `preserve_user_handlers=True`, and `configure_logging_from_env` configures logging from `VERTEBRA_LOG_*` env vars.
- [ ] `LoggingConfig.from_pyproject` reads `log_format` from `[tool.vertebra.logging]` without regressing existing defaults.

[^vtb-cli-logging]: `src/py/vertebra/cli/_logging.py::configure_logging`
[^vtb-telemetry-logger]: `src/py/vertebra/telemetry/logger.py::LogHandler`

## Notes & Discoveries

- Red run: the new tests failed at collection with `ImportError: cannot import name 'configure_logging_from_env'`.
- Green run: `-k "formatter or logging or log_handler or structlog"` gives 38 passed. The full two-file run gives 92 passed, 3 failed.
- The 3 failures are `test_live_embedded_server_zpages_*`. The spawned `vertebra-server` binary (built 2026-11-23) is older than the `_vertebra` extension (2026-11-30) and lacks `discovery_publish`. They fail before any logging code runs.
- `uv run` could not lock its read-only cache, so pytest, Ruff, and Mypy ran from `.venv/bin`. `make lint` was not run.
- `VERTEBRA_DEV` accepts `1` or `true` here, after trimming and lowercasing; `framework/_app.py` also accepts `yes` and `on`.
- Caveats are recorded in `.agents/bundles/knowledge/domains/telemetry/limitations.md`.
