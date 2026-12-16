---
type: Task
id: "ch01:t03"
chapter_id: ch01-cli-and-logging
title: "Honor log_format, named user handlers, and root level (#438)"
description: "Support text and JSON formatting in telemetry.LogHandler, preserve user handlers on named loggers in configure_logging, and align root logger level handling."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch01:t01"
read_set:
  - "src/py/vertebra/telemetry/logger.py:110-122"
  - "src/py/vertebra/telemetry/logger.py:317-364"
  - "src/py/vertebra/cli/logging_setup.py:70-125"
  - "src/py/tests/unit/cli/test_cli_logging.py:20-29"
  - "src/py/tests/unit/cli/test_cli_logging.py:212-293"
  - "src/py/tests/unit/cli/test_cli_commands.py:526-642"
  - "src/py/tests/unit/telemetry/test_logger.py:88-147"
files:
  - src/py/vertebra/telemetry/logger.py
  - src/py/vertebra/cli/logging_setup.py
tests:
  - src/py/tests/unit/cli/test_cli_logging.py
  - src/py/tests/unit/telemetry/test_logger.py
estimated_loc: 120
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: telemetry-logger
    resource: "repo:src/py/vertebra/telemetry/logger.py::LoggingConfig"
    title: "LoggingConfig.configure_stdlib and LogHandler"
  - id: cli-logging
    resource: "repo:src/py/vertebra/cli/logging_setup.py::configure_logging"
    title: "CLI configure_logging handler preservation and root level"
tags:
  - logging
  - telemetry
  - handlers
  - issue-438
completed_at: 2026-12-16T00:58:38Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve GitHub issue `#438` so `LoggingConfig` and `LogHandler` honor `log_format` (`json` vs `plain`/`text`), `configure_logging(preserve_user_handlers=True)` detects user-attached handlers on named application loggers in addition to the root logger, and root logger levels apply consistently across CLI and programmatic startup.

Scope boundaries:
- Keep `vertebra.telemetry` free of imports from `vertebra.cli`.
- Preserve `LogSink` non-blocking byte-emission contract (`write_bytes` receives UTF-8 encoded JSON line or plain formatted line).

## Bounded Read Manifest

- `src/py/vertebra/telemetry/logger.py:110-122,317-364` — `LoggingConfig.configure_stdlib`, `LogHandler.__init__`, `LogHandler.emit`[^telemetry-logger]
- `src/py/vertebra/cli/logging_setup.py:70-125` — `configure_logging` handler detection and `root.setLevel`[^cli-logging]
- `src/py/tests/unit/cli/test_cli_logging.py:20-29,212-293` — `_reset_root_logger` fixture and handler preservation tests
- `src/py/tests/unit/cli/test_cli_commands.py:526-642` — `_isolated_worker_logging` (`vertebra.worker.0` collector) and worker bootstrap assertions
- `src/py/tests/unit/telemetry/test_logger.py:88-147` — `LoggingConfig` and `LogHandler` tests

## Symbol & Signature Contracts

1. **`LogHandler` format support (`src/py/vertebra/telemetry/logger.py`)**:
   - Extend `LogHandler.__init__`:
     ```python
     def __init__(
         self,
         sink: LogSink | None = None,
         *,
         trace_context_getter: Callable[[], TraceContext | tuple[str | None, str | None] | None] | None = None,
         log_format: str = "json",
     ) -> None
     ```
     Accept `"json"`, `"plain"`, `"text"` (and `"auto"`, defaulting to `"json"` unless overridden by `LoggingConfig.resolve_effective_format()`).
   - Add `LoggingConfig.resolved_log_format(self) -> Literal["json", "plain"]` returning `"json"` when `log_format == "json"` or (`log_format == "auto"` and `self.json_format`), and `"plain"` when `log_format in {"plain", "text"}` or (`log_format == "auto"` and not `self.json_format`), or (`log_format == "rich"` falling back to `"plain"` text in off-GIL `LogHandler`).
   - In `LogHandler.emit(record)`:
     - When effective format is `"json"`, serialize the structured dict (including `extra=` from `ch01:t01`) with `encode_json_bytes`.
     - When effective format is `"plain"` / `"text"`, format via `self.formatter.format(record)` if a formatter is set, else emit structured plain text (`YYYY-MM-DD HH:MM:SS.mmm | LEVEL    | logger | message` plus `extra=` pairs, `exc_info`, and `stack_info`) encoded as UTF-8 bytes to `self.sink.write_bytes(...)`.
2. **`TRACE_LEVEL` registration and `LoggingConfig.configure_stdlib` (`src/py/vertebra/telemetry/logger.py`)**:
   - Define `TRACE_LEVEL: Final[int] = 5` at module level, export it in `__all__`, and register `logging.addLevelName(TRACE_LEVEL, "TRACE")` once at import time so Python stdlib formatters emit `"TRACE"` instead of `"Level 5"`.
   - Accept optional `*, preserve_user_handlers: bool = False` on `LoggingConfig.configure_stdlib`.
   - Instantiate `LogHandler(sink, log_format=self.resolved_log_format())`, resolve root level consistently (mapping `"TRACE"` -> `TRACE_LEVEL` (`5`) and `"WARN"` -> `logging.WARNING`), skip modifying loggers if `preserve_user_handlers=True` and user handlers already exist, otherwise replace/attach `handler` cleanly (clearing stale `LogHandler` duplicates and setting both `handler.setLevel(log_level)` and `root.setLevel(log_level)`).
3. **Named-logger handler preservation (`src/py/vertebra/cli/logging_setup.py`)**:
   - Add `_has_user_handlers(root: logging.Logger) -> bool` checking `root.handlers` AND every `logging.Logger` in `logging.Logger.manager.loggerDict.values()` (`isinstance(entry, logging.Logger)`) for any handler that is not `logging.NullHandler` and not from `_pytest` (`not type(h).__module__.startswith("_pytest")`), while skipping internal Vertebra loggers (`entry.name == "vertebra"` or `entry.name.startswith(("vertebra.", "_pytest"))`). Skipping internal `vertebra.*` loggers ensures test collectors such as `_RecordCollector` on `"vertebra.worker.0"` in `test_cli_commands.py:_isolated_worker_logging` do not suppress root configuration, while handlers attached to user application loggers (such as `"myapp.audit"`) are preserved.
   - When `preserve_user_handlers=True` and `_has_user_handlers(root)` is `True`, return without clearing handlers or overwriting the user's configured level.
   - When configuring logging (either `configure_logging` or `LoggingConfig.configure_stdlib`), set both `root.setLevel(log_level)` and `handler.setLevel(log_level)`.

## Edge Cases & Error Semantics

- **Pytest `caplog` and named-logger test isolation**: Pytest attaches `LogCaptureHandler` on the root logger during `caplog` usage, and `_isolated_worker_logging` in `test_cli_commands.py` attaches `_RecordCollector` to `"vertebra.worker.0"`. Ignore `NullHandler`, `_pytest` handlers, and internal `vertebra.*` loggers in `_has_user_handlers`. In `test_cli_logging.py`, update `_reset_root_logger` (`src/py/tests/unit/cli/test_cli_logging.py:20-29`) to also snapshot and restore handlers on named loggers in `logging.Logger.manager.loggerDict` so any handler attached to a named logger in one test cannot leak into `test_configure_logging_from_env` (`src/py/tests/unit/cli/test_cli_logging.py:256-266`).
- **Handler level alignment**: Ensure `handler.setLevel(log_level)` matches `root.setLevel(log_level)` in both `configure_logging` and `LoggingConfig.configure_stdlib` so `TRACE`, `DEBUG`, or `WARNING` thresholds apply identically regardless of which API initialized logging.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/telemetry/test_logger.py`**:
  - Parametrize `LogHandler` and `LoggingConfig.configure_stdlib` over `log_format` (`"json"`, `"plain"`, `"text"`, `"auto"` with `json_format=True/False`) to verify `LogSink` bytes decode as JSON or plain structured lines with `extra=` and tracebacks. Assert root and handler levels match `LoggingConfig.level`, including `level="TRACE"` resolving to `TRACE_LEVEL == 5` with `logging.getLevelName(5) == "TRACE"`.
- **`src/py/tests/unit/cli/test_cli_logging.py`**:
  - Extend `_reset_root_logger` to isolate named-logger handlers in `logging.Logger.manager.loggerDict`.
  - Add tests verifying `configure_logging(preserve_user_handlers=True)` preserves a handler attached to a named application logger (such as `logging.getLogger("myapp.audit")`), still ignores `logging.NullHandler()` on named loggers and internal `vertebra.worker.*` collectors, and aligns `root.level` and `handler.level` when configuring.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/telemetry/logger.py src/py/vertebra/cli/logging_setup.py src/py/tests/unit/cli/test_cli_logging.py src/py/tests/unit/telemetry/test_logger.py`
- `uv run --no-sync mypy src/py/vertebra/telemetry/logger.py src/py/vertebra/cli/logging_setup.py`
- `uv run --no-sync pytest src/py/tests/unit/cli/test_cli_logging.py src/py/tests/unit/cli/test_cli_commands.py src/py/tests/unit/telemetry/test_logger.py -q --tb=short`

## Acceptance Criteria

- `TRACE_LEVEL = 5` is registered once via `logging.addLevelName(5, "TRACE")` in `telemetry/logger.py` and applied by `LoggingConfig.configure_stdlib`.
- `LogHandler` switches between JSON and plain text formatting based on `log_format` and `LoggingConfig.json_format`.
- `configure_logging(preserve_user_handlers=True)` preserves existing handlers on both root and named application loggers while ignoring `NullHandler`, `_pytest`, and internal `vertebra.*` collectors (keeping `test_cli_commands.py` green).
- `root.level` and handler levels align across `configure_logging` and `LoggingConfig.configure_stdlib`.

## Notes & Discoveries

- Note from `logging-limitations.md`: `LoggingConfig.log_format` defaulted to `"auto"` while `json_format` defaulted to `True`, and `LogHandler` ignored `log_format`.
- Ensure named logger test cleanup removes test handlers from `logging.getLogger(...)` in `finally` blocks to avoid polluting `loggerDict`.
- `Litestar(...)` attaches a `logging.handlers.QueueHandler` to the `"litestar"` named logger at app construction time (persisting in `loggerDict` across tests in `test_cli_commands.py`), so `_has_user_handlers` skips `"litestar"` / `"litestar.*"` in addition to `"vertebra"`, `"vertebra.*"`, and `"_pytest*"`.
- Rust `MemoryLogSink` appends a trailing `\n` to drained byte records; plain-text byte assertions in `test_logger.py` strip trailing newlines or split lines accordingly.
- `make lint-py` could not run cleanly across the full repo due to pre-existing formatting drift in unrelated `src/py/vertebra/agent/core/sse_cache.py` and `src/py/tests/unit/agent/core/test_sse_cache.py`; targeted `ruff check`, `ruff format --check`, `mypy`, and `pyright` on all 4 touched files passed.
