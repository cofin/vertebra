---
type: Task
id: "ch01:t01"
chapter_id: ch01-cli-and-logging
title: "Keep user extra= fields in CLI and telemetry log formatters (#436)"
description: "Extract non-standard LogRecord attributes from extra= and emit them safely in StructuredFormatter, JsonFormatter, RichHandler, and telemetry.LogHandler without clobbering reserved keys."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/cli/logging_setup.py:19-125"
  - "src/py/vertebra/telemetry/logger.py:317-364"
  - "src/py/tests/unit/cli/test_cli_logging.py:31-194"
  - "src/py/tests/unit/telemetry/test_logger.py:13-86"
files:
  - src/py/vertebra/cli/logging_setup.py
  - src/py/vertebra/telemetry/logger.py
tests:
  - src/py/tests/unit/cli/test_cli_logging.py
  - src/py/tests/unit/telemetry/test_logger.py
estimated_loc: 95
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: cli-logging
    resource: "repo:src/py/vertebra/cli/logging_setup.py::StructuredFormatter"
    title: "CLI StructuredFormatter, JsonFormatter, and RichHandler setup"
  - id: telemetry-logger
    resource: "repo:src/py/vertebra/telemetry/logger.py::LogHandler"
    title: "Telemetry LogHandler JSON record emitter"
  - id: cli-logging-tests
    resource: "repo:src/py/tests/unit/cli/test_cli_logging.py"
    title: "CLI logging unit tests"
  - id: telemetry-logger-tests
    resource: "repo:src/py/tests/unit/telemetry/test_logger.py"
    title: "Telemetry logger unit tests"
tags:
  - logging
  - telemetry
  - cli
  - issue-436
completed_at: 2026-12-16T00:48:18Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve GitHub issue `#436` by preserving user-supplied `extra=` attributes in both CLI formatters (`StructuredFormatter`, `JsonFormatter`, and `RichHandler` message formatting in `src/py/vertebra/cli/logging_setup.py`) and the non-blocking telemetry handler (`LogHandler.emit` in `src/py/vertebra/telemetry/logger.py`).

Scope boundaries:
- Do not change configuration parsing, boolean validation, or traceback env vars (owned by `ch01:t02`).
- Do not change `LogHandler` text vs JSON switching or named-logger handler preservation (owned by `ch01:t03`).
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/cli/logging_setup.py:19-125` — `_CONTEXT_FIELDS`, `StructuredFormatter`, `JsonFormatter`, `configure_logging`[^cli-logging]
- `src/py/vertebra/telemetry/logger.py:317-364` — `LogHandler.emit`[^telemetry-logger]
- `src/py/tests/unit/cli/test_cli_logging.py:31-194` — formatter unit tests including `test_json_formatter_includes_stack_info_and_context`[^cli-logging-tests]
- `src/py/tests/unit/telemetry/test_logger.py:13-86` — `LogHandler` payload tests[^telemetry-logger-tests]

## Symbol & Signature Contracts

1. **Standard attribute baseline (`src/py/vertebra/cli/logging_setup.py`)**:
   - Define `_STANDARD_LOG_RECORD_ATTRS: frozenset[str]` computed once from `logging.LogRecord("", 0, "", 0, "", (), None).__dict__.keys()` union `{"message", "asctime", "color_message", "taskName"}`.
   - Add helper `extract_extra_fields(record: logging.LogRecord, *, reserved: frozenset[str]) -> dict[str, Any]` returning `{k: v for k, v in record.__dict__.items() if k not in _STANDARD_LOG_RECORD_ATTRS and k not in reserved and not k.startswith("_") and v is not None}` (and copying `_CONTEXT_FIELDS` when present and non-`None`).
2. **`StructuredFormatter.format` and `RichHandler` (`src/py/vertebra/cli/logging_setup.py`)**:
   - Reserve `{"ts", "level", "logger", "msg", "exception", "stack_info"}` for `JsonFormatter` and `{"timestamp", "level", "logger", "message", "exception", "stack_info"}` for structured text.
   - In `StructuredFormatter.format(record)`, append formatted `key=value` pairs (in insertion or sorted key order, quoting values containing spaces or newlines cleanly) on the header line before appending `exc_text` and `stack_info`.
   - Attach a lightweight `logging.Formatter` subclass (`_RichExtraFormatter`) to `RichHandler` in `configure_logging` that formats `record.getMessage()` plus the same `extra=` `key=value` pairs so `rich` mode also displays user `extra=` fields without duplicating timestamp/level columns.
3. **`JsonFormatter.format` (`src/py/vertebra/cli/logging_setup.py`)**:
   - Include all non-`None` user `extra=` keys returned by `extract_extra_fields` alongside `_CONTEXT_FIELDS` without overwriting `ts`, `level`, `logger`, `msg`, `exception`, or `stack_info`.
4. **`LogHandler.emit` (`src/py/vertebra/telemetry/logger.py`)**:
   - Use the same standard-attribute exclusion set (either imported from `vertebra.cli.logging_setup` if import boundaries allow — wait: verify `test_import_boundaries.py` first; `telemetry` must NOT import `cli` if `telemetry` sits below `cli`, so compute `_STANDARD_LOG_RECORD_ATTRS` locally in `telemetry/logger.py` or a small helper there) and merge non-`None` `extra=` keys into `payload` while reserving `{"timestamp", "level", "logger", "message", "trace_id", "span_id", "exception", "stack_info"}`.

## Edge Cases & Error Semantics

- **Import boundary invariant**: `vertebra.telemetry` is a lower-layer module than `vertebra.cli`; never import `vertebra.cli.*` from `vertebra.telemetry.logger`. Keep `telemetry/logger.py`'s extra-field extraction self-contained.
- **Reserved key protection**: Passing `extra={"ts": "bad", "level": "FAKE", "msg": "override"}` or `extra={"timestamp": 0, "message": "override"}` must leave the canonical formatter/handler fields intact and never raise.
- **Non-JSON-serializable values in `extra=`**: `encode_json` / `encode_json_bytes` (`vertebra.utils.serializers`) handles `msgspec`/custom types or falls back safely; for `StructuredFormatter` and `LogHandler`, convert unencodable custom objects cleanly (or let `encode_json_bytes` / `str(value)` handle them without breaking `emit`).
- **`None` values**: `None`-valued `extra=` attributes (such as `method=None` in `test_json_formatter_includes_stack_info_and_context`) remain omitted.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/cli/test_cli_logging.py`**:
  - Update `test_json_formatter_includes_stack_info_and_context` so custom `extra=` keys (such as `{"unrelated": "value", "tenant_id": "t1"}`) round-trip into decoded JSON instead of being dropped.
  - Add `@pytest.mark.parametrize` test verifying `StructuredFormatter`, `JsonFormatter`, and `RichHandler` (`mode="dev", log_format="rich"`) preserve user `extra=` fields (`request_id`, `user_id`, `custom_tag`), skip `None` values, and never allow `extra=` keys (`ts`, `level`, `logger`, `msg`, `message`, `exception`) to clobber reserved fields.
- **`src/py/tests/unit/telemetry/test_logger.py`**:
  - Add `@pytest.mark.parametrize` test verifying `LogHandler` emits `request_id`, `method`, `path`, and custom `extra=` fields into `LogSink` JSON payloads while protecting `timestamp`, `level`, `logger`, `message`, `trace_id`, and `span_id` from clobbering.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/cli/logging_setup.py src/py/vertebra/telemetry/logger.py src/py/tests/unit/cli/test_cli_logging.py src/py/tests/unit/telemetry/test_logger.py`
- `uv run --no-sync mypy src/py/vertebra/cli/logging_setup.py src/py/vertebra/telemetry/logger.py`
- `uv run --no-sync pytest src/py/tests/unit/cli/test_cli_logging.py src/py/tests/unit/telemetry/test_logger.py -q --tb=short`
- `uv run --no-sync pytest src/py/tests/unit/test_import_boundaries.py -q --tb=short`

## Acceptance Criteria

- User-supplied `extra=` fields appear in `StructuredFormatter`, `JsonFormatter`, `RichHandler`, and `LogHandler` JSON output.
- Reserved record keys (`ts`, `timestamp`, `level`, `logger`, `msg`, `message`, `trace_id`, `span_id`, `exception`, `stack_info`) cannot be overwritten by `extra=`.
- Package import boundaries remain intact (`vertebra.telemetry` does not import `vertebra.cli`).
- Ruff, Mypy, and targeted pytest suites pass with zero inline `#` comments in modified Python files.

## Notes & Discoveries

- GitHub issue `#436` refers to `vertebra.cli.logging`, which was renamed to `vertebra.cli.logging_setup` in earlier work.
- `test_cli_logging.py` previously asserted `{"unrelated": "value"}` was ignored by `JsonFormatter`; update that expectation to assert round-trip preservation while keeping `method=None` skipped.
