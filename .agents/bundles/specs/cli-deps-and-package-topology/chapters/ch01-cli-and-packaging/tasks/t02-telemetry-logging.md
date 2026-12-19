---
type: Task
id: "t02"
chapter_id: ch01-cli-and-packaging
title: "Move logging to telemetry.logging_setup and drop RichHandler"
description: "Move CLI logging setup into vertebra.telemetry.logging_setup (rank 2), replace RichHandler with ANSI DevFormatter, and update vertebra-http/src/main.rs."
status: stable
state: completed
priority: 1
depends_on: []
worksheet_format: compact
verification_strategy: regression_tdd
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
commit: 495990ae
claimed_by: null
claimed_at: null
estimated_loc: 220
read_set:
  - "src/py/vertebra/cli/logging_setup.py:1-180"
  - "src/py/vertebra/telemetry/logger.py:1-80"
  - "src/rs/vertebra-http/src/main.rs:105-130"
files:
  - "src/py/vertebra/telemetry/logging_setup.py"
  - "src/py/vertebra/telemetry/logger.py"
  - "src/py/vertebra/cli/launch.py"
  - "src/py/vertebra/cli/dev.py"
  - "src/py/vertebra/cli/run.py"
  - "src/rs/vertebra-http/src/main.rs"
tests:
  - "src/py/tests/unit/cli/test_cli_logging.py"
  - "src/py/tests/unit/telemetry/test_logger.py"
---
# Move logging to telemetry.logging_setup and drop RichHandler

## Objective & Scope Boundary

Move logging setup into `vertebra.telemetry.logging_setup`, delete `src/py/vertebra/cli/logging_setup.py`, drop `rich` format and `VERTEBRA_RICH_TRACEBACKS`, and update `vertebra-http/src/main.rs:115`.

## Bounded Read Manifest

- `src/py/vertebra/cli/logging_setup.py:1-180`
- `src/py/vertebra/telemetry/logger.py:1-80`
- `src/rs/vertebra-http/src/main.rs:105-130`

## Contracts & Edge Cases

Use `VALID_LOG_FORMATS = ('auto', 'plain', 'json', 'pretty')`. Standardize on `VERTEBRA_TRACEBACKS_SHOW_LOCALS=false` (secure default) with stdlib `traceback.TracebackException` + ANSI formatting.

## Test Matrix

Verify plain, json, pretty, and auto log formats, traceback locals opt-in, and `cargo check -p vertebra-http`.

## Verification

```sh
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-http && uv run --no-sync pytest -q src/py/tests/unit/cli/test_cli_logging.py src/py/tests/unit/telemetry/test_logger.py
```

## Acceptance Criteria

- [x] Logging lives in `telemetry.logging_setup` with zero `rich` imports and `vertebra-http` compiles cleanly.
