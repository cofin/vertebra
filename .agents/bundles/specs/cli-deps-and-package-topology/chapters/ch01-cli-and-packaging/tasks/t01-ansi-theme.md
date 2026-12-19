---
type: Task
id: "t01"
chapter_id: ch01-cli-and-packaging
title: "Build zero-dep ANSI console, aligned table helper, and banner"
description: "Replace RichConsole and Rich markup tags in cli/theme.py, cli/banner/renderer.py, and cli/errors.py with stdlib ANSI helpers."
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
estimated_loc: 210
read_set:
  - "src/py/vertebra/cli/theme.py:1-194"
  - "src/py/vertebra/cli/banner/renderer.py:1-185"
  - "src/py/vertebra/cli/errors.py:1-60"
  - "src/py/vertebra/_typing.py:100-120"
files:
  - "src/py/vertebra/cli/theme.py"
  - "src/py/vertebra/cli/banner/renderer.py"
  - "src/py/vertebra/cli/errors.py"
  - "src/py/vertebra/_typing.py"
tests:
  - "src/py/tests/unit/cli/test_cli_theme.py"
  - "src/py/tests/unit/cli/test_cli_banner.py"
---
# Build zero-dep ANSI console, aligned table helper, and banner

## Objective & Scope Boundary

Replace Rich in `cli/theme.py`, `cli/banner/renderer.py`, and `cli/errors.py` with a zero-dependency ANSI `Console`, lightweight spinner, and shared aligned table helper.

## Bounded Read Manifest

- `src/py/vertebra/cli/theme.py:1-194`
- `src/py/vertebra/cli/banner/renderer.py:1-185`
- `src/py/vertebra/cli/errors.py:1-60`
- `src/py/vertebra/_typing.py:100-120`

## Contracts & Edge Cases

Honor `NO_COLOR`, `FORCE_COLOR`, `TERM=dumb`, `stderr.isatty()`, and Click `CliRunner` stream redirection. Replace all Rich bracket tags in `banner/renderer.py` with direct ANSI style calls.

## Test Matrix

Verify banner rendering with color on/off, `NO_COLOR=1`, aligned table output, and spinner context manager.

## Verification

```sh
uv run --no-sync pytest -q src/py/tests/unit/cli/test_cli_theme.py src/py/tests/unit/cli/test_cli_banner.py
```

## Acceptance Criteria

- [ ] Zero `rich` imports remain in `cli/theme.py`, `cli/banner/renderer.py`, or `cli/errors.py`.
