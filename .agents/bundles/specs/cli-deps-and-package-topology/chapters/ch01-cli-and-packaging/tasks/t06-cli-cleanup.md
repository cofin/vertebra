---
type: Task
id: "t06"
chapter_id: ch01-cli-and-packaging
title: "Delete cli/config.py, migrate CLI table callers, vtb init, and root __getattr__ hint"
description: "Delete cli/config.py, migrate doctor/convert/ai/inspect to aligned tables, scaffold vertebra-server in vtb init, and add actionable install hint in src/py/vertebra/__init__.py."
status: stable
state: completed
priority: 1
depends_on: ["t01", "t02", "t03"]
worksheet_format: compact
verification_strategy: regression_tdd
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
commit: 495990ae
claimed_by: null
claimed_at: null
estimated_loc: 180
read_set:
  - "src/py/vertebra/cli/__init__.py:1-70"
  - "src/py/vertebra/cli/config.py:1-51"
  - "src/py/vertebra/cli/init.py:25-55"
  - "src/py/vertebra/__init__.py:515-565"
files:
  - "src/py/vertebra/cli/__init__.py"
  - "src/py/vertebra/cli/doctor.py"
  - "src/py/vertebra/cli/convert.py"
  - "src/py/vertebra/cli/init.py"
  - "src/py/vertebra/cli/ai/inspect.py"
  - "src/py/vertebra/__init__.py"
tests:
  - "src/py/tests/unit/cli/test_cli.py"
  - "src/py/tests/unit/cli/test_cli_commands.py"
  - "src/py/tests/unit/cli/test_cli_dev.py"
  - "src/py/tests/unit/cli/test_cli_ai_bot.py"
---
# Delete cli/config.py, migrate CLI table callers, vtb init, and root __getattr__ hint

## Objective & Scope Boundary

Delete `src/py/vertebra/cli/config.py`, remove `configure_rich_click()`, migrate all `rich.table.Table` callers to the shared table helper, scaffold `dependencies = ["vertebra-server"]` in `vtb init`, and add an actionable `vertebra-server` install hint in `src/py/vertebra/__init__.py` (`__getattr__`).

## Bounded Read Manifest

- `src/py/vertebra/cli/__init__.py:1-70`
- `src/py/vertebra/cli/config.py:1-51`
- `src/py/vertebra/cli/init.py:25-55`
- `src/py/vertebra/__init__.py:515-565`

## Contracts & Edge Cases

Importing a server-only symbol (e.g. `Vertebra`) on slim `vertebra-core` raises `ModuleNotFoundError` with `uv add vertebra-server` guidance.

## Test Matrix

Run the full `src/py/tests/unit/cli/` unit suite.

## Verification

```sh
uv run --no-sync pytest -q src/py/tests/unit/cli/
```

## Acceptance Criteria

- [x] All CLI unit tests pass with zero `rich` or `rich_click` imports anywhere in `src/py/vertebra/`.
