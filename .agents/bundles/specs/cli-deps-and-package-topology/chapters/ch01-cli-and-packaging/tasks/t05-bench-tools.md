---
type: Task
id: "t05"
chapter_id: ch01-cli-and-packaging
title: "Remove rich and rich-click from benchmark tools"
description: "Migrate tools/benchmarks/{cli,reports}.py to plain Click and aligned text tables."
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
estimated_loc: 120
read_set:
  - "tools/benchmarks/cli.py:1-80"
  - "tools/benchmarks/reports.py:1-120"
files:
  - "tools/benchmarks/cli.py"
  - "tools/benchmarks/reports.py"
tests: []
---
# Remove rich and rich-click from benchmark tools

## Objective & Scope Boundary

Remove `rich` and `rich_click` from `tools/benchmarks/cli.py` and `tools/benchmarks/reports.py` so `[dependency-groups].dev` can drop both packages.

## Bounded Read Manifest

- `tools/benchmarks/cli.py:1-80`
- `tools/benchmarks/reports.py:1-120`

## Contracts & Edge Cases

Use plain `click` and aligned plain/ANSI text tables; keep all CLI options and report outputs functional.

## Test Matrix

Verify `uv run --no-sync python -m tools.benchmarks --help` runs cleanly without `rich` or `rich_click`.

## Verification

```sh
uv run --no-sync python -m tools.benchmarks --help && uv run --no-sync ruff check tools/benchmarks/cli.py tools/benchmarks/reports.py
```

## Acceptance Criteria

- [x] Zero `rich` or `rich_click` imports remain under `tools/benchmarks/`.
