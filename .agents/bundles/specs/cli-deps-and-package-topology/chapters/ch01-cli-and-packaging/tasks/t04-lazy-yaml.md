---
type: Task
id: "t04"
chapter_id: ch01-cli-and-packaging
title: "Convert testing fixtures to lazy pyyaml [yaml] extra"
description: "Replace eager import yaml in vertebra.testing.fixtures with lazy ensure_module('yaml', package='pyyaml', extra='yaml')."
status: stable
state: pending
priority: 1
depends_on: []
worksheet_format: compact
verification_strategy: regression_tdd
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
commit: null
claimed_by: null
claimed_at: null
estimated_loc: 60
read_set:
  - "src/py/vertebra/testing/fixtures.py:1-30"
  - "src/py/vertebra/testing/fixtures.py:265-295"
  - "src/py/vertebra/cli/inspect_cmd.py:220-235"
files:
  - "src/py/vertebra/testing/fixtures.py"
  - "src/py/vertebra/cli/inspect_cmd.py"
  - "src/py/vertebra/agent/mcp/skills.py"
tests:
  - "src/py/tests/unit/testing/test_fixtures.py"
  - "src/py/tests/unit/cli/test_cli_inspect.py"
---
# Convert testing fixtures to lazy pyyaml [yaml] extra

## Objective & Scope Boundary

Remove the sole eager runtime `import yaml` in `src/py/vertebra/testing/fixtures.py` and standardize install hints on the `[yaml]` extra.

## Bounded Read Manifest

- `src/py/vertebra/testing/fixtures.py:1-30`
- `src/py/vertebra/testing/fixtures.py:265-295`
- `src/py/vertebra/cli/inspect_cmd.py:220-235`

## Contracts & Edge Cases

Importing `vertebra.testing.fixtures` must succeed without `pyyaml` installed; calling `load_yaml_fixture` without `pyyaml` raises `MissingDependencyError` pointing to `[yaml]`.

## Test Matrix

Test YAML fixture loading with `pyyaml` present and missing-dependency error when `yaml` is blocked.

## Verification

```sh
uv run --no-sync pytest -q src/py/tests/unit/testing/test_fixtures.py src/py/tests/unit/cli/test_cli_inspect.py
```

## Acceptance Criteria

- [ ] Zero eager runtime `import yaml` statements remain under `src/py/vertebra/`.
