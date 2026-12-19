---
type: Task
id: "t07"
chapter_id: ch01-cli-and-packaging
title: "Update packaging manifests, mirrored vertebra-server extras, and wheel verifiers"
description: "Drop rich/rich-click/pyyaml from vertebra-server and dev/doc groups, move vtb console script and click>=8.1 onto vertebra-server, mirror the 16 non-server companion extras onto vertebra-server, and update wheel verifiers."
status: stable
state: completed
priority: 1
depends_on: ["t04", "t05", "t06"]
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
  - "pyproject.toml:140-285"
  - "src/rs/vertebra-http/pyproject.toml:1-45"
  - "tools/scripts/_wheel_verify.py:220-260"
  - "tools/scripts/check_extras.py:1-80"
files:
  - "pyproject.toml"
  - "src/rs/vertebra-http/pyproject.toml"
  - "src/py/vertebra/__init__.py"
  - "Makefile"
  - "tools/scripts/_wheel_verify.py"
  - "tools/scripts/check_extras.py"
  - "tools/scripts/check_package_metadata.py"
tests:
  - "src/py/tests/unit/db/test_optional_driver_wheels.py"
---
# Update packaging manifests, mirrored vertebra-server extras, and wheel verifiers

## Objective & Scope Boundary

Update `pyproject.toml`, `src/rs/vertebra-http/pyproject.toml`, wheel/extras verifiers, and external benchmark Dockerfiles (`vertebra-core[cli]` -> `vertebra-server`).

## Bounded Read Manifest

- `pyproject.toml:140-285`
- `src/rs/vertebra-http/pyproject.toml:1-45`
- `tools/scripts/_wheel_verify.py:220-260`
- `tools/scripts/check_extras.py:1-80`

## Contracts & Edge Cases

Drop `rich`, `rich-click`, `pyyaml` from `vertebra-server` runtime deps and `[dependency-groups].{dev,doc}` (keep `pyyaml>=6.0` in `[dependency-groups].test-core` for YAML tests); remove redundant `vertebra-core[cli]` and `[tool.pytest.ini_options].filterwarnings` entries for `rich_click`; move `[project.scripts] vtb = "vertebra.cli:cli"` and `"click>=8.1"` onto `src/rs/vertebra-http/pyproject.toml` (`vertebra-server`) and remove `[project.scripts] vtb` and `main_cli` stub from `vertebra-core`; mirror ONLY the 16 non-server companion extras onto `vertebra-server` with matching `[[tool.bumpversion.files]]` entries; update `Makefile` (`core-wheel-check` verifies `vtb` is absent in slim core venv), `tools/scripts/_wheel_verify.py` (`_CORE_ALLOWED_ENTRY_POINT_GROUPS` drops `console_scripts`, `_SERVER_REQUIRED_ENTRY_POINT_GROUPS` adds `console_scripts`, server requires `vertebra-core==<ver>` and `click`), and `src/py/tests/unit/db/test_optional_driver_wheels.py`.

## Test Matrix

Run `check_extras`, `check_package_metadata`, `test_optional_driver_wheels.py`, and `gmake core-wheel-check server-wheel-check`.

## Verification

```sh
uv run --no-sync python tools/scripts/check_extras.py && uv run --no-sync python tools/scripts/check_package_metadata.py && uv run --no-sync pytest -q src/py/tests/unit/db/test_optional_driver_wheels.py
```

## Acceptance Criteria

- [ ] Core and server manifests, mirrored extras, and wheel verifiers pass with `vertebra-server` depending only on `msgspec` and `click`.
