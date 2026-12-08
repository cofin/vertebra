---
type: Task
id: "ch04-sybase:t03"
chapter_id: ch04-sybase
title: "Wire the sybase extra into root pyproject.toml and uv.lock"
description: "Add the sybase optional extra, editable uv source, core wheel stub exclusion, and bumpversion entries to root pyproject.toml and refresh uv.lock."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch04-sybase:t02"
read_set:
  - "pyproject.toml::project.optional-dependencies"
  - "pyproject.toml::tool.uv.sources"
  - "pyproject.toml::tool.maturin"
  - "pyproject.toml:462-475"
  - "pyproject.toml:535-545"
  - "pyproject.toml:600-610"
files:
  - pyproject.toml
  - uv.lock
tests: []
estimated_loc: 35
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-06T03:45:00Z"
commit: null
sources:
  - id: root-pyproject
    resource: pyproject.toml
    title: "Extras, uv sources, maturin excludes, and bumpversion entries"
  - id: check-extras
    resource: tools/scripts/check_extras.py
    title: "Optional import and extras parity checker"
tags:
  - sybase
  - wiring
  - pyproject
---

# Wire the sybase extra into root pyproject.toml and uv.lock

## Objective & Scope Boundary

Register the `sybase` extra before any Python source names it, so `check_extras.py` stays green when `t38` adds `ensure_module(..., extra="sybase")`. Re-anchor on the `mssql` entries; `ch01`–`ch03` add their own entries first. [^root-pyproject] [^check-extras]

## Bounded Read Manifest

- `pyproject.toml::project.optional-dependencies`
- `pyproject.toml::tool.uv.sources`
- `pyproject.toml::tool.maturin`
- `pyproject.toml:462-475`
- `pyproject.toml:535-545`
- `pyproject.toml:600-610`

## Contracts & Edge Cases

- `[project.optional-dependencies]`: add `sybase = ["vertebra-sybase==<current>"]` in alphabetical position.
- `[tool.uv.sources]`: add `vertebra-sybase = { path = "src/rs/vertebra-sybase", editable = true }`.
- `[tool.maturin].exclude`: add `{ path = "src/py/vertebra/_sybase.pyi", format = "wheel" }` so the core wheel never ships the stub.
- Add three `[[tool.bumpversion.files]]` entries mirroring `vertebra-mssql`: `vertebra-sybase=={current_version}` in `pyproject.toml`, `version = "{current_version}"` in `src/rs/vertebra-sybase/pyproject.toml`, and `vertebra-core=={current_version}` in `src/rs/vertebra-sybase/pyproject.toml`.
- Refresh `uv.lock` with `uv lock`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Extra pinned | `optional-dependencies.sybase` | `[f"vertebra-sybase=={current}"]` |
| Lock in sync | `uv lock --check` | Exits `0` |
| Extras parity | `check_extras.py` | Exits `0` |

## Verification

```bash
uv lock --check
uv run --no-sync python -c "import pathlib, tomllib; d = tomllib.loads(pathlib.Path('pyproject.toml').read_text()); v = d['tool']['bumpversion']['current_version']; assert d['project']['optional-dependencies']['sybase'] == [f'vertebra-sybase=={v}']; assert d['tool']['uv']['sources']['vertebra-sybase'] == {'path': 'src/rs/vertebra-sybase', 'editable': True}; assert sum('vertebra-sybase' in f['filename'] or 'vertebra-sybase' in f.get('search', '') for f in d['tool']['bumpversion']['files']) == 3"
uv run --no-sync python tools/scripts/check_extras.py
```

## Acceptance Criteria

- [ ] Root `pyproject.toml` declares the `sybase` extra, editable source, core wheel exclusion, and three `bumpversion` entries.
- [ ] `uv lock --check` and `check_extras.py` pass.

[^root-pyproject]: `pyproject.toml` — Extras, uv sources, maturin excludes, and bumpversion entries.
[^check-extras]: `tools/scripts/check_extras.py` — Optional import and extras parity checker.
