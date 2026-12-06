---
type: Task
id: "ch04-sybase:t02"
chapter_id: ch04-sybase
title: "Author vertebra-sybase wheel manifest and PyPI README"
description: "Create the maturin pyproject.toml pinned to the current vertebra-core version and the README that check_package_metadata.py requires."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch04-sybase:t01"
read_set:
  - "src/rs/vertebra-mssql/pyproject.toml:1-60"
  - "src/rs/vertebra-mssql/README.md:1-50"
  - "pyproject.toml:420-432"
files:
  - src/rs/vertebra-sybase/pyproject.toml
  - src/rs/vertebra-sybase/README.md
tests: []
estimated_loc: 110
plan_revision: 3
plan_commit: ca4b96e4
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
updated_at: "2026-12-05T22:30:00Z"
commit: null
sources:
  - id: mssql-pyproject
    resource: src/rs/vertebra-mssql/pyproject.toml
    title: "Reference companion wheel maturin isolation rules"
  - id: mssql-readme
    resource: src/rs/vertebra-mssql/README.md
    title: "Reference companion package README"
  - id: check-metadata
    resource: tools/scripts/check_package_metadata.py
    title: "Package README and URL metadata checker"
  - id: root-pyproject
    resource: pyproject.toml
    title: "Extras, uv sources, maturin excludes, and bumpversion entries"
tags:
  - sybase
  - packaging
  - maturin
---

# Author vertebra-sybase wheel manifest and PyPI README

## Objective & Scope Boundary

Create the companion wheel manifest and its README in one task so `check_package_metadata.py` never sees a manifest without a README. [^mssql-pyproject] [^mssql-readme] [^check-metadata] [^root-pyproject]

## Bounded Read Manifest

- `src/rs/vertebra-mssql/pyproject.toml:1-60`
- `src/rs/vertebra-mssql/README.md:1-50`
- `pyproject.toml:420-432`

## Contracts & Edge Cases

- `<current>` is `[tool.bumpversion].current_version` in root `pyproject.toml` (`0.11.0` at HEAD). Read it at execution time instead of copying a literal.
- `src/rs/vertebra-sybase/pyproject.toml`:
  - `name = "vertebra-sybase"`, `version = "<current>"`, `requires-python = ">=3.12"`, `license = { text = "MIT" }`, `readme = "README.md"`, `dependencies = ["vertebra-core==<current>"]`, and the classifier list of `vertebra-mssql`.
  - The five `https://` project URLs of `vertebra-mssql` (`Homepage`, `Documentation`, `Source`, `Issues`, `Changelog`).
  - `[tool.maturin]` sets `python-source = "../../py"`, `module-name = "vertebra._sybase"`, and `features = ["extension-module"]`.
  - `include` lists only `{ path = "vertebra/_sybase.pyi", format = ["sdist", "wheel"] }`.
  - `exclude` lists `**/py/vertebra/**/*.py`, `**/py/vertebra/**/*.so`, `**/py/vertebra/py.typed`, then the 15 sibling stubs in alphabetical order (`_bigquery`, `_bundler`, `_databricks`, `_db2`, `_duckdb`, `_mongodb`, `_mssql`, `_mysql`, `_oracle`, `_postgres`, `_redis`, `_spanner`, `_sqlite`, `_storage`, `_valkey`), then `_vertebra` last.
- `src/rs/vertebra-sybase/README.md` follows `vertebra-mssql/README.md`: install command `pip install "vertebra-core[sybase]"`, pure-Rust TDS 5.0 client for Sybase, free-threaded support, Arrow output, MIT license.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Version pin | `pyproject.toml` vs root `current_version` | Equal version and `vertebra-core==<current>` |
| Own stub kept | `exclude` | `_sybase.pyi` absent |
| Sibling stubs | `exclude` `.pyi` entries | 16 entries ending with `_vertebra.pyi` |
| Metadata parity | `check_package_metadata.py` | Exits `0` |

## Verification

```bash
uv run --no-sync python -c "import pathlib, tomllib; v = tomllib.loads(pathlib.Path('pyproject.toml').read_text())['tool']['bumpversion']['current_version']; p = tomllib.loads(pathlib.Path('src/rs/vertebra-sybase/pyproject.toml').read_text()); assert p['project']['version'] == v and p['project']['dependencies'] == [f'vertebra-core=={v}']; ex = [x for x in p['tool']['maturin']['exclude'] if x.endswith('.pyi')]; assert len(ex) == 16 and ex[-1] == '**/py/vertebra/_vertebra.pyi' and '**/py/vertebra/_sybase.pyi' not in ex and ex[:-1] == sorted(ex[:-1])"
uv run --no-sync python tools/scripts/check_package_metadata.py
```

## Acceptance Criteria

- [ ] The manifest pins the root `current_version` for both the package and `vertebra-core`.
- [ ] `include` ships only `vertebra/_sybase.pyi`; `exclude` lists 15 sorted sibling stubs plus `_vertebra.pyi` last.
- [ ] `check_package_metadata.py` passes.

[^mssql-pyproject]: `src/rs/vertebra-mssql/pyproject.toml` — Reference companion wheel maturin isolation rules.
[^mssql-readme]: `src/rs/vertebra-mssql/README.md` — Reference companion package README.
[^check-metadata]: `tools/scripts/check_package_metadata.py` — Package README and URL metadata checker.
[^root-pyproject]: `pyproject.toml` — Extras, uv sources, maturin excludes, and bumpversion entries.
