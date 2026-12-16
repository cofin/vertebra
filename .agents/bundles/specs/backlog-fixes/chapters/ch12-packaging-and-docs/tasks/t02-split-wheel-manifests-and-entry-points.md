---
type: Task
id: "ch12:t02"
chapter_id: ch12-packaging-and-docs
title: "Split data extensions and entry points between core and server wheels (#552)"
description: "Ship framework-free data extensions and sqlalchemy.dialects entry points in pyproject.toml (vertebra-core) while keeping server-only extensions and CLI/agent/server entry points in vertebra-server."
worksheet_format: full
status: draft
state: pending
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch12:t01"
read_set:
  - "pyproject.toml:40-96"
  - "pyproject.toml:344-388"
  - "src/rs/vertebra-http/pyproject.toml:43-133"
  - "src/py/tests/unit/build/packaging/test_extension_wheels.py:1-124"
files:
  - pyproject.toml
  - src/rs/vertebra-http/pyproject.toml
tests:
  - src/py/tests/unit/build/packaging/test_extension_wheels.py
estimated_loc: 140
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: core-pyproject
    resource: "repo:pyproject.toml"
    title: "vertebra-core package metadata, entry points, and Maturin wheel exclusions"
  - id: server-pyproject
    resource: "repo:src/rs/vertebra-http/pyproject.toml"
    title: "vertebra-server package metadata, entry points, and Maturin wheel includes/excludes"
  - id: ext-wheel-tests
    resource: "repo:src/py/tests/unit/build/packaging/test_extension_wheels.py"
    title: "Packaging manifest and entry-point unit tests"
tags:
  - packaging
  - pyproject
  - entry-points
  - maturin
  - issue-552
---

## Objective & Scope Boundary

Resolve the packaging manifest and entry-point split for issue `#552` across `pyproject.toml` (`vertebra-core`) and `src/rs/vertebra-http/pyproject.toml` (`vertebra-server`).

Scope boundaries:
- Do not change `[project.dependencies]` on `vertebra-core` (must remain only `anyio>=4.0` and `msgspec>=0.23.0`).
- Do not change `_wheel_verify.py`, `verify_wheels.py`, or `test_import_boundaries.py` (owned by `ch12:t03` and `ch12:t04`).
- Keep `[project.optional-dependencies]` and `[tool.uv.sources]` intact so `make install` / `uv sync` continues installing `vertebra-server` editable alongside `vertebra-core`.

## Bounded Read Manifest

- `pyproject.toml:40-96`, `344-388` — `[project.scripts]`, `[project.entry-points]`, and `[tool.maturin]`[^core-pyproject]
- `src/rs/vertebra-http/pyproject.toml:43-133` — `[project.entry-points]` and `[tool.maturin]`[^server-pyproject]
- `src/py/tests/unit/build/packaging/test_extension_wheels.py:1-124` — dialect entry-point and manifest isolation tests[^ext-wheel-tests]

## Symbol & Signature Contracts

1. **`pyproject.toml` (`vertebra-core`)**:
   - Retain `[project.scripts] vtb = "vertebra:main_cli"` and `[project.entry-points."sqlalchemy.dialects"]`.
   - Remove `[project.entry-points."vertebra.agent.host_adapters"]`, `[project.entry-points."vertebra.cli.litestar"]`, `[project.entry-points."vertebra.cli.plugins"]`, and `[project.entry-points."vertebra.server.lifespan_hooks"]` (those targets ship only in `vertebra-server`).
   - In `[tool.maturin].exclude`, replace `{ path = "src/py/vertebra/extensions/**/*", format = "wheel" }` with explicit exclusions for server-only subpackages and modules:
     - `src/py/vertebra/extensions/apex/**/*`
     - `src/py/vertebra/extensions/django/**/*`
     - `src/py/vertebra/extensions/fastapi/**/*`
     - `src/py/vertebra/extensions/flask/**/*`
     - `src/py/vertebra/extensions/grpc/**/*`
     - `src/py/vertebra/extensions/litestar/**/*`
     - `src/py/vertebra/extensions/starlette/**/*`
     - `src/py/vertebra/extensions/web/**/*`
     - `src/py/vertebra/extensions/alchemy/native.py`
     - `src/py/vertebra/extensions/alchemy/providers.py`
     - `src/py/vertebra/extensions/alchemy/exceptions.py`
     - `src/py/vertebra/extensions/sqlspec/native.py`
     - `src/py/vertebra/extensions/sqlspec/store.py`
     - `src/py/vertebra/extensions/sqlalchemy/store.py`
     - `src/py/vertebra/extensions/broker/plugin.py`
     (all with `format = "wheel"`).
2. **`src/rs/vertebra-http/pyproject.toml` (`vertebra-server`)**:
   - Remove `[project.entry-points."sqlalchemy.dialects"]`.
   - Keep `[project.entry-points."vertebra.agent.host_adapters"]`, `[project.entry-points."vertebra.cli.litestar"]`, `[project.entry-points."vertebra.cli.plugins"]`, and `[project.entry-points."vertebra.server.lifespan_hooks"]`.
   - In `[tool.maturin].include`, replace `{ path = "vertebra/extensions/**/*", format = ["sdist", "wheel"] }` with the 8 server-only subpackages (`apex`, `django`, `fastapi`, `flask`, `grpc`, `litestar`, `starlette`, `web`) and 7 server-only files (`alchemy/{native,providers,exceptions}.py`, `sqlspec/{native,store}.py`, `sqlalchemy/store.py`, `broker/plugin.py`).
   - In `[tool.maturin].exclude`, add explicit exclusions (`**/py/vertebra/extensions/__init__.py`, `**/py/vertebra/extensions/storage_common.py`, and core modules under `extensions/{sqlalchemy,sqlspec,alchemy,broker}/` — excluding every non-server file under those 4 packages so Maturin's `python-packages = ["vertebra"]` never duplicates core files into `vertebra-server`).

## Edge Cases & Error Semantics

- **Zero overlapping archive files**: Because `maturin` `python-packages = ["vertebra"]` discovers all `.py` files under `src/py/vertebra/`, every file shipped by `vertebra-core` under `extensions/` must be listed in `src/rs/vertebra-http/pyproject.toml`'s `exclude` (verified locally with `uv build . --wheel` + `uv build src/rs/vertebra-http --wheel`).
- **Editable dev install continuity**: Because `pyproject.toml` maps `vertebra-server = { path = "src/rs/vertebra-http", editable = true }` and `[cli]`/`[server]` depend on `vertebra-server==0.12.0`, `make install` / `uv sync --all-extras --dev` installs both packages' entry points.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/build/packaging/test_extension_wheels.py`**:
  - Keep `test_pyproject_sqlalchemy_dialect_entry_points_set_is_complete` and `test_pyproject_sqlalchemy_dialect_entry_points_resolve`.
  - Update `test_build_rs_and_maturin_wheel_include_for_relocatable_server` to replace the stale `{"path": "src/py/vertebra/bin/*", "format": "wheel"}` check against `pyproject.toml` `tool.maturin.include` (line 124) with assertions matching the split wheel layout: `{"path": "src/py/vertebra/bin/**/*", "format": "wheel"}` is present in `pyproject.toml` `tool.maturin.exclude`, and `src/rs/vertebra-http/pyproject.toml` sets `tool.maturin.bindings = "bin"`.
  - Add tests asserting:
    - `pyproject.toml` declares `sqlalchemy.dialects` and `vtb` script only (none of the 4 server-only entry-point groups).
    - `src/rs/vertebra-http/pyproject.toml` declares the 4 server-only entry-point groups (`vertebra.agent.host_adapters`, `vertebra.cli.litestar`, `vertebra.cli.plugins`, `vertebra.server.lifespan_hooks`) and zero `sqlalchemy.dialects`.
    - Both manifests' `tool.maturin` extension rules partition every `.py` file under `src/py/vertebra/extensions/` into separate file sets with exact coverage.

## Verification

- `uv run --no-sync pytest src/py/tests/unit/build/packaging/test_extension_wheels.py -q --tb=short`
- `uv run --no-sync python tools/scripts/check_package_metadata.py`
- `uv run --no-sync python tools/scripts/check_extras.py`
- `uv run --no-sync ruff check src/py/tests/unit/build/packaging/test_extension_wheels.py`

## Acceptance Criteria

- `pyproject.toml` and `src/rs/vertebra-http/pyproject.toml` declare separate `[project.entry-points]` sets matching the modules each wheel ships.
- Core and server `maturin` wheel rules partition every Python file under `src/py/vertebra/extensions/` with zero shared files.
- All tests in `test_extension_wheels.py` (including updated `test_build_rs_and_maturin_wheel_include_for_relocatable_server`), `check_package_metadata.py`, and `check_extras.py` pass.

## Notes & Discoveries

- `test_build_rs_and_maturin_wheel_include_for_relocatable_server` (`src/py/tests/unit/build/packaging/test_extension_wheels.py:124`) previously asserted `{"path": "src/py/vertebra/bin/*", "format": "wheel"}` in `pyproject.toml` `tool.maturin.include`, which was removed when the server binary moved to `vertebra-server` (`pyproject.toml:370` excludes `src/py/vertebra/bin/**/*` and `src/rs/vertebra-http/pyproject.toml:96` sets `bindings = "bin"`). Replace that stale assertion so the test suite passes.
