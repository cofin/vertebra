---
type: Task
id: "ch12:t03"
chapter_id: ch12-packaging-and-docs
title: "Enforce data extension split and core+driver smoke in wheel verifiers (#552)"
description: "Update _wheel_verify.py, verify_wheels.py, and test_optional_driver_wheels.py to validate core-shipped data extensions, separate entry points, zero shared wheel files, and isolated core+driver imports."
worksheet_format: full
status: draft
state: pending
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch12:t02"
read_set:
  - "tools/scripts/_wheel_verify.py:32-194"
  - "tools/scripts/_wheel_verify.py:333-362"
  - "tools/scripts/verify_wheels.py:563-719"
  - "src/py/tests/unit/db/test_optional_driver_wheels.py:606-744"
files:
  - tools/scripts/_wheel_verify.py
  - tools/scripts/verify_wheels.py
tests:
  - src/py/tests/unit/db/test_optional_driver_wheels.py
estimated_loc: 170
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: wheel-verify
    resource: "repo:tools/scripts/_wheel_verify.py::verify_slim_core_wheel"
    title: "Isolated core and server wheel archive verifier"
  - id: verify-wheels
    resource: "repo:tools/scripts/verify_wheels.py::verify_slim_core_package"
    title: "Wheel verification CLI and isolated virtualenv contract runner"
  - id: opt-wheel-tests
    resource: "repo:src/py/tests/unit/db/test_optional_driver_wheels.py::verify_slim_core_wheel"
    title: "Unit tests for slim core, server, and optional driver wheels"
tags:
  - packaging
  - wheel-verify
  - testing
  - issue-552
---

## Objective & Scope Boundary

Update the wheel verification harness (`tools/scripts/_wheel_verify.py` and `tools/scripts/verify_wheels.py`) and its unit tests (`src/py/tests/unit/db/test_optional_driver_wheels.py`) so `make core-wheel-check`, `make server-wheel-check`, and `make <engine>-wheel-check` enforce the `#552` core/server data extension split, entry-point alignment, zero shared archive files, and core-plus-driver isolated virtualenv behavior.

Scope boundaries:
- Do not modify `pyproject.toml`, `src/rs/vertebra-http/pyproject.toml`, or `test_import_boundaries.py` (owned by `ch12:t02` and `ch12:t04`).
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `tools/scripts/_wheel_verify.py:32-194`, `333-362` — `_SLIM_CORE_FORBIDDEN_PREFIXES`, `_SERVER_REQUIRED_PREFIXES`, `verify_slim_core_wheel`, `verify_server_wheel`, `verify_isolated_wheel_pair`[^wheel-verify]
- `tools/scripts/verify_wheels.py:563-719` — `verify_isolated_venv_contract`, `verify_slim_core_package`, `verify_server_package`[^verify-wheels]
- `src/py/tests/unit/db/test_optional_driver_wheels.py:606-744` — `test_verify_slim_core_wheel_accepts_lean_core_and_rejects_leaks`, `_base_server_wheel_entries`, `test_verify_server_wheel_accepts_disjoint_server_and_rejects_defects`[^opt-wheel-tests]

## Symbol & Signature Contracts

1. **`tools/scripts/_wheel_verify.py`**:
   - Replace `"vertebra/extensions/"` in `_SLIM_CORE_FORBIDDEN_PREFIXES` with the 8 server-only extension prefixes (`vertebra/extensions/{apex,django,fastapi,flask,grpc,litestar,starlette,web}/`) and add `_SLIM_CORE_FORBIDDEN_EXACT_PATHS` containing `vertebra/__main__.py` plus the 7 server-only files (`vertebra/extensions/alchemy/{native,providers,exceptions}.py`, `vertebra/extensions/sqlspec/{native,store}.py`, `vertebra/extensions/sqlalchemy/store.py`, `vertebra/extensions/broker/plugin.py`).
   - Add `_CORE_REQUIRED_EXTENSION_FILES` (`vertebra/extensions/__init__.py`, `vertebra/extensions/storage_common.py`, `vertebra/extensions/sqlalchemy/__init__.py`, `vertebra/extensions/sqlalchemy/dialects/postgresql.py`, `vertebra/extensions/sqlspec/__init__.py`, `vertebra/extensions/alchemy/__init__.py`, `vertebra/extensions/broker/__init__.py`) and enforce their presence in `verify_slim_core_wheel` (alongside checking `.dist-info/entry_points.txt`, if present, has `sqlalchemy.dialects` and `console_scripts` only and forbids `vertebra.agent.host_adapters`, `vertebra.cli.*`, `vertebra.server.lifespan_hooks`).
   - Replace `"vertebra/extensions/"` in `_SERVER_REQUIRED_PREFIXES` with the 8 server-only extension prefixes and add `_SERVER_REQUIRED_EXACT_PATHS` for the 7 server-only files, verifying them in `verify_server_wheel`, ensuring zero shared entries (`core_vtb & server_vtb`), and checking `.dist-info/entry_points.txt` unconditionally has the 4 server entry-point groups (`vertebra.agent.host_adapters`, `vertebra.cli.litestar`, `vertebra.cli.plugins`, `vertebra.server.lifespan_hooks`) without `sqlalchemy.dialects`.
2. **`tools/scripts/verify_wheels.py`**:
   - In `verify_isolated_venv_contract` for database companion wheels (or in a helper called during `postgres-wheel-check` / `verify_slim_core_package`), run an isolated venv check when `sqlalchemy` / `sqlspec` are available in host site-packages verifying that with only `vertebra-core` + `vertebra-postgres` installed:
     - `sqlalchemy.dialects.registry.load("postgresql.vertebra")` resolves `SyncPostgreSQLDialect` (and `postgresql+vertebra://` engine URL parses/resolves via SQLAlchemy),
     - `from vertebra.extensions.sqlspec.adapters.postgres import PostgresSyncConfig, PostgresAsyncConfig` imports cleanly,
     - `import vertebra.extensions.broker` imports cleanly without `vertebra.framework` or `BrokerPlugin`, and
     - importing `vertebra.framework`, `vertebra.server`, `vertebra.cli`, `vertebra.supervisor`, `vertebra.agent`, `vertebra.build`, or `vertebra.testing` raises `ModuleNotFoundError`.

## Edge Cases & Error Semantics

- **Unit test minimal wheel archives**: Synthetic wheel fixtures in `test_optional_driver_wheels.py` must match the updated contracts: update `test_verify_slim_core_wheel_*` to include the required core extension entries and test leaking e.g. `vertebra/extensions/broker/plugin.py` or `vertebra/extensions/litestar/__init__.py` into `vertebra-core`, and update `_base_server_wheel_entries` to include a valid `vertebra_server-0.12.0.dist-info/entry_points.txt` alongside the server-only extension subpackages and 7 server-only files so `verify_server_wheel`'s unconditional entry-point check passes on the baseline fixture.
- **Optional third-party seeding in `_wheel_verify.py`**: `_seed_third_party_runtime_deps` symlinks installed third-party packages (`sqlalchemy`, `sqlspec`, `anyio`, `msgspec`) into the isolated venv while omitting `vertebra*`. Guard optional `sqlalchemy`/`sqlspec` probes on importability only if absent in minimal non-test environments, or assert directly when present.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/db/test_optional_driver_wheels.py`**:
  - Update `test_verify_slim_core_wheel_accepts_lean_core_and_rejects_leaks` with core-required extension entries and new parametrized leak cases (`vertebra/extensions/litestar/__init__.py`, `vertebra/extensions/broker/plugin.py`, `vertebra/extensions/sqlspec/native.py`, `vertebra/extensions/sqlalchemy/store.py`, `vertebra/extensions/alchemy/native.py`) plus forbidden core `entry_points.txt` group check.
  - Update `_base_server_wheel_entries` to include the 8 server-only extension subpackages, the 7 server-only files, and a valid `vertebra_server-0.12.0.dist-info/entry_points.txt` declaring `vertebra.agent.host_adapters`, `vertebra.cli.litestar`, `vertebra.cli.plugins`, and `vertebra.server.lifespan_hooks` (with no `sqlalchemy.dialects`).
  - Extend `test_verify_server_wheel_accepts_disjoint_server_and_rejects_defects` to assert rejection when any server-only file is missing, when core-owned `vertebra/extensions/__init__.py` or `vertebra/extensions/broker/__init__.py` is shared with `core_whl`, when `sqlalchemy.dialects` leaks into `vertebra_server-0.12.0.dist-info/entry_points.txt`, or when `entry_points.txt` is missing or omits required server entry-point groups.

## Verification

- `uv run --no-sync ruff check tools/scripts/_wheel_verify.py tools/scripts/verify_wheels.py src/py/tests/unit/db/test_optional_driver_wheels.py`
- `uv run --no-sync mypy tools/scripts/_wheel_verify.py tools/scripts/verify_wheels.py src/py/tests/unit/db/test_optional_driver_wheels.py`
- `uv run --no-sync pytest src/py/tests/unit/db/test_optional_driver_wheels.py -q --tb=short`
- `make core-wheel-check && make server-wheel-check && make postgres-wheel-check`

## Acceptance Criteria

- `verify_slim_core_wheel` and `verify_server_wheel` enforce exact file and entry-point boundaries between `vertebra-core` and `vertebra-server` with zero shared files.
- `make core-wheel-check`, `make server-wheel-check`, and `make postgres-wheel-check` exit `0` and prove `postgresql+vertebra://`, SQLSpec adapter configs, and `vertebra.extensions.broker` work with only `vertebra-core` + driver wheel installed.
- Ruff, Mypy, and `test_optional_driver_wheels.py` pass.

## Notes & Discoveries

- Note that `bundler` in `COMPANION_SPECS` sets `python_owner="server"` because `vertebra/build/` stays in `vertebra-server`; keep that contract intact.
