---
type: Task
id: "ch03-db2:t15"
chapter_id: ch03-db2
title: "Add pure-Rust Db2 wheel and sdist isolation verifier"
description: "Add tools/scripts/verify_db2_wheel.py checking archive isolation and zero IBM CLI C library linkage, paired with unit tests."
worksheet_format: compact
status: draft
state: pending
priority: P2
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t01"
read_set:
  - "tools/scripts/verify_oracle_wheel.py:1-40"
  - "tools/scripts/_wheel_verify.py:68-151"
files:
  - tools/scripts/verify_db2_wheel.py
tests:
  - src/py/tests/unit/db/test_db2_wheel_verifier.py
estimated_loc: 215
plan_revision: 2
plan_commit: 1e737c47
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
updated_at: "2026-12-05T19:45:00Z"
commit: null
sources:
  - id: oracle-verifier
    resource: tools/scripts/verify_oracle_wheel.py
    title: "Reference companion wheel and linkage verifier"
  - id: wheel-verify
    resource: tools/scripts/_wheel_verify.py
    title: "Shared wheel, sdist, and linkage verification helpers"
tags:
  - db2
  - packaging
  - wheels
---

# Add pure-Rust Db2 wheel and sdist isolation verifier

## Objective & Scope Boundary

Create `tools/scripts/verify_db2_wheel.py` modeled on `verify_oracle_wheel.py` [^oracle-verifier] and pair it with synthetic-archive unit tests in `src/py/tests/unit/db/test_db2_wheel_verifier.py`. Reuse shared helpers from `tools/scripts/_wheel_verify.py` without duplicating ZIP, tar, or ELF inspection logic [^wheel-verify]. Follow Python style rules (PEP 585/604 types, Google docstrings, zero inline `#` comments).

## Bounded Read Manifest

- `tools/scripts/verify_oracle_wheel.py:1-40`
- `tools/scripts/_wheel_verify.py:68-151`

## Contracts & Edge Cases

- `FORBIDDEN_NATIVE_LIBS: tuple[str, ...] = ("libdb2", "libdb2o", "libdb2clixml4c", "libibm_db")`.
- Exported functions (`__all__`):
  - `verify_core_wheel_excludes_db2_binary_and_stub(wheel_path: Path) -> None`: requires `vertebra/db/adapters/db2/driver.py`, forbids `vertebra/_db2.pyi` and any `vertebra/_db2.*` binary.
  - `verify_db2_wheel_contents_and_pure_rust_linkage(wheel_path: Path) -> None`: requires `vertebra/_db2.pyi` and exactly one `vertebra/_db2.*` native binary, rejects any `.py`, `py.typed`, or sibling `.pyi` entry, and scans against `FORBIDDEN_NATIVE_LIBS`.
  - `verify_db2_sdist_contents(sdist_path: Path) -> None`: requires `Cargo.toml`, `pyproject.toml`, `build.rs`, `README.md`, `src/lib.rs`, and `vertebra/_db2.pyi`.
  - `verify_isolated_venv_install_and_fail_loud_contract(core_wheel: Path, db2_wheel: Path) -> None`: delegates to `verify_isolated_wheel_pair`, asserting `MissingDependencyError` naming `vertebra-core[db2]` when only core is installed, and clean `vertebra._db2` import with `GIL_USED is False` once both wheels install.
  - `main(argv: list[str] | None = None) -> int`: accepts optional `--core-wheel`, `--db2-wheel`, `--db2-sdist`, `--skip-venv`; builds missing distributions into a temporary directory via `build_dist`.
- Never swallow `RuntimeError` from `_wheel_verify.py`; fail loud with offending member names or library stems.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Clean core wheel | Synthetic ZIP with `driver.py` and `_vertebra.so` | Passes without error. |
| Leaked stub in core wheel | Synthetic ZIP containing `vertebra/_db2.pyi` | Raises `RuntimeError` listing leaked entry. |
| Clean `_db2` wheel | Synthetic ZIP with `_db2.pyi` and clean dummy `_db2.so` | Passes pure-Rust check. |
| Forbidden IBM CLI reference | Dummy `_db2.so` containing bytes `b"libdb2.so"` | Raises `RuntimeError` naming `libdb2`. |
| Unexpected sibling stub | `_db2` ZIP containing `vertebra/_mssql.pyi` | Raises `RuntimeError` naming `_mssql.pyi`. |
| Complete vs. incomplete sdist | Synthetic `.tar.gz` with/without `build.rs` | Complete passes; missing file raises `RuntimeError`. |

## Verification

Run Ruff and targeted pytest on the verifier unit suite:

```bash
uv run --no-sync ruff check tools/scripts/verify_db2_wheel.py src/py/tests/unit/db/test_db2_wheel_verifier.py
uv run --no-sync pytest src/py/tests/unit/db/test_db2_wheel_verifier.py -q --tb=short
```

## Acceptance Criteria

- `tools/scripts/verify_db2_wheel.py` rejects `libdb2`, `libdb2o`, `libdb2clixml4c`, and `libibm_db` references in both linker metadata and raw binary bytes.
- Synthetic wheel and sdist unit tests pass cleanly without running `maturin build`.
- CLI flags match `verify_oracle_wheel.py` conventions for reuse by `build_ci_wheels.py` (`t22`).

[^oracle-verifier]: `tools/scripts/verify_oracle_wheel.py` — Reference verifier CLI and assertions.
[^wheel-verify]: `tools/scripts/_wheel_verify.py` — Shared archive and native linkage helpers.
