---
type: Task
id: "ch03-db2:t22"
chapter_id: ch03-db2
title: "Add pure-Rust Db2 wheel and sdist isolation verifier"
description: "Add tools/scripts/verify_db2_wheel.py checking archive isolation and zero IBM CLI library linkage, paired with synthetic archive tests."
worksheet_format: compact
status: stable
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
estimated_loc: 210
plan_revision: 3
plan_commit: ca4b96e4
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-05T23:30:00Z"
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

Create `tools/scripts/verify_db2_wheel.py` modeled on `verify_oracle_wheel.py` [^oracle-verifier], with synthetic-archive tests in `src/py/tests/unit/db/test_db2_wheel_verifier.py`. Reuse `_wheel_verify.py` helpers [^wheel-verify].

## Bounded Read Manifest

- `tools/scripts/verify_oracle_wheel.py:1-40`
- `tools/scripts/_wheel_verify.py:68-151`

## Contracts & Edge Cases

- `FORBIDDEN_NATIVE_LIBS = ("libdb2", "libdb2o", "libdb2clixml4c", "libibm_db")`.
- `verify_core_wheel_excludes_db2_binary_and_stub(wheel_path)`: requires `vertebra/db/adapters/db2/driver.py`; forbids `vertebra/_db2.pyi` and `vertebra/_db2.*` binaries.
- `verify_db2_wheel_contents_and_pure_rust_linkage(wheel_path)`: requires `vertebra/_db2.pyi` and one `vertebra/_db2.*` binary; rejects `.py`, `py.typed`, and sibling `.pyi`; scans for forbidden libraries.
- `verify_db2_sdist_contents(sdist_path)`: requires `Cargo.toml`, `pyproject.toml`, `build.rs`, `README.md`, `src/lib.rs`, `vertebra/_db2.pyi`.
- `verify_isolated_venv_install_and_fail_loud_contract(core_wheel, db2_wheel)` delegates to `verify_isolated_wheel_pair`.
- `main(argv=None) -> int` accepts `--core-wheel`, `--db2-wheel`, `--db2-sdist`, `--skip-venv`.
- Never swallow `RuntimeError` from `_wheel_verify.py`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Clean core wheel | ZIP with `driver.py` | Passes. |
| Leaked stub | Core ZIP with `vertebra/_db2.pyi` | `RuntimeError` naming it. |
| Forbidden library | `_db2.so` containing `libdb2.so` | `RuntimeError` naming `libdb2`. |
| Sibling stub | `_db2` ZIP with `_mssql.pyi` | `RuntimeError` naming it. |
| Incomplete sdist | Missing `build.rs` | `RuntimeError`. |

## Verification

```bash
uv run --no-sync ruff check tools/scripts/verify_db2_wheel.py src/py/tests/unit/db/test_db2_wheel_verifier.py
uv run --no-sync pytest src/py/tests/unit/db/test_db2_wheel_verifier.py -q --tb=short
```

## Acceptance Criteria

- The verifier rejects all four IBM library stems in linker metadata and raw bytes.
- Synthetic tests pass without `maturin build`.

[^oracle-verifier]: `tools/scripts/verify_oracle_wheel.py` — Reference companion wheel and linkage verifier.
[^wheel-verify]: `tools/scripts/_wheel_verify.py` — Shared wheel, sdist, and linkage verification helpers.
