---
type: Task
id: "ch08-rust-runtime:t16"
chapter_id: ch08-rust-runtime
title: "Split vertebra-py db.rs into a module directory"
description: "Pure move of vertebra-py db.rs (4,050 lines) into db/mod.rs, dialers.rs, arrow_ipc.rs, arrow_py.rs, cursor.rs, and codecs.rs with unchanged pyclass names and registrations."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - src/rs/vertebra-py/src/db.rs
  - src/rs/vertebra-py/src/lib.rs
  - .agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md
files:
  - src/rs/vertebra-py/src/db.rs
  - src/rs/vertebra-py/src/db/mod.rs
  - src/rs/vertebra-py/src/db/dialers.rs
  - src/rs/vertebra-py/src/db/arrow_ipc.rs
  - src/rs/vertebra-py/src/db/arrow_py.rs
  - src/rs/vertebra-py/src/db/cursor.rs
  - src/rs/vertebra-py/src/db/codecs.rs
tests:
  - src/py/tests/unit/db/test_db_drivers_channels_and_dialers.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
estimated_loc: 4100
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
last_verified_at: "2026-12-06T09:25:00Z"
last_verified_commit: 5c0007fa
verification_evidence: "vertebra-py/src/db.rs split into 6 submodules <1000 prod LOC, clippy -D warnings + _vertebra stubtest pass"
updated_at: "2026-12-06T09:25:00Z"
commit: 5c0007fa
sources:
  - id: scout-rust-runtime
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md
    title: "Scout audit: Rust Runtime Crates (file organization)"
  - id: ffi-gil
    resource: .agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md
    title: "PyO3 FFI and GIL discipline"
tags:
  - rust
  - file-split
  - pyo3
  - arrow
---

# Split vertebra-py db.rs into a module directory

## Objective & Scope Boundary

Move `vertebra-py/src/db.rs` into a `db/` directory along the scout seams [^scout-rust-runtime]. Pure move. Error-type changes in this file are out of scope (root non-goal).

## Bounded Read Manifest

- Sections: dialer bindings; Arrow IPC SHM reading; Arrow-to-Python conversion; `ArrowCursor`; codec helpers; in-file `mod tests`.
- `lib.rs` registrations that call into `db::`.
- GIL detachment rules for the Arrow cursor path in [FFI and GIL Discipline](../../../../../knowledge/patterns/rust/ffi-and-gil-discipline.md)[^ffi-gil].

## Contracts & Edge Cases

- `db/mod.rs` declares the submodules and re-exports every item `lib.rs` or other vertebra-py modules use, so `crate::db::<Name>` paths stay valid.
- `#[pyclass(name = ..)]`, `#[pyfunction]` names, and `module = ..` strings stay byte-identical; `_vertebra.pyi` does not change.
- `py.detach` scopes and `SAFETY` comments move unchanged.
- Run `make dev-ext EXT=core` and the `_vertebra` stubtest before Python tests.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Build | `cargo check -p vertebra-py --all-targets` | Exit `0`. |
| Stub | `mypy.stubtest vertebra._vertebra` | Pass. |
| Dialers and cursors | `pytest test_db_drivers_channels_and_dialers.py test_db_unified_driver_contracts.py` | Pass. |

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-py --all-targets --quiet
make dev-ext EXT=core && uv run --no-sync python -m mypy.stubtest vertebra._vertebra
uv run --no-sync pytest src/py/tests/unit/db/test_db_drivers_channels_and_dialers.py src/py/tests/unit/db/test_db_unified_driver_contracts.py -q --tb=short
```

## Acceptance Criteria

- `db.rs` no longer exists; each new file is under 1,000 production lines.
- `_vertebra.pyi` is unchanged and stubtest passes.

[^scout-rust-runtime]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md` — Scout audit: Rust Runtime Crates (file organization).
[^ffi-gil]: `.agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md` — PyO3 FFI and GIL discipline.
