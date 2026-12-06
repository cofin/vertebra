---
type: Task
id: "ch03-db2:t19"
chapter_id: ch03-db2
title: "Wire the _db2 pymodule exports and package README"
description: "Fill the gil_used = false _db2 module body with every class and constant, add broker_engine_capsule, and write the PyPI README."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t18"
read_set:
  - "src/rs/vertebra-oracle/src/lib.rs:384-413"
  - "src/rs/vertebra-oracle/README.md:1-40"
files:
  - src/rs/vertebra-db2/src/lib.rs
  - src/rs/vertebra-db2/README.md
tests: []
estimated_loc: 120
plan_revision: 4
plan_commit: a75234db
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
updated_at: "2026-12-06T03:45:00Z"
commit: null
sources:
  - id: oracle-lib
    resource: src/rs/vertebra-oracle/src/lib.rs
    title: "Reference pymodule gil_used = false exports"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "Parent spec shared requirements and REQ-30 to REQ-34"
tags:
  - db2
  - rust
  - pyo3
---

# Wire the `_db2` pymodule exports and package README

## Objective & Scope Boundary

Fill the `_db2` module body in `src/rs/vertebra-db2/src/lib.rs` and write `src/rs/vertebra-db2/README.md` [^oracle-lib] [^root-spec]. Module tasks already added their `pub mod` lines; this task adds no new modules.

## Bounded Read Manifest

- `src/rs/vertebra-oracle/src/lib.rs:384-413`
- `src/rs/vertebra-oracle/README.md:1-40`

## Contracts & Edge Cases

- `pub use vertebra_db::py_broker::FREE_THREADED;` and `pub const GIL_USED: bool = false;`.
- `#[pyfunction] pub fn broker_engine_capsule(py) -> PyResult<Bound<'_, PyCapsule>>` returns `new_broker_engine_pycapsule(py, Arc::new(Db2BrokerBackend::new_capsule_backend()))`.
- `#[pymodule(gil_used = false)] pub fn _db2` adds `__version__` (`CARGO_PKG_VERSION`), `FREE_THREADED`, `GIL_USED`, `broker_engine_capsule`, `SyncDb2Client`, `AsyncDb2Client`, `SyncDb2Pool`, `AsyncDb2Pool`, `SyncDb2LobReader`, `AsyncDb2LobReader`, `SyncDb2ArrowStream`, `AsyncDb2ArrowStream`, and calls `cursor::register(m)?`.
- `README.md` names `vertebra-db2`, the install command `pip install "vertebra-core[db2]"`, Db2 LUW `11.5` and `12.1`, the pure-Rust DRDA note, the TLS note (aws-lc-rs is the active rustls provider; `ring` is linked for upstream random numbers only), and the MIT license.
- Inline `#[cfg(test)] mod tests` builds the module with `PyModule::new(py, "_db2")` plus `_db2(&m)` and checks the export list.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Export list | `_db2` module | All 14 names present; `GIL_USED is False`. |
| Version | `__version__` | Equals the crate version. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 --lib tests:: --quiet
make dev-ext EXT=db2
uv run --no-sync python -c "from vertebra._db2 import AsyncDb2ArrowStream, AsyncDb2Client, AsyncDb2Cursor, AsyncDb2LobReader, AsyncDb2Pool, GIL_USED, SyncDb2ArrowStream, SyncDb2Client, SyncDb2Cursor, SyncDb2LobReader, SyncDb2Pool, broker_engine_capsule; assert GIL_USED is False; client = SyncDb2Client('db2://db2inst1:secret@127.0.0.1:50000/testdb'); assert 'secret' not in repr(client); assert client.port == 50000; assert broker_engine_capsule() is not None"
```

## Acceptance Criteria

- `vertebra._db2` builds with `gil_used = false` and exports every public class, constant, and `broker_engine_capsule`.
- `README.md` contains the package text `check_package_metadata.py` needs.

[^oracle-lib]: `src/rs/vertebra-oracle/src/lib.rs` — Reference pymodule gil_used = false exports.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — Parent spec shared requirements and REQ-30 to REQ-34.
