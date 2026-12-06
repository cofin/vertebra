---
type: Task
id: "ch01-databricks:t03"
chapter_id: ch01-databricks
title: "Register workspace member and crate root"
description: "Add vertebra-databricks to src/rs/Cargo.toml, add README.md, and create the minimal compiling src/lib.rs root."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch01-databricks:t02"
read_set:
  - "src/rs/Cargo.toml:1-25"
  - "src/rs/vertebra-db/src/py_broker.rs:8-9"
  - "src/rs/vertebra-bigquery/README.md:1-39"
  - "tools/scripts/check_package_metadata.py:24-56"
files:
  - src/rs/Cargo.toml
  - src/rs/Cargo.lock
  - src/rs/vertebra-databricks/README.md
  - src/rs/vertebra-databricks/src/lib.rs
tests: []
estimated_loc: 70
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: cargo-workspace
    resource: src/rs/Cargo.toml
    title: "Rust workspace member list"
  - id: bigquery-readme
    resource: src/rs/vertebra-bigquery/README.md
    title: "Reference companion package README"
  - id: metadata-check
    resource: tools/scripts/check_package_metadata.py
    title: "PyPI package metadata validator"
tags:
  - databricks
  - packaging
  - rust
---

# Register workspace member and crate root

## Objective & Scope Boundary

Register `"vertebra-databricks"` in `src/rs/Cargo.toml` [^cargo-workspace], add `src/rs/vertebra-databricks/README.md` [^bigquery-readme], and create a minimal compiling `src/rs/vertebra-databricks/src/lib.rs` so subsequent Rust tasks run `cargo test -p vertebra-databricks` directly (`REQ-01`, `REQ-05`, `REQ-06`).

Do not add protocol modules or edit root `pyproject.toml` in this task.

## Bounded Read Manifest

- `src/rs/Cargo.toml:1-25` — Workspace `members` array [^cargo-workspace].
- `src/rs/vertebra-db/src/py_broker.rs:8-9` — `FREE_THREADED` constant.
- `src/rs/vertebra-bigquery/README.md:1-39` — Standard companion wheel README structure [^bigquery-readme].
- `tools/scripts/check_package_metadata.py:24-56` — Required non-empty README and HTTPS URL rules [^metadata-check].

## Contracts & Edge Cases

- `src/rs/Cargo.toml`: insert `"vertebra-databricks"` into `[workspace].members` and refresh `src/rs/Cargo.lock` via `cargo update --manifest-path src/rs/Cargo.toml --workspace`. Keep all existing members and dependency pins unchanged.
- `src/rs/vertebra-databricks/README.md`: document install via `pip install "vertebra-core[databricks]"` and `uv add "vertebra-core[databricks]"`, REST v2.0 + Thrift over HTTP support, shared-memory Arrow output, Python `3.12`–`3.15` (including free-threaded) compatibility, and repository links. Do not advertise SQLSpec configs (out of scope for this spec).
- `src/rs/vertebra-databricks/src/lib.rs`: minimal crate root exporting `pub(crate) const DATABRICKS_COMPLETION_DRAINER_ATTR: &str = "_vertebra_databricks_completion_drainer";`, `pub use vertebra_db::py_broker::FREE_THREADED;`, and a skeleton `#[pymodule(gil_used = false)] pub fn _databricks` adding `__version__`, `FREE_THREADED`, and `GIL_USED = false`.
- The crate compiles cleanly under `[lints] workspace = true` and `cargo test -p vertebra-databricks` passes on its own after this task; later module tasks each add one `pub mod` line.
- `cargo tree --manifest-path src/rs/Cargo.toml -p vertebra-databricks -e normal -i ring` prints no `ring v` line.

## Test Matrix

| Check | Expected Result |
| --- | --- |
| `cargo test -p vertebra-databricks` | Compiles with workspace dependency inheritance; zero tests pass |
| `cargo tree -p vertebra-databricks -e normal -i ring` | No `ring v` line |
| `check_package_metadata.py` | Exits `0` with zero problems for `vertebra-databricks` [^metadata-check] |

## Verification

Verify workspace compilation, zero `ring` dependency edges, and PyPI metadata validation.

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --quiet
! cargo tree --manifest-path src/rs/Cargo.toml -p vertebra-databricks -e normal -i ring 2>/dev/null | grep -q '^ring v'
uv run --no-sync python tools/scripts/check_package_metadata.py
```

## Acceptance Criteria

- `vertebra-databricks` compiles as a workspace member without modifying any dependency version.
- The `cargo tree ... -e normal -i ring` audit prints no `ring v` line.
- `tools/scripts/check_package_metadata.py` exits `0`.

[^cargo-workspace]: `src/rs/Cargo.toml` — Rust workspace member list.
[^bigquery-readme]: `src/rs/vertebra-bigquery/README.md` — Reference companion README.
[^metadata-check]: `tools/scripts/check_package_metadata.py` — PyPI package metadata validator.
