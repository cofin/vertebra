---
type: Task
id: "perf-headroom:ch09:t17"
chapter_id: ch09-rust-removals
title: Remove the database codec wrappers
description: Delete _vertebra.strip_pg_jsonb_header and decode_alloydb_metadata_response with their registrations and stub entries, and keep the vertebra-db functions they wrap.
status: stable
state: pending
priority: P3
verification_strategy: static_check
worksheet_format: compact
depends_on: ["perf-headroom:ch09:t16"]
read_set:
  - src/rs/vertebra-py/src/db/codecs.rs
  - src/rs/vertebra-py/src/db/mod.rs
  - src/py/vertebra/_vertebra.pyi
files:
  - src/rs/vertebra-py/src/db/codecs.rs
  - src/rs/vertebra-py/src/db/mod.rs
  - src/py/vertebra/_vertebra.pyi
tests: []
estimated_loc: 40
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: py-codecs
    resource: repo:src/rs/vertebra-py/src/db/codecs.rs
    title: "Python wrappers over vertebra-db codecs"
  - id: py-db-mod
    resource: repo:src/rs/vertebra-py/src/db/mod.rs::register_db_bindings
    title: "Database binding registration"
  - id: py-stub
    resource: repo:src/py/vertebra/_vertebra.pyi
    title: "_vertebra type stub"
tags: [cleanup, pyo3, stubs]
---

# ch09:t17 — Remove the Database Codec Wrappers

## Objective & Scope Boundary

`_vertebra.strip_pg_jsonb_header` and `_vertebra.decode_alloydb_metadata_response` have no Python, tool, or document reference (R9.4).[^py-stub] They wrap `vertebra-db` functions that `vertebra-postgres` and the AlloyDB dialer call directly in Rust.[^py-codecs] Only the Python-facing wrappers go; `vertebra_db::postgres::strip_pg_jsonb_header` and `vertebra_db::dialer::decode_alloydb_metadata_response` stay.

This task follows ch09:t16, which also edits `_vertebra.pyi`. `_vertebra.pyi` has no `from __future__ import annotations` line.

## Bounded Read Manifest

- `db/codecs.rs`: the `use vertebra_db::...` block and the two wrapper functions.
- `db/mod.rs`: the `pub use codecs::{...}` list and `register_db_bindings`.[^py-db-mod]
- `_vertebra.pyi`: the two `__all__` entries and stubs.

## Contracts & Edge Cases

Removal search before the edit:

```bash
grep -rnw --exclude-dir=target -e strip_pg_jsonb_header -e decode_alloydb_metadata_response \
  src/rs src/py tools docs .agents/bundles/knowledge .agents/bundles/product
```

Expected hits, from the plan commit:

- `vertebra-py/src/db/codecs.rs`: two `rs_`-aliased imports and the two wrappers.
- `vertebra-py/src/db/mod.rs`: two `pub use` names and two `add_function` lines.
- `_vertebra.pyi`: two `__all__` entries and two stubs.
- `vertebra-db/src/lib.rs` re-exports, `vertebra-db/src/postgres/mod.rs` and `vertebra-db/src/dialer.rs` definitions and tests, and `vertebra-postgres/src/codecs/json.rs`, all kept.

Any other hit in `src/py`, or the name as a quoted string in `src/rs`, stops the task.

| File | Change |
| --- | --- |
| `db/codecs.rs` | Delete both wrappers and the `rs_`-aliased imports they used. |
| `db/mod.rs` | Drop both names from `pub use codecs::{...}` and their `add_function` lines. |
| `_vertebra.pyi` | Delete two `__all__` entries and two stubs. |

## Test Matrix

| Test | Assertion |
| --- | --- |
| `vertebra-db` and `vertebra-postgres` codec tests | Unchanged; they call the kept Rust functions. |
| Stubtest on `vertebra._vertebra` | Stub and module agree. |

## Verification

```bash
source .tmp/bench-env.sh
(cd src/rs && cargo clippy -q -p vertebra-py --all-targets -- -D warnings)
uv run --no-sync maturin develop --uv -r
uv run --no-sync python -m mypy.stubtest vertebra._vertebra
uv run --no-sync ruff check src/py/vertebra/_vertebra.pyi
sha256sum -c .tmp/bench/shared-venv-pth.sha256
```

## Acceptance Criteria

- Every Verification command passes.
- The removal search after the edit finds only the kept `vertebra-db` and `vertebra-postgres` hits.

[^py-codecs]: repo:src/rs/vertebra-py/src/db/codecs.rs
[^py-db-mod]: repo:src/rs/vertebra-py/src/db/mod.rs::register_db_bindings
[^py-stub]: repo:src/py/vertebra/_vertebra.pyi
