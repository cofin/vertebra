---
type: Task
id: "ch09-rust-drivers:t26"
chapter_id: ch09-rust-drivers
title: "Split Oracle client.rs into client/"
description: "Move Oracle client.rs into a client/ directory with extract, sql_facts, worker, and py modules as a pure move."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch09-rust-drivers:t21"
read_set:
  - "src/rs/vertebra-oracle/src/client.rs"
files:
  - "src/rs/vertebra-oracle/src/client.rs"
  - "src/rs/vertebra-oracle/src/client/mod.rs"
  - "src/rs/vertebra-oracle/src/client/extract.rs"
  - "src/rs/vertebra-oracle/src/client/sql_facts.rs"
  - "src/rs/vertebra-oracle/src/client/worker.rs"
  - "src/rs/vertebra-oracle/src/client/py.rs"
tests:
  - "src/py/tests/unit/db/test_oracle_adapter.py"
estimated_loc: 4200
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T02:42:00Z"
commit: 8ce9fee2
last_verified_commit: 19dc7258
verification_evidence: "client/ 5 submodules + 69 oracle lib tests"
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Parent cleanup specification and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md
    title: "Scout audit: Rust Driver Crates"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md
    title: "Chapter contracts, keep list, and invariants"
tags:
  - oracle
  - file-split
---

# Split Oracle client.rs into client/

## Objective & Scope Boundary

Oracle `client.rs` holds about 4,300 lines (scout section 3) [^scout]. Split it.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-oracle/src/client.rs`

## Contracts & Edge Cases

- Pure move: no logic, signature, or doc-comment change. Visibility widens only to `pub(super)` or `pub(crate)`.
- The old module path keeps its public items through `pub use` in the new `mod.rs` so crate-external paths compile unchanged.
- Inline `#[cfg(test)]` modules move with the code they test.
- Commit with `git mv` for the largest piece so history follows it.
- `extract.rs`: Python input extraction. `sql_facts.rs`: SQL inspection helpers. `worker.rs`: `WorkerSession` and `OracleWorkerHandle`. `py.rs`: pyclasses and `impl_oracle_client_pymethods!`.
- `ORACLE_COMPLETION_DRAINER_ATTR` stays reachable at `crate::client::ORACLE_COMPLETION_DRAINER_ATTR`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Oracle unit tests | `--lib` | Pass. |
| Stub | `stubtest vertebra._oracle` | Pass after `make dev-ext EXT=oracle`. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-oracle --lib --quiet
PYTHONPATH="src/py:." uv run --no-sync python -m mypy.stubtest vertebra._oracle
```

Before any Python test or stubtest, rebuild each touched extension with `make dev-ext EXT=<name>`.

## Acceptance Criteria

- `client.rs` is gone.
- The diff is moves only.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
