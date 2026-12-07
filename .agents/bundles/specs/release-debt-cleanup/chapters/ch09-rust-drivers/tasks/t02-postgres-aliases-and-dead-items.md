---
type: Task
id: "ch09-rust-drivers:t02"
chapter_id: ch09-rust-drivers
title: "Delete Postgres compatibility aliases and dead items"
description: "Remove ClientSession, FailedTransaction, RowBody, the twin unnamed-statement accessor, had_ambient_for_portal, two dead_code allows, and the dead pub items in vertebra-postgres."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on: []
read_set:
  - "src/rs/vertebra-postgres/src/session.rs::TransactionStatus"
  - "src/rs/vertebra-postgres/src/session.rs::SessionHandle"
  - "src/rs/vertebra-postgres/src/session.rs::SessionAccess"
  - "src/rs/vertebra-postgres/src/session.rs::had_ambient_for_portal"
  - "src/rs/vertebra-postgres/src/extended.rs::RowBody"
  - "src/rs/vertebra-postgres/src/python_values.rs"
  - "src/rs/vertebra-postgres/src/cloud/alloydb.rs"
  - "src/rs/vertebra-postgres/src/auth.rs::Authentication::handle_message"
  - "src/rs/vertebra-postgres/src/cloud/material.rs"
  - "src/rs/vertebra-postgres/src/pipeline.rs::PipelineOperation::with_parameter_oids"
  - "src/rs/vertebra-postgres/src/protocol.rs::into_server_error"
  - "src/rs/vertebra-postgres/src/query.rs::context_from_btree"
  - "src/rs/vertebra-postgres/src/replication/pgoutput.rs::PgOutputDecoder::set_type_identities"
  - "src/rs/vertebra-postgres/src/statements.rs"
  - "src/rs/vertebra-postgres/src/transaction.rs::format_savepoint_ident"
files:
  - "src/rs/vertebra-postgres/src/session.rs"
  - "src/rs/vertebra-postgres/src/extended.rs"
  - "src/rs/vertebra-postgres/src/python_values.rs"
  - "src/rs/vertebra-postgres/src/cloud/alloydb.rs"
  - "src/rs/vertebra-postgres/src/auth.rs"
  - "src/rs/vertebra-postgres/src/cloud/material.rs"
  - "src/rs/vertebra-postgres/src/pipeline.rs"
  - "src/rs/vertebra-postgres/src/protocol.rs"
  - "src/rs/vertebra-postgres/src/query.rs"
  - "src/rs/vertebra-postgres/src/replication/pgoutput.rs"
  - "src/rs/vertebra-postgres/src/statements.rs"
  - "src/rs/vertebra-postgres/src/transaction.rs"
tests:
  - "src/rs/vertebra-postgres/tests/transaction_state.rs"
  - "src/rs/vertebra-postgres/tests/extended_protocol.rs"
estimated_loc: 260
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T02:42:00Z"
commit: db870ac4
last_verified_commit: 19dc7258
verification_evidence: "cargo fmt/check/clippy + transaction_state/extended_protocol tests"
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
  - postgres
  - dead-code
---

# Delete Postgres compatibility aliases and dead items

## Objective & Scope Boundary

Delete Postgres compatibility aliases (finding 6), the two misplaced `#[allow(dead_code)]` (finding 17), and about 20 dead `pub` items (finding 7) [^scout]. Class `equivalent`.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-postgres/src/session.rs::TransactionStatus`
- `src/rs/vertebra-postgres/src/session.rs::SessionHandle`
- `src/rs/vertebra-postgres/src/session.rs::SessionAccess`
- `src/rs/vertebra-postgres/src/session.rs::had_ambient_for_portal`
- `src/rs/vertebra-postgres/src/extended.rs::RowBody`
- `src/rs/vertebra-postgres/src/python_values.rs`
- `src/rs/vertebra-postgres/src/cloud/alloydb.rs`

## Contracts & Edge Cases

- `session.rs`: delete `pub type ClientSession = SessionHandle` and its doc line.
- `session.rs`: delete `TransactionStatus::FailedTransaction`; change `python_values.rs` (`TransactionStatus::FailedTransaction => "E"`) to `TransactionStatus::Failed`.
- `extended.rs`: delete `pub type RowBody = DataRowBody`; rename its users to `DataRowBody`.
- `session.rs`: delete `PostgresConnection::unnamed_statement_valid` (0 callers); keep `is_unnamed_statement_valid`.
- `session.rs`: inline the identity `const fn had_ambient_for_portal` at its one caller and delete it.
- `session.rs`: remove `#[allow(dead_code)]` from `enum SessionAccess`; all six variants are built.
- `cloud/alloydb.rs`: remove `#[allow(dead_code)]` by deleting the unread serde field if the struct does not use `deny_unknown_fields`; otherwise keep the field and rename it with a leading underscore plus `#[serde(rename)]`.
- Dead `pub` sweep: delete these 19 items. Each had only its definition as a hit for `git grep -n -w -F <name> -- src tools docs .agents` at plan time, across every `pub` item in the crate (benches under `vertebra-postgres/benches/` included as callers):
  - `session.rs`: `PostgresConnection::with_command_deadline`, `statement_cache_mut`, `buffered_write_len`, `register_prepared_description`; `SessionHandle::copy_to_as`, `copy_from_as`.
  - `statements.rs`: `PoolerCapabilities::allows_scoped_transactions`, `allows_discard_all_reset`; `StatementCache::resolve_effective_capacity`, `get_by_sql`, `invalidate_and_queue_close`.
  - `auth.rs`: `Authentication::handle_message`. `cloud/material.rs`: `CloudConnectorConfig::with_refresh_lead_ms`, `CloudMaterialCache::get_if_fresh`. `pipeline.rs`: `PipelineOperation::with_parameter_oids`. `protocol.rs`: `into_server_error`. `query.rs`: `context_from_btree`. `replication/pgoutput.rs`: `PgOutputDecoder::set_type_identities`. `transaction.rs`: `format_savepoint_ident`.
- `tls.rs::SSL_REQUEST_CODE` also has one hit and stays as protocol documentation, like the MySQL `CAP_*` constants.
- No dead item in this crate is named in `.agents/bundles/knowledge/**` or `docs/**`.
- `cloud/material.rs` also gets a one-line import change from `ch08-rust-runtime:t07`; the root ordering table covers the overlap.
- Re-run the grep for each item at start; keep any item that gained a caller. Delete nothing beyond this list; a further dead item found during execution goes to `/flow:revise`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Aliases gone | `git grep -n -w -E 'ClientSession|FailedTransaction|RowBody|had_ambient_for_portal' -- src/rs` | No hits. |
| Twin accessor gone | `git grep -n 'fn unnamed_statement_valid' -- src/rs/vertebra-postgres` | No hits; the `unnamed_statement_valid` field and `is_unnamed_statement_valid` stay. |
| All targets compile | `cargo check --all-targets` | Exit `0`, benches included. |
| Transaction state | `--test transaction_state` | Pass unchanged. |

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-postgres --all-targets --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres --test transaction_state --test extended_protocol --quiet
```

Before any Python test or stubtest, rebuild each touched extension with `make dev-ext EXT=<name>`.

## Acceptance Criteria

- The five aliases and both `dead_code` allows are gone.
- Each deleted `pub` item had one repo-wide hit before deletion.
- `make dev-ext EXT=postgres` then `PYTHONPATH="src/py:." uv run --no-sync python -m mypy.stubtest vertebra._postgres` passes.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
