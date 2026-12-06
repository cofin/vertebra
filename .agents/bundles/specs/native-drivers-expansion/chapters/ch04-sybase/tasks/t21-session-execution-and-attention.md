---
type: Task
id: "ch04-sybase:t21"
chapter_id: ch04-sybase
title: "Execute batches, dynamic statements, transactions, and ATTENTION cancel"
description: "Create exec.rs implementing SybaseSession language and dynamic execution, streaming rows, transactions, EED draining, and ATTENTION cancellation."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t17"
  - "ch04-sybase:t20"
read_set:
  - "src/rs/vertebra-mssql/src/transport.rs:200-420"
  - "src/rs/vertebra-sybase/src/session.rs::SybaseSession"
  - "src/rs/vertebra-sybase/src/tds/requests.rs::encode_dynamic_exec"
files:
  - src/rs/vertebra-sybase/src/exec.rs
  - src/rs/vertebra-sybase/src/lib.rs
tests:
  - src/rs/vertebra-sybase/src/exec.rs
estimated_loc: 300
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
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
updated_at: "2026-12-06T03:45:00Z"
commit: null
sources:
  - id: mssql-transport
    resource: src/rs/vertebra-mssql/src/transport.rs
    title: "Reference cancel state, cancel handle, and session loop"
  - id: research-dossier
    resource: .agents/bundles/specs/native-drivers-expansion/research/native-drivers-for-remaining-engines_20261205.md
    title: "Feasibility dossier for pure-Rust companion driver wheels"
tags:
  - sybase
  - rust
  - session
  - cancel
---

# Execute batches, dynamic statements, transactions, and ATTENTION cancel

## Objective & Scope Boundary

Add the statement and transaction methods to `SybaseSession` in a separate `impl` block, with inline tests against an in-test socket peer. Add `mod exec;` to `lib.rs`. [^mssql-transport] [^research-dossier]

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/transport.rs:200-420`
- `src/rs/vertebra-sybase/src/session.rs::SybaseSession`
- `src/rs/vertebra-sybase/src/tds/requests.rs::encode_dynamic_exec`

## Contracts & Edge Cases

- `execute_language(&mut self, sql) -> Result<SybaseQueryResult, SybaseError>`.
- `execute_language_streaming(&mut self, sql, on_schema, on_row)` hands decoded rows to callbacks without buffering the whole result.
- `prepare_dynamic(id, sql)`, `execute_dynamic(id, params) -> SybaseQueryResult`, `execute_dynamic_streaming(&mut self, id, params, on_schema, on_row)` (feeding `decode_row` directly to callbacks without buffering a full `SybaseQueryResult`), `dealloc_dynamic(id)`.
- `begin(isolation: Option<SybaseIsolationLevel>)`, `commit`, `rollback`, `savepoint(name)`, `rollback_to_savepoint(name)` send `BEGIN TRANSACTION`, `COMMIT TRANSACTION`, `ROLLBACK TRANSACTION`, `SAVE TRANSACTION <name>`, and `ROLLBACK TRANSACTION <name>`; `in_transaction` follows both the command and `DoneStatus::INXACT`.
- Reply loop: collects `EED` with severity `<= 10` into `warnings`; keeps the first severity `>= 11` error and returns it after reading to the final `Done`, so the stream stays in sync.
- `ATTENTION`: each read races `cancel.notified()` and `query_timeout`. On either, write `encode_attention_packet()`, flush, and drain until a `Done` carries `ATTN` (`0x0020`) within 5 seconds. A drain timeout or IO failure sets `broken = true`. Return `SybaseError::cancelled("Sybase query cancelled")` (SQLSTATE `57014`).

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Error drain | `EED` severity `16` then final `Done` | Error returned; `broken == false` |
| Warning kept | `EED` severity `10` | `Ok` with one warning |
| Transaction state | `begin()` then `Done` with `INXACT` | `in_transaction() == true` |
| Attention | Peer stalls, cancel triggered | Attention packet sent; `Err(QueryCancelled)`; next batch succeeds |
| Attention drain timeout | Peer never acknowledges | `broken == true` |
| Dynamic exec | Prepare, exec with 2 params | Peer receives op `1` then op `2` |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --lib exec:: --quiet
```

## Acceptance Criteria

- [ ] Fatal `EED` errors drain to the final `Done`.
- [ ] `ATTENTION` sends `[0x06, 0x01, 0x00, 0x08, 0, 0, 0, 0]`, drains to the `ATTN` acknowledgement, and marks the session broken on timeout.
- [ ] `cargo test --lib exec::` passes with all six matrix rows.

[^mssql-transport]: `src/rs/vertebra-mssql/src/transport.rs` — Reference cancel state, cancel handle, and session loop.
[^research-dossier]: `.agents/bundles/specs/native-drivers-expansion/research/native-drivers-for-remaining-engines_20261205.md` — Feasibility dossier for pure-Rust companion driver wheels.
