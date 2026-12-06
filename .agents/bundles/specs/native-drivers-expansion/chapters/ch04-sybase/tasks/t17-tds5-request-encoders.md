---
type: Task
id: "ch04-sybase:t17"
chapter_id: ch04-sybase
title: "Encode language, dynamic, and parameter requests"
description: "Create tds/requests.rs encoding TDS_LANGUAGE batches, TDS_DYNAMIC prepare, execute, and deallocate, and PARAMFMT plus PARAMS blocks."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t08"
  - "ch04-sybase:t12"
  - "ch04-sybase:t16"
read_set:
  - "src/rs/vertebra-sybase/src/params.rs::SybaseParam"
  - "src/rs/vertebra-sybase/src/codecs/numeric.rs::encode_numeric"
files:
  - src/rs/vertebra-sybase/src/tds/requests.rs
  - src/rs/vertebra-sybase/src/tds/mod.rs
tests:
  - src/rs/vertebra-sybase/src/tds/requests.rs
estimated_loc: 260
plan_revision: 3
plan_commit: ca4b96e4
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
updated_at: "2026-12-05T22:30:00Z"
commit: null
sources:
  - id: research-dossier
    resource: .agents/bundles/specs/native-drivers-expansion/research/native-drivers-for-remaining-engines_20261205.md
    title: "Feasibility dossier for pure-Rust companion driver wheels"
tags:
  - sybase
  - rust
  - tds5
  - requests
---

# Encode language, dynamic, and parameter requests

## Objective & Scope Boundary

Encode client request tokens, with inline tests. Add `pub mod requests;` to `tds/mod.rs`. Cancellation uses `encode_attention_packet` from `t08`. [^research-dossier]

## Bounded Read Manifest

- `src/rs/vertebra-sybase/src/params.rs::SybaseParam`
- `src/rs/vertebra-sybase/src/codecs/numeric.rs::encode_numeric`

## Contracts & Edge Cases

- `pub fn encode_language_request(sql: &str, has_params: bool) -> Vec<u8>`: `0x21`, `u32` LE length `1 + sql.len()`, status byte, UTF-8 SQL.
- `pub fn encode_param_block(params: &[SybaseParam], wide: bool) -> Result<Vec<u8>, SybaseError>`: `TDS_PARAMFMT` (`0xEC`) or `TDS_PARAMFMT2` (`0x20`) then `TDS_PARAMS` (`0xD7`). Mapping: `Null` `VARCHAR` null, `Bool` `BIT`, `Int64` `INTN(8)`, `Float64` `FLTN(8)`, `Decimal` `NUMERICN`, `String` `LONGCHAR`, `Bytes` `LONGBINARY`, `Date` `DATEN`, `Time` `BIGTIMEN`, `DateTime` `BIGDATETIMEN`.
- `pub fn encode_dynamic_prepare(id: &str, sql: &str, wide: bool) -> Vec<u8>`: `TDS_DYNAMIC` (`0xE7`) or `TDS_DYNAMIC2` (`0x62`), op `1`, id length and id, then SQL `create proc <id> as <sql>`.
- `pub fn encode_dynamic_exec(id, params, wide) -> Result<Vec<u8>, SybaseError>`: op `2`, status `0x01` when params exist, followed by `encode_param_block`.
- `pub fn encode_dynamic_dealloc(id, wide) -> Vec<u8>`: op `4`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Language | `"SELECT 1"` | `0x21`, length `9`, status `0`, SQL bytes |
| Prepare | `id = "vtb_d1"` | Op `1`, id `vtb_d1`, `create proc vtb_d1 as ...` |
| Exec with params | `[Int64(1), String("a")]` | Op `2`, status `1`, `PARAMFMT` then `PARAMS` |
| Dealloc | `vtb_d1` | Op `4` |
| Long binary param | `Bytes` of 300 bytes | `LONGBINARY` with `u32` length `300` |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --lib tds::requests:: --quiet
```

## Acceptance Criteria

- [ ] Request encoders cover `TDS_LANGUAGE`, dynamic prepare, execute, deallocate, and parameter blocks.
- [ ] `cargo test --lib tds::requests::` passes with all five matrix rows.

[^research-dossier]: `.agents/bundles/specs/native-drivers-expansion/research/native-drivers-for-remaining-engines_20261205.md` — Feasibility dossier for pure-Rust companion driver wheels.
