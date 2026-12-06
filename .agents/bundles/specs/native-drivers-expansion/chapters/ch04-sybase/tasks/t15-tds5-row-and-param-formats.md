---
type: Task
id: "ch04-sybase:t15"
chapter_id: ch04-sybase
title: "Decode ROWFMT, ROWFMT2, ROW, PARAMFMT, and PARAMS tokens"
description: "Create tds/rowfmt.rs decoding column and parameter formats and row and parameter values, checked against the captured SELECT reply."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t04"
  - "ch04-sybase:t08"
  - "ch04-sybase:t11"
  - "ch04-sybase:t14"
read_set:
  - "src/rs/vertebra-sybase/src/codecs/mod.rs::SybaseColumnMeta"
  - "src/rs/vertebra-sybase/src/codecs/temporal.rs::decode_column_value"
  - "src/rs/vertebra-sybase/tests/fixtures/README.md"
files:
  - src/rs/vertebra-sybase/src/tds/rowfmt.rs
  - src/rs/vertebra-sybase/src/tds/mod.rs
tests:
  - src/rs/vertebra-sybase/src/tds/rowfmt.rs
estimated_loc: 300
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
  - id: go-dblib-auth
    resource: https://github.com/SAP/go-dblib/blob/main/tds/login.go
    title: "Apache-2.0 ENCRYPT4 negotiation and LOGPWD3, REMPWD3, SYMKEY replies"
tags:
  - sybase
  - rust
  - tds5
  - parser
---

# Decode ROWFMT, ROWFMT2, ROW, PARAMFMT, and PARAMS tokens

## Objective & Scope Boundary

Decode result-set and parameter metadata and values from a token body. Add `pub mod rowfmt;` to `tds/mod.rs`. [^research-dossier] [^go-dblib-auth]

## Bounded Read Manifest

- `src/rs/vertebra-sybase/src/codecs/mod.rs::SybaseColumnMeta`
- `src/rs/vertebra-sybase/src/codecs/temporal.rs::decode_column_value`
- `src/rs/vertebra-sybase/tests/fixtures/README.md`

## Contracts & Edge Cases

- `pub fn decode_rowfmt(body: &[u8]) -> Result<Vec<SybaseColumnMeta>, SybaseError>` (`TDS_ROWFMT` `0xEE`, `u16` length) and `decode_rowfmt2(body)` (`TDS_ROWFMT2` `0x61`, `u32` length, with label, catalog, schema, table, and column names).
- `pub fn decode_paramfmt(body, wide: bool)` covers `TDS_PARAMFMT` (`0xEC`) and `TDS_PARAMFMT2` (`0x20`).
- Per-column format: status, usertype, type byte, then a length descriptor by type (fixed, 1-byte, 4-byte, numeric length plus precision plus scale, LOB 4-byte max length plus table name, `BIGDATETIMEN`/`BIGTIMEN` length plus precision byte), then the locale length and bytes.
- `pub fn decode_row(cursor: &mut &[u8], columns: &[SybaseColumnMeta]) -> Result<Vec<SybaseCellValue>, SybaseError>` (`TDS_ROW` `0xD1`, `TDS_PARAMS` `0xD7`). When a column status has `TDS_ROW_COLUMNSTATUS` (`0x08`), read a leading status byte (`0x00` value, `0x01` null, `0x02` empty value).
- Unknown type bytes return `SybaseError::protocol`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Golden SELECT | `select_types_server.bin` | Nine columns and one row: `7`, `-12.34`, `-1.0000`, `"hé"`, `"x"`, `2026-12-05 12:34:56.789012`, `12:34:56.123456`, `NULL`, `true`, with the wire types recorded in the fixture README |
| `UNITEXT` form | Fixture column `ut` | Matches the form recorded in the fixture README |
| Wide labels | `ROWFMT2` label differs from name | Both kept |
| Column status prefix | Status `0x08`, prefix `0x01` | `Null` |
| `PARAMFMT` + `PARAMS` | `INT4`, `LONGBINARY`, `LONGBINARY` | `[Int64(1), Bytes, Bytes]` |
| Unknown type | Type byte `0x99` | `Err` protocol |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --lib tds::rowfmt:: --quiet
```

## Acceptance Criteria

- [ ] The golden SELECT reply decodes to the expected nine values.
- [ ] `cargo test --lib tds::rowfmt::` passes with all six matrix rows.

[^research-dossier]: `.agents/bundles/specs/native-drivers-expansion/research/native-drivers-for-remaining-engines_20261205.md` — Feasibility dossier for pure-Rust companion driver wheels.
[^go-dblib-auth]: `https://github.com/SAP/go-dblib/blob/main/tds/login.go` — Apache-2.0 ENCRYPT4 negotiation and LOGPWD3, REMPWD3, SYMKEY replies.
