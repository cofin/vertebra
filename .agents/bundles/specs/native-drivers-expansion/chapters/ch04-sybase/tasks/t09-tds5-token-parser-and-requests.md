---
type: Task
id: "ch04-sybase:t09"
chapter_id: ch04-sybase
title: "Implement TDS 5.0 token stream parser and request encoders"
description: "Create tds/tokens.rs and tds/requests.rs decoding all required SAP ASE response tokens and encoding TDS_LANGUAGE and TDS_DYNAMIC requests."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t04"
  - "ch04-sybase:t06"
  - "ch04-sybase:t07"
read_set:
  - "src/rs/vertebra-sybase/src/tds/packet.rs:1-90"
  - "src/rs/vertebra-sybase/src/codecs/mod.rs:1-90"
  - "src/rs/vertebra-sybase/src/params.rs:1-60"
files:
  - src/rs/vertebra-sybase/src/tds/tokens.rs
  - src/rs/vertebra-sybase/src/tds/requests.rs
tests:
  - src/rs/vertebra-sybase/src/tds/tokens.rs
estimated_loc: 250
plan_revision: 2
plan_commit: 1e737c47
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
updated_at: "2026-12-05T19:45:00Z"
commit: null
sources:
  - id: research-dossier
    resource: .agents/bundles/research/native-drivers-for-remaining-engines_20261205.md
    title: "SAP ASE TDS 5.0 token and dynamic SQL requirements"
tags:
  - sybase
  - rust
  - tds5
  - parser
---

# Implement TDS `5.0` token stream parser and request encoders

## Objective & Scope Boundary

Implement streaming TDS `5.0` token decoding (`tds/tokens.rs`) and client request token encoding (`tds/requests.rs`) covering language batches, dynamic prepared SQL, row formats, row values, completion status, errors, environment changes, messages, and return status. Include inline `#[cfg(test)] mod tests`.

## Bounded Read Manifest

- `src/rs/vertebra-sybase/src/tds/packet.rs:1-90`
- `src/rs/vertebra-sybase/src/codecs/mod.rs:1-90`
- `src/rs/vertebra-sybase/src/params.rs:1-60`

## Contracts & Edge Cases

- `tds/tokens.rs`:
  - `pub struct DoneStatus(pub u16)` constants: `MORE = 0x0001`, `ERROR = 0x0002`, `INXACT = 0x0004`, `PROC = 0x0008`, `COUNT = 0x0010`, `ATTN = 0x0020`, `EVENT = 0x0040`.
  - `pub struct DoneToken { pub status: DoneStatus, pub transtate: u16, pub count: i32 }`.
  - `pub struct EedToken { pub msgno: i32, pub state: u8, pub severity: u8, pub sqlstate: String, pub has_params: bool, pub transtate: u16, pub message: String, pub server_name: String, pub proc_name: String, pub line_num: u16 }`.
  - `pub enum EnvChange { Database { new: String, old: String }, Language { new: String, old: String }, Charset { new: String, old: String }, PacketSize { new: u16, old: u16 }, Other(u8) }`.
  - `pub enum TdsToken`:
    - `RowFmt(Vec<SybaseColumnMeta>)` (`TDS_ROWFMT` `0xEE` and `TDS_ROWFMT2` `0x61`)
    - `Row(Vec<SybaseCellValue>)` (`TDS_ROW` `0xD1`, decoded against active column metadata; when a column has `TDS_ROW_COLUMNSTATUS` `0x08` set, consume the leading 1-byte `DataStatus` prefix: `0x00` non-null, `0x01` null, `0x02` zero-length non-null)
    - `ParamFmt(Vec<SybaseColumnMeta>)` (`TDS_PARAMFMT` `0xEC` and `TDS_PARAMFMT2` `0x20`)
    - `Params(Vec<SybaseCellValue>)` (`TDS_PARAMS` `0xD7`, decoded against active parameter metadata)
    - `Done(DoneToken)` (`0xFD`), `DoneProc(DoneToken)` (`0xFE`), `DoneInProc(DoneToken)` (`0xFF`)
    - `Eed(EedToken)` (`0xE5`, plus legacy `TDS_ERROR` `0xAA` and `TDS_INFO` `0xAB` normalized into `EedToken`)
    - `Msg { status: u8, msg_id: u16 }` (`0x65`)
    - `EnvChange(Vec<EnvChange>)` (`0xE3`)
    - `ReturnStatus(i32)` (`0x79`)
    - `LoginAck { status: u8, tds_version: [u8; 4], server_name: String, server_version: [u8; 4] }` (`0xAD`)
    - `Capability(Vec<u8>)` (`0xE2`)
    - `DynamicAck { op: u8, status: u8, id: String }` (`0xE7` / `0x62` — `TDS_DYNAMIC2` is `0x62`, not `0xA3` which is the `XML` datatype byte)
  - Skip benign length-prefixed tokens gracefully (`TDS_ORDERBY` `0xA9`, `TDS_ORDERBY2` `0x22`, `TDS_CONTROL` `0xAE`, `TDS_OPTIONCMD` `0xA6`).
  - Return `SybaseError::protocol` on `TDS_ROW` received without an active `RowFmt`, or unknown token IDs.
  - Decode `TDS_ROWFMT` / `TDS_ROWFMT2` per-column length descriptors matching `SybaseTypeId` (fixed, 1-byte len, 4-byte len, numeric `len+prec+scale`, LOB `4-byte max_len + table name`, trailing locale info length + bytes).
- `tds/requests.rs`:
  - `pub fn encode_language_request(sql: &str, has_params: bool) -> Vec<u8>` (`0x21`, 4-byte LE `len = 1 + sql.len()`, status byte, UTF-8 SQL).
  - `pub fn encode_dynamic_prepare(id: &str, sql: &str, use_wide: bool) -> Vec<u8>` emits `0xE7` (`TDS_DYNAMIC`) or `0x62` (`TDS_DYNAMIC2`) with `type = 1` (`TDS_DYN_PREPARE`), `id_len` plus `id`, and SQL length (`u16` or `u32` LE). Prefix the SQL text with `format!("create proc {id} as {sql}")` when not already prefixed.
  - `pub fn encode_dynamic_exec(id: &str, params: &[SybaseParam], use_wide: bool) -> Result<Vec<u8>, SybaseError>` (`type = 2` `TDS_DYN_EXEC`, `status = 0x01` if `!params.is_empty()`, followed by `TDS_PARAMFMT`/`TDS_PARAMFMT2` + `TDS_PARAMS`).
  - `pub fn encode_dynamic_dealloc(id: &str, use_wide: bool) -> Vec<u8>` (`type = 4` `TDS_DYN_DEALLOC`).

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| `TDS_ROWFMT` + `TDS_ROW` | 2 columns (`INT4`, `VARCHAR`) | Exact metadata and decoded cell values |
| `TDS_ROWFMT2` wide names | Label differs from column name | Preserves all fields; prefers non-empty label for display |
| `TDS_EED` error token | `msgno=2601, severity=14, sqlstate="23000"` | Populated `EedToken` with text and line number |
| `TDS_ENVCHANGE` packet size | Type `4`, `"4096"` / `"512"` | `EnvChange::PacketSize { new: 4096, old: 512 }` |
| `TDS_DONE` / `DONEPROC` / `DONEINPROC` | Status `COUNT \| ATTN`, count `7` | Exact `DoneToken` variant and flags |
| `TDS_RETURNSTATUS` + `TDS_MSG` | Status `0`, `msgid = 30` | Exact variants decoded |
| `TDS_ROW` before `ROWFMT` | Orphan `0xD1` token | `Err` protocol error |
| `TDS_DYNAMIC` prepare/exec/dealloc | `id = "vtb_d1"`, 2 params | Valid token header, `PARAMFMT`, and `PARAMS` bytes |

## Verification

Check Rust 2024 formatting on both files. Compiled token parser tests run in `t15`.

```bash
rustfmt --edition 2024 --check src/rs/vertebra-sybase/src/tds/tokens.rs src/rs/vertebra-sybase/src/tds/requests.rs
```

## Acceptance Criteria

- [ ] Every token required by `REQ-42` decodes cleanly across multi-packet TDS boundaries.
- [ ] Benign informational tokens (`ORDERBY`, `CONTROL`, `OPTIONCMD`) skip cleanly without error.
- [ ] Request encoders support `TDS_LANGUAGE` and `TDS_DYNAMIC` (`PREPARE`, `EXEC`, `DEALLOC`).
- [ ] Inline `#[cfg(test)] mod tests` covers all eight matrix rows.
