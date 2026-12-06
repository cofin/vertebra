---
type: Task
id: "ch04-sybase:t16"
chapter_id: ch04-sybase
title: "Decode control tokens and dispatch the token stream"
description: "Create tds/tokens.rs with TdsToken, DONE, DONEPROC, DONEINPROC, EED, ENVCHANGE, LOGINACK, MSG, RETURNSTATUS, CAPABILITY, and a TokenStreamReader."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t15"
read_set:
  - "src/rs/vertebra-sybase/src/tds/rowfmt.rs::decode_row"
  - "src/rs/vertebra-sybase/src/tds/packet.rs::TdsPacketStream"
files:
  - src/rs/vertebra-sybase/src/tds/tokens.rs
  - src/rs/vertebra-sybase/src/tds/mod.rs
tests:
  - src/rs/vertebra-sybase/src/tds/tokens.rs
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

# Decode control tokens and dispatch the token stream

## Objective & Scope Boundary

Decode control tokens and dispatch every token in a reply, with inline tests. Add `pub mod tokens;` to `tds/mod.rs`. [^research-dossier] [^go-dblib-auth]

## Bounded Read Manifest

- `src/rs/vertebra-sybase/src/tds/rowfmt.rs::decode_row`
- `src/rs/vertebra-sybase/src/tds/packet.rs::TdsPacketStream`

## Contracts & Edge Cases

- `pub struct DoneStatus(pub u16)` with `MORE = 0x0001`, `ERROR = 0x0002`, `INXACT = 0x0004`, `PROC = 0x0008`, `COUNT = 0x0010`, `ATTN = 0x0020`, `EVENT = 0x0040`; `pub struct DoneToken { status, transtate: u16, count: i32 }`.
- `pub struct EedToken { msgno: i32, state: u8, severity: u8, sqlstate: String, has_params: bool, transtate: u16, message: String, server_name: String, proc_name: String, line_num: u16 }`.
- `pub enum EnvChange { Database { new, old }, Language { new, old }, Charset { new, old }, PacketSize { new: u16, old: u16 }, Other(u8) }`.
- `pub enum TdsToken`: `RowFmt`, `Row`, `ParamFmt`, `Params`, `Done` (`0xFD`), `DoneProc` (`0xFE`), `DoneInProc` (`0xFF`), `Eed` (`0xE5`; legacy `TDS_ERROR` `0xAA` and `TDS_INFO` `0xAB` normalize into `EedToken`), `Msg { status: u8, msg_id: u16 }` (`0x65`), `EnvChange` (`0xE3`), `ReturnStatus(i32)` (`0x79`), `LoginAck { status, tds_version, server_name, server_version }` (`0xAD`), `Capability(Vec<u8>)` (`0xE2`), `DynamicAck { op, status, id }` (`TDS_DYNAMIC` `0xE7`, `TDS_DYNAMIC2` `0x62`).
- Length-prefixed informational tokens skip cleanly: `TDS_ORDERBY` `0xA9`, `TDS_ORDERBY2` `0x22`, `TDS_CONTROL` `0xAE`, `TDS_OPTIONCMD` `0xA6`.
- `pub struct TokenStreamReader` keeps the active row and parameter formats and yields `TdsToken` values from `TdsPacketStream`; `TDS_ROW` without a format and unknown token bytes return `SybaseError::protocol`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Golden plain login | `login_plain_server.bin` | `LoginAck` status `5`, `Capability`, `EnvChange` entries, final `Done` |
| Golden negotiation | `login_encrypt_server.bin` | `LoginAck` status `7` then `Msg` with the id recorded in the fixture README |
| `EED` | `msgno=2601, severity=14, sqlstate="23000"` | Populated `EedToken` |
| Packet size change | Type `4`, `"4096"`/`"512"` | `PacketSize { new: 4096, old: 512 }` |
| `DONE` flags | `COUNT | ATTN`, count `7` | Exact `DoneToken` |
| Orphan row | `0xD1` before format | `Err` protocol |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --lib tds::tokens:: --quiet
```

## Acceptance Criteria

- [ ] Both golden login replies decode without unknown tokens.
- [ ] `cargo test --lib tds::tokens::` passes with all six matrix rows.

[^research-dossier]: `.agents/bundles/specs/native-drivers-expansion/research/native-drivers-for-remaining-engines_20261205.md` — Feasibility dossier for pure-Rust companion driver wheels.
[^go-dblib-auth]: `https://github.com/SAP/go-dblib/blob/main/tds/login.go` — Apache-2.0 ENCRYPT4 negotiation and LOGPWD3, REMPWD3, SYMKEY replies.
