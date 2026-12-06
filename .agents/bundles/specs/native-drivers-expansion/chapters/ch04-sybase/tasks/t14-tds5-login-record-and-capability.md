---
type: Task
id: "ch04-sybase:t14"
chapter_id: ch04-sybase
title: "Encode the TDS 5.0 login record and capability token"
description: "Create tds/login.rs encoding the 568-byte TDS 5.0 login record field by field and the TDS_CAPABILITY token, checked against the captured LOGIN fixture."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t04"
  - "ch04-sybase:t06"
  - "ch04-sybase:t08"
read_set:
  - "src/rs/vertebra-sybase/src/config.rs::SybaseClientConfig"
  - "src/rs/vertebra-sybase/src/tds/packet.rs::write_tds_message"
  - "src/rs/vertebra-sybase/tests/fixtures/README.md"
files:
  - src/rs/vertebra-sybase/src/tds/login.rs
  - src/rs/vertebra-sybase/src/tds/mod.rs
tests:
  - src/rs/vertebra-sybase/src/tds/login.rs
estimated_loc: 280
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
  - id: go-dblib-login
    resource: https://github.com/SAP/go-dblib/blob/main/tds/loginConfig.go
    title: "Apache-2.0 TDS 5.0 login record field order and widths"
  - id: go-dblib-capability
    resource: https://github.com/SAP/go-dblib/blob/main/tds/packageCapability.go
    title: "Apache-2.0 TDS 5.0 request capability enum and value-mask byte order"
  - id: research-dossier
    resource: .agents/bundles/specs/native-drivers-expansion/research/native-drivers-for-remaining-engines_20261205.md
    title: "Feasibility dossier for pure-Rust companion driver wheels"
tags:
  - sybase
  - rust
  - tds5
  - login
---

# Encode the TDS 5.0 login record and capability token

## Objective & Scope Boundary

Encode the TDS 5.0 login record from the go-dblib field table and the capability token that follows it in the same `PacketType::Login` message. Add `pub mod login;` to `tds/mod.rs`. [^go-dblib-login] [^go-dblib-capability] [^research-dossier]

## Bounded Read Manifest

- `src/rs/vertebra-sybase/src/config.rs::SybaseClientConfig`
- `src/rs/vertebra-sybase/src/tds/packet.rs::write_tds_message`
- `src/rs/vertebra-sybase/tests/fixtures/README.md`

## Contracts & Edge Cases

- Fixed string fields are written as the bytes, zero padding to the field width, then one length byte. `write_padded(buf, value, width)` rejects values longer than `width` with `SybaseError::config`.
- Field table (offset, width including the length byte):

| Offset | Field | Width | Value |
| --- | --- | --- | --- |
| `0` | `lhostname` | `30+1` | Local host name |
| `31` | `lusername` | `30+1` | `config.user` |
| `62` | `lpw` | `30+1` | Password, or empty when encryption is requested |
| `93` | `lhostproc` | `30+1` | Process id |
| `124` | `lint2`, `lint4`, `lchar`, `lflt`, `ldate` | `5` | `3`, `1`, `6`, `10`, `9` (little-endian client) |
| `129` | `lusedb`, `ldmpld`, `linterfacespare`, `ltype` | `4` | `1`, `1`, `0`, `0` |
| `133` | `lbufsize` | `4` | Zero |
| `137` | `lspare` | `3` | Zero |
| `140` | `lappname` | `30+1` | `config.application_name` |
| `171` | `lservname` | `30+1` | `config.host` truncated to 30 bytes |
| `202` | `lrempw` | `255+1` | Empty |
| `458` | `ltds` | `4` | `[5, 0, 0, 0]` |
| `462` | `lprogname` | `10+1` | `"vertebra"` |
| `473` | `lprogvers` | `4` | Crate version bytes |
| `477` | `lnoshort`, `lflt4`, `ldate4` | `3` | `0`, `13`, `17` |
| `480` | `llanguage` | `30+1` | Empty |
| `511` | `lsetlang` | `1` | `1` |
| `512` | `loldsecure` | `2` | Zero |
| `514` | `lseclogin` | `1` | `0x00`, or `0xA1` for ENCRYPT4 |
| `515` | `lsecbulk`, `lhalogin` | `2` | `1`, `1` |
| `517` | `lhasessionid` | `6` | Zero |
| `523` | `lsecspare` | `2` | Zero |
| `525` | `lcharset` | `30+1` | `config.charset` |
| `556` | `lsetcharset` | `1` | `1` |
| `557` | `lpacketsize` | `6+1` | `config.packet_size` as ASCII digits |
| `564` | `ldummy` | `4` | Zero |

- `pub const TDS_LOGIN_RECORD_LEN: usize = 568`.
- Constants: `TDS_TOKEN_CAPABILITY = 0xE2`, `TDS_SEC_LOG_ENCRYPT4_FLAGS = 0xA1`, `TDS_LOG_SUCCEED = 5`, `TDS_LOG_FAIL = 6`, `TDS_LOG_NEGOTIATE = 7`.
- `pub fn encode_capability_token() -> Vec<u8>`: `0xE2`, `u16` LE length, then a request block (`0x01`, mask length byte, mask) and a response block (`0x02`, mask length byte, mask). Both masks are `const` byte arrays equal to the request and response masks in the capability token of `login_plain_client.bin` (the `isql` login from `t04`); the golden test asserts byte equality.
- Value-mask layout (go-dblib `valueMask.Bytes`): capability `N` sits in byte `len - 1 - N / 8` of the mask under bit mask `1 << (N % 8)`, so bit `0` of the last byte is capability `0`. Byte indices below assume a 14-byte request mask (go-dblib's length, `TDS_REQ_COMMAND_ENCRYPTION = 106`); for another fixture length, apply the formula.
- Request capabilities the client relies on, each asserted set in the fixture mask:

| Capability | `N` | Byte (14-byte mask) | Bit mask | Used for |
| --- | --- | --- | --- | --- |
| `TDS_REQ_LANG` | `1` | `13` | `0x02` | `TDS_LANGUAGE` requests |
| `TDS_REQ_DYNF` | `7` | `13` | `0x80` | `TDS_DYNAMIC` prepare/execute |
| `TDS_REQ_MSG` | `8` | `12` | `0x01` | `TDS_MSG` (ENCRYPT4 exchange) |
| `TDS_REQ_PARAM` | `9` | `12` | `0x02` | `TDS_PARAMFMT`/`TDS_PARAMS` |
| `TDS_DATA_NUM`, `TDS_DATA_DEC` | `24`, `27` | `10` | `0x01`, `0x08` | Exact numerics |
| `TDS_DATA_LCHAR`, `TDS_DATA_LBIN` | `28`, `29` | `10` | `0x10`, `0x20` | `LONGCHAR`/`LONGBINARY` |
| `TDS_CON_INBAND` | `40` | `8` | `0x01` | In-band attention for cancel |
| `TDS_PROTO_DYNAMIC` | `47` | `8` | `0x80` | Dynamic SQL protocol |
| `TDS_DATA_INT8` | `51` | `7` | `0x08` | `BIGINT` |
| `TDS_WIDETABLES` | `59` | `6` | `0x08` | `TDS_ROWFMT2`/`TDS_PARAMFMT2` |
| `TDS_DATA_DATE`, `TDS_DATA_TIME` | `71`, `72` | `5`, `4` | `0x80`, `0x01` | `DATE`/`TIME` |
| `TDS_DATA_UNITEXT` | `80` | `3` | `0x01` | `UNITEXT` |
| `TDS_DATA_BIGDATETIME`, `TDS_DATA_USECS` | `93`, `94` | `2` | `0x20`, `0x40` | `BIGDATETIME`/`BIGTIME` |

- `UNICHAR`/`UNIVARCHAR` travel as `CHAR`/`VARCHAR`/`LONGBINARY` with a usertype and have no request bit confirmed in go-dblib; the fixture byte comparison asserts whatever `isql` requests. `TDS_REQ_RPC` (`2`) is not relied on (parameters go through dynamic SQL). When a bit in the table is clear in the fixture, record it in the fixture README and route it through `/flow:revise` before `t15` starts.
- `pub fn encode_login_packet(config: &SybaseClientConfig, request_encryption: bool) -> Vec<u8>` returns the record followed by the capability token. With `request_encryption`, `lpw` is empty and `lseclogin = 0xA1`; otherwise `lpw` carries the password and `lseclogin = 0x00`.
- `Required` and `Auto` both request encryption first; `t20` owns the plaintext retry policy.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Record length | `encode_login_packet(&cfg, false)` | Capability token starts at byte `568` |
| Golden offsets | Record from `login_plain_client.bin` | Length bytes at `555` and `563` match the `lcharset` and `lpacketsize` text; `ltds` at `458` is `[5, 0, 0, 0]` |
| Encryption flag | `request_encryption = true` | Byte `514` is `0xA1`; password bytes absent |
| Packet size text | `packet_size = 4096` | Bytes `557..561` are `b"4096"`, byte `563` is `4` |
| Overlong field | `user` of 31 bytes | `Err(Interface)` |
| Golden capability | Capability token after byte `568` of `login_plain_client.bin` | `encode_capability_token()` equals it byte for byte |
| Relied-on bits | Request mask from `encode_capability_token()` | Every capability in the table is set at `len - 1 - N / 8`, `1 << (N % 8)` |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --lib tds::login:: --quiet
```

## Acceptance Criteria

- [ ] The record is 568 bytes with the offsets in the field table, cross-checked against `login_plain_client.bin`.
- [ ] Requesting encryption never serializes password bytes.
- [ ] `encode_capability_token()` matches the fixture capability token byte for byte.
- [ ] `cargo test --lib tds::login::` passes with all seven matrix rows.

[^go-dblib-login]: `https://github.com/SAP/go-dblib/blob/main/tds/loginConfig.go` — Apache-2.0 TDS 5.0 login record field order and widths.
[^go-dblib-capability]: `https://github.com/SAP/go-dblib/blob/main/tds/packageCapability.go` — Apache-2.0 TDS 5.0 request capability enum and value-mask byte order.
[^research-dossier]: `.agents/bundles/specs/native-drivers-expansion/research/native-drivers-for-remaining-engines_20261205.md` — Feasibility dossier for pure-Rust companion driver wheels.
