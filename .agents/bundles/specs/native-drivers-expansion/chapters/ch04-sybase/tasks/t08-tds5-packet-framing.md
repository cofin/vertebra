---
type: Task
id: "ch04-sybase:t08"
chapter_id: ch04-sybase
title: "Implement clean-room TDS 5.0 packet framing"
description: "Create tds/mod.rs and tds/packet.rs handling 8-byte big-endian headers, multi-packet writes, and bounded async reassembly."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t04"
  - "ch04-sybase:t05"
  - "ch04-sybase:t07"
read_set:
  - "src/rs/vertebra-sybase/src/errors.rs::SybaseError"
files:
  - src/rs/vertebra-sybase/src/tds/mod.rs
  - src/rs/vertebra-sybase/src/tds/packet.rs
  - src/rs/vertebra-sybase/src/lib.rs
tests:
  - src/rs/vertebra-sybase/src/tds/packet.rs
estimated_loc: 260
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
  - id: research-dossier
    resource: .agents/bundles/specs/native-drivers-expansion/research/native-drivers-for-remaining-engines_20261205.md
    title: "Feasibility dossier for pure-Rust companion driver wheels"
  - id: go-dblib-login
    resource: https://github.com/SAP/go-dblib/blob/main/tds/loginConfig.go
    title: "Apache-2.0 TDS 5.0 login record field order and widths"
tags:
  - sybase
  - rust
  - tds5
  - framing
---

# Implement clean-room TDS 5.0 packet framing

## Objective & Scope Boundary

Implement TDS 5.0 packet headers, chunked writes, and reads that cross packet boundaries. Copy no LGPL code. Add `mod tds;` to `lib.rs`; `tds/mod.rs` declares `pub mod packet;`, and each later `tds/` task adds its own `pub mod` line there. [^research-dossier] [^go-dblib-login]

## Bounded Read Manifest

- `src/rs/vertebra-sybase/src/errors.rs::SybaseError`

## Contracts & Edge Cases

- Constants: `TDS_HEADER_LEN = 8`, `TDS_INITIAL_PACKET_SIZE = 512`, `DEFAULT_MAX_MESSAGE_BYTES = 64 * 1024 * 1024`, `STATUS_NORMAL = 0x00`, `STATUS_EOM = 0x01`, `STATUS_ATTNACK = 0x02`, `STATUS_EVENT = 0x04`.
- `#[repr(u8)] pub enum PacketType`: `Query = 0x01`, `Login = 0x02`, `Rpc = 0x03`, `Reply = 0x04`, `Attention = 0x06`, `Bulk = 0x07`, `Normal = 0x0F`; `TryFrom<u8>` returns `SybaseError::protocol` on unknown bytes.
- `pub struct PacketHeader { packet_type, status: u8, length: u16, channel: u16, packet_number: u8, window: u8 }` with `decode(&[u8; 8])` (rejects `length < 8`) and `encode() -> [u8; 8]` (big-endian `length` and `channel`).
- `pub fn encode_attention_packet() -> [u8; 8]` returns `[0x06, 0x01, 0x00, 0x08, 0x00, 0x00, 0x00, 0x00]`.
- `pub async fn write_tds_message<W: AsyncWrite + Unpin>(writer, packet_type, payload, packet_size)` splits payload into `packet_size.max(512) - 8` byte chunks, sets `STATUS_EOM` only on the last packet, emits one header-only packet for an empty payload, increments `packet_number` modulo `256`, coalesces each 8-byte header with its payload chunk via `write_vectored` (`IoSlice`) or a single reused frame buffer (never two separate socket writes per packet), and flushes once after the final packet.
- `pub struct TdsPacketStream` (`BytesMut` buffer, position, `eom_reached`, `max_message_bytes`):
  - `read_exact_bytes(reader, dst)` crosses packet boundaries and returns `SybaseError::connection_failure` on early EOF.
  - `read_full_message(reader, max_bytes) -> (PacketType, u8, Bytes)` reassembles one message directly in `BytesMut` and returns `Bytes` via `freeze()` without copying into a separate `Vec<u8>`, returning `SybaseError::protocol` above `max_bytes`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Header round-trip | `Reply`, `EOM`, length `512` | `[0x04, 0x01, 0x02, 0x00, 0, 0, 1, 0]` |
| Short length | `length = 7` | `Err` protocol |
| Multi-packet split | `1200` bytes, size `512` | Packets of `504`, `504`, `192`; only last has `EOM` |
| Cross-packet read | `read_exact_bytes` over 2 packets | Bytes match |
| Empty payload | `Attention`, empty | Exact attention bytes |
| Oversized message | Payload above `max_bytes` | `Err` protocol |
| Truncated stream | 4 bytes then EOF | `Err(ConnectionFailure)` |
| Golden framing | `login_plain_server.bin` | `read_full_message` returns one `Reply` message with `EOM` |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --lib tds::packet:: --quiet
```

## Acceptance Criteria

- [ ] Headers reject lengths below `8` and unknown packet types.
- [ ] Chunked writes coalesce header and payload per packet without separate header writes, and `read_full_message` returns `Bytes` without a `BytesMut -> Vec<u8>` copy.
- [ ] `cargo test --lib tds::packet::` passes with all eight matrix rows.

[^research-dossier]: `.agents/bundles/specs/native-drivers-expansion/research/native-drivers-for-remaining-engines_20261205.md` — Feasibility dossier for pure-Rust companion driver wheels.
[^go-dblib-login]: `https://github.com/SAP/go-dblib/blob/main/tds/loginConfig.go` — Apache-2.0 TDS 5.0 login record field order and widths.
