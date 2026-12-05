---
type: Task
id: "ch04-sybase:t04"
chapter_id: ch04-sybase
title: "Implement clean-room TDS 5.0 packet framing"
description: "Create tds/mod.rs and tds/packet.rs handling 8-byte big-endian TDS 5.0 packet headers, multi-packet message fragmentation, and async reassembly."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t02"
read_set:
  - "src/rs/vertebra-sybase/src/errors.rs:1-80"
files:
  - src/rs/vertebra-sybase/src/tds/mod.rs
  - src/rs/vertebra-sybase/src/tds/packet.rs
tests:
  - src/rs/vertebra-sybase/src/tds/packet.rs
estimated_loc: 210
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
    title: "SAP ASE clean-room TDS 5.0 requirement"
tags:
  - sybase
  - rust
  - tds5
  - framing
---

# Implement clean-room TDS `5.0` packet framing

## Objective & Scope Boundary

Implement clean-room TDS `5.0` 8-byte header parsing, encoding, async multi-packet message writing, and buffered streaming packet reads under `src/rs/vertebra-sybase/src/tds/`. Copy zero LGPL source code. Include inline `#[cfg(test)] mod tests`.

## Bounded Read Manifest

- `src/rs/vertebra-sybase/src/errors.rs:1-80`

## Contracts & Edge Cases

- `src/rs/vertebra-sybase/src/tds/mod.rs` declares `pub mod auth; pub mod login; pub mod packet; pub mod requests; pub mod tokens;` (each sibling file lands in `t08` and `t09`).
- Constants:
  - `TDS_HEADER_LEN: usize = 8`
  - `TDS_INITIAL_PACKET_SIZE: usize = 512`
  - `DEFAULT_MAX_CONTROL_MESSAGE_BYTES: usize = 64 * 1024 * 1024`
  - Status flags: `STATUS_NORMAL: u8 = 0x00`, `STATUS_EOM: u8 = 0x01`, `STATUS_ATTNACK: u8 = 0x02`, `STATUS_EVENT: u8 = 0x04`.
- `#[repr(u8)] pub enum PacketType`: `Query = 0x01`, `Login = 0x02`, `Rpc = 0x03`, `Reply = 0x04`, `Attention = 0x06`, `Bulk = 0x07`, `Normal = 0x0F`. Provide `TryFrom<u8>` returning `SybaseError::protocol` on unknown packet types.
- `pub struct PacketHeader`: `packet_type: PacketType`, `status: u8`, `length: u16` (big-endian total packet size including header), `channel: u16` (BE), `packet_number: u8`, `window: u8`.
  - `decode(buf: &[u8; 8]) -> Result<Self, SybaseError>` rejects `length < 8`.
  - `encode(&self) -> [u8; 8]` writes big-endian `length` and `channel`.
- `pub fn encode_attention_packet() -> [u8; 8]` returns `[0x06, 0x01, 0x00, 0x08, 0x00, 0x00, 0x00, 0x00]`.
- `pub async fn write_tds_message<W: AsyncWrite + Unpin>(writer: &mut W, packet_type: PacketType, payload: &[u8], packet_size: usize) -> Result<(), SybaseError>`:
  - Clamp chunk payload length to `packet_size.max(512) - TDS_HEADER_LEN`.
  - Emit a single 8-byte header with `STATUS_EOM` when `payload.is_empty()`.
  - Set `STATUS_NORMAL` on intermediate packets and `STATUS_EOM` on the final packet.
  - Increment `packet_number` modulo `256` per packet within the message, then flush.
- `pub struct TdsPacketStream`: holds `buf: BytesMut`, `pos: usize`, `eom_reached: bool`, `last_status: u8`, `max_message_bytes: usize`.
  - `read_next_packet<R: AsyncRead + Unpin>(&mut self, reader: &mut R) -> Result<PacketHeader, SybaseError>` appends the next packet payload without allocating per byte.
  - `read_exact_bytes<R: AsyncRead + Unpin>(&mut self, reader: &mut R, dst: &mut [u8]) -> Result<(), SybaseError>` transparently crosses TDS packet boundaries until `dst` fills; returns `SybaseError::connection_failure` on premature EOF.
  - `read_full_message<R: AsyncRead + Unpin>(reader: &mut R, max_bytes: usize) -> Result<(PacketType, u8, Vec<u8>), SybaseError>` reassembles a bounded message and fails with `SybaseError::protocol` if total length exceeds `max_bytes`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Header round-trip | `Reply`, `EOM`, length `512` | Big-endian bytes `[0x04, 0x01, 0x02, 0x00, 0, 0, 1, 0]` |
| Short header length | `length = 7` | `Err(Operational)` protocol error |
| Multi-packet split | `1200`-byte payload, `packet_size = 512` | 3 packets (`504`, `504`, `192`), only last has `STATUS_EOM` |
| Cross-packet read | `read_exact_bytes` spanning 2 packets | Reassembled payload matches original bytes |
| Empty payload | `Attention`, `payload = &[]` | Exact 8-byte `[0x06, 0x01, 0x00, 0x08, 0, 0, 0, 0]` |
| Oversized control frame | Payload > `max_bytes` | `Err` protocol error without unbounded allocation |
| Truncated stream EOF | 4 bytes then EOF | `Err(ConnectionFailure)` |

## Verification

Check Rust 2024 formatting on both files. Compiled async framing tests run in `t15`.

```bash
rustfmt --edition 2024 --check src/rs/vertebra-sybase/src/tds/mod.rs src/rs/vertebra-sybase/src/tds/packet.rs
```

## Acceptance Criteria

- [ ] 8-byte big-endian headers reject lengths below `8` and unknown packet types.
- [ ] `write_tds_message` splits multi-packet messages accurately across `packet_size - 8` chunks.
- [ ] `TdsPacketStream` reads across packet boundaries without dropping or duplicating bytes.
- [ ] Inline `#[cfg(test)] mod tests` covers all seven matrix rows.
