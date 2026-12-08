---
type: Task
id: "ch01-databricks:t12"
chapter_id: ch01-databricks
title: "Implement Thrift TBinaryProtocol"
description: "Add a clean-room Thrift TBinaryProtocol writer and bounded reader with depth and length limits."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t11"
read_set:
  - "src/rs/vertebra-databricks/src/errors.rs:1-60"
  - "src/rs/vertebra-databricks/src/lib.rs:1-30"
files:
  - src/rs/vertebra-databricks/src/thrift_proto.rs
  - src/rs/vertebra-databricks/src/lib.rs
tests:
  - src/rs/vertebra-databricks/src/thrift_proto.rs
estimated_loc: 280
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: tcliservice-idl
    resource: https://github.com/databricks/databricks-sql-python/blob/main/src/databricks/sql/thrift_api/TCLIService/ttypes.py
    title: "Generated TCLIService types using TBinaryProtocol"
tags:
  - databricks
  - thrift
  - protocol
  - rust
---

# Implement Thrift TBinaryProtocol

## Objective & Scope Boundary

Add `src/thrift_proto.rs` with a `TBinaryProtocol` writer and reader for `TCLIService` messages, with no external Thrift crate (`REQ-12`) [^tcliservice-idl].

Add `pub mod thrift_proto;` to `src/lib.rs`. `TCLIService` structs belong to `t13` and `t14`.

## Bounded Read Manifest

- `src/rs/vertebra-databricks/src/errors.rs:1-60` — `DatabricksError::Codec` and `Thrift`.
- `src/rs/vertebra-databricks/src/lib.rs:1-30` — Module declarations.

## Contracts & Edge Cases

- Constants: `VERSION_1: u32 = 0x8001_0000`, `MAX_THRIFT_DEPTH: usize = 64`, `MAX_THRIFT_FRAME_BYTES: usize = 256 * 1024 * 1024`.
- `TType`: `Stop = 0`, `Bool = 2`, `Byte = 3`, `Double = 4`, `I16 = 6`, `I32 = 8`, `I64 = 10`, `String = 11`, `Struct = 12`, `Map = 13`, `Set = 14`, `List = 15`.
- `TMessageType`: `Call = 1`, `Reply = 2`, `Exception = 3`.
- `BinaryWriter` over `Vec<u8>`: `write_message_begin(name, msg_type, seq_id)` (strict header), `write_field_begin(ttype, id)`, `write_field_stop`, `write_bool`, `write_byte`, `write_i16`, `write_i32`, `write_i64`, `write_double`, `write_bytes`, `write_string`, `write_list_begin(elem, len)`, `write_map_begin(k, v, len)`, `into_bytes`.
- `BinaryReader<'a>`: `read_message_begin -> (String, TMessageType, i32)`, `read_field_begin -> Option<(TType, i16)>` (`None` on `Stop`), matching primitive readers, `read_list_begin`, `read_map_begin`, `skip_value(ttype, depth)`, and `read_application_exception -> String`.
- Negative lengths, lengths beyond the remaining input, or lengths above `MAX_THRIFT_FRAME_BYTES` return `Codec` before allocation.
- Nesting deeper than `MAX_THRIFT_DEPTH` returns `Codec`.
- A non-strict message header returns `Codec`.
- An `Exception` message decodes `TApplicationException` (`1` message, `2` type) into `DatabricksError::Thrift`.

## Test Matrix

| Case | Expected Result |
| --- | --- |
| Message header round trip | Name, type, and sequence id preserved |
| Every primitive, list, map, nested struct | Round trips |
| `skip_value` over unknown struct, list, and map fields | Reader lands on the next known field |
| Truncated input, negative string length, length above limit | `Codec` |
| Depth `65` | `Codec` |
| `TApplicationException` reply | `Thrift` error with the message text |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --lib thrift_proto:: --quiet
```

## Acceptance Criteria

- No Thrift crate appears in `Cargo.toml`.
- Malformed input fails with `Codec` and never panics or over-allocates.
- `thrift_proto::` tests pass.

[^tcliservice-idl]: https://github.com/databricks/databricks-sql-python/blob/main/src/databricks/sql/thrift_api/TCLIService/ttypes.py — Generated `TCLIService` types.
