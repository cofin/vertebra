---
type: Task
id: "ch04-sybase:t10"
chapter_id: ch04-sybase
title: "Implement Sybase character, unicode, LOB, and binary codecs"
description: "Create codecs/text.rs decoding char, varchar, longchar, unichar, univarchar, text, unitext, image, binary, and varbinary values."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t09"
read_set:
  - "src/rs/vertebra-sybase/src/codecs/mod.rs::SybaseColumnMeta"
files:
  - src/rs/vertebra-sybase/src/codecs/text.rs
  - src/rs/vertebra-sybase/src/codecs/mod.rs
tests:
  - src/rs/vertebra-sybase/src/codecs/text.rs
estimated_loc: 240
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
  - id: mssql-codecs
    resource: src/rs/vertebra-mssql/src/codecs.rs
    title: "Reference column metadata, cell value enum, and cell_to_py"
  - id: research-dossier
    resource: .agents/bundles/specs/native-drivers-expansion/research/native-drivers-for-remaining-engines_20261205.md
    title: "Feasibility dossier for pure-Rust companion driver wheels"
tags:
  - sybase
  - rust
  - codecs
  - unicode
---

# Implement Sybase character, unicode, LOB, and binary codecs

## Objective & Scope Boundary

Decode character, UTF-16LE unicode, LOB, and binary values, with inline tests. Add `pub mod text;` to `codecs/mod.rs`. [^mssql-codecs] [^research-dossier]

## Bounded Read Manifest

- `src/rs/vertebra-sybase/src/codecs/mod.rs::SybaseColumnMeta`

## Contracts & Edge Cases

- `Char` and `VarChar`: 1-byte length, `0` is null; strict UTF-8 (session charset `utf8`), invalid bytes return `SybaseError::data`. A single space stays `" "`.
- `LongChar`: 4-byte LE length, `0` is null.
- `LongBinary`: 4-byte LE length, `0` is null. When `is_unicode_binary()` (usertype `34` `unichar`, `35` `univarchar`), decode UTF-16LE and reject odd lengths or unpaired surrogates with `DataError`; otherwise return `Bytes`.
- `Binary` and `VarBinary`: 1-byte length, `0` is null.
- LOBs (`Text`, `UniText`, `Image`): 1-byte text pointer length (`0` is null), skip the pointer and the 8-byte timestamp, then a 4-byte LE data length and payload. `Text` decodes UTF-8, `UniText` decodes UTF-16LE, `Image` returns `Bytes` unless `is_unitext_image()` (usertype `36`), which decodes UTF-16LE.
- `UNITEXT` arrives as `IMAGE` with usertype `36` when the unitext capability is not negotiated; `t04` records which form the container sends and `t15` asserts it against the fixture.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| `unichar` | `LongBinary`, usertype `34`, UTF-16LE `"hé"` | `String("hé")` |
| Odd `univarchar` | usertype `35`, 3 bytes | `Err(Data)` |
| `TEXT` null | Pointer length `0` | `Null` |
| `UNITEXT` | Pointer `16`, timestamp, UTF-16LE `"ok"` | `String("ok")` |
| `UNITEXT` as `IMAGE` | `Image`, usertype `36`, UTF-16LE `"ok"` | `String("ok")` |
| Invalid UTF-8 | `VarChar` `[0xFF]` | `Err(Data)` |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --lib codecs::text:: --quiet
```

## Acceptance Criteria

- [ ] `unichar`, `univarchar`, `text`, `unitext`, and `image` decode with null handling.
- [ ] `IMAGE` with usertype `36` decodes as unicode text.
- [ ] `cargo test --lib codecs::text::` passes with all six matrix rows.

[^mssql-codecs]: `src/rs/vertebra-mssql/src/codecs.rs` — Reference column metadata, cell value enum, and cell_to_py.
[^research-dossier]: `.agents/bundles/specs/native-drivers-expansion/research/native-drivers-for-remaining-engines_20261205.md` — Feasibility dossier for pure-Rust companion driver wheels.
