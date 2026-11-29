---
type: Task
id: native-hot-paths:ch12:t01
chapter_id: ch12-a2a-native-grpc
title: Move the gRPC wire codec to vertebra-core
description: Relocate gRPC status, frame, percent-encoding, and timeout code into vertebra-core so the PyO3 crate can use it, with vertebra-http re-exporting the same names.
status: draft
state: completed
priority: high
verification_strategy: existing-rust-tests-unchanged-plus-core-tests
worksheet_format: compact
depends_on: []
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch12-a2a-native-grpc/spec.md
  - src/rs/vertebra-http/src/grpc.rs
  - src/rs/vertebra-http/tests/it/grpc_wire.rs
  - src/rs/vertebra-core/src/lib.rs
  - src/rs/vertebra-core/src/ipc.rs
  - src/rs/vertebra-core/Cargo.toml
files:
  - src/rs/vertebra-core/src/grpc.rs
  - src/rs/vertebra-core/src/lib.rs
  - src/rs/vertebra-http/src/grpc.rs
tests:
  - src/rs/vertebra-core/src/grpc.rs
  - src/rs/vertebra-http/tests/it/grpc_wire.rs
estimated_loc: 120
plan_revision: 1
plan_commit: null
commit: f77a6fe2
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch12-a2a-native-grpc/spec.md
    title: Chapter spec section 2.2
tags: [grpc, rust, vertebra-core]
---
# Move the gRPC wire codec to vertebra-core

## Objective & Scope Boundary

`vertebra-py` depends on `vertebra-core` and not on `vertebra-http`. The codec that t02 needs sits in `vertebra-http/src/grpc.rs`. Move the items that use no `http` or `hyper` type into a new `vertebra_core::grpc` module. Leave `is_grpc_request`, `GrpcWireFormat`, `build_grpc_trailers`, `build_grpc_response_with_trailers`, `build_grpc_trailers_only_response`, and the vector re-exports in `vertebra-http`. Change no behavior and no public path of `vertebra_http::grpc`. Contracts are fixed in the chapter spec. [^chapter-spec]

## Bounded Read Manifest

- `src/rs/vertebra-http/src/grpc.rs` — the source of every moved item.
- `src/rs/vertebra-http/tests/it/grpc_wire.rs` — imports that must keep compiling without edits.
- `src/rs/vertebra-core/src/lib.rs` — where `pub mod grpc;` is declared.

## Contracts & Edge Cases

Moved to `vertebra_core::grpc`, bodies unchanged: `GRPC_HEADER_LEN`, `DEFAULT_MAX_GRPC_MESSAGE_SIZE`, `GrpcStatus` with `from_u8`, `as_u8`, `as_code_str`, `as_str`, `GrpcFrame`, `GrpcError` with `status`, `encode_grpc_frame`, `decode_grpc_frames`, `percent_encode_grpc_message`, `percent_decode_grpc_message`, `parse_grpc_timeout`.

`vertebra_http::grpc` adds `pub use vertebra_core::grpc::{...}` for those names, next to the existing `pub use vertebra_core::ipc::FLAG_TRAILERS`. `vertebra-core` already depends on `bytes` and `thiserror`; add no dependency.

- `percent_encode_grpc_message` keeps encoding space and `%`.
- `parse_grpc_timeout` keeps the 1 to 8 digit limit and the six units.

## Test Matrix

| Test | Location | Asserts |
| --- | --- | --- |
| `grpc_status_round_trips_all_codes` | `vertebra-core/src/grpc.rs` `mod tests` | `from_u8(as_u8(s)) == s` for 0 through 16; 17 is `None` |
| `percent_encoding_round_trips_utf8` | same | Non-ASCII and `%` survive encode then decode |
| `timeout_rejects_nine_digits` | same | `parse_grpc_timeout("123456789S")` is `InvalidTimeout` |
| Existing `grpc_wire` tests | `vertebra-http/tests/it/grpc_wire.rs` | Pass with no source edit |

## Verification

```bash
cargo test -p vertebra-core grpc
cargo test -p vertebra-http grpc_wire
cargo clippy -p vertebra-core -p vertebra-http --features tls,http3,compression,gcp -- -D warnings
```

Use targeted `cargo test -p` commands, not `make rs-test`, so parallel work keeps its SHM segments.

## Acceptance Criteria

- `vertebra_core::grpc` compiles with no `http` or `hyper` import.
- `git diff` shows no change under `src/rs/vertebra-http/tests`.
- All three commands above pass.
- No timing change is expected; this task moves code and has no hot-path measurement.

## Notes & Discoveries

Done. `src/rs/vertebra-core/src/grpc.rs` holds the moved items with unchanged bodies and no `http` or `hyper` import; `vertebra_http::grpc` re-exports them beside `FLAG_TRAILERS`. `src/rs/vertebra-http/tests` is unchanged. A fourth core test, `frames_round_trip_and_keep_partial_tail`, covers framing.

Verification: `cargo test -p vertebra-core grpc` (4 grpc tests pass), `cargo test -p vertebra-http --test it grpc_wire` (7 pass), clippy for `vertebra-core`, `vertebra-http`, `vertebra-py` with `tls,http3,compression` clean.

[^chapter-spec]: [Chapter spec](../spec.md).
