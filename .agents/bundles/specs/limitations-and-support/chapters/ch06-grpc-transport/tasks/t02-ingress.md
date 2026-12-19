---
type: Task
id: "t02"
chapter_id: ch06-grpc-transport
title: "Keep Web bodies out of native decoding"
description: "Keep Web bodies out of native decoding."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set: ["src/rs/vertebra-http/src/grpc.rs::is_grpc_request","src/rs/vertebra-http/src/response/intercepts.rs:623-642","src/rs/vertebra-http/src/response/mod.rs:535-548"]
files: ["src/rs/vertebra-http/src/grpc.rs","src/rs/vertebra-http/src/response/intercepts.rs"]
tests: ["src/rs/vertebra-http/tests/it/grpc_wire.rs"]
estimated_loc: 100
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 2
claimed_by: null
claimed_at: null
commit: "616c5600"
sources:
  - id: seam
    resource: "repo:src/rs/vertebra-http/src/grpc.rs::is_grpc_request"
    title: "is_grpc_request"
tags: [grpc, compatibility]
---
# Keep Web bodies out of native decoding

## Objective & Scope Boundary

Keep Web bodies out of native decoding. Limit edits to the listed modules and their regression test.[^seam]

## Bounded Read Manifest

- `src/rs/vertebra-http/src/grpc.rs::is_grpc_request`
- `src/rs/vertebra-http/src/response/intercepts.rs:623-642`
- `src/rs/vertebra-http/src/response/mod.rs:535-548`

## Contracts & Edge Cases

Share `is_native_grpc_content_type(value: &str) -> bool` across POST checks. Strip parameters and whitespace and compare case insensitively. Exclude grpc-web-text and grpc-web before matching application/grpc or a plus suffix. Leave Web bodies and timeout handling to mounted HTTP dispatch. Keep HTTP payload limits.

## Test Matrix

Check native plain, JSON, proto and msgpack, both Web forms with parameters, GET and near misses. Preserve native timeout status.

## Verification

Run the focused checks from the repository root.

```sh
cargo test --quiet --manifest-path src/rs/Cargo.toml -p vertebra-http --test it grpc_wire
```

## Acceptance Criteria

- [x] Check native plain, JSON, proto and msgpack, both Web forms with parameters, GET and near misses.
- [x] All listed cases pass through the public interface. Report skipped dependencies separately.
