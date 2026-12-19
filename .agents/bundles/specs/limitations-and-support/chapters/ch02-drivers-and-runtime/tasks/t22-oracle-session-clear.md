---
type: Task
id: "t22"
chapter_id: ch02-drivers-and-runtime
title: "Support explicit session attribute clearing in vertebra-oracle"
description: "Allow clearing staged Oracle TTC session attributes cleanly when returning pooled sessions."
status: stable
state: completed
priority: 1
depends_on: []
worksheet_format: compact
verification_strategy: regression_tdd
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
commit: 2e5df178
claimed_by: null
claimed_at: null
estimated_loc: 65
read_set:
  - "src/rs/vertebra-oracle/src/client/worker.rs:1895-1935"
  - "src/py/vertebra/_oracle.pyi:199-210"
files:
  - "src/rs/vertebra-oracle/src/client/worker.rs"
tests:
  - "src/rs/vertebra-oracle/src/client/worker.rs"
---
# Support explicit session attribute clearing in vertebra-oracle

## Objective & Scope Boundary

Fix `stage_session_attrs` in `vertebra-oracle` so passing empty strings (or explicit clear calls) resets staged TTC attributes rather than silently no-oping when pooled sessions return.

## Bounded Read Manifest

- `src/rs/vertebra-oracle/src/client/worker.rs:1895-1935`
- `src/py/vertebra/_oracle.pyi:199-210`

## Contracts & Edge Cases

`stage_session_attrs` (`worker.rs:1897-1924`) currently ignores `None` fields and returns early when all 4 arguments are `None`. Ensure clearing staged `client_identifier`, `module`, `action`, and `ecid` via `""` stages empty-string resets flushed on the next statement so `OracleSessionManager` (`ch04:t19`) clears pooled connections reliably.

## Test Matrix

Unit test staging non-empty attrs followed by clearing via `""` and verifying `pending_session_attrs()` reflects the cleared values.

## Verification

```sh
cargo test -q --manifest-path src/rs/Cargo.toml -p vertebra-oracle worker
gmake dev-ext EXT=oracle
```

## Acceptance Criteria

- [ ] Clearing staged Oracle session attributes flushes empty resets cleanly.
