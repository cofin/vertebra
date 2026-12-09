---
type: Task
id: "ch01-naming-sweep:t04"
chapter_id: ch01-naming-sweep
title: "Rename OracleClientConfig in vertebra-oracle and _TokenDoneCallback in vertebra-resp"
description: "Rename NativeOracleConfig to OracleClientConfig across all 9 vertebra-oracle Rust modules and rename _RespTokenDoneCallback to _TokenDoneCallback in vertebra-resp."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/rs/vertebra-oracle/src/config.rs:245-275"
  - "src/rs/vertebra-oracle/src/config.rs:510-530"
  - "src/rs/vertebra-oracle/src/lib.rs:25-50"
  - "src/rs/vertebra-oracle/src/client/py.rs:15-45"
  - "src/rs/vertebra-oracle/src/client/worker.rs:18-45"
  - "src/rs/vertebra-oracle/src/dialer.rs:10-40"
  - "src/rs/vertebra-oracle/src/notify.rs:15-40"
  - "src/rs/vertebra-oracle/src/pool.rs:12-40"
  - "src/rs/vertebra-oracle/src/seps.rs:20-50"
  - "src/rs/vertebra-resp/src/config.rs:255-275"
files:
  - src/rs/vertebra-oracle/src/config.rs
  - src/rs/vertebra-oracle/src/lib.rs
  - src/rs/vertebra-oracle/src/client/py.rs
  - src/rs/vertebra-oracle/src/client/worker.rs
  - src/rs/vertebra-oracle/src/cursor/tests.rs
  - src/rs/vertebra-oracle/src/dialer.rs
  - src/rs/vertebra-oracle/src/notify.rs
  - src/rs/vertebra-oracle/src/pool.rs
  - src/rs/vertebra-oracle/src/seps.rs
  - src/rs/vertebra-resp/src/config.rs
tests: []
estimated_loc: 76
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-oracle-cfg
    resource: src/rs/vertebra-oracle/src/config.rs
    title: "Oracle client configuration struct"
  - id: src-resp-cfg
    resource: src/rs/vertebra-resp/src/config.rs
    title: "RESP token done callback pyclass"
tags:
  - naming
  - rust
  - oracle
  - resp
---

# Task t04 — Rename OracleClientConfig in vertebra-oracle and _TokenDoneCallback in vertebra-resp

## Objective & Scope Boundary

Rename `NativeOracleConfig` -> `OracleClientConfig` across all nine Rust files in `src/rs/vertebra-oracle/src/` [^src-oracle-cfg] and rename `_RespTokenDoneCallback` -> `_TokenDoneCallback` in `src/rs/vertebra-resp/src/config.rs` [^src-resp-cfg] with zero aliases.

## Bounded Read Manifest

- `src/rs/vertebra-oracle/src/config.rs:245-275` and `src/rs/vertebra-oracle/src/config.rs:510-530` — struct definition and `Debug` implementation (`debug_struct`).
- `src/rs/vertebra-oracle/src/lib.rs:25-50` — crate export list.
- `src/rs/vertebra-oracle/src/client/py.rs:15-45` and `src/rs/vertebra-oracle/src/client/worker.rs:18-45` — client and worker config bindings.
- `src/rs/vertebra-oracle/src/dialer.rs:10-40`, `src/rs/vertebra-oracle/src/notify.rs:15-40`, `src/rs/vertebra-oracle/src/pool.rs:12-40`, `src/rs/vertebra-oracle/src/seps.rs:20-50` — internal crate callers.
- `src/rs/vertebra-resp/src/config.rs:255-275` — `pyclass` `name = "_RespTokenDoneCallback"`.

## Contracts & Edge Cases

- Replace every occurrence of `NativeOracleConfig` with `OracleClientConfig` across all nine `vertebra-oracle` source and inline test files, including `f.debug_struct("OracleClientConfig")` at `config.rs:518` and doc comments.
- In `src/rs/vertebra-resp/src/config.rs:261`, update `name = "_RespTokenDoneCallback"` to `name = "_TokenDoneCallback"`.
- Rebuild `oracle`, `redis`, and `valkey` extensions after editing so `vertebra-resp` changes propagate into both RESP extensions.

## Test Matrix

- Rust workspace tests for `vertebra-oracle` and `vertebra-resp` (covering `Debug` redaction, SEPS, dialer, pool, notify, and cursor tests).
- Clippy check on `vertebra-oracle` and `vertebra-resp` with `-D warnings`.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-oracle -p vertebra-resp -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-oracle -p vertebra-resp --all-targets -- -D warnings
make dev-ext EXT=oracle
make dev-ext EXT=redis
make dev-ext EXT=valkey
```

## Acceptance Criteria

- Zero occurrences of `NativeOracleConfig` remain in `src/rs/vertebra-oracle/`.
- Zero occurrences of `_RespTokenDoneCallback` remain in `src/rs/vertebra-resp/`.
- All verification commands exit `0`.

[^src-oracle-cfg]: `src/rs/vertebra-oracle/src/config.rs` — Oracle client configuration struct.
[^src-resp-cfg]: `src/rs/vertebra-resp/src/config.rs` — RESP token done callback pyclass.
