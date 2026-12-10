---
type: Task
id: "ch05-dead-code-deslop-and-hygiene:t02"
chapter_id: ch05-dead-code-deslop-and-hygiene
title: "Remove verified Rust dead code in vertebra-py, vertebra-resp, and vertebra-http"
description: "Delete unused db_exception_types, build_script_exec_args, and handle_h3_request functions along with newly unused imports."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/rs/vertebra-py/src/errors.rs:305-325"
  - "src/rs/vertebra-resp/src/py_commands.rs:1-25"
  - "src/rs/vertebra-resp/src/py_commands.rs:155-180"
  - "src/rs/vertebra-http/src/http3.rs:1-20"
  - "src/rs/vertebra-http/src/http3.rs:835-875"
files:
  - src/rs/vertebra-py/src/errors.rs
  - src/rs/vertebra-resp/src/py_commands.rs
  - src/rs/vertebra-http/src/http3.rs
tests: []
estimated_loc: 45
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-py-errors
    resource: src/rs/vertebra-py/src/errors.rs
    title: "PyO3 exception type cache"
  - id: src-resp-commands
    resource: src/rs/vertebra-resp/src/py_commands.rs
    title: "RESP command argument builders"
  - id: src-http3
    resource: src/rs/vertebra-http/src/http3.rs
    title: "HTTP/3 QUIC request handler"
tags:
  - dead-code
  - rust
  - http3
  - resp
completed_at: 2026-12-09T23:37:04Z
blocked_reason: null
---

# Task t02: Remove Rust Dead Code in Core, RESP, and HTTP Crates

## Objective & Scope Boundary

Remove three verified unused public Rust functions from `REQ-13`: `db_exception_types` [^src-py-errors], `build_script_exec_args` [^src-resp-commands], and `handle_h3_request` [^src-http3]. Do not modify `handle_h3_request_with_peer`, `exception_types`, or `build_script_exec_cmd` in `client.rs`.

## Bounded Read Manifest

- `src/rs/vertebra-py/src/errors.rs:305-325` — `all_exception_types`, unused `db_exception_types`, and live `exception_types`.
- `src/rs/vertebra-resp/src/py_commands.rs:1-25` — imports including `build_script_exec_cmd`.
- `src/rs/vertebra-resp/src/py_commands.rs:155-180` — unused `build_script_exec_args` wrapper.
- `src/rs/vertebra-http/src/http3.rs:1-20` — `Ipv4Addr` and `SocketAddr` imports.
- `src/rs/vertebra-http/src/http3.rs:835-875` — unused `handle_h3_request` wrapper and live `handle_h3_request_with_peer`.

## Contracts & Edge Cases

- In `src/rs/vertebra-py/src/errors.rs`, delete `pub fn db_exception_types` (lines 315–318). Keep `DbExceptionTypes` and `AllExceptionTypes` fields intact because module registration reads `all.db.*`.
- In `src/rs/vertebra-resp/src/py_commands.rs`, delete `pub fn build_script_exec_args` (lines 163–172) and remove `build_script_exec_cmd` from the `use` list at line 13.
- In `src/rs/vertebra-http/src/http3.rs`, delete `pub async fn handle_h3_request` (lines 838–866) and drop the now-unused `Ipv4Addr` import from line 9 while keeping `SocketAddr`.
- Verify Clippy passes both with `--features vertebra-resp/pyo3,tls,http3,compression,gcp` and default features without unused-import warnings.

## Test Matrix

| Case | Target | Observable Assertion |
| :--- | :--- | :--- |
| Exception registration intact | `cargo test -p vertebra-py` | Existing `errors` unit tests verify `DatabaseError` hierarchy registration succeeds. |
| RESP command builders intact | `cargo test -p vertebra-resp --features vertebra-resp/pyo3` | All RESP command, `py_commands`, and script execution tests compile and pass with zero warnings. |
| HTTP/3 peer request handling intact | `cargo test -p vertebra-http --features tls,http3,compression` | All HTTP/3 unit tests pass and `clippy --all-targets -D warnings` succeeds. |

## Verification

Run targeted Rust tests and Clippy without calling `make rs-test`:

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py -p vertebra-resp --features vertebra-resp/pyo3 -q
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-py -p vertebra-resp -p vertebra-http --all-targets --features vertebra-resp/pyo3,tls,http3,compression,gcp -- -D warnings
```

## Acceptance Criteria

- [ ] `db_exception_types`, `build_script_exec_args`, and `handle_h3_request` are deleted.
- [ ] Unused imports (`build_script_exec_cmd` in `py_commands.rs`, `Ipv4Addr` in `http3.rs`) are removed.
- [ ] Targeted `cargo test` and `cargo clippy -- -D warnings` (with `vertebra-resp/pyo3`) pass with zero warnings.

[^src-py-errors]: `src/rs/vertebra-py/src/errors.rs` — PyO3 exception type cache.
[^src-resp-commands]: `src/rs/vertebra-resp/src/py_commands.rs` — RESP command argument builders.
[^src-http3]: `src/rs/vertebra-http/src/http3.rs` — HTTP/3 QUIC request handler.
