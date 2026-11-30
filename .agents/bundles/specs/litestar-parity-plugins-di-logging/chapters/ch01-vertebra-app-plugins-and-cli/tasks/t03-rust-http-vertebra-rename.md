---
type: Task
id: "ch01-vertebra-app-plugins-and-cli:t03"
chapter_id: ch01-vertebra-app-plugins-and-cli
title: "Rename App to Vertebra in Rust vertebra-http"
description: "Update Python App attribute lookups in src/rs/vertebra-http/src/main.rs and dev_proxy.rs to Vertebra and migrate integration server tests."
worksheet_format: compact
status: draft
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch01-vertebra-app-plugins-and-cli:t02"
read_set:
  - "src/rs/vertebra-http/src/main.rs:60-80"
  - "src/rs/vertebra-http/src/main.rs:313-330"
  - "src/rs/vertebra-http/src/dev_proxy.rs:125-140"
  - "src/py/tests/integration/server/test_vertebra_server.py:1-60"
files:
  - src/rs/vertebra-http/src/main.rs
  - src/rs/vertebra-http/src/dev_proxy.rs
tests:
  - src/py/tests/integration/server/test_vertebra_server.py
estimated_loc: 35
plan_revision: 2
plan_commit: a62dae6
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-11-30T17:02:00Z"
updated_at: "2026-11-30T17:35:00Z"
sources:
  - id: vtb-http-main
    resource: src/rs/vertebra-http/src/main.rs::build_route_table_from_app
    title: "Rust vertebra-server Python App wrapping"
tags:
  - rust
  - vertebra-http
  - vertebra-app
commit: 713518f2
---

# t03: Rename App to Vertebra in Rust vertebra-http

## Objective & Scope Boundary

Update the Rust `vertebra-http` server binary so raw callable ASGI/WSGI/RSGI apps wrap in `vertebra.framework._app.Vertebra` instead of `App`. Update the warning text in `dev_proxy.rs` and migrate `test_vertebra_server.py` to `Vertebra`.

Out of scope: Rust logging or `AccessLogger` changes (Chapter 04).

## Bounded Read Manifest

- `src/rs/vertebra-http/src/main.rs:60-80` (`build_route_table_from_app` line 69)
- `src/rs/vertebra-http/src/main.rs:313-330` (`spawn_python_workers` line 319)
- `src/rs/vertebra-http/src/dev_proxy.rs:125-140` (isolation header warning text)
- `src/py/tests/integration/server/test_vertebra_server.py:1-60` (server integration test imports)

## Contracts & Edge Cases

- `src/rs/vertebra-http/src/main.rs`:
  - Line 61 comment: `/// Extract routes from a Python Vertebra app and build the Rust RouteTable.`
  - Line 69: `let wrapped = app_mod.getattr("Vertebra")?.call0()?;`
  - Line 319: `let wrapped = app_mod.getattr("Vertebra")?.call0()?;`
- `src/rs/vertebra-http/src/dev_proxy.rs`:
  - Line 132: update `"with the App policy"` to `"with the Vertebra policy"` and sync any matching `dev_proxy` unit test assertion.
- `src/py/tests/integration/server/test_vertebra_server.py`: replace `App` imports and instantiations with `Vertebra`.
- Edge case: verify `cargo build --manifest-path src/rs/Cargo.toml -p vertebra-http` compiles with both default and `--features tls,http3,compression,gcp` flags.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Rust unit & clippy check | `cargo test -p vertebra-http` | All `vertebra-http` Rust tests pass with zero warnings |
| Raw ASGI callable wrapping | `build_route_table_from_app` / `spawn_python_workers` on raw callable | Instantiates `Vertebra()` and mounts `/` without `AttributeError` |
| Integration test imports | `test_vertebra_server.py` | Imports and constructs `Vertebra` cleanly |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression,gcp -- -D warnings
uv run --no-sync ruff check src/py/tests/integration/server/test_vertebra_server.py
```

## Acceptance Criteria

- Zero `getattr("App")` references remain in `src/rs/`.
- `cargo test -p vertebra-http` and Clippy pass with zero warnings.
- `test_vertebra_server.py` uses `Vertebra` cleanly.
