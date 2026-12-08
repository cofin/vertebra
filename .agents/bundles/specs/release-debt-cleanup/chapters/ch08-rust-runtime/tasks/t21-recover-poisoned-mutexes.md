---
type: Task
id: "ch08-rust-runtime:t21"
chapter_id: ch08-rust-runtime
title: "Recover poisoned mutexes in all runtime crates"
description: "PA-22: replace production .lock()/.read()/.write() calls that unwrap or expect with unwrap_or_else(PoisonError::into_inner) across vertebra-core, vertebra-http, vertebra-py, vertebra-bundler, and vertebra-storage."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: regression_tdd
depends_on:
  - "ch08-rust-runtime:t01"
  - "ch08-rust-runtime:t04"
  - "ch08-rust-runtime:t08"
  - "ch08-rust-runtime:t12"
  - "ch08-rust-runtime:t13"
  - "ch08-rust-runtime:t15"
  - "ch08-rust-runtime:t18"
  - "ch08-rust-runtime:t20"
read_set:
  - "src/rs/vertebra-http/src/realtime.rs"
  - "src/rs/vertebra-core/src/bridge.rs"
files:
  - src/rs/vertebra-bundler/src/ssr.rs
  - src/rs/vertebra-core/src/bridge.rs
  - src/rs/vertebra-core/src/channel.rs
  - src/rs/vertebra-core/src/gcp_auth/cache.rs
  - src/rs/vertebra-core/src/logger.rs
  - src/rs/vertebra-core/src/notify.rs
  - src/rs/vertebra-core/src/outbound/client.rs
  - src/rs/vertebra-core/src/outbound/sigv4.rs
  - src/rs/vertebra-core/src/outbound/testing.rs
  - src/rs/vertebra-core/src/py_async.rs
  - src/rs/vertebra-core/src/transport/mod.rs
  - src/rs/vertebra-http/src/access_log.rs
  - src/rs/vertebra-http/src/dispatcher/bridge.rs
  - src/rs/vertebra-http/src/dispatcher/shm.rs
  - src/rs/vertebra-http/src/dispatcher/shm_reader.rs
  - src/rs/vertebra-http/src/main.rs
  - src/rs/vertebra-http/src/pubsub.rs
  - src/rs/vertebra-http/src/sse.rs
  - src/rs/vertebra-http/src/workers/supervisor.rs
  - src/rs/vertebra-py/src/agent.rs
  - src/rs/vertebra-py/src/rsgi/http.rs
  - src/rs/vertebra-py/src/telemetry.rs
  - src/rs/vertebra-py/src/transport.rs
  - src/rs/vertebra-py/src/wsgi/pool.rs
  - src/rs/vertebra-py/src/wsgi/runner.rs
  - src/rs/vertebra-storage/src/store/engine.rs
  - CHANGELOG.md
tests:
  - src/rs/vertebra-core/src/bridge.rs
  - src/rs/vertebra-http/src/dispatcher/tests.rs
estimated_loc: 250
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
last_verified_at: "2026-12-06T09:25:00Z"
last_verified_commit: 253bdea8
verification_evidence: "PA-22 poisoned mutex recovery across 5 runtime crates, 0 production lock unwraps, 35 bridge + 11 notify tests pass"
updated_at: "2026-12-06T09:25:00Z"
commit: 253bdea8
sources:
  - id: scout-rust-runtime
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md
    title: "Scout audit: Rust Runtime Crates (finding 8)"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Owner Approval Register row PA-22"
tags:
  - rust
  - consistency
  - concurrency
  - public-change
---

# Recover poisoned mutexes in all runtime crates

## Objective & Scope Boundary

The runtime crates mix three poison styles: `.lock().unwrap()`, `.lock().expect(..)`, and `unwrap_or_else(PoisonError::into_inner)` [^scout-rust-runtime]. PA-22 picks recovery everywhere [^root-spec]. Class: `behavior_change`, public: a thread that panicked while holding a lock no longer turns every later lock into a panic. Driver crates are `ch09-rust-drivers` scope.

## Bounded Read Manifest

- `vertebra-http/src/realtime.rs` and `vertebra-core/src/bridge.rs` show the target form.
- The `files:` list comes from `grep -rlE '\.(lock|read|write)\(\)\.(unwrap\(\)|expect\()'` at plan time, with split paths applied. Re-run the grep at start; paths moved by `t14` to `t18` resolve to their new files.

## Contracts & Edge Cases

- Production code only. In-file `#[cfg(test)]` modules, `tests/`, and `benches/` keep `.unwrap()`.
- Target form: `.lock().unwrap_or_else(PoisonError::into_inner)`, with `use std::sync::PoisonError;` at the top of the file. Same for `RwLock::read` and `write`.
- No helper trait or wrapper function; `ch09` applies the same inline form.
- `parking_lot` locks (no poisoning) are untouched.
- Do not change lock scope, lock order, or the `#[allow(clippy::await_holding_lock)]` sites.
- `dispatcher/shm.rs` correlation shard locks sit on the hot path; `unwrap_or_else` with a fn pointer compiles to the same fast path. Run `make bench-micro` before and after.
- PyO3 crates: run `make dev-ext EXT=core`, `EXT=storage`, and `EXT=bundler`, then the three stubtests.
- Add a `CHANGELOG.md` entry: runtime crates recover poisoned locks instead of panicking.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Poison recovery | New test in `bridge.rs`: a thread panics while holding the bridge lock, then a second caller locks | Second caller proceeds without panic. |
| No panicking locks | `grep -rnE '\.(lock\|read\|write)\(\)\.(unwrap\(\)\|expect\()'` over production sections of the five crates | No hits. |
| Dispatcher | `cargo test -p vertebra-http dispatcher` | Pass. |
| Stubs | Three stubtest runs | Pass. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --lib --quiet -- bridge
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http dispatcher --quiet
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-py -p vertebra-storage -p vertebra-bundler --all-targets --quiet
uv run --no-sync python -m mypy.stubtest vertebra._vertebra vertebra._storage vertebra._bundler
```

## Acceptance Criteria

- No production lock call in the five crates unwraps or expects.
- The poison-recovery test passes, bench numbers are recorded, and the CHANGELOG entry exists.

[^scout-rust-runtime]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md` — Scout audit: Rust Runtime Crates (finding 8).
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Owner Approval Register row PA-22.
