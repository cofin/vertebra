---
type: Task
id: "ch06:t40"
chapter_id: ch06-monolith-rewrites
title: "Split vertebra-http/src/config.rs into config/{mod,allowed_hosts,mounts,tests}.rs"
description: "Convert vertebra-http/src/config.rs into config/mod.rs, extract allowed-host matching into config/allowed_hosts.rs, mount/offload structs into config/mounts.rs, and the inline #[cfg(test)] suite into config/tests.rs in one cohesive job."
worksheet_format: compact
status: stable
state: in_progress
priority: medium
verification_strategy: characterization
depends_on:
  - "ch06:t39"
read_set:
  - "src/rs/vertebra-http/src/config.rs:1-60"
  - "src/rs/vertebra-http/src/config.rs:195-245"
  - "src/rs/vertebra-http/src/config.rs:1160-1195"
files:
  - src/rs/vertebra-http/src/config.rs
  - src/rs/vertebra-http/src/config/mod.rs
  - src/rs/vertebra-http/src/config/allowed_hosts.rs
  - src/rs/vertebra-http/src/config/mounts.rs
  - src/rs/vertebra-http/src/config/tests.rs
tests:
  - src/rs/vertebra-http/src/config/tests.rs
estimated_loc: 240
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: http-config
    resource: "repo:src/rs/vertebra-http/src/config.rs::ServerConfig"
    title: "HTTP server configuration, allowed hosts, and mount offload structs"
tags:
  - refactoring
  - rust
  - http
  - modularity
---

# Task ch06:t40 — Split vertebra-http/src/config.rs into config/{mod,allowed_hosts,mounts,tests}.rs

## Objective & Scope Boundary

Convert `src/rs/vertebra-http/src/config.rs` into `src/rs/vertebra-http/src/config/{mod,allowed_hosts,mounts,tests}.rs` in a single pass (incorporating deferred `ch06:t41`), preserving all upstream `ch01` mTLS and `WsMountConfig` parsing logic and every `vertebra_http::config::*` export[^http-config].

## Bounded Read Manifest

- `src/rs/vertebra-http/src/config.rs:1-60` — imports and `StaticMountConfig` / mount offload structs.
- `src/rs/vertebra-http/src/config.rs:195-245` — `AllowedHostsOffloadConfig`, `AllowedHostDecision`, and `CompiledAllowedHosts`.
- `src/rs/vertebra-http/src/config.rs:1160-1195` — boundary into `#[cfg(test)] mod tests`.

## Contracts & Edge Cases

- `src/rs/vertebra-http/src/config/allowed_hosts.rs`:
  - Own `AllowedHostsOffloadConfig`, `AllowedHostDecision`, `CompiledAllowedHosts`, `default_www_redirect`, `strip_www_prefix_ascii`, and `split_host_and_port`.
- `src/rs/vertebra-http/src/config/mounts.rs`:
  - Own `StaticMountConfig`, `OpenApiCacheConfig`, `RealtimeMountConfig`, `validate_realtime_mounts`, and `OffloadPlanPayload` (including `ch01` `WsMountConfig` and `mtls` fields, with `pub(super)` visibility where `ServerConfig::apply_offload_plan` reads fields).
- `src/rs/vertebra-http/src/config/tests.rs`:
  - Own the extracted 916-line `#[cfg(test)] mod tests` suite with `use super::*;`.
- `src/rs/vertebra-http/src/config/mod.rs`:
  - Declare `mod allowed_hosts;`, `mod mounts;`, and `#[cfg(test)] mod tests;`, re-export all public types from `allowed_hosts` and `mounts`, and retain `ServerConfig`, `Topology`, `WorkerConfig`, `TlsConfig`, `env_flag`, `compute_batcher_shard_count`, and `num_cpus`.
- Delete `src/rs/vertebra-http/src/config.rs` atomically.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Full `config::tests` | Run `cargo test -p vertebra-http --features tls,http3,compression config::tests` | All env-var, allowed-host, offload-plan, and mount tests pass |
| Clippy and formatting | Run file-scoped `rustfmt --edition 2024 --check` and `cargo clippy -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings` | Zero warnings |

## Verification

```bash
rustfmt --edition 2024 --check src/rs/vertebra-http/src/config/mod.rs src/rs/vertebra-http/src/config/allowed_hosts.rs src/rs/vertebra-http/src/config/mounts.rs src/rs/vertebra-http/src/config/tests.rs
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression config::tests -q
```

## Acceptance Criteria

- `config.rs` is deleted and replaced by `config/{mod,allowed_hosts,mounts,tests}.rs`.
- All `vertebra_http::config::*` exports stay identical and `rustfmt`, `cargo clippy`, and `config::tests` pass.
