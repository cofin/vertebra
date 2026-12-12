---
type: Task
id: "ch06:t41"
chapter_id: ch06-monolith-rewrites
title: "Deferred: merged into ch06:t40 (vertebra-http/src/config/{allowed_hosts,mounts}.rs)"
description: "Merged into ch06:t40 (240 combined LOC) so vertebra-http/src/config.rs splits into config/{mod,allowed_hosts,mounts,tests}.rs in a single worker job."
worksheet_format: compact
status: stable
state: deferred
deferred_by: user
deferred_reason: "Consolidated into sibling task during plan review"
priority: low
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/rs/vertebra-http/src/config.rs:1-60"
  - "src/rs/vertebra-http/src/config.rs:195-245"
files: []
tests: []
estimated_loc: 0
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: http-config
    resource: "repo:src/rs/vertebra-http/src/config.rs::CompiledAllowedHosts"
    title: "Allowed hosts and mount offload config structs"
tags:
  - refactoring
  - rust
  - http
  - modularity
---

# Task ch06:t41 — Deferred: merged into ch06:t40 (vertebra-http/src/config/{allowed_hosts,mounts}.rs)

## Objective & Scope Boundary

Extracting `config/allowed_hosts.rs` and `config/mounts.rs` from `src/rs/vertebra-http/src/config.rs` has been merged into `ch06:t40` (`tasks/t40-http-config-mod-and-tests.md`, 240 combined LOC)[^http-config]. This worksheet remains `state: deferred` with empty `files:` and `tests:` so no separate worker job is scheduled.

## Bounded Read Manifest

- `src/rs/vertebra-http/src/config.rs:1-60` — owned by `ch06:t40`.
- `src/rs/vertebra-http/src/config.rs:195-245` — owned by `ch06:t40`.

## Contracts & Edge Cases

- No changes are performed under `ch06:t41`; execute `ch06:t40` instead.

## Test Matrix

- Covered directly in `ch06:t40` (`cargo test -p vertebra-http --features tls,http3,compression config::tests`).

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --tests
```

## Acceptance Criteria

- `ch06:t40` delivers and verifies the complete `vertebra-http/src/config/{mod,allowed_hosts,mounts,tests}.rs` split.
