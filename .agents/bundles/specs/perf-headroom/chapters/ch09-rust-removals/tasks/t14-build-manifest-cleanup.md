---
type: Task
id: "perf-headroom:ch09:t14"
chapter_id: ch09-rust-removals
title: Remove tokio-test and [profile.ci]
description: Delete the unused tokio-test dev-dependency and the unused ci cargo profile, refresh Cargo.lock, correct the workflow chapter, and confirm the compression feature still builds on both crates that declare it.
status: stable
state: pending
priority: P3
verification_strategy: static_check
worksheet_format: compact
depends_on: []
read_set:
  - src/rs/Cargo.toml
  - src/rs/vertebra-http/Cargo.toml
  - src/rs/vertebra-core/Cargo.toml
  - .agents/bundles/knowledge/workflow.md
files:
  - src/rs/vertebra-http/Cargo.toml
  - src/rs/Cargo.toml
  - src/rs/Cargo.lock
  - .agents/bundles/knowledge/workflow.md
tests: []
estimated_loc: 30
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: workspace-cargo
    resource: repo:src/rs/Cargo.toml
    title: "Workspace profiles"
  - id: http-cargo
    resource: repo:src/rs/vertebra-http/Cargo.toml
    title: "vertebra-http features and dev-dependencies"
  - id: core-cargo
    resource: repo:src/rs/vertebra-core/Cargo.toml
    title: "vertebra-core features"
  - id: workflow
    resource: repo:.agents/bundles/knowledge/workflow.md
    title: "Reusable actions and profiles bullet"
tags: [cleanup, build, cargo]
---

# ch09:t14 — Remove tokio-test and [profile.ci]

## Objective & Scope Boundary

`vertebra-http` declares `tokio-test = "0.4"` as a dev-dependency that no source, test, or benchmark imports.[^http-cargo] The workspace declares `[profile.ci]`, which no make target, workflow, action, or tool selects; CI wheels build with `--profile dev`.[^workspace-cargo] Both go (R9.6), and the workflow chapter stops describing the profile (R9.7).[^workflow]

The task also proves R9.2: the `compression` feature lines in `vertebra-core` and `vertebra-http` stay byte-identical and still build.[^core-cargo]

`[profile.release]` and its values belong to ch11 and stay untouched. ch01 edits `workflow.md` first in the stack; this task rebases its sentence on ch01's text and changes only the profiles bullet. ch11 later edits the same bullet.

## Bounded Read Manifest

- `src/rs/Cargo.toml`: the `[profile.ci]` table.
- `src/rs/vertebra-http/Cargo.toml`: `[features]` and `[dev-dependencies]`.
- `src/rs/vertebra-core/Cargo.toml`: `[features]`.
- `.agents/bundles/knowledge/workflow.md`: the "Reusable Actions & Profiles" bullet.

## Contracts & Edge Cases

Searches that must return nothing before the edit, apart from the declarations themselves and the workflow bullet:

```bash
grep -rn 'tokio_test\|tokio-test' src/rs --include='*.rs' --include='*.toml'
grep -rn -- '--profile ci\|--profile=ci\|CARGO_PROFILE_CI\|profile\.ci\|target/ci/' Makefile .github tools src/rs pyproject.toml
```

If either finds another user, keep that entry and record the hit in the commit body. `docs/changelog/` may mention `[profile.ci]`; that is release history and stays.

Edits:

- Delete the `tokio-test     = "0.4"` line.
- Delete the whole `[profile.ci]` table and the blank line after it.
- Run `(cd src/rs && cargo metadata --format-version 1 > /dev/null)` so `Cargo.lock` drops packages only `tokio-test` pulled in. The lock diff may only remove entries.
- In `workflow.md`, the bullet keeps its first sentence and says `src/rs/Cargo.toml` defines `[profile.release]` (`lto = "thin"`, `codegen-units = 4`). Leave the release values as written; ch11 decides them.

The `compression` lines stay exactly as they are:

```toml
compression = ["dep:lz4_flex", "dep:zstd"]        # vertebra-core
compression = ["vertebra-core/compression"]       # vertebra-http
```

## Test Matrix

No test changes. The build commands below are the proof for R9.2 and R9.6.

## Verification

```bash
source .tmp/bench-env.sh
(cd src/rs && cargo metadata --format-version 1 --no-deps > /dev/null \
  && cargo check -q -p vertebra-core --no-default-features --features compression \
  && cargo check -q -p vertebra-http --features compression \
  && cargo check -q -p vertebra-http --features tls,http3,compression \
  && cargo test -q -p vertebra-http --features tls,compression --test it --no-run)
git diff --stat -- src/rs/Cargo.lock
flow okf validate
```

`--no-run` builds the integration test binary without running it, so no interpreter variables are needed. No artifact is rebuilt.

## Acceptance Criteria

- Every Verification command passes, and `flow okf validate` reports no finding for `workflow.md`.
- `git diff src/rs/Cargo.lock` shows only removed lines.
- `git diff src/rs/vertebra-core/Cargo.toml` is empty, and the `vertebra-http` `[features]` table is unchanged.

[^workspace-cargo]: repo:src/rs/Cargo.toml
[^http-cargo]: repo:src/rs/vertebra-http/Cargo.toml
[^core-cargo]: repo:src/rs/vertebra-core/Cargo.toml
[^workflow]: repo:.agents/bundles/knowledge/workflow.md
