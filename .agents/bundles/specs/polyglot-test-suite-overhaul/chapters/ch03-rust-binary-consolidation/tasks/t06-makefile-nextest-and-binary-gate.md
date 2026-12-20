---
type: Task
id: "ch03:t06"
chapter_id: ch03-rust-binary-consolidation
title: "Add cargo nextest auto-detection in Makefile rs-test and verify 17-binary gate"
description: "Update Makefile WORKSPACE_EXCLUDES and rs-test for automatic cargo nextest detection with doctest parity and cargo test fallback, reconcile Cargo.lock, and assert 17 integration binaries."
status: stable
state: completed
priority: high
verification_strategy: static_validation
worksheet_format: compact
depends_on:
  - "ch03:t01"
  - "ch03:t02"
  - "ch03:t03"
  - "ch03:t04"
  - "ch03:t05"
read_set:
  - Makefile
  - .github/workflows/ci.yml
  - src/rs/Cargo.toml
files:
  - Makefile
  - src/rs/Cargo.lock
tests: []
estimated_loc: 45
plan_revision: 3
plan_commit: f9db7db3
commit: 16f5a19b
last_verified_at: "2026-12-20T01:55:30Z"
last_verified_commit: 16f5a19b
verification_evidence: "cargo metadata --locked confirms exactly 17 integration binaries, 0 normal/build deps on vertebra-test-support, gmake -n rs-test verified for auto/nextest/cargo/bogus"
claimed_by: null
claimed_at: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:35:00Z"
    commit: f9db7db3
sources:
  - id: makefile
    resource: repo:Makefile
    title: "Local WORKSPACE_EXCLUDES and rs-test target definition"
  - id: ci-yml
    resource: repo:.github/workflows/ci.yml
    title: "CI cargo-nextest workspace execution and doctest parity (test-rust job)"
  - id: ws-cargo
    resource: repo:src/rs/Cargo.toml
    title: "Workspace member manifest for 17-binary verification"
tags:
  - makefile
  - nextest
  - rust
  - cargo
  - verification
---

# Task ch03:t06: Add cargo nextest auto-detection in Makefile rs-test and verify 17-binary gate

## Objective & Scope Boundary

Align local `Makefile::rs-test`[^makefile] with CI's `cargo nextest` runner (`.github/workflows/ci.yml::test-rust`)[^ci-yml] by auto-detecting `cargo-nextest` with deterministic `cargo test` fallback, add `test-support` to `Makefile::WORKSPACE_EXCLUDES`[^makefile] so `make dev` and `make build` skip `vertebra-test-support`, reconcile `src/rs/Cargo.lock`, and assert the workspace declares exactly 17 Cargo integration test binaries via fast `cargo metadata`[^ws-cargo].

Out of scope: editing `py-test`, `<engine>-test` targets (`ch02`), `rs-coverage` (`ch04`), or `.github/workflows/ci.yml`. Restrict `Makefile` edits strictly to `WORKSPACE_EXCLUDES`, the `RS_TEST_RUNNER` variable definition, and the `rs-test` recipe to avoid merge conflicts with parallel `ch02`.

## Bounded Read Manifest

- `Makefile` — inspect `WORKSPACE_EXCLUDES`, `.ONESHELL`, `.SHELLFLAGS := -eu -o pipefail -c`, and the `rs-test` recipe[^makefile].
- `.github/workflows/ci.yml` — inspect `test-rust` (`cargo nextest run`, `cargo test --doc`, and non-http3 fail-loud `vertebra-http` invocations)[^ci-yml].
- `src/rs/Cargo.toml` — Complete list of workspace members to confirm 17 integration binaries[^ws-cargo].

## Contracts & Edge Cases

- **`Makefile::WORKSPACE_EXCLUDES`**: Add `test-support` (`$(addprefix --exclude vertebra-,py test-support $(EXTENSIONS))`) so `make dev` and `make build` skip `vertebra-test-support`.
- **`RS_TEST_RUNNER ?= auto`**: Support three modes inside the `.ONESHELL` `rs-test` recipe:
  - `auto` (default): select `nextest` when `command -v cargo-nextest >/dev/null 2>&1`, else `cargo`.
  - `nextest`: require `cargo-nextest` and fail loud with an actionable message if absent.
  - `cargo`: force the `cargo test` fallback even when `cargo-nextest` is installed.
- **Exact `nextest` parity with `.github/workflows/ci.yml::test-rust`**: Because `cargo nextest` skips doctests, the `nextest` branch must execute all 4 commands in order:
  1. `cargo nextest run --workspace --features tls,http3,compression,gcp,vertebra-mysql/test-server --no-fail-fast`
  2. `cargo test --doc --workspace --features tls,http3,compression,gcp,vertebra-mysql/test-server`
  3. `cargo nextest run -p vertebra-http --features tls,compression --lib config::tests`
  4. `cargo nextest run -p vertebra-http --features tls,compression --test it test_run_with_listener_fails_loud_without_http3_feature` (`src/rs/vertebra-http/tests/it/server.rs::test_run_with_listener_fails_loud_without_http3_feature`)
- **Exact `cargo` fallback**: Preserves all 3 existing `cargo test` commands (which include doctests automatically) and the `/dev/shm/test-*` / `/dev/shm/*vertebra*` pre-cleanup and `$(rust_test_env)` setup.
- **`Cargo.lock` parity**: Refresh `src/rs/Cargo.lock` offline (`cargo metadata --manifest-path src/rs/Cargo.toml --format-version 1 >/dev/null`) and verify `--locked` builds succeed with zero external crates.io dependency additions.

## Test Matrix

| Check | Command / Input | Expected Outcome |
|---|---|---|
| Fast binary count gate (`< 1s`) | `cargo metadata --manifest-path src/rs/Cargo.toml --no-deps --locked --format-version 1` | Exactly 17 workspace targets with `target.kind == ["test"]` (down from 71); full workspace `--no-run` compilation runs at `/flow finish` |
| Locked manifest integrity | `cargo metadata --manifest-path src/rs/Cargo.toml --no-deps --locked --format-version 1` | Exits 0; `vertebra-test-support` absent from every crate's normal `[dependencies]` and `[build-dependencies]` |
| `Makefile` `cargo` fallback | `RS_TEST_RUNNER=cargo` branch inspection + dry-run / targeted check | Selects `cargo test` commands cleanly under `set -euo pipefail` |
| `Makefile` `nextest` branch | `RS_TEST_RUNNER=nextest` branch inspection + dry-run | Selects `cargo nextest run` + `cargo test --doc` matching `.github/workflows/ci.yml::test-rust` |
| Invalid runner mode | `RS_TEST_RUNNER=bogus` | Fails loud with non-zero exit code and allowed-values message |

## Verification

```bash
cargo metadata --manifest-path src/rs/Cargo.toml --no-deps --locked --format-version 1 \
  | python3 -c 'import json, sys; pkgs = json.load(sys.stdin)["packages"]; bins = sorted((p["name"], t["name"]) for p in pkgs for t in p["targets"] if t["kind"] == ["test"]); print(len(bins), bins); assert len(bins) == 17; bad = [p["name"] for p in pkgs for d in p["dependencies"] if d["name"] == "vertebra-test-support" and d["kind"] != "dev"]; assert not bad, bad'
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-test-support --all-features --locked --quiet
```

## Acceptance Criteria

- `cargo metadata --manifest-path src/rs/Cargo.toml --no-deps --locked --format-version 1` asserts exactly 17 `kind == ["test"]` targets in `< 1s` (full workspace `cargo test --workspace --no-run` compiles all 17 at `/flow finish`).
- Zero workspace crates list `vertebra-test-support` in normal `[dependencies]` or `[build-dependencies]`.
- `Makefile::WORKSPACE_EXCLUDES` adds `test-support` so `make dev`/`build` skip `vertebra-test-support`, and `Makefile::rs-test` auto-detects `cargo-nextest` (including `cargo test --doc`) with `RS_TEST_RUNNER=auto|nextest|cargo` support and clean `cargo test` fallback.
- `src/rs/Cargo.lock` is clean under `--locked` with zero unintended dependency churn.

[^makefile]: `Makefile`
[^ci-yml]: `.github/workflows/ci.yml`
[^ws-cargo]: `src/rs/Cargo.toml`
