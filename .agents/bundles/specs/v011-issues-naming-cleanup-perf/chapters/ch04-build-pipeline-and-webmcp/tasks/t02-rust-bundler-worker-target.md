---
type: Task
id: "ch04-build-pipeline-and-webmcp:t02"
chapter_id: ch04-build-pipeline-and-webmcp
title: "Accept worker entry target and hashing in Rust vertebra-bundler"
description: "Extend validate_entry_target and multi-entry build behavior in vertebra-bundler to support dedicated 'worker' entries with optional content hashing and Rust unit tests."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-bundler/src/config.rs:7-105"
  - "src/rs/vertebra-bundler/src/config.rs:280-365"
  - "src/rs/vertebra-bundler/src/bundler.rs:227-371"
  - "src/rs/vertebra-bundler/src/bundler.rs:521-664"
files:
  - src/rs/vertebra-bundler/src/config.rs
  - src/rs/vertebra-bundler/src/bundler.rs
tests:
  - src/rs/vertebra-bundler/src/config.rs
  - src/rs/vertebra-bundler/src/bundler.rs
estimated_loc: 85
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-bundler-config-rs
    resource: src/rs/vertebra-bundler/src/config.rs
    title: "Rust bundler entry target and output validation"
  - id: src-bundler-rs
    resource: src/rs/vertebra-bundler/src/bundler.rs
    title: "Rust Oxc bundler multi-entry build pipeline"
tags:
  - rust
  - bundler
  - worker
completed_at: 2026-12-09T23:02:00Z
blocked_reason: null
---

# Task t02: Accept `"worker"` Entry Target and Hashing in Rust `vertebra-bundler`

## Objective & Scope Boundary

Add `"worker"` support to `vertebra-bundler` entry target validation and multi-entry builds for issue `#313`. Update `src/rs/vertebra-bundler/src/config.rs` [^src-bundler-config-rs] and `src/rs/vertebra-bundler/src/bundler.rs` [^src-bundler-rs], then rebuild `vertebra._bundler`. Do not modify Python files or other Rust crates.

## Bounded Read Manifest

- `src/rs/vertebra-bundler/src/config.rs:7-105`: Inspect `validate_entry_target` and `BundleEntrySpec`.
- `src/rs/vertebra-bundler/src/config.rs:280-365`: Inspect `BundleOutput` and existing target unit tests.
- `src/rs/vertebra-bundler/src/bundler.rs:227-371`: Inspect `compute_output_rel_path` and `Bundler.build_internal`.
- `src/rs/vertebra-bundler/src/bundler.rs:521-664`: Inspect multi-entry browser and service-worker unit tests.

## Symbol & Signature Contracts

Update `src/rs/vertebra-bundler/src/config.rs` [^src-bundler-config-rs]:

- `validate_entry_target(target: &str)` returning `Result<(), String>`:
  - Accept `"browser"`, `"service-worker"`, and `"worker"`.
  - Return `Err(format!("Invalid bundle entry target '{other}'; expected 'browser', 'service-worker', or 'worker'"))` for any other value.
- Update doc comments on `BundleEntrySpec.target` and `BundleOutput.target` to list `"browser"`, `"service-worker"`, and `"worker"`.

Verify and cover in `src/rs/vertebra-bundler/src/bundler.rs` [^src-bundler-rs]:

- Keep `compute_output_rel_path` returning unhashed `base_rel` when `spec.target == "service-worker" || !spec.hash`, and `{stem}.{short_hash}.{ext}` when `spec.target` is `"browser"` or `"worker"` with `spec.hash == true`.
- Preserve `BundleOutput.target == "worker"` and `BundleOutput.is_entry == true` for worker entry outputs, and `is_entry == false` for `.map` sourcemaps.

## Edge Cases & Error Semantics

- `"service-worker"` with `hash: true` remains unhashed, whereas `"worker"` with `hash: true` produces a content-hashed filename and `"worker"` with `hash: false` preserves `output_name` (or `<entry_stem>.js`).
- Duplicate output paths between browser, service-worker, and worker entries return `BundlerError.Transform` before writing files.
- Invalid targets such as `"node"` or `""` fail in both `BundleEntrySpec.new` (`PyValueError`) and `Bundler.build_internal` (`BundlerError.Transform`).
- Nested relative worker outputs such as `workers/calc.js` create parent directories under `outdir` and format hashed names as `workers/calc.<8-hex>.js`.

## Public-Seam Test Blueprint

- In `src/rs/vertebra-bundler/src/config.rs`:
  - Extend `test_validate_entry_target_and_output_name` to assert `validate_entry_target("worker").is_ok()` and verify `BundleEntrySpec.new` accepts `"worker"` with `hash = true` and `hash = false`.
- In `src/rs/vertebra-bundler/src/bundler.rs`:
  - Add `test_build_multi_entry_browser_service_worker_and_worker` covering a browser entry, a service-worker entry, an unhashed worker entry (`output_name = Some("worker.js")`, `hash = false`), and a hashed nested worker entry (`output_name = Some("workers/calc.js")`, `hash = true`).
  - Assert output paths, `target == "worker"`, sourcemap generation, absence of HMR markers in worker outputs, and TypeScript stripping.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-bundler -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-bundler --all-targets -- -D warnings
make dev-ext EXT=bundler
make stubtest
```

## Acceptance Criteria

- [x] `validate_entry_target` accepts `"browser"`, `"service-worker"`, and `"worker"` and rejects all other targets.
- [x] `vertebra-bundler` builds both hashed and unhashed `"worker"` entries with matching `BundleOutput.target` and sourcemaps.
- [x] `cargo test -p vertebra-bundler`, Clippy with `-D warnings`, `make dev-ext EXT=bundler`, and `make stubtest` pass cleanly.

## Notes & Discoveries

Use targeted `cargo test -p vertebra-bundler` instead of `make rs-test` so parallel workers do not unlink `/dev/shm/*vertebra*` files.

- In the sandboxed environment, `~/.cache/uv` was read-only so `make dev-ext EXT=bundler` and `make stubtest` were run with `UV_CACHE_DIR=/tmp/uv-cache`.
- Loopback `npm::tests` inside `cargo test -p vertebra-bundler` hit the sandbox `HTTP_PROXY` (`127.0.0.1:45555`) unless `NO_PROXY=127.0.0.1,localhost no_proxy=127.0.0.1,localhost` was set; with loopback `no_proxy`, all 51 tests in `vertebra-bundler` passed.
- Workspace-wide `make lint` was not run because parallel workers are actively editing Python and TypeScript files in the same checkout; Rust formatting (`cargo fmt --check`), Clippy (`-D warnings`), `make dev-ext EXT=bundler`, and `make stubtest` all passed cleanly.
- `bb spec complete` failed on the host `bb` CLI due to a conflict marker in `/google/src/cloud/codyfincher/bb-studio/.../mcp-bridge.mjs:1055`, so worksheet frontmatter was updated directly.

[^src-bundler-config-rs]: `src/rs/vertebra-bundler/src/config.rs` — Rust bundler entry target and output validation.
[^src-bundler-rs]: `src/rs/vertebra-bundler/src/bundler.rs` — Rust Oxc bundler multi-entry build pipeline.
