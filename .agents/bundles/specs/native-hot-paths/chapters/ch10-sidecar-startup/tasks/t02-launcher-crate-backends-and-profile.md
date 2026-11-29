---
type: Task
id: native-hot-paths:ch10:t02
chapter_id: ch10-sidecar-startup
title: Launcher hash backend, inflate backend, and release profile
description: Move the launcher to sha2 0.11.2 for hardware SHA-256 on aarch64 and x86_64, inflate zlib payloads through zlib-rs, and set the release profile to LTO, one codegen unit, and abort on panic.
status: draft
state: completed
priority: high
verification_strategy: launcher-unit-tests-plus-end-to-end-sidecar-test-and-bench
worksheet_format: compact
depends_on: ["native-hot-paths:ch10:t01"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch10-sidecar-startup/spec.md
  - src/py/vertebra/build/packaging/_tauri_launcher/Cargo.toml
  - src/py/vertebra/build/packaging/_tauri_launcher/Cargo.lock
  - src/py/vertebra/build/packaging/_tauri_launcher/src/main.rs
files:
  - src/py/vertebra/build/packaging/_tauri_launcher/Cargo.toml
  - src/py/vertebra/build/packaging/_tauri_launcher/Cargo.lock
  - src/py/vertebra/build/packaging/_tauri_launcher/src/main.rs
tests:
  - src/py/vertebra/build/packaging/_tauri_launcher/src/main.rs
  - src/py/tests/unit/build/test_tauri_sidecar.py
estimated_loc: 60
plan_revision: 1
plan_commit: null
commit: 6136d5a6
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch10-sidecar-startup/spec.md
    title: Chapter spec sections 2.4, 2.10, and 2.12
tags: [sidecar, sha256, cargo, performance]
---
# Launcher hash backend, inflate backend, and release profile

## Objective & Scope Boundary

Fix brief items 2 and 8 and the inflate half of item 4. [^chapter-spec] This task changes crate configuration and the two lines that depend on the digest type. The verification algorithm is unchanged here; t04 replaces it.

## Bounded Read Manifest

Read chapter spec section 2.4 for the verified crate facts. Read the launcher `Cargo.toml` and `main.rs` in full. In `Cargo.lock`, read the `sha2`, `flate2`, `digest`, and `cpufeatures` entries.

## Contracts & Edge Cases

- `Cargo.toml` dependencies become:

  ```toml
  flate2 = { version = "=1.1.11", default-features = false, features = ["zlib-rs"] }
  sha2 = { version = "=0.11.2", default-features = false }
  ```

- `Cargo.toml` release profile becomes:

  ```toml
  [profile.release]
  codegen-units = 1
  lto = true
  panic = "abort"
  strip = "symbols"
  ```

- Regenerate the lockfile offline with `cargo build --offline` and no `--locked`, so only the changed entries move. Do not run `cargo update`.
- Expected lockfile result, from the planner's offline scratch build: 33 packages. `hybrid-array` is added. `sha2`, `digest`, `cpufeatures`, `block-buffer`, and `crypto-common` move to the versions in chapter spec section 2.4. `adler2`, `crc32fast`, `generic-array`, `miniz_oxide`, `simd-adler32`, and `version_check` are removed.
- `format!("{:x}", Sha256::digest(PAYLOAD))` does not compile on `sha2 0.11.2`. Add `fn hex(bytes: &[u8]) -> String` and compare `hex(&Sha256::digest(PAYLOAD))` with `CHECKSUM`.
- `digest()` keeps returning `[u8; 32]`; `hasher.finalize().into()` still converts.
- `panic = "abort"` skips destructors on panic. The launcher reports errors through `io::Result`, so the staging directory cleanup in `tempfile` still runs on every error path. Confirm no `unwrap` or `expect` sits on a path reachable with a hostile cache.
- Hardware SHA is chosen at run time by `cpufeatures`. No `RUSTFLAGS` or target feature is set.
- Keep the launcher in one `main.rs`. The wheel ships the crate source, and a new file would need a packaging check.

## Test Matrix

| Behavior | Test | Expectation |
| --- | --- | --- |
| SHA-256 known answer | `main.rs::tests::digest_matches_known_vector` (add) | `hex(&digest(&b"abc"[..]).unwrap())` equals `ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad` |
| Existing archive safety tests | `main.rs::tests` | Both existing tests pass unchanged |
| zlib payload extracts and reuses its cache | `test_tauri_sidecar.py::test_native_tauri_binary_executes_without_host_python_and_reuses_private_payload` | Passes unchanged |
| Offline locked build | Same Python test | `cargo build --release --locked --offline` succeeds inside the builder |

## Verification

No PyO3 extension changes, so `make dev` is not needed. The launcher tests need the compile-time inputs.

```bash
L=src/py/vertebra/build/packaging/_tauri_launcher
T="$(mktemp -d)"; printf 'ZLIB' > "$T/payload.bin"
export VERTEBRA_SIDECAR_PAYLOAD="$T/payload.bin"
export VERTEBRA_SIDECAR_SHA256="$(shasum -a 256 "$T/payload.bin" | cut -d' ' -f1)"
cargo fmt --manifest-path "$L/Cargo.toml" --check
cargo clippy --offline --locked --features zstd --manifest-path "$L/Cargo.toml" --target-dir "$T/target" -- -D warnings
cargo test --offline --locked --features zstd --manifest-path "$L/Cargo.toml" --target-dir "$T/target"
uv run --no-sync pytest src/py/tests/unit/build/test_tauri_sidecar.py -q
```

The Python test compiles the launcher and is the slowest command; it must still finish in under 60 seconds with a warm Cargo cache.

Measurement, not a gate:

```bash
uv run --no-sync python -m tools.scripts.sidecar_startup_bench --compression zlib
```

## Acceptance Criteria

- The lockfile resolves offline with `--locked`.
- The known-answer test and the end-to-end sidecar test pass.
- `warm_seconds_median` for the zlib bench is lower than the t01 baseline. Record both numbers below.
- `launcher_bytes` minus `payload_bytes` is recorded before and after the profile change.

| Measure | Before (t01 baseline) | After |
| --- | --- | --- |
| `warm_seconds_median`, zlib | 1.0119 s | 0.3996 s |
| `cold_seconds`, zlib | 1.5395 s | 2.2108 s |
| Launcher code size (`launcher_bytes - payload_bytes`) | 573,316 bytes | 511,108 bytes |

Planner reference on an Apple M1 Max: one-thread SHA-256 moved from 333 MB/s to 1,977 MB/s between the two crate versions.

## Notes & Discoveries

- The offline lockfile regeneration gave 33 packages, as planned. `zlib-rs 0.6.9` was already in the lockfile as an optional `flate2` dependency.
- `cold_seconds` rose from 1.54 s to 2.21 s while `warm_seconds_median` fell from 1.01 s to 0.40 s. Load average was 14 to 17 on the shared host for both runs; the cold number is a single sample and t04 replaces the cold path, so it is recorded, not acted on.
- No `unwrap` or `expect` exists outside `#[cfg(test)]` in `main.rs`, so `panic = "abort"` never skips cleanup on a hostile-cache path.

[^chapter-spec]: [Chapter spec](../spec.md) — crate verification, compression rules, and targets.
