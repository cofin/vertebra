---
type: Task
id: "ch09-rust-drivers:t33"
chapter_id: ch09-rust-drivers
title: "Gate MySQLWireTestServer behind a Cargo feature"
description: "Add a test-server Cargo feature to vertebra-mysql that compiles loopback.rs and registers MySQLWireTestServer, enabled by dev builds only."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch09-rust-drivers:t03"
  - "ch09-rust-drivers:t21"
  - "ch09-rust-drivers:t32"
read_set:
  - "src/rs/vertebra-mysql/Cargo.toml"
  - "src/rs/vertebra-mysql/src/lib.rs"
  - "src/rs/vertebra-mysql/src/client.rs"
  - "src/rs/vertebra-mysql/tests/wire_conformance.rs"
  - "src/rs/vertebra-mysql/pyproject.toml"
  - "src/py/vertebra/_mysql.pyi"
  - "Makefile"
  - "tools/scripts/build_ci_wheels.py::_maturin_build_command"
  - ".github/workflows/ci.yml"
  - ".github/workflows/release.yaml"
files:
  - "src/rs/vertebra-mysql/Cargo.toml"
  - "src/rs/vertebra-mysql/src/lib.rs"
  - "Makefile"
  - "tools/scripts/build_ci_wheels.py"
  - "src/py/tests/unit/build/test_packaging_and_pgo.py"
  - "CHANGELOG.md"
tests:
  - "src/py/tests/unit/db/test_mysql_driver.py"
  - "src/py/tests/unit/db/test_optional_driver_wheels.py"
  - "src/py/tests/unit/build/test_packaging_and_pgo.py"
estimated_loc: 60
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T02:42:00Z"
commit: c35466e5
last_verified_commit: 19dc7258
verification_evidence: "test-server Cargo feature + Makefile/CI + 36 mysql + 2 packaging tests"
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Parent cleanup specification and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md
    title: "Scout audit: Rust Driver Crates"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md
    title: "Chapter contracts, keep list, and invariants"
tags:
  - mysql
  - packaging
  - public-change
---

# Gate MySQLWireTestServer behind a Cargo feature

## Objective & Scope Boundary

`MySQLWireTestServer`, a 2,639-line fake server in `loopback.rs`, ships in the release `_mysql` extension (finding 15) [^scout]. PA-25 puts it behind a Cargo feature enabled in dev builds [^root-spec].

Every build that stubtest or the Python tests run against enables the feature: `make dev`, `make dev-ext EXT=mysql`, `make build` (a local `maturin develop -r` install), and the CI dev-profile wheels from `tools/scripts/build_ci_wheels.py`. Release wheels (`.github/workflows/release.yaml`, `make mysql-wheel-check`) omit it, and nothing runs stubtest against them; the release smoke step checks only `SyncMySQLClient` and `AsyncMySQLClient`. So `_mysql.pyi` keeps the class unchanged, and the stubtest gate needs no ignore or allowlist entry.

`Makefile` and `tools/scripts/build_ci_wheels.py` belong to `ch12-tooling-enforcement`; edit only the lines named below (R10). The root ordering table has ch12 keep these flags when it rewrites recipes.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-mysql/Cargo.toml` (`[features]`), `src/lib.rs` (`pub mod loopback;`, `pub use`, `m.add_class`)
- `src/rs/vertebra-mysql/src/client.rs` in-file tests that `use crate::loopback::MySQLWireTestServer`
- `src/rs/vertebra-mysql/tests/wire_conformance.rs` (imports `_mysql::loopback::MySQLWireTestServer`)
- `src/py/vertebra/_mysql.pyi`
- `Makefile` targets `dev`, `build`, `dev-ext`, `rs-test`, `mysql-test`, `lint`, `lint-all`, `mysql-wheel-check`
- `tools/scripts/build_ci_wheels.py::_maturin_build_command`; `.github/workflows/ci.yml` (dev-profile wheels feed stubtest and unit tests) and `release.yaml` (release wheels)

## Contracts & Edge Cases

- `Cargo.toml`: add `test-server = []` to `[features]`, and add `[[test]] name = "wire_conformance"`, `path = "tests/wire_conformance.rs"`, `required-features = ["test-server"]`.
- `lib.rs`: `#[cfg(any(test, feature = "test-server"))] pub mod loopback;` so the `client.rs` unit tests keep compiling without the feature. Gate `pub use loopback::MySQLWireTestServer;` and `m.add_class::<MySQLWireTestServer>()?` on `#[cfg(feature = "test-server")]`.
- `rsa` and `sha1` stay normal dependencies; another module uses them.
- `Makefile`, MySQL lines only:
  - `dev`: `maturin develop --uv -m src/rs/vertebra-mysql/Cargo.toml --features test-server`.
  - `build`: `maturin develop --uv -r -m src/rs/vertebra-mysql/Cargo.toml --features test-server`.
  - `dev-ext`: add an `else ifeq ($(strip $(EXT)),mysql)` branch that runs the generic line plus `--features test-server`.
  - `rs-test`: the `cargo test --workspace --features tls,http3,compression,gcp` line adds `vertebra-mysql/test-server`.
  - `mysql-test`: `cargo test -p vertebra-mysql -p vertebra-db --features gcp,vertebra-mysql/test-server`.
  - The three `cargo clippy --workspace --all-targets --features tls,http3,compression,gcp` lines in `lint` and `lint-all` add `vertebra-mysql/test-server`, so Clippy still covers `wire_conformance.rs`.
  - `mysql-wheel-check` stays without the feature; it verifies the release wheel shape.
- `build_ci_wheels.py::_maturin_build_command`: when `package == "mysql"` and `profile == "dev"`, append `--features test-server`. Add one assertion to `test_build_ci_wheels_parsing_staging_and_server_profiles` for the dev and release cases.
- `_mysql.pyi` keeps the class.
- Add a `CHANGELOG.md` entry: release `vertebra-mysql` wheels no longer contain `MySQLWireTestServer`; source builds get it with `--features test-server`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Dev build | `make dev-ext EXT=mysql`, then MySQL Python tests | Pass; class importable. |
| Release build | `cargo check -p vertebra-mysql` without the feature | Exit `0`; `loopback` not compiled. |
| Unit tests without the feature | `cargo test -p vertebra-mysql --lib` | Pass; `client.rs` loopback tests run under `cfg(test)`. |
| Workspace tests without the feature | `cargo test -p vertebra-mysql` | Exit `0`; `wire_conformance` skipped by `required-features`. |
| Wire tests with the feature | `cargo test -p vertebra-mysql --features test-server --test wire_conformance` | Pass. |
| Stub | `stubtest vertebra._mysql` after `make dev-ext EXT=mysql` and after `make build` | Pass with no allowlist entry. |
| CI wheel command | `_maturin_build_command(package="mysql", profile="dev")` and `profile="release"` | Dev includes `--features test-server`; release does not. |

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-mysql --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mysql --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mysql --features test-server --test wire_conformance --quiet
make dev-ext EXT=mysql && uv run --no-sync python -m mypy.stubtest vertebra._mysql
uv run --no-sync pytest src/py/tests/unit/db/test_mysql_driver.py src/py/tests/unit/build/test_packaging_and_pgo.py -k "mysql or build_ci_wheels" -q --tb=short
```

## Acceptance Criteria

- Release builds omit `loopback.rs`; `make mysql-wheel-check` passes at `/flow:finish`.
- `make rs-test`, `make mysql-test`, and `make lint-all` pass with no stubtest ignore or allowlist entry.
- Dev builds and the five Python test modules that import the class still pass.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
