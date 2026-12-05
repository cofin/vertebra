---
type: Task
id: "ch04-sybase:t26"
chapter_id: ch04-sybase
title: "Wire Cargo workspace, lockfile, and root pyproject.toml extra"
description: "Add vertebra-sybase to src/rs/Cargo.toml, refresh src/rs/Cargo.lock, add the sybase extra and bumpversion entries in pyproject.toml, and run the full Rust test suite."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "ch04-sybase:t17"
  - "ch04-sybase:t20"
  - "ch04-sybase:t21"
  - "ch04-sybase:t22"
  - "ch04-sybase:t23"
  - "ch04-sybase:t24"
  - "ch04-sybase:t25"
read_set:
  - "src/rs/Cargo.toml:1-25"
  - "pyproject.toml:130-145"
  - "pyproject.toml:279-325"
  - "pyproject.toml:465-475"
files:
  - pyproject.toml
  - uv.lock
tests: []
estimated_loc: 45
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-05T19:45:00Z"
commit: null
sources:
  - id: cargo-workspace
    resource: src/rs/Cargo.toml
    title: "Rust workspace member list"
  - id: root-pyproject
    resource: pyproject.toml
    title: "Optional dependencies, uv editable sources, maturin excludes, and bumpversion"
tags:
  - sybase
  - wiring
  - cargo
  - pyproject
---

# Wire Cargo workspace, lockfile, and root `pyproject.toml` extra

## Objective & Scope Boundary

Declare the `sybase` optional extra, editable `uv` source, maturin wheel exclusion, and version pins in root `pyproject.toml`, refresh `uv.lock`, and execute all Rust unit, loopback wire, Clippy, and normal-dependency zero-`ring` checks (`src/rs/Cargo.toml` and `src/rs/Cargo.lock` are already registered in `t01`).

## Bounded Read Manifest

- `src/rs/Cargo.toml:1-25`
- `pyproject.toml:130-145`
- `pyproject.toml:279-325`
- `pyproject.toml:465-475`

## Contracts & Edge Cases

- `uv.lock`: refresh cleanly via `uv lock` so CI `uv sync --frozen --no-install-local --all-extras` stays green.
- `pyproject.toml`:
  - Add `sybase = ["vertebra-sybase==0.10.0"]` under `[project.optional-dependencies]`.
  - Add `vertebra-sybase = { path = "src/rs/vertebra-sybase", editable = true }` under `[tool.uv.sources]`.
  - Add `{ path = "src/py/vertebra/_sybase.pyi", format = "wheel" }` under `[tool.maturin].exclude` so `vertebra-core` never ships `_sybase.pyi`.
  - Add three `[[tool.bumpversion.files]]` entries matching `vertebra-mssql`: `vertebra-sybase=={current_version}` in `pyproject.toml`, `version = "{current_version}"` in `src/rs/vertebra-sybase/pyproject.toml`, and `vertebra-core=={current_version}` in `src/rs/vertebra-sybase/pyproject.toml`.
- Verify zero normal-dependency `ring` edges in `vertebra-sybase` (`cargo tree -p vertebra-sybase -e normal -i ring` must return no matches; `rcgen` is dev-only).

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Rust unit & loopback tests | `cargo test -p vertebra-sybase` | All inline `#[cfg(test)]` modules and `loopback_wire` pass |
| Clippy lint | `cargo clippy -p vertebra-sybase --all-targets -- -D warnings` | Zero warnings |
| Zero `ring` check | `cargo tree -p vertebra-sybase -e normal -i ring` | Exits with no `ring` match in normal dependencies |
| Extras parity | `tools/scripts/check_extras.py` | Exits `0` |

## Verification

Update `Cargo.lock`, run the `vertebra-sybase` Rust test suite and Clippy, confirm zero `ring` edges, and check Python extras parity.

```bash
uv lock
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --locked --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-sybase --all-targets -- -D warnings
! cargo tree --manifest-path src/rs/Cargo.toml -p vertebra-sybase -e normal -i ring 2>/dev/null | grep -q 'ring '
uv run --no-sync python tools/scripts/check_extras.py
```

## Acceptance Criteria

- [ ] `vertebra-sybase` compiles cleanly with `--locked` and zero Clippy warnings.
- [ ] Every inline unit test and `tests/loopback_wire.rs` test passes.
- [ ] `cargo tree -p vertebra-sybase -e normal -i ring` shows zero `ring` edges.
- [ ] `pyproject.toml` declares the `sybase` extra, editable `uv` source, maturin wheel exclusion, and all three `bumpversion` entries.
