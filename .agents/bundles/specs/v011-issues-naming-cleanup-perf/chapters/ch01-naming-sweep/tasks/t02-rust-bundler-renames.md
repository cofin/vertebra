---
type: Task
id: "ch01-naming-sweep:t02"
chapter_id: ch01-naming-sweep
title: "Rename bundler declaration generator and source watcher handle"
description: "Rename IsolatedDeclarationsGenerator to TypeDeclarationGenerator and Rust PySourceWatcher to SourceWatcherHandle across vertebra-bundler, _bundler.pyi, and vertebra.build."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/rs/vertebra-bundler/src/declarations.rs:1-30"
  - "src/rs/vertebra-bundler/src/declarations.rs:140-185"
  - "src/rs/vertebra-bundler/src/hmr.rs:148-168"
  - "src/rs/vertebra-bundler/src/lib.rs:18-55"
  - "src/py/vertebra/_bundler.pyi:1-30"
  - "src/py/vertebra/_bundler.pyi:150-170"
  - "src/py/vertebra/build/_bundler.py:1-55"
  - "src/py/vertebra/build/__init__.py:15-40"
  - "src/py/vertebra/build/__init__.py:105-195"
files:
  - src/rs/vertebra-bundler/src/declarations.rs
  - src/rs/vertebra-bundler/src/hmr.rs
  - src/rs/vertebra-bundler/src/lib.rs
  - src/py/vertebra/_bundler.pyi
  - src/py/vertebra/build/_bundler.py
  - src/py/vertebra/build/__init__.py
tests: []
estimated_loc: 22
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-decl
    resource: src/rs/vertebra-bundler/src/declarations.rs
    title: "TypeScript declaration generator in vertebra-bundler"
  - id: src-build-init
    resource: src/py/vertebra/build/__init__.py
    title: "Public build package lazy export map"
tags:
  - naming
  - rust
  - bundler
---

# Task t02 — Rename bundler declaration generator and source watcher handle

## Objective & Scope Boundary

Rename `IsolatedDeclarationsGenerator` to `TypeDeclarationGenerator` across Rust, `_bundler.pyi`, and Python `vertebra.build` lazy facades [^src-decl] [^src-build-init]. Rename internal Rust struct `PySourceWatcher` to `SourceWatcherHandle` while preserving the public Python class name `SourceWatcher`.

## Bounded Read Manifest

- `src/rs/vertebra-bundler/src/declarations.rs:1-30` and `src/rs/vertebra-bundler/src/declarations.rs:140-185` — struct, pymethods, and unit tests.
- `src/rs/vertebra-bundler/src/hmr.rs:148-168` — `PySourceWatcher` struct with `pyclass(name = "SourceWatcher")`.
- `src/rs/vertebra-bundler/src/lib.rs:18-55` — crate re-exports and PyO3 module registration.
- `src/py/vertebra/_bundler.pyi:1-30` and `src/py/vertebra/_bundler.pyi:150-170` — stub `__all__` and class signature.
- `src/py/vertebra/build/_bundler.py:1-55` — lazy facade `TYPE_CHECKING` imports and `__all__`.
- `src/py/vertebra/build/__init__.py:15-40` and `src/py/vertebra/build/__init__.py:105-195` — top-level build exports and `_EXPORTS` table.

## Contracts & Edge Cases

- Rename `IsolatedDeclarationsGenerator` -> `TypeDeclarationGenerator` in `declarations.rs`, `lib.rs`, `_bundler.pyi`, `build/_bundler.py`, and `build/__init__.py` (updating `__all__` alphabetical ordering where Ruff `RUF022` enforces it).
- Rename Rust struct `PySourceWatcher` -> `SourceWatcherHandle` in `hmr.rs` and `lib.rs`, keeping `#[pyclass(name = "SourceWatcher", immutable_type)]` so Python callers continue importing `SourceWatcher`.
- Do not add compatibility aliases in `_bundler.pyi` or `vertebra.build`.

## Test Matrix

- Rust declaration-emission unit tests in `src/rs/vertebra-bundler/src/declarations.rs`.
- `mypy.stubtest vertebra._bundler` verifying exact runtime-to-stub parity after rebuilding `EXT=bundler`.
- Ruff and Pyright check over `src/py/vertebra/build/`.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-bundler -q
make dev-ext EXT=bundler
uv run --no-sync python -m mypy.stubtest vertebra._bundler
uv run --no-sync ruff check src/py/vertebra/build/__init__.py src/py/vertebra/build/_bundler.py src/py/vertebra/_bundler.pyi
```

## Acceptance Criteria

- Zero references to `IsolatedDeclarationsGenerator` or `PySourceWatcher` remain in `vertebra-bundler`, `_bundler.pyi`, or `vertebra.build`.
- `from vertebra.build import TypeDeclarationGenerator, SourceWatcher` resolves cleanly with zero aliases.
- All verification commands exit `0`.

## Notes & Discoveries

- Repo-wide `make lint` was not run because concurrent workers in the shared checkout were mid-flight on unrelated crates (`vertebra-py`, `vertebra-core`, `vertebra-oracle`, `vertebra-resp`); targeted checks over all owned files (`ruff check`, `ruff format --check`, `pyright`, `mypy`, `mypy.stubtest vertebra._bundler`, `rustfmt --edition 2024 --check`, `cargo clippy -p vertebra-bundler --all-targets -- -D warnings`, and `cargo test -p vertebra-bundler -q`) all exited `0`.
- Out-of-scope documentation references remain in `docs/reference/native-stubs/bundler.md:45` and `.agents/bundles/knowledge/` (`architecture/frontend/bundler-hmr-and-ssr.md`, `domains/frontend/bundler-and-client-sdk.md`) for the follow-up docs/closeout pass.
- Running `cargo test -p vertebra-bundler -q` inside the sandbox caused 4 `npm::tests::*` loopback registry tests to receive HTTP 400 through the sandbox `HTTP_PROXY`; running the same command outside the sandbox passed all 50/50 tests.

[^src-decl]: `src/rs/vertebra-bundler/src/declarations.rs` — TypeScript declaration generator in vertebra-bundler.
[^src-build-init]: `src/py/vertebra/build/__init__.py` — Public build package lazy export map.
