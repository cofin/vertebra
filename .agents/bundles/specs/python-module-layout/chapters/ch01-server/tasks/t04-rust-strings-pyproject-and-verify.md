---
type: Task
id: "ch01:t04"
chapter_id: ch01-server
title: "Update Rust import strings, pyproject.toml ignores, rebuild with make dev, and pass Chapter 01 checks"
description: "Verify and update Python import strings in finalize.rs, mount.rs, and main.rs alongside pyproject.toml per-file ignores, rebuild native extensions with make dev, confirm zero remaining old paths, and pass the Chapter 01 verification suite."
worksheet_format: full
status: draft
state: completed
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "ch01:t03"
read_set:
  - "src/rs/vertebra-py/src/asgi/finalize.rs:186-195"
  - "src/rs/vertebra-py/src/asgi/finalize.rs:1005-1015"
  - "src/rs/vertebra-py/src/wsgi/runner/mount.rs:42-51"
  - "src/rs/vertebra-http/src/main.rs:112-129"
  - "pyproject.toml:413-426"
  - "src/py/tests/unit/test_import_boundaries.py:1-121"
files:
  - src/rs/vertebra-py/src/asgi/finalize.rs
  - src/rs/vertebra-py/src/wsgi/runner/mount.rs
  - src/rs/vertebra-http/src/main.rs
  - pyproject.toml
tests:
  - src/py/tests/unit/test_import_boundaries.py
estimated_loc: 30
plan_revision: 2
plan_commit: "85a6ab7"
state_revision: 1
claimed_by: null
claimed_at: null
commit: b5fe7c22
sources:
  - id: ch01-spec
    resource: "repo:.agents/bundles/specs/python-module-layout/chapters/ch01-server/spec.md"
    title: "Chapter 01 specification"
  - id: rust-asgi-finalize
    resource: "repo:src/rs/vertebra-py/src/asgi/finalize.rs"
    title: "Rust ASGI finalizer importing vertebra.server._dispatch"
  - id: rust-wsgi-mount
    resource: "repo:src/rs/vertebra-py/src/wsgi/runner/mount.rs"
    title: "Rust WSGI mount importing vertebra.server._wsgi._adapter"
  - id: rust-http-main
    resource: "repo:src/rs/vertebra-http/src/main.rs"
    title: "Rust HTTP entrypoint importing vertebra.cli._logging"
  - id: pyproject
    resource: "repo:pyproject.toml"
    title: "Ruff per-file ignores"
tags:
  - pyo3-strings
  - rust
  - verification
completed_at: 2026-12-15T03:52:26Z
blocked_reason: null
---

# `ch01:t04` — Update Rust import strings, `pyproject.toml` ignores, rebuild with `make dev`, and pass Chapter 01 checks

## Objective & Scope Boundary

Verify and finalize the updated Python module import strings across `src/rs/vertebra-py/src/asgi/finalize.rs`[^rust-asgi-finalize], `src/rs/vertebra-py/src/wsgi/runner/mount.rs`[^rust-wsgi-mount], and `src/rs/vertebra-http/src/main.rs`[^rust-http-main] as well as the per-file `BLE001` ignores in `pyproject.toml`[^pyproject]. Rebuild all native PyO3 extensions and non-extension Rust binaries with `make dev`, confirm zero old Chapter 01 paths remain anywhere in the repository, and pass the Rust crate tests and Python Chapter 01 verification commands.

## Bounded Read Manifest

- `src/rs/vertebra-py/src/asgi/finalize.rs:186-195` and `src/rs/vertebra-py/src/asgi/finalize.rs:1005-1015` — Production `pyo3::intern!(py, "vertebra.server._dispatch")` call and inline Rust unit-test import.
- `src/rs/vertebra-py/src/wsgi/runner/mount.rs:42-51` — `wsgi_error` importing `WsgiError` from `vertebra.server._wsgi._adapter`.
- `src/rs/vertebra-http/src/main.rs:112-129` — `configure_embedded_python_logging` importing `vertebra.cli._logging`.
- `pyproject.toml:413-426` — `[tool.ruff.lint.per-file-ignores]` entries for `server/_dispatch.py` and `server/_vertebra_mount.py`.
- `src/py/tests/unit/test_import_boundaries.py:1-121` — Existing import-boundary checks.

## Symbol & Signature Contracts

- `src/rs/vertebra-py/src/asgi/finalize.rs`:
  - Line 189: `py.import(pyo3::intern!(py, "vertebra.server.dispatch.batch"))?`
  - Line 1008 (inline test helper): `import vertebra.server.dispatch.batch as _dispatch`
- `src/rs/vertebra-py/src/wsgi/runner/mount.rs`:
  - Line 44: `.import(pyo3::intern!(py, "vertebra.server.protocols.wsgi.adapter"))`
- `src/rs/vertebra-http/src/main.rs`:
  - Line 115: `let Ok(module) = py.import("vertebra.cli.logging_setup") else {`
- `pyproject.toml`:
  - Line 421: `"src/py/vertebra/server/dispatch/batch.py" = ["BLE001"]`
  - Line 423: `"src/py/vertebra/server/mounts/nested.py" = ["BLE001"]`
- `src/rs/vertebra-http/src/workers/factory.rs` lines 207 and 397 keep `-m vertebra.supervisor._worker` unchanged.

## Edge Cases & Error Semantics

- **Embedded wheel / extension rebuild**: Running Python tests before `make dev` exercises stale `.so` extensions compiled with the old `vertebra.server._dispatch` and `vertebra.server._wsgi._adapter` strings; `make dev` must run before `pytest` and Rust tests.
- **Rust formatting and Clippy**: Any string-line wrap changes in `.rs` files must pass `cargo fmt --all -- --check` and `cargo clippy -p vertebra-py -p vertebra-http --all-targets -- -D warnings`.
- **Stale path, depth, and underscore-leak check**: `rewrite_layout.py --chapter ch01-server --check` reports zero remaining old Chapter 01 paths across scanned files and flags any `__file__`-relative path changes in moved files so they are fixed here. It also checks `server/`, `cli/`, and `supervisor/` for cross-directory underscore imports; any leak exposed by a move is fixed here by dropping the underscore while keeping the stem, or recorded as an open decision on a name clash.

## Public-Seam Test Blueprint

- Run `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py -p vertebra-http` (including `finalize.rs` special-error and `mount.rs` WSGI tests against the rebuilt Python module paths).
- Run `uv run --no-sync pytest src/py/tests/unit/test_import_boundaries.py src/py/tests/unit/server src/py/tests/unit/cli -q --tb=short` to verify runtime dispatch, WSGI mount errors, embedded logging, server unit suites, CLI unit suites, and existing import-boundary tests.

## Verification

```bash
make dev
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-py -p vertebra-http --all-targets -- -D warnings)
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py -p vertebra-http
uv run --no-sync python .agents/scratch/rewrite_layout.py --chapter ch01-server --check
uv run --no-sync ruff check src/py tools
uv run --no-sync mypy src/py/vertebra tools
uv run --no-sync pytest src/py/tests/unit/test_import_boundaries.py src/py/tests/unit/server src/py/tests/unit/cli -q --tb=short
```

## Acceptance Criteria

- `finalize.rs`, `mount.rs`, `main.rs`, and `pyproject.toml` reference only the new Chapter 01 module paths while `factory.rs` retains `vertebra.supervisor._worker`.
- `make dev`, Rust `fmt`/`clippy`/`test` for `vertebra-py` and `vertebra-http`, `rewrite_layout.py --chapter ch01-server --check`, `ruff check`, `mypy`, and the `test_import_boundaries.py`, `server`, and `cli` unit suites all exit `0`.

## Notes & Discoveries

- `finalize.rs` references `vertebra.server._dispatch` twice: once in `try_dispatch_special_return` (line 189) and once in the inline Python test string at line 1008. Both must match `vertebra.server.dispatch.batch`.
