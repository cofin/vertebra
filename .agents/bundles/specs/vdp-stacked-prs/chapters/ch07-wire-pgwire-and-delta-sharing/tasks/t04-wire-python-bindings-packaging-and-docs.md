---
type: Task
id: "ch07:t04"
chapter_id: ch07-wire-pgwire-and-delta-sharing
title: "Add Wire Python Package, Wheel Manifests, and Docs"
description: "Expose vertebra.extensions.wire._native PyO3 bindings and core-owned python/vertebra/extensions/wire/ facades, wire all companion-wheel manifests, release workflow, and tests, and publish OKF wire-protocols.md plus docs/usage/wire-protocols.md."
status: stable
state: completed
priority: P1
verification_strategy: integration_acceptance
worksheet_format: full
depends_on:
  - "ch07:t02"
  - "ch07:t03"
read_set:
  - pyproject.toml
  - crates/vertebra-http/pyproject.toml
  - crates/vertebra-bundler/pyproject.toml
  - Makefile
  - zensical.toml
  - docs/usage/index.md
  - tools/scripts/verify_wheels.py
  - tools/scripts/_wheel_verify.py
  - tools/scripts/check_extras.py
  - tools/scripts/check_package_metadata.py
  - .github/workflows/release.yaml
  - crates/vertebra-core/src/runtime.rs
  - .agents/skills/review-core/references/areas.toml
  - .agents/skills/review-pyo3-bridge/SKILL.md
  - .agents/bundles/index.md
  - AGENTS.md
  - python/vertebra/storage/__init__.py
  - python/vertebra/storage/_native.pyi
  - tests/unit/test_freethreaded_gil.py
  - tests/unit/db/test_optional_driver_wheels.py
  - tests/unit/build/packaging/test_extension_wheels.py
files:
  - crates/vertebra-wire/pyproject.toml
  - crates/vertebra-wire/README.md
  - crates/vertebra-wire/src/lib.rs
  - crates/vertebra-wire/src/py.rs
  - python/vertebra/extensions/wire/__init__.py
  - python/vertebra/extensions/wire/_native.pyi
  - python/vertebra/extensions/wire/pgwire.py
  - python/vertebra/extensions/wire/delta_sharing.py
  - pyproject.toml
  - crates/vertebra-http/pyproject.toml
  - Makefile
  - tools/scripts/verify_wheels.py
  - tools/scripts/_wheel_verify.py
  - tools/scripts/check_extras.py
  - .github/workflows/release.yaml
  - crates/vertebra-core/src/runtime.rs
  - .agents/skills/review-core/references/areas.toml
  - .agents/skills/review-pyo3-bridge/SKILL.md
  - .agents/bundles/index.md
  - AGENTS.md
  - zensical.toml
  - docs/usage/index.md
  - docs/usage/wire-protocols.md
  - .agents/bundles/knowledge/domains/extensions/wire-protocols.md
  - .agents/bundles/knowledge/domains/index.md
  - .agents/bundles/knowledge/index.md
  - .agents/bundles/product/tech-stack.md
  - .agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md
tests:
  - tests/unit/extensions/test_wire.py
  - tests/unit/test_freethreaded_gil.py
  - tests/unit/db/test_optional_driver_wheels.py
  - tests/unit/build/packaging/test_extension_wheels.py
estimated_loc: 950
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: "agent:executor"
claimed_at: "2027-01-02T04:00:00Z"
commit: "3d2bd9b15"
last_verified_at: "2027-01-02T04:50:00Z"
last_verified_commit: "3d2bd9b15"
verification_evidence: "Wired vertebra.extensions.wire._native PyO3 extension, python/vertebra/extensions/wire/, companion wheel manifests (p1: wire) + 16 sibling excludes, release.yaml, runtime.rs, OKF wire-protocols.md, and docs/usage/wire-protocols.md; verified via mypy.stubtest vertebra.extensions.wire._native (0 errors), 310/310 unsandboxed wire/GIL/wheel/packaging pytest tests, check_extras, check_package_metadata, flow okf validate (191/0/0), and make review-check."
sources:
  - id: root-pyproject
    resource: repo:pyproject.toml
    title: "Root vertebra-core manifest, extras, and uv sources"
  - id: server-pyproject
    resource: repo:crates/vertebra-http/pyproject.toml
    title: "vertebra-server package manifest and exclude list"
  - id: bundler-pyproject
    resource: repo:crates/vertebra-bundler/pyproject.toml
    title: "Reference non-database companion wheel pyproject template"
  - id: wheel-verify
    resource: repo:tools/scripts/verify_wheels.py::COMPANION_SPECS
    title: "Companion wheel isolation verifier registry"
  - id: wheel-verify-helpers
    resource: repo:tools/scripts/_wheel_verify.py
    title: "Core and server wheel file boundary lists"
  - id: extras-check
    resource: repo:tools/scripts/check_extras.py::_resolve_companion_native_module
    title: "Companion native module extras parity mapping"
  - id: release-workflow
    resource: repo:.github/workflows/release.yaml
    title: "Multi-wheel CI build, delvewheel, and test_wheels workflow"
  - id: review-areas
    resource: repo:.agents/skills/review-core/references/areas.toml
    title: "Review routing area manifest"
  - id: core-thread-test
    resource: repo:crates/vertebra-core/src/py_async/tests.rs::format_runtime_thread_name_and_worker_resolution
    title: "Runtime thread-name 15-byte limit test (relocated to crates/vertebra-core/src/runtime.rs in ch01:t02)"
  - id: zensical-cfg
    resource: repo:zensical.toml
    title: "Zensical documentation site navigation"
  - id: agents-md
    resource: repo:AGENTS.md
    title: "Repository agent instructions and crate/wheel counts"
  - id: pyo3-review-skill
    resource: repo:.agents/skills/review-pyo3-bridge/SKILL.md
    title: "PyO3 bridge review skill extension inventory"
  - id: bundle-index
    resource: repo:.agents/bundles/index.md
    title: "Root OKF v0.3 bundle index"
tags:
  - vertebra-wire
  - pyo3
  - packaging
  - documentation
  - okf
---

# `ch07:t04` — Add Wire Python Package, Wheel Manifests, and Docs

## Objective & Scope Boundary

Expose `vertebra.extensions.wire._native` (`gil_used = false`) from `crates/vertebra-wire`, add the core-owned Python package `python/vertebra/extensions/wire/`, wire every companion-wheel packaging/CI/test manifest across the repository, and publish OKF and cold-reader user documentation.

Out of scope: Arrow Flight bindings (`ch08:t02`) and new top-level `python/vertebra/` namespaces.

## Bounded Read Manifest

- `pyproject.toml` [^root-pyproject], `crates/vertebra-http/pyproject.toml` [^server-pyproject], `crates/vertebra-bundler/pyproject.toml` [^bundler-pyproject], `Makefile`, `zensical.toml` [^zensical-cfg], `docs/usage/index.md`
- `tools/scripts/{verify_wheels.py,_wheel_verify.py,check_extras.py,check_package_metadata.py}` [^wheel-verify][^wheel-verify-helpers][^extras-check]
- `.github/workflows/release.yaml` [^release-workflow], `crates/vertebra-core/src/runtime.rs` (canonical owner of `format_runtime_thread_name_and_worker_resolution` after `ch01:t02`) [^core-thread-test], `.agents/skills/review-core/references/areas.toml` [^review-areas]
- `AGENTS.md` [^agents-md], `.agents/skills/review-pyo3-bridge/SKILL.md` [^pyo3-review-skill], `.agents/bundles/index.md` [^bundle-index]
- `python/vertebra/storage/{__init__.py,_native.pyi}`
- `tests/unit/{test_freethreaded_gil.py,db/test_optional_driver_wheels.py,build/packaging/test_extension_wheels.py}`

## Symbol & Signature Contracts

Reference chapter [`spec.md`](../spec.md) §2.2 for Python facades and native exports.

- `crates/vertebra-wire/src/py.rs` (`#[cfg(feature = "pyo3")]`):
  - `#[pymodule(name = "_native", gil_used = false)]` exporting `FREE_THREADED: bool`, `GIL_USED: bool` (`false`), `__version__: &str`, `PgWireServerHandle`, and `DeltaSharingServerHandle`.
  - Release the GIL via `py.detach(...)` around Tokio runtime startup, listener binding, graceful shutdown, and blocking calls; bridge Python async/sync query or share callbacks safely on Tokio tasks without holding the GIL across network I/O.
  - Configure `vertebra_core::runtime::RuntimeConfig` with thread label `"wire"` (`"vtb-wire"`, 8 bytes `<= 15`).
- `python/vertebra/extensions/wire/`:
  - `__init__.py`: lazy export table + `ensure_native_module()` calling `ensure_module("vertebra.extensions.wire._native", package="vertebra-core[wire]", extra="wire")`.
  - `pgwire.py`: `msgspec.Struct` configs (`PgWireConfig`, `PgWireTlsConfig`, `PgWireAuthConfig`) and `PgWireServer` async context manager (`start()`, `stop()`, `local_addr`).
  - `delta_sharing.py`: `msgspec.Struct` configs (`DeltaSharingConfig`, `DeltaSharingProfile`, `DeltaSharingPresignConfig`) and `DeltaSharingServer` async context manager.
  - `_native.pyi`: complete strict PEP 484 type stubs matching exported Rust symbols and passing `stubtest`, `mypy`, and `pyright`.
- Companion-wheel packaging updates (following `crates/vertebra-bundler/pyproject.toml` and root `spec.md` §2.2):
  - `crates/vertebra-wire/pyproject.toml`: `name = "vertebra-wire"`, `dependencies = ["vertebra-core==0.14.0"]`, `python-packages = []`, `module-name = "vertebra.extensions.wire._native"`, `features = ["extension-module", "pgwire", "delta-sharing"]`, `include = [{ path = "vertebra/extensions/wire/_native.pyi", format = ["sdist", "wheel"] }]`, PEP 639 `license = "MIT"`, full `[project.urls]` (`Homepage`, `Documentation`, `Source`, `Issues`, `Changelog`), and matching `exclude` patterns.
  - `crates/vertebra-wire/README.md`: non-empty PyPI package overview required by `check_package_metadata.py`.
  - Root `pyproject.toml`: add `wire = ["vertebra-wire==0.14.0"]` to `[project.optional-dependencies]` and `vertebra-wire = { path = "crates/vertebra-wire", editable = true }` to `[tool.uv.sources]`.
  - `crates/vertebra-http/pyproject.toml`: mirror `wire = ["vertebra-wire==0.14.0"]` in `[project.optional-dependencies]` and add `"**/python/vertebra/extensions/wire/**"` to `[tool.maturin].exclude`.
  - `Makefile`: add `wire` to `EXTENSIONS`, add `vertebra.extensions.wire._native` to `STUBTEST_MODULES`, and add `vertebra-wire/delta-sharing` to `lint-rs` (`_lint-fix` + `lint-rs`) and `rs-test` (`rust_test_run_nextest` + `rust_test_run_cargo`, plus `rs-coverage`) `--features` lists so `delta-sharing` is continuously linted and tested in CI.
  - `tools/scripts/verify_wheels.py`: add `"wire"` to `CompanionPackage`, `WheelPackage`, and `COMPANION_SPECS` pinning `python_owner = "core"`, `core_sentinel = "vertebra/extensions/wire/__init__.py"`, `exports = ("PgWireServerHandle", "DeltaSharingServerHandle", "FREE_THREADED", "GIL_USED")`, `leaked_core_attr = "PgWireServerHandle"`, preinstall `MissingDependencyError` probe asserting `vertebra-core[wire]`, and postinstall probe asserting `GIL_USED is False` and both server handles.
  - `tools/scripts/_wheel_verify.py`: add `"vertebra/extensions/wire/__init__.py"` to `_CORE_REQUIRED_EXTENSION_FILES`.
  - `tools/scripts/check_extras.py`: map `"vertebra.extensions.wire._native"` -> `("wire", "vertebra-wire")` in `_resolve_companion_native_module`.
  - `.github/workflows/release.yaml`:
    - Add a new non-excluded `build_wheels` matrix group `wire-platform` (`check_windows_postgres: false`, `p1_name: wire`, `p1_path: crates/vertebra-wire`, `p1_module: vertebra.extensions.wire._native`, `p1_exports: PgWireServerHandle DeltaSharingServerHandle`, `p2_*`..`p4_*` empty) so `vertebra-wire` builds on every platform including `musllinux` and `windows-11-arm`.
    - Add `vertebra.extensions;vertebra.extensions.wire` to Windows `delvewheel --namespace-pkg`.
    - Add `wire` to `build_sdist` package loop, `verify_dists::expected_pkgs`, and `upload_pypi` `matrix.package`.
    - Update `test_wheels`: increment `expected_count` (`14 -> 15` on `windows-11-arm`, `18 -> 19` elsewhere), add `"wire": ("PgWireServerHandle", "DeltaSharingServerHandle")` to the exports dict, resolve `"wire"` -> `"vertebra.extensions.wire._native"` in `mod_path`, and add `assert not hasattr(_vertebra, "PgWireServerHandle")` and `assert not hasattr(_vertebra, "DeltaSharingServerHandle")` leak checks.
  - `crates/vertebra-core/src/runtime.rs` (canonical owner of `format_runtime_thread_name_and_worker_resolution` after `ch01:t02`): add `"wire"` to the `vtb-{label}` 15-byte thread-name test.
  - `.agents/skills/review-core/references/areas.toml`: register `crates/vertebra-wire/src/{lib.rs,py.rs}` and `python/vertebra/extensions/wire/_native.pyi` under `pyo3-bridge`, and `crates/vertebra-wire/**` under `http-ingress`.
  - `tests/unit/test_freethreaded_gil.py`: add `"vertebra.extensions.wire._native"` to `_GIL_EXEMPT_MODULES`, and add `("vertebra.extensions.wire._native", "PgWireServerHandle")` and `("vertebra.extensions.wire._native", "DeltaSharingServerHandle")` to `_IMMUTABLE_PYCLASSES`.
  - `tests/unit/db/test_optional_driver_wheels.py`: add `"vertebra/extensions/wire/__init__.py"` to `_CORE_EXTENSION_FILES`, add `("vertebra-wire", "crates/vertebra-wire/pyproject.toml", "vertebra.extensions.wire._native", "extensions/wire/_native.pyi")` to `SIBLING_WHEEL_MANIFESTS`, add a `"wire"` entry to `_OPTIONAL_NATIVE_MISSING_PROBES` (probing `vertebra.extensions.wire.ensure_native_module` expecting `vertebra-core[wire]`), and add `"wire"` to both companion parametrize lists (`test_companion_wheel_and_sdist_isolation_verifier` and `test_companion_isolation_runtime_and_makefile_targets`).
  - `tests/unit/build/packaging/test_extension_wheels.py`: register `vertebra-wire` / `vertebra.extensions.wire._native`.
- Documentation, skills, and OKF knowledge:
  - Create `.agents/bundles/knowledge/domains/extensions/wire-protocols.md` (OKF v0.3 with `<= 40`-line truth block and verified `repo:` citations), link from `.agents/bundles/knowledge/domains/index.md`, `.agents/bundles/knowledge/index.md`, and `.agents/bundles/index.md`, and update `.agents/bundles/product/tech-stack.md` and `.agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md`.
  - Update `AGENTS.md` (add `vertebra-wire` to crate list, bump PyO3 extension count `17 -> 18` and companion wheel count `16 -> 17` / `18 -> 19` total, include `vertebra-wire/delta-sharing`) and `.agents/skills/review-pyo3-bridge/SKILL.md` (bump PyO3 extension count `17 -> 18`, add `vertebra-wire` and `python/vertebra/extensions/wire/_native.pyi`, add `-p vertebra-wire` to focused command).
  - Create `docs/usage/wire-protocols.md` and wire it into `zensical.toml` and `docs/usage/index.md`.

## Edge Cases & Error Semantics

- Missing companion wheel: importing `vertebra.extensions.wire` succeeds with `vertebra-core` alone; starting a server without `vertebra-wire` installed raises `MissingDependencyError` naming `vertebra-core[wire]`.
- Free-threaded safety (3.14t/3.15t): `vertebra.extensions.wire._native` declares `gil_used = false`, `GIL_USED is False`, and uses zero global mutable Python state without synchronization.
- Shutdown idempotency: calling `stop()` multiple times or exiting the async context manager on an already-stopped handle is a safe no-op that never deadlocks the Tokio runtime or event loop.
- No inline `#` comments in Python sources, PEP 585/604/695 type annotations, and Google-style docstrings throughout `python/vertebra/extensions/wire/`.

## Public-Seam Test Blueprint

- `tests/unit/extensions/test_wire.py`:
  - Config validation, `MissingDependencyError` when `_native` is absent (monkeypatched import failure), live loopback `PgWireServer` and `DeltaSharingServer` start/query/stop round-trips from Python, and double-`stop()` idempotency.
- Existing packaging & free-threaded unit tests updated and executed:
  - `tests/unit/test_freethreaded_gil.py` (`vertebra.extensions.wire._native` in `_GIL_EXEMPT_MODULES`, `PgWireServerHandle` and `DeltaSharingServerHandle` in `_IMMUTABLE_PYCLASSES`).
  - `tests/unit/db/test_optional_driver_wheels.py` (`_CORE_EXTENSION_FILES`, `SIBLING_WHEEL_MANIFESTS`, `_OPTIONAL_NATIVE_MISSING_PROBES`, `test_companion_wheel_and_sdist_isolation_verifier`, and `test_companion_isolation_runtime_and_makefile_targets`).
  - `tests/unit/build/packaging/test_extension_wheels.py` (manifest isolation + PEP 639 metadata).

## Verification

Build the native extension once as a pre-step:

```bash
uv run --no-sync maturin develop --uv -m crates/vertebra-wire/Cargo.toml
```

Then run verification:

```bash
uv run --no-sync python -m mypy.stubtest vertebra.extensions.wire._native && uv run --no-sync pytest tests/unit/extensions/test_wire.py tests/unit/test_freethreaded_gil.py tests/unit/db/test_optional_driver_wheels.py tests/unit/build/packaging/test_extension_wheels.py -q --tb=short && uv run --no-sync python tools/scripts/check_extras.py && uv run --no-sync python tools/scripts/check_package_metadata.py && uv run --no-sync ruff check python/vertebra/extensions/wire tests/unit/extensions/test_wire.py && uv run --no-sync mypy --python-version 3.12 python/vertebra/extensions/wire && flow okf validate --strict --json && make review-check
```

Run `make wire-wheel-check`, `make core-wheel-check`, `make server-wheel-check`, and `make docs` during PR closeout to confirm full wheel isolation and documentation build integrity.

## Acceptance Criteria

- `vertebra.extensions.wire._native` builds cleanly with `maturin develop`, passes `stubtest`, `mypy`, `pyright`, and `test_freethreaded_gil.py`, and raises `MissingDependencyError` referencing `vertebra-core[wire]` when absent.
- `check_extras.py`, `check_package_metadata.py`, `test_extension_wheels.py`, `test_optional_driver_wheels.py`, `flow okf validate --strict`, and `make review-check` all pass with zero warnings.
- `.agents/bundles/knowledge/domains/extensions/wire-protocols.md` and `docs/usage/wire-protocols.md` accurately document PGWire and Delta Sharing in present tense.

## Notes & Discoveries

- `ch01:t02` moves `format_runtime_thread_name_and_worker_resolution` into `crates/vertebra-core/src/runtime.rs`, making it the canonical owner for adding `"wire"`.
- `tools/scripts/bump_version.py` discovers companion `crates/vertebra-*/pyproject.toml` files dynamically, so `crates/vertebra-wire/pyproject.toml` participates in `make release` automatically once added.

[^root-pyproject]: `pyproject.toml` — Root `vertebra-core` manifest, extras, and `uv` sources.
[^server-pyproject]: `crates/vertebra-http/pyproject.toml` — `vertebra-server` package manifest and exclude list.
[^bundler-pyproject]: `crates/vertebra-bundler/pyproject.toml` — Reference non-database companion wheel `pyproject.toml` template.
[^wheel-verify]: `tools/scripts/verify_wheels.py::COMPANION_SPECS` — Companion wheel isolation verifier registry.
[^wheel-verify-helpers]: `tools/scripts/_wheel_verify.py` — Core and server wheel file boundary lists.
[^extras-check]: `tools/scripts/check_extras.py::_resolve_companion_native_module` — Companion native module extras parity mapping.
[^release-workflow]: `.github/workflows/release.yaml` — Multi-wheel CI build, `delvewheel`, and `test_wheels` workflow.
[^review-areas]: `.agents/skills/review-core/references/areas.toml` — Review routing area manifest.
[^core-thread-test]: `crates/vertebra-core/src/py_async/tests.rs::format_runtime_thread_name_and_worker_resolution` — Runtime thread-name 15-byte limit test (relocated to `crates/vertebra-core/src/runtime.rs` in `ch01:t02`).
[^zensical-cfg]: `zensical.toml` — Zensical documentation site navigation.
[^agents-md]: `AGENTS.md` — Repository agent instructions and crate/wheel counts.
[^pyo3-review-skill]: `.agents/skills/review-pyo3-bridge/SKILL.md` — PyO3 bridge review skill extension inventory.
[^bundle-index]: `.agents/bundles/index.md` — Root OKF v0.3 bundle index.
