---
type: Decision
title: 'ADR-013: Flat Repository Layout with One Shared Python Tree'
description: Keep every Rust crate under crates/, one python/vertebra tree shared by all 18 wheels, and tests/ and js/ at the top level, without a namespace package or a uv workspace.
status: stable
tags:
- decisions
- adr
- packaging
- repository-layout
- release
generated:
  by: agent:antigravity
  at: '2026-12-31T04:30:00Z'
verified:
- by: agent:antigravity
  at: '2026-12-31T04:30:00Z'
  commit: 85bbb9b63
sources:
- id: cargo-workspace
  resource: repo:Cargo.toml
  title: Root Cargo workspace and member glob
- id: core-packaging
  resource: repo:pyproject.toml
  title: vertebra-core maturin settings, wheel exclusions, extras, and local uv sources
- id: server-packaging
  resource: repo:crates/vertebra-http/pyproject.toml
  title: vertebra-server wheel contents from the shared Python tree
- id: driver-packaging
  resource: repo:crates/vertebra-redis/pyproject.toml
  title: Companion driver wheel that ships only its native module and stub
- id: package-init
  resource: repo:python/vertebra/__init__.py
  title: Lazy top-level exports and the vertebra-server install hint
- id: release-workflow
  resource: repo:.github/workflows/release.yaml
  title: Per-package PyPI upload jobs and environments
- id: adr-003
  resource: repo:.agents/bundles/knowledge/decisions/adr-003-pypi-vertebra-core-distribution-and-wheel-bundled-client.md
  title: 'ADR-003: PyPI vertebra-core Distribution and Wheel-Bundled TypeScript Client'
- id: adr-004
  resource: repo:.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md
  title: 'ADR-004: Optional Driver Wheels and Shared-Memory Ownership'
---

# ADR-013: Flat Repository Layout with One Shared Python Tree

<!-- truth: start -->
- The repository root is the Cargo workspace. `Cargo.toml` and `Cargo.lock` sit at the root, and `members = ["crates/*"]` picks up every crate [^cargo-workspace].
- All Python source lives in one tree, `python/vertebra`. All 18 packages build from it. Each `pyproject.toml` selects the files its wheel ships [^core-packaging][^server-packaging][^driver-packaging].
- Python tests live in `tests/`, and the TypeScript client lives in `js/vertebra-client`.
- `vertebra` is a regular package with an `__init__.py`, not a PEP 420 namespace package. `vertebra-core` owns that file [^package-init].
- The packages do not form a uv workspace. Root `[tool.uv.sources]` entries point at the 17 packages under `crates/` as editable paths [^core-packaging].
- Each PyPI project publishes from its own GitHub environment, `pypi-<package>` [^release-workflow].
<!-- truth: end -->

## Context

Vertebra publishes 18 Python packages from one repository: `vertebra-core` from the root `pyproject.toml`, and 17 more from `crates/*/pyproject.toml` [^core-packaging]. They all install into the same import package, `vertebra` [^adr-003].

Three kinds of wheel share the Python tree:

| Wheel | Contents |
| --- | --- |
| `vertebra-core` | The driver, storage, cache, and extension modules, plus `vertebra._vertebra`. Root `[tool.maturin] exclude` removes the server modules [^core-packaging]. |
| `vertebra-server` | The framework, server, CLI, agent, and web integration modules that `vertebra-core` excludes [^server-packaging]. |
| 16 companion packages | One native module and its type stub. They set `python-packages = []` and ship no Python source [^driver-packaging][^adr-004]. |

A module can move between `vertebra-core` and `vertebra-server` by editing two lists. Its import path and its location in the repository do not change.

## Decision

- Put each Rust crate in `crates/<name>`. A crate that publishes a wheel keeps its `pyproject.toml` and `README.md` beside its `Cargo.toml`.
- Keep Python source in `python/vertebra`. Crates that publish wheels read it through `python-source = "../../python"`.
- Keep tests at the top level, because one test suite covers modules from several wheels.
- Publish every package from the environment `pypi-<package>`.

## Alternatives rejected

- **PEP 420 namespace package**: Rejected. A namespace package has no `__init__.py`. Vertebra needs that file for `from vertebra import Vertebra, get` and for the error that tells users to install `vertebra-server` [^package-init]. A namespace package would also change the top-level imports that applications use.
- **One Python tree per package**: Rejected. The Python code for each driver ships in `vertebra-core`, so a per-crate tree would hold only a type stub. Type checking, linting, and tests also run on the one tree without assembling it first.
- **uv workspace**: Rejected. The packages already resolve together through `[tool.uv.sources]` and share one `uv.lock`. They also share one Python tree, so a workspace adds little beyond `--all-packages`. `make dev` builds the native modules in either case.
- **One shared PyPI environment**: Rejected. PyPI identifies a GitHub publisher by owner, repository, workflow file, and environment. It allows one pending publisher for each such combination. With a shared environment, only one new package at a time can use a pending publisher.

## Consequences

- A new package needs a crate directory, an extra and a `[tool.uv.sources]` entry in the root `pyproject.toml`, and a row in the release workflow.
- A new PyPI project can start from a pending publisher that names its own `pypi-<package>` environment. It needs no API token and no placeholder upload.
- Every module that `vertebra-core` leaves out must appear in the root exclusion list and in the `vertebra-server` include list. `tools/scripts/verify_wheels.py` checks the built wheels.
- Core modules cannot import `vertebra.framework` or `vertebra.server` at import time. Those modules are missing when `vertebra-server` is not installed.

[^cargo-workspace]: `Cargo.toml`: Root Cargo workspace and member glob.
[^core-packaging]: `pyproject.toml`: `vertebra-core` maturin settings, wheel exclusions, extras, and local uv sources.
[^server-packaging]: `crates/vertebra-http/pyproject.toml`: `vertebra-server` wheel contents from the shared Python tree.
[^driver-packaging]: `crates/vertebra-redis/pyproject.toml`: Companion driver wheel that ships only its native module and stub.
[^package-init]: `python/vertebra/__init__.py`: Lazy top-level exports and the `vertebra-server` install hint.
[^release-workflow]: `.github/workflows/release.yaml`: Per-package PyPI upload jobs and environments.
[^adr-003]: `.agents/bundles/knowledge/decisions/adr-003-pypi-vertebra-core-distribution-and-wheel-bundled-client.md`: PyPI `vertebra-core` Distribution and Wheel-Bundled TypeScript Client.
[^adr-004]: `.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md`: Optional Driver Wheels and Shared-Memory Ownership.
