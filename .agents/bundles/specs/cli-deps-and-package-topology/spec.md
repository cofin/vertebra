---
type: Spec
flow_id: cli-deps-and-package-topology
title: "CLI dependencies, package topology, and test suite debloat"
description: "Remove rich, rich-click, and pyyaml from vertebra-server, decouple worker boot from cli, fix vertebra-server packaging, and prune/consolidate polyglot test bloat."
status: stable
state: completed
has_chapters: true
chapters:
  - ch01-cli-and-packaging
  - ch02-test-suite-debloat
current_chapter: null
current_task: null
planning_quality: standard
planning_degraded_reason: null
kind: Spec
parent_prd: null
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
last_reviewed_commit: "3c6ace58"
created_at: 2026-12-19T05:00:00Z
tags: [cli, packaging, dependencies, debloat, testing]
sources:
  - id: pyproject
    resource: "repo:pyproject.toml"
    title: "Root vertebra-core manifest, extras, and dependency groups"
  - id: server-pyproject
    resource: "repo:src/rs/vertebra-http/pyproject.toml"
    title: "vertebra-server manifest and dependencies"
  - id: cli-init
    resource: "repo:src/py/vertebra/cli/__init__.py::_build_cli"
    title: "Root Click CLI builder"
  - id: supervisor-worker
    resource: "repo:src/py/vertebra/supervisor/_worker.py"
    title: "Worker startup imports"
  - id: testing-fixtures
    resource: "repo:src/py/vertebra/testing/fixtures.py"
    title: "Eager yaml import"
---
# CLI dependencies, package topology, and test suite debloat

## 1. Specification, Context & Provenance

<!-- truth: start -->
Removing `rich`, `rich-click`, and `pyyaml` from `vertebra-server` cuts 6 POSIX packages (9.30 MiB unpacked) and drops the Cython `pyyaml` GIL risk on free-threaded Python 3.14t/3.15t, leaving only `msgspec` and plain `click`.[^server-pyproject][^testing-fixtures]

Moving worker logging into `vertebra.telemetry.logging_setup` and server integration into `vertebra.supervisor.integration` removes eager `click` imports from every worker boot while deleting the broken Rich alt-screen TUI.[^supervisor-worker][^cli-init]

Pruning doc/tool/benchmark/AST-structure/trivial-negative tests and consolidating monolithic suites removes ~46k–56k LOC of low-signal test bloat without losing behavioral coverage or CI gates.[^pyproject]
<!-- truth: end -->

## 2. Requirements, Concrete Contracts & Architecture

- **R1 (Zero-dep CLI & Worker Boot)**: Replace `rich` and `rich-click` with a lightweight ANSI `Console`, aligned table helper, and plain Click; delete `cli/config.py` and the frozen Rich `cli/tui.py`; remove `"rich"` log format and `VERTEBRA_RICH_TRACEBACKS`; move logging to `telemetry/logging_setup.py` (updating `vertebra-http/src/main.rs:115`) and worker integration to `supervisor/integration.py`; exit with `EXIT_STARTUP_FAILURE` (78) in `cli/workers.py`.
- **R2 (Optional PyYAML & Packaging Topology)**: Convert `testing/fixtures.py` to lazy `ensure_module("yaml", package="pyyaml")` (no `[yaml]` extra); mirror the 16 non-server companion extras onto `vertebra-server`; keep `[project.scripts] vtb = "vertebra:main_cli"` on `vertebra-core` (maturin forbids `[project.scripts]` with `bindings = "bin"`) while moving `click>=8.1` and `click>=8.1` onto `vertebra-server` (removing `[project.scripts] vtb` and `main_cli` stub from `vertebra-core`); drop redundant `vertebra-core[cli]`; make `vertebra-server` the headline web install in `README.md`, `vtb init`, and docs with an actionable `__getattr__` install hint in `src/py/vertebra/__init__.py`.
- **R3 (Polyglot Test Suite Debloat & Consolidation)**: Delete doc/README/docstring tests, redundant tool/meta/benchmark tests (updating `Makefile:671,677,693`), pure AST/source-structure/`__mro__`/`__slots__`/`__all__` tests, and trivial `TypeError`/private-`_helper` negative tests; consolidate bloated Python and Rust monoliths while preserving all CI `-k` names and wheel-isolation tests.

## 3. Documentation & OKF Knowledge Plan

Regenerate `docs/reference/cli.md`, update `README.md`, `docs/getting-started/`, `docs/usage/`, and sync affected OKF knowledge files in `ch09-limitation-records-and-release`.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Chapter | Observable acceptance |
| --- | --- | --- |
| R1, R2 | `ch01-cli-and-packaging` | Zero `rich`/`rich-click`/`pyyaml` runtime imports; workers never import `click`; `gmake core-wheel-check server-wheel-check` pass. |
| R3 | `ch02-test-suite-debloat` | Doc/tool/benchmark/AST/trivial-negative tests deleted; consolidated Python/Rust suites pass with CI `-k` filters intact. |

## 5. Implementation Plan

Both chapters have `depends_on_chapters: []` and executed concurrently inside Lane 5 (`wt-cli-pkg-tests`), disjoint from Lanes 1–4.

- [x] [3c6ace58] [ch01-cli-and-packaging](chapters/ch01-cli-and-packaging/spec.md)
- [x] [3c6ace58] [ch02-test-suite-debloat](chapters/ch02-test-suite-debloat/spec.md)

## 6. Current State & Remaining Plan Snapshot

Approved at revision 1. Both chapters are completed and reviewed at `3c6ace58`.
