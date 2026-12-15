---
type: Spec
kind: Spec
parent_prd: null
parent_flow: python-module-layout
chapter_id: ch06-checks-docs
title: "Chapter 06: Import-Boundary Tests, Changelog, Knowledge Chapters & Full Verification"
description: "Add permanent underscore-privacy and upward-import AST checks to test_import_boundaries.py, record the old-to-new import table in CHANGELOG.md and docs/changelog/index.md, update module-and-class-layout.md and areas.toml, add unreviewed-limitations.md, and run full verification."
status: draft
state: completed
planning_status: complete
depends_on_chapters:
  - ch05-extensions-agent
replan_trigger: null
current_task: null
planning_quality: standard
planning_degraded_reason: null
plan_revision: 2
plan_commit: "85a6ab7"
state_revision: 1
last_reviewed_commit: c2662fbd
created_at: "2026-12-15T01:50:50Z"
tags:
  - python-layout
  - import-boundaries
  - changelog
  - okf-docs
  - verification
sources:
  - id: import-boundaries-test
    resource: "repo:src/py/tests/unit/test_import_boundaries.py::_iter_imported_targets"
    title: "Permanent AST and subprocess import-boundary tests"
  - id: changelog-root
    resource: "repo:CHANGELOG.md"
    title: "Root package changelog"
  - id: changelog-docs
    resource: "repo:docs/changelog/index.md"
    title: "Zensical documentation changelog page"
  - id: layout-pattern
    resource: "repo:.agents/bundles/knowledge/patterns/python/module-and-class-layout.md"
    title: "Python module structure, class layout, and PEP 695 typing chapter"
  - id: areas-manifest
    resource: "repo:.agents/skills/review-core/references/areas.toml"
    title: "Agentic review area and shard path manifest"
  - id: domains-index
    resource: "repo:.agents/bundles/knowledge/domains/index.md"
    title: "Domain vocabulary and limitations index"
  - id: knowledge-index
    resource: "repo:.agents/bundles/knowledge/index.md"
    title: "Knowledge base index"
  - id: bundles-index
    resource: "repo:.agents/bundles/index.md"
    title: "Root OKF v0.3 bundle index"
  - id: makefile
    resource: "repo:Makefile"
    title: "Canonical polyglot build, test, lint, and docs targets"
---

# Chapter 06: Import-Boundary Tests, Changelog, Knowledge Chapters & Full Verification

<!-- truth: start -->
- Chapter 06 runs after Chapter 05 (`ch05-extensions-agent`) completes all module moves, merges, and move-map updates across `src/py/vertebra`.
- `src/py/tests/unit/test_import_boundaries.py` gains two permanent AST checks: `test_underscore_modules_private_to_directory` and `test_top_level_packages_do_not_import_upward`. The first enforces directory privacy for single-underscore modules and packages (allowing same-directory or inside-package imports and `_sync.py`, `_async.py`, `_common.py`, `_typing.py` within the same top-level package or extension, with `vertebra._typing` restricted to `vertebra/typing.py`). The second skips root `__init__.py` and `__main__.py` and enforces the top-level package layer order and neutral `server` boundary outside the approved allowlist.
- `CHANGELOG.md` and `docs/changelog/index.md` record the complete old-to-new dotted import table under `## Unreleased`, derived from the Chapter 01–05 move map.
- `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` and `.agents/skills/review-core/references/areas.toml` reflect the reorganized Python layout, and `.agents/bundles/knowledge/domains/unreviewed-limitations.md` records the areas without a limitation review and links GitHub issues `#427`–`#430`.
- Final closeout passes `make dev`, `make lint`, `make py-test`, `make rs-test`, `make docs`, `make review-check`, `bb okf validate --strict`, and zero leftover old paths reported by the Chapter 01 rewrite script.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Chapter 06 closes the single-PR `src/py/vertebra` reorganization on `feat/dunder-stuff`. Chapters 01 through 05 execute all file moves, file merges, lazy-export updates, and AST import rewrites in sequence, recording every old-to-new dotted path in the Chapter 01 move map. Chapter 06 adds two permanent AST tests in `src/py/tests/unit/test_import_boundaries.py`[^import-boundaries-test] and publishes the migration table under `## Unreleased` in `CHANGELOG.md`[^changelog-root] and `docs/changelog/index.md`[^changelog-docs]. It also updates the layout knowledge chapter[^layout-pattern] and review manifest[^areas-manifest], creates `unreviewed-limitations.md` linked from the OKF indexes[^domains-index][^knowledge-index][^bundles-index], and runs the full suite[^makefile].

## 2. Requirements, Concrete Contracts & Architecture

### Alternatives Considered

| Option | Module Depth | Locality of Change | Adapter / File Count | Verdict |
| --- | --- | --- | --- | --- |
| Extend `test_import_boundaries.py` reusing `_iter_imported_targets`[^import-boundaries-test] | High: one AST resolution path enforces both directory-private underscore and upward-layer rules | Single test module; zero new test files or harness edits | 1 test file | Selected |
| Add a custom AST check inside `tools/scripts/review_setup` | Medium: duplicates import resolution outside pytest | Splits Python boundary enforcement across `tools/` and `src/py/tests/` | 2+ files across `tools/` and `src/py/tests/` | Rejected |
| Check only `git diff` imports during PR validation | Low: guards only the migration diff and catches zero future regressions | Throwaway check; misses non-diff files | 1 temporary script | Rejected |

Extending `src/py/tests/unit/test_import_boundaries.py`[^import-boundaries-test] keeps every import-boundary invariant in one permanent pytest module (`1` file, zero new test files) and builds directly on `_iter_imported_targets`.

### Concrete Contracts

- **Permanent import-boundary tests (`src/py/tests/unit/test_import_boundaries.py`)**[^import-boundaries-test]:
  - Add `test_underscore_modules_private_to_directory() -> None`:
    - Scans every import statement (module level, nested, and `TYPE_CHECKING`) in every `.py` file under `src/py/vertebra` using `_iter_imported_targets`.
    - Resolves each imported dotted name that is a module or package in the tree (`from M import n` counts `M` and also `M.n` when `M.n` is a module).
    - For each path component starting with one underscore that resolves to a module or package (excluding dunders and root native extension stubs), allow imports only from the same directory or inside that underscore package. `_sync.py`, `_async.py`, `_common.py`, and `_typing.py` may also be imported from anywhere in the same top-level package or same extension under `extensions/`, while `vertebra._typing` stays restricted to `src/py/vertebra/typing.py`. Under this rule `src/py/vertebra/agent/mcp/_core/` stays as it is, and the check reports zero violations after Chapter 5.
  - Add `test_top_level_packages_do_not_import_upward() -> None`:
    - Skips `src/py/vertebra/__init__.py` and `src/py/vertebra/__main__.py`.
    - Maps every non-empty top-level package and root module under `src/py/vertebra` to its layer rank from the approved layout plan (`cli`/`supervisor`: 8, `extensions`: 7, `agent`/`build`/`testing`: 6, `framework`/`server`: 5, `cache`/`embeddings`: 4, `db`: 3, `storage`/`telemetry`/`wasm`: 2, `utils`: 1, `typing`/`_typing`/native stubs: 0).
    - Enforces the neutral `server` boundary at rank 5: neutral `server` modules (`protocols/`, `routing/`, `offload.py`, `discovery.py`, `channels.py`, `loops.py`, `gil_audit.py`) never import `framework`, and `framework` only imports neutral `server` from `server`, unless listed in `_UPWARD_IMPORT_ALLOWLIST`.
    - Fails on any upward cross-package import (`rank[target_pkg] > rank[importer_pkg]`) unless the `(importing module, imported top-level package)` pair is in `_UPWARD_IMPORT_ALLOWLIST` (every pair from the layering table of the approved layout plan plus `extensions.{alchemy,litestar,sqlspec}.cli` importing `cli` and `supervisor`).
- **Changelog old-to-new import table (`CHANGELOG.md`, `docs/changelog/index.md`)**[^changelog-root][^changelog-docs]:
  - Add `## Unreleased` with `### Changed` above `## 0.12.0` in both files.
  - Include the complete alphabetically sorted `Old Import` | `New Import` Markdown table covering every row in the Chapter 01–05 move map. Add bullets for the directory-private rule, four reserved modules, docstring-only `__init__.py` files, `apply_dialect_metadata` and `cached_pid` renames, and the `vertebra.db.cloud` token provider move.
  - Because `rewrite_layout.py` excludes `CHANGELOG.md` and `docs/changelog/index.md` from both `--apply` and `--check`, historical release entries and the `## Unreleased` migration table remain verbatim and do not fail `--all-chapters --check`.
- **Module layout chapter & unreviewed-limitations catalog (`.agents/bundles/knowledge/`)**[^layout-pattern][^domains-index][^knowledge-index][^bundles-index]:
  - Update `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` to document the directory-private underscore rule, the four reserved names scoped to a top-level package or extension, docstring-only `__init__.py` modules for new subpackages, the top-level package layer order, and updated post-Chapter 05 `sources:` links.
  - Create `.agents/bundles/knowledge/domains/unreviewed-limitations.md` (`type: Concept`, `status: draft`, `<= 40`-line truth block, valid `sources:`, zero standalone `---` rules). Document areas without a limitation review yet — TypeScript client (`#427`), Rust driver crates (`#428`), agent provider, UI, and workflow packages (`#429`), and codegen, gRPC, APEX, and the broker extension (`#430`) — linked to `https://github.com/cofin/vertebra/issues/427` through `430`.
  - Link `unreviewed-limitations.md` from `.agents/bundles/knowledge/domains/index.md`, `.agents/bundles/knowledge/index.md`, and `.agents/bundles/index.md`.
- **Review area paths (`.agents/skills/review-core/references/areas.toml`)**[^areas-manifest]:
  - Update `[areas.python-framework.shards]` (`framework-and-extensions`) to include both `src/py/vertebra/cache/**` and `src/py/vertebra/testing/**`, and verify every surviving top-level package under `src/py/vertebra/` and every `knowledge` path in `areas.toml` resolves on disk.

### Non-Goals

- Moving or merging Python modules in Chapter 06 (Chapters 01–05 own all moves).
- Creating new test files under `src/py/tests/` (`test_import_boundaries.py` is the only modified test file).
- Resolving pre-existing upward-import allowlist entries or editing `.agents/bundles/log.md`.

### Failure Modes

- **Symbol-vs-module false positives**: `from vertebra.framework.app import _helper` must not fail when `_helper` is a symbol inside a public module rather than a `_helper.py` file or `_helper/` directory.
- **Unmapped top-level packages**: A new top-level package under `src/py/vertebra` must fail loudly in `test_top_level_packages_do_not_import_upward` rather than silently bypassing rank checks.
- **Broken OKF or docs links**: Missing `sources:` targets or stale moved paths in `.agents/bundles/` or `docs/` will fail `make review-check`, `make docs`, or `bb okf validate --strict`.

## 3. Documentation & OKF Knowledge Plan

| Artifact | Action | Purpose | Task |
| --- | --- | --- | --- |
| `CHANGELOG.md`, `docs/changelog/index.md` | Update (`## Unreleased`) | Publish full old-to-new import table from the move map | `ch06:t02` |
| `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` | Update | Document private underscore rules, reserved modules, docstring-only `__init__.py`, and import hierarchy | `ch06:t03` |
| `.agents/bundles/knowledge/domains/unreviewed-limitations.md` | Create | List areas without limitation reviews and link issues `#427`–`#430` | `ch06:t03` |
| `.agents/bundles/knowledge/domains/index.md`, `knowledge/index.md`, `bundles/index.md` | Update | Register `unreviewed-limitations.md` across OKF indexes | `ch06:t03`, `ch06:t04` |
| `.agents/skills/review-core/references/areas.toml` | Update | Align review shard globs with reorganized `src/py/vertebra` packages | `ch06:t04` |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task | Files / Tests |
| --- | --- | --- |
| `R7` Permanent underscore-privacy & upward-import AST checks | `ch06:t01` | `src/py/tests/unit/test_import_boundaries.py` |
| `R8` `## Unreleased` old-to-new import table in changelog | `ch06:t02` | `CHANGELOG.md`, `docs/changelog/index.md` |
| `R9` Updated layout chapter, `unreviewed-limitations.md` (`#427`–`#430`), `domains/index.md` | `ch06:t03` | `module-and-class-layout.md`, `unreviewed-limitations.md`, `domains/index.md` |
| `R9`, `R10` Updated `areas.toml`, root indexes, zero-stale-path check, full verification | `ch06:t04` | `areas.toml`, `knowledge/index.md`, `bundles/index.md` |

## 5. Implementation Plan

- [x] [c2662fb] `ch06:t01` — Add `test_underscore_modules_private_to_directory` and `test_top_level_packages_do_not_import_upward` to `test_import_boundaries.py` (tasks/t01-import-boundary-tests.md)
- [x] [c2662fb] `ch06:t02` — Write `## Unreleased` old-to-new import table in `CHANGELOG.md` and `docs/changelog/index.md` (tasks/t02-changelog-old-to-new-table.md)
- [x] [c2662fb] `ch06:t03` — Update `module-and-class-layout.md` and add `unreviewed-limitations.md` linked from `domains/index.md` (tasks/t03-knowledge-layout-and-unreviewed-limitations.md)
- [x] [c2662fb] `ch06:t04` — Update `areas.toml` and bundle indexes, verify zero leftover old paths, and run full `make` and `bb okf` verification (tasks/t04-review-areas-indexes-and-full-verification.md)

### Chapter Check

```bash
uv run --no-sync python .agents/scratch/rewrite_layout.py --all-chapters --check && make dev && make lint && make py-test && make rs-test && make docs && make review-check && bb okf validate --strict --json
```

## 6. Current State & Remaining Plan Snapshot

Chapter 06 is `state: planned`, waiting on `ch05-extensions-agent`. Tasks execute in order (`ch06:t01` -> `ch06:t02` -> `ch06:t03` -> `ch06:t04`), finishing with the stale-path audit, full polyglot verification suite, and strict OKF bundle validation before PR submission.
