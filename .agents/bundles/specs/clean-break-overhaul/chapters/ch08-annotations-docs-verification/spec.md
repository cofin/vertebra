---
type: Spec
parent_flow: clean-break-overhaul
chapter_id: ch08-annotations-docs-verification
title: "Chapter 08: Future-Annotations Removal, Stability Checks, OKF Docs/ADRs & Release Verification"
description: "Remove from __future__ import annotations across src/py/vertebra, src/py/tests, tools, and _valkey.pyi (#355), add .agents/bundles/specs/index.md link-integrity validation to make review-check, verify #352 and #353 test stability, author ADR-008 through ADR-011, curate OKF v0.3 knowledge, docs/changelog/index.md, and CHANGELOG.md, and run full release, free-threaded 3.14t/3.15t, and benchmark verification for one clean PR closing all 19 issues."
status: stable
state: completed
planning_status: complete
depends_on_chapters:
  - ch06-monolith-rewrites
  - ch07-frontend-hmr-and-ts-sdk
replan_trigger: null
current_task: null
planning_quality: standard
planning_degraded_reason: null
kind: Spec
parent_prd: null
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
last_reviewed_commit: "8847377d"
last_verified_checkpoint: "8847377d"
created_at: "2026-12-12T17:38:00Z"
tags:
  - annotations
  - okf-docs
  - adr
  - changelog
  - verification
  - free-threaded
  - benchmarks
sources:
  - id: valkey-stub
    resource: "repo:src/py/vertebra/_valkey.pyi"
    title: "Native vertebra._valkey extension type stub"
  - id: typing-facade
    resource: "repo:src/py/vertebra/typing.py"
    title: "Public typing facade and lazy optional dependency exports"
  - id: typing-internal
    resource: "repo:src/py/vertebra/_typing.py"
    title: "Internal typing aliases, sentinels, and BaseStruct definitions"
  - id: review-validator
    resource: "repo:tools/scripts/review_setup/validator.py::ReviewSetupValidator"
    title: "OKF v0.3 bundle and review-setup structural validator"
  - id: review-tests
    resource: "repo:src/py/tests/unit/tools/test_review_setup.py"
    title: "Unit test suite for ReviewSetupValidator and CLI"
  - id: review-checklist
    resource: "repo:.agents/skills/review-core/references/checklist.md"
    title: "Vertebra engineering review checklist"
  - id: specs-index
    resource: "repo:.agents/bundles/specs/index.md"
    title: "OKF active specifications index"
  - id: decisions-index
    resource: "repo:.agents/bundles/knowledge/decisions/index.md"
    title: "Architectural Decision Records catalog"
  - id: knowledge-index
    resource: "repo:.agents/bundles/knowledge/index.md"
    title: "OKF v0.3 knowledge base catalog"
  - id: bundles-index
    resource: "repo:.agents/bundles/index.md"
    title: "OKF v0.3 root bundle index"
  - id: workflow-doc
    resource: "repo:.agents/bundles/knowledge/workflow.md"
    title: "Canonical Makefile verification and workflow guide"
  - id: benchmarks-doc
    resource: "repo:.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md"
    title: "Benchmark suite and free-threaded Python verification guide"
  - id: changelog
    resource: "repo:docs/changelog/index.md"
    title: "Public release changelog"
  - id: root-changelog
    resource: "repo:CHANGELOG.md"
    title: "Repository root changelog mirror"
  - id: pyproject
    resource: "repo:pyproject.toml"
    title: "Python package metadata, Ruff, Mypy, and Pyright configuration"
  - id: makefile
    resource: "repo:Makefile"
    title: "Polyglot build, check, docs, and benchmark targets"
  - id: ft-tests
    resource: "repo:src/py/tests/unit/test_freethreaded_gil.py"
    title: "Free-threaded Python GIL-disabled verification suite"
---

# Chapter 08: Future-Annotations Removal, Stability Checks, OKF Docs/ADRs & Release Verification

<!-- truth: start -->
- Chapter 08 delivers root requirement `R-14`, closing `#352`, `#353`, and `#355` and completing final verification for the consolidated clean-break PR closing all 19 open issues (`#339` through `#356`, plus `#359`).
- All Python files carrying `from __future__ import annotations` across `src/py/vertebra/`, `src/py/tests/`, and `tools/` drop the future import, quoting only genuine forward references and `TYPE_CHECKING`-only names while keeping optional dependencies lazy[^valkey-stub][^typing-facade][^pyproject].
- `ReviewSetupValidator._check_bundles` in `tools/scripts/review_setup/validator.py` extracts a shared `_check_relative_links` helper and validates relative `.md` links across `.agents/bundles/specs/index.md` and every bundle `index.md` file under `make review-check`[^review-validator][^review-tests][^specs-index].
- Four new Architectural Decision Records (`adr-008-wire-protocol-v2.md`, `adr-009-flattened-native-routing.md`, `adr-010-direct-db-to-http-data-plane.md`, `adr-011-route-scoped-sqlspec-plugin.md`) are authored and linked from `decisions/index.md`, `knowledge/index.md`, and `.agents/bundles/index.md`[^decisions-index][^knowledge-index][^bundles-index].
- All affected OKF v0.3 product and knowledge chapters (29 primary chapters across `t33`–`t41`, remaining moved-source chapters in `t43`, `workflow.md` in `t42`, and `benchmarks-and-free-threaded.md` in `t44`) plus `checklist.md`, `false-positive-suppressions.md`, and `areas.toml` are curated from shipped `ch01`–`ch07` code with `verified[0].at >= generated.at`, passing `make review-check` and `flow okf validate`[^workflow-doc][^review-checklist].
- `docs/changelog/index.md` and its root mirror `CHANGELOG.md` append clean-break overhaul entries under `## 0.12.0` covering all 19 closed issues after `#355` and `#352`/`#353` verification completes[^changelog][^root-changelog].
- `#352` and `#353` test suites pass across repeated and parallel (`-n auto --dist loadscope`) runs, followed by full `make check`, `make docs`, and free-threaded `3.14t`/`3.15t` tests plus `make bench-ft`[^makefile][^ft-tests]. Release before/after benchmarks (`make build`, `make rs-bench`, `make bench-micro`, `make bench`, `make bench-diff`) complete before PR prep and `bb spec closeout clean-break-overhaul --apply`[^benchmarks-doc].
<!-- truth: end -->

## 1. Specification, Context & Provenance

Chapter 08 is the final convergence and release-verification chapter of `clean-break-overhaul` (`parent_flow: clean-break-overhaul`, `plan_commit: ac9f8e6`). It executes after `ch06-monolith-rewrites` and `ch07-frontend-hmr-and-ts-sdk` so every mechanical annotation edit, Architectural Decision Record, OKF v0.3 knowledge chapter, changelog entry, and release benchmark reflects the final deduplicated, split module tree rather than transient intermediate paths.

Primary-source inspection of the repository at `ac9f8e6` established five concrete baselines that anchor this chapter:

1. **Future-annotations inventory (`#355`)**: The remaining tracked files import `from __future__ import annotations`: 768 `.py` modules and 1 stub (`src/py/vertebra/_valkey.pyi`) under `src/py/vertebra/`, 321 `.py` files under `src/py/tests/` (305 unit, 16 integration), and 54 `.py` files under `tools/` (47 in `tools/benchmarks/`, 7 in `tools/scripts/`, 0 in `tools/scripts/review_setup/`, `tools/docs/`, `tools/pgo/`, or `docs/examples/`)[^valkey-stub][^typing-facade]. Ruff (`UP037`, `TC006`, `F821`, `PLC0415`), Mypy (`strict = true`), bare Pyright (`src/py/vertebra`, `tools`), and 17-extension `mypy.stubtest` are all enforced by `make lint-all`[^pyproject][^makefile].
2. **Missing `specs/index.md` link validation**: `ReviewSetupValidator._check_bundles` skips every reserved filename (`index.md`, `log.md`) when walking `.agents/bundles/specs/` and only validates relative `.md` links inside non-reserved `knowledge/` and `product/` files[^review-validator]. Deleting or archiving a specification leaves dangling links in `.agents/bundles/specs/index.md` undetected by `make review-check`[^specs-index][^review-tests].
3. **Accumulated OKF knowledge and ADR handoffs**: Chapters `ch01` through `ch07` deferred all OKF v0.3 knowledge updates and public changelog edits to `ch08`. Upstream chapters deleted `server/_route_matcher.py`, unused slab `BatchWriter`, and duplicated SQL queue and KV store files, and rewrote `server/_mount_pipeline.py` onto native Rust mount hooks (`WsgiMountCapture`, `RsgiMountProtocol`, `AsgiStreamChannel`) while keeping it on disk as a thin orchestrator. They also split 15 Python monoliths and 10 Rust monoliths into packages, so existing `sources[].resource` URIs, relative links, `areas.toml` shard globs, and `false-positive-suppressions.md` `Scope` entries must update in lockstep before repo-wide `make review-check` runs in `ch08:t43`.
4. **Test stability (`#352`, `#353`) and free-threaded `3.14t`/`3.15t` readiness**: PR stack `#338` (`#357` and `#358`) added extensive mounted-app, WebSocket, discovery, and content-type test suites. All 17 PyO3 extensions declare `#[pymodule(gil_used = false)]` verified by `src/py/tests/unit/test_freethreaded_gil.py` and `make bench-ft`[^ft-tests][^makefile].
5. **Public changelog convention**: `pyproject.toml` holds `current_version = "0.12.0"` (untagged since `v0.11.0`), and PR `#358` appended entries directly under `## 0.12.0` in both `docs/changelog/index.md` and `CHANGELOG.md` using plain prose and `[#NNN](https://github.com/cofin/vertebra/issues/NNN)` links[^changelog][^root-changelog][^pyproject].

## 2. Requirements, Concrete Contracts & Architecture

### Chapter Requirements

| ID | Scope | Requirement | Issues |
| --- | --- | --- | --- |
| CH08-R01 | `#355` Annotation Removal | Remove `from __future__ import annotations` from every Python file in `src/py/vertebra/`, `src/py/tests/`, `tools/`, and `src/py/vertebra/_valkey.pyi`, quoting only genuine forward references and `TYPE_CHECKING`-only names without hoisting optional dependencies out of `if TYPE_CHECKING:` blocks, passing Ruff, Mypy (`strict = true`), bare Pyright, `check_extras`, and 17-extension `mypy.stubtest`[^valkey-stub][^pyproject]. | `#355` |
| CH08-R02 | `make review-check` Link Integrity | Add `.agents/bundles/specs/index.md` (and bundle `index.md`) relative link-integrity validation to `tools/scripts/review_setup/validator.py::ReviewSetupValidator._check_bundles` with positive, negative, and path-escape unit tests in `src/py/tests/unit/tools/test_review_setup.py`[^review-validator][^review-tests]. | Clean-Break |
| CH08-R03 | Architectural Decision Records | Author `adr-008-wire-protocol-v2.md`, `adr-009-flattened-native-routing.md`, `adr-010-direct-db-to-http-data-plane.md`, and `adr-011-route-scoped-sqlspec-plugin.md` under `.agents/bundles/knowledge/decisions/` and link them in `decisions/index.md`, `knowledge/index.md`, and `.agents/bundles/index.md`[^decisions-index][^knowledge-index][^bundles-index]. | Clean-Break |
| CH08-R04 | OKF v0.3 Knowledge & Checklist Sync | Curate all affected OKF v0.3 product and knowledge chapters (`t33`–`t43`, clearing `I204` trust currency across all updated docs), `.agents/skills/review-core/references/checklist.md` (`PY-03` recording the `TYPE_CHECKING`-only PEP 747 `from typing_extensions import TypeForm` exception with zero runtime dependency, `PY-04`, `FFI-09`, `PERF-09`), `false-positive-suppressions.md` (`FP-RT-01`, `FP-RT-02`), and `areas.toml` so every shipped `ch01`–`ch07` contract, split package path, and `sources[].resource` URI passes `make review-check` and `flow okf validate`[^workflow-doc][^review-checklist]. | Clean-Break |
| CH08-R05 | Public Changelog | Update `docs/changelog/index.md` and `CHANGELOG.md` under `## 0.12.0` with clear cold-reader summaries of all breaking changes, additions, removals, performance gains, and fixes referencing all 19 closed issues (`#339`–`#356`, `#359`), passing `make docs` on a quiet source tree after `t30` and `t43`[^changelog][^root-changelog]. | `#339`–`#356`, `#359` |
| CH08-R06 | `#352` / `#353` Stability | Verify `#352` and `#353` tests pass cleanly without flakiness across repeated runs and parallel `-n auto --dist loadscope` execution, fixing any timing, ordering, or cleanup defect uncovered. | `#352`, `#353` |
| CH08-R07 | Full Release, Free-Threaded & Benchmark Verification + PR Prep | Run `make check`, `make docs`, free-threaded `3.14t`/`3.15t` tests (mirroring `.github/workflows/ci.yml`: Linux x86_64 `CXXFLAGS` with `-include x86gprintrin.h` for `grpcio`, `.venv-ft` synced via `--frozen --no-install-local --group build --group test`, and all 17 PyO3 extensions built into `src/rs/target-ft` via `maturin develop --uv` with `--features test-server` for `mysql`) plus `make bench-ft`, and release before/after benchmarks (`make build`, `make rs-bench`, `make bench-micro`, `make bench`, `make bench-diff`); update harness/config contracts in `knowledge/testing/benchmarks-and-free-threaded.md` (keeping throughput numbers strictly in `tools/benchmarks/results/` and the PR summary), prepare the single clean pull request closing all 19 issues, and hand off spec archival to `bb spec closeout clean-break-overhaul --apply`[^makefile][^benchmarks-doc][^ft-tests]. | `#339`–`#356`, `#359` |

### Concrete Contracts

1. **Future-Annotations Removal Contract (`#355`)**:
   - **Zero Remaining Occurrences**: `rg -n "from __future__ import annotations" src/py/vertebra src/py/tests tools` exits with zero matches.
   - **Quoting Discipline**:
     - Quote ONLY (a) names imported exclusively inside `if TYPE_CHECKING:` blocks, (b) self-references inside a class body (`def clone(self) -> "MyClass":`, unless `Self` is already used), and (c) genuine forward references to classes or aliases defined later in the same module.
     - Never quote names already bound at runtime before the annotation (Ruff `UP037` rejects unnecessary annotation quotes).
     - Never hoist optional third-party imports (`sqlspec`, `litestar`, `pydantic`, `pyarrow`, `numpy`, `polars`, `sqlalchemy`, `django`, `fastapi`, `flask`, `starlette`, `google.adk`, `grpc`, `attrs`, `uvicorn`, `websockets`) out of `if TYPE_CHECKING:` blocks (enforced by `check_extras.py`, `test_import_boundaries.py`, and startup import-time budget).
     - Keep `src/py/vertebra/_valkey.pyi` free of `from __future__ import annotations`; PEP 484 stub files defer annotation evaluation natively across `mypy`, `pyright`, and `mypy.stubtest`[^valkey-stub].
     - Keep zero inline `#` comments in every touched `.py` file (`PY-02`).
     - Keep every `ch08:tNN` task resilient to `ch05`/`ch06` file deletions and splits by dynamically discovering every `.py` file inside its owned package subtree at execution time.

2. **`ReviewSetupValidator` Link-Integrity Contract (`tools/scripts/review_setup/validator.py`)**:
   - Add private helper method `_check_relative_links(self, md_path: Path, doc: MarkdownDocument) -> list[ReviewIssue]` on `ReviewSetupValidator`[^review-validator]:
     - Computes `rel_file = str(md_path.relative_to(self.repo_root))` and `repo_root_resolved = self.repo_root.resolve()`.
     - Iterates `(target, line_no)` in `doc.links`, strips `#fragment` (`target_clean = target.split("#", 1)[0].strip()`), skips empty targets and external URIs (`_URI_SCHEME.match(target_clean)` or `target_clean.startswith("//")`).
     - For local `.md` targets: resolves `resolved = (md_path.parent / target_clean).resolve()`, checks `resolved.is_relative_to(repo_root_resolved) and resolved.exists()`, and appends `ReviewIssue("bundles", rel_file, line_no, f"relative link '{target}' does not resolve")` on failure.
   - Call `_check_relative_links` from `_check_bundles` on:
     - `.agents/bundles/specs/index.md` whenever present (catching dangling links to archived or deleted specifications).
     - Any `.agents/bundles/specs/*/chapters/index.md` whenever present.
     - `.agents/bundles/index.md`, `.agents/bundles/research/index.md`, and every `index.md` under `.agents/bundles/knowledge/` and `.agents/bundles/product/`.
     - Every non-reserved `.md` file under `knowledge/` and `product/` (replacing the inline link loop at lines 290–302).
   - Preserve compatibility with isolated unit tests (`build_minimal_review_tree(tmp_path)`) where `.agents/bundles/specs/index.md` does not exist: missing `specs/index.md` produces zero issues.

3. **ADR Format Contract (`.agents/bundles/knowledge/decisions/adr-008..011-*.md`)**:
   - Frontmatter: `type: Decision`, `title: "ADR-0NN: ..."`, `description`, `status: stable`, `tags` (3–6 lowercase hyphenated slugs), `generated`, `sources` (live `repo:` URIs verified on disk after `ch01`–`ch07`), and `verified` (with exact implementation commit SHA).
   - Body: `<= 40`-line bounded truth block with inline source citations referencing `sources[].id`, followed by `## Context`, `## Decision`, `## Alternatives Rejected`, and `## Consequences` (zero standalone `---` rules and zero manual footnote definitions).

4. **OKF v0.3 Knowledge & Changelog Contract**:
   - Every updated chapter under `.agents/bundles/{product,knowledge}/` keeps current-state prose only (`DOC-05`), a `<= 40`-line truth block (`DOC-02`), and live post-`ch05`/`ch06` `repo:` `sources` (`DOC-03`). Each edited chapter also stamps `verified[0].at >= generated.at` (clearing `I204` on `routing-and-app.md`), with zero privacy findings (`DOC-06`) and zero retired vocabulary words.
   - Validator and documentation tasks in Steps 1–3 (`t26` in Step 1, `t31`/`t32`/`t34`–`t41` in Step 2, and `t33` in Step 3) avoid repo-wide `make review-check`. Instead, `t26` runs `-k "not test_real_repo"` and `t31`–`t41` run targeted per-file `ReviewSetupValidator` checks until `ch08:t43` converges all `knowledge/` chapters.
   - `docs/changelog/index.md` and root `CHANGELOG.md` append plain-prose user-first bullets under `## 0.12.0` (matching `pyproject.toml` `current_version = "0.12.0"`) grouped under `Added`, `Changed`, `Removed`, and `Fixed`, linking all 19 closed GitHub issues (`#339`–`#356`, `#359`), and pass `make docs` after `t30` and `t43` complete.

5. **Final Verification & Single Clean PR Contract**:
   - Zero occurrences of `from __future__ import annotations` across `src/py/vertebra/`, `src/py/tests/`, and `tools/`.
   - `make review-check`, `flow okf validate`, `make check`, `make docs`, free-threaded `3.14t`/`3.15t` tests (mirroring `.github/workflows/ci.yml`: Linux x86_64 `CXXFLAGS` with `-include x86gprintrin.h` for `grpcio`, `.venv-ft` synced via `--frozen --no-install-local --group build --group test`, and all 17 PyO3 extensions built into `src/rs/target-ft` via `maturin develop --uv` with `--features test-server` for `mysql` and zero skipped extensions), `make bench-ft`, and release before/after benchmarks (`make build`, `make rs-bench`, `make bench-micro`, `make bench`, `make bench-diff`) all pass. Throughput numbers stay strictly inside `tools/benchmarks/results/` and the PR summary (`benchmarks-and-free-threaded.md` updates only harness/config contracts).
   - `ch08:t44` completes while `clean-break-overhaul` is still active and passes `make review-check`; archival, `.agents/bundles/log.md` closeout, `.agents/bundles/specs/index.md` reset, and final post-closeout `make review-check` run via `bb spec closeout clean-break-overhaul --apply` after `ch08:t44` completes.
   - Branch stays on `feat/clean-break-overhaul` with signed conventional commits (`commit.gpgsign=true`); pull request body lists all 19 `Closes #NNN` references, breaking changes table, benchmark before/after table, and verification summary. Commits remain local until user delivery confirmation.

### Alternatives Considered

#### Crossroad 1: Future-Annotations Removal Strategy (`#355`)

| Interface Shape | Module Depth | Locality of Change | Adapter Count | Decision |
| --- | --- | --- | --- | --- |
| **A. Subtree-partitioned AST pass quoting only `TYPE_CHECKING`-only and genuine forward references, backed by Ruff `UP037` + Mypy + Pyright + 17-extension `stubtest`** (`repo:src/py/vertebra/_valkey.pyi`, `repo:pyproject.toml`) | High: keeps annotations evaluated natively at runtime in Python 3.12–3.15t while preserving lazy optional imports and strict static checks | High: 29 package-scoped tasks on separate subtrees execute in parallel with `<= 245` LOC each and immediate per-subtree verification | 0 (no runtime shims or wrapper helpers) | **Selected** |
| **B. Blanket-quote every annotation after stripping `from __future__ import annotations`** (`repo:pyproject.toml`) | Low: forces stringified annotations everywhere and conflicts directly with enabled Ruff `UP037` | Low: requires suppressing `UP037` globally or rewriting every quoted non-forward annotation in a second pass | 1 (custom Ruff exemption) | Rejected: violates `#355` requirement to quote only genuine forward and `TYPE_CHECKING` names |
| **C. Hoist all `if TYPE_CHECKING:` imports to runtime module top level** (`repo:src/py/vertebra/typing.py`, `repo:src/py/tests/unit/test_import_boundaries.py`) | Low: breaks optional extras isolation and introduces circular imports across framework, db, and extensions | Low: fails `check_extras.py`, `test_import_boundaries.py`, and regresses `import vertebra` startup latency | 0 | Rejected: violates lazy startup and optional-extra isolation contracts |

#### Crossroad 2: `.agents/bundles/specs/index.md` Link-Integrity Placement (`make review-check`)

| Interface Shape | Module Depth | Locality of Change | Adapter Count | Decision |
| --- | --- | --- | --- | --- |
| **A. Shared `ReviewSetupValidator._check_relative_links` helper inside `_check_bundles` covering `specs/index.md`, `specs/*/chapters/index.md`, and all bundle `index.md` files** (`repo:tools/scripts/review_setup/validator.py::ReviewSetupValidator`) | High: single link-resolution implementation shared across reserved indexes and knowledge chapters with repo-root containment guard | High: edits one module (`validator.py`) and its canonical unit suite (`test_review_setup.py`), running automatically inside `make review-check` and `make lint` | 1 (`_check_relative_links` helper) | **Selected** |
| **B. Standalone shell script in `Makefile` `review-check` checking only `.agents/bundles/specs/index.md`** (`repo:Makefile`) | Low: duplicates Markdown link parsing outside `MarkdownDocument` and skips code-fence awareness | Low: splits OKF validation across two commands and skips `test_review_setup.py` unit coverage | 2 (validator + ad-hoc script) | Rejected: misses code-fenced links and fragments validation |
| **C. Require reverse linkage (fail if any `specs/<flow>/spec.md` is omitted from `specs/index.md`)** (`repo:tools/scripts/review_setup/validator.py::ReviewSetupValidator`, `repo:src/py/tests/unit/tools/test_review_setup.py`) | Medium: enforces two-way sync | Low: breaks existing isolated `test_review_setup.py` fixtures that omit `specs/index.md` and trips active spec initialization workflows | 1 | Rejected: high false-positive rate during active spec planning |

### Non-Goals

- **No feature changes or hot-path algorithm rewrites**: All runtime, wire, SQLSpec, performance, deduplication, monolith-split, and frontend changes belong to `ch01`–`ch07`. Chapter 08 edits production code only for `#355` annotation cleanup, `ReviewSetupValidator` link integrity, and any defect uncovered by `#352`/`#353` stability verification.
- **No runtime or blanket `typing_extensions` imports or `UP037` suppressions**: Every module uses native Python 3.12+ typing (PEP 585/604/695) with minimal forward-reference quoting; the narrow `PY-03` exception permits `from typing_extensions import TypeForm` strictly inside `if TYPE_CHECKING:` (quoting `"TypeForm[T]"` with zero runtime dependency, mirroring existing `TYPE_CHECKING`-only `typing_extensions` imports in `framework/auth/accounts.py` and `framework/security/_principal.py`).
- **No automatic `git push` or Git tag mutation**: Commits remain signed and local on `feat/clean-break-overhaul` until explicit user delivery approval.
- **No deletion of shipped documentation pages**: `docs/changelog/index.md` and `CHANGELOG.md` append new release notes under `## 0.12.0` without rewriting historical releases (`0.11.0` and earlier).

### Failure Modes

- **Runtime `NameError` on class/module import after removing `from __future__ import annotations`**: Caused by leaving an unquoted `TYPE_CHECKING`-only symbol or forward class reference in a function signature or class-body attribute annotation. Mitigated by importing every non-optional module in each task's subtree, running `ruff check` (`F821`, `UP037`) + `mypy` (`strict = true`) + `pyright` + canonical `pytest` per subtree, and running full `make check` in `t44`.
- **Import-time or optional-extra regression from hoisting `TYPE_CHECKING` imports**: Moving `sqlspec`, `litestar`, `pyarrow`, `pydantic`, or `sqlalchemy` out of `if TYPE_CHECKING:` breaks `check_extras.py` and `test_import_boundaries.py`. Mitigated by strict rule prohibiting hoisting optional or cyclic imports, verified by `test_import_boundaries.py` in `t30` and `check_extras` in `make check` (`t44`).
- **Broken `sources[].resource` URIs, shard globs, or suppression scopes after `ch05`/`ch06` deletions and splits**: Stale paths such as `server/_route_matcher.py`, `framework/_app.py`, `server/worker.py`, or `channel.rs` fail `make review-check`. Mitigated by isolated tests in Step 1 (`t26`), targeted per-file checks in Step 2 (`t31`, `t32`, `t34`–`t41`) and Step 3 (`t33`, updating `product.md` and `false-positive-suppressions.md`), and converging all remaining `knowledge/` chapters plus `areas.toml` with repo-wide `make review-check` and `bb validate --okf --strict` in `t43`.
- **Flaky parallel test failures under `#352`/`#353` or unbuilt companion extensions under `.venv-ft`**: Port contention, shared-memory cleanup races, or missing free-threaded builds can surface under `-n auto` or `Py_GIL_DISABLED`. Mitigated by 3x repeated + parallel execution in `t43` and explicit `.venv-ft` `--frozen --no-install-local --group build --group test` sync (with Linux x86_64 `CXXFLAGS` for `grpcio`), 17-extension `CARGO_TARGET_DIR="$(pwd)/src/rs/target-ft"` `maturin develop --uv` build, zero-skip `test_freethreaded_gil.py`, and separate `make bench-ft` runs in `t44`.
- **Resident `state: completed` spec failing `make review-check` at closeout**: Leaving `clean-break-overhaul/spec.md` with `state: completed` trips `ReviewSetupValidator._check_bundles`. Mitigated by completing `t44` while the spec is active, then archiving and resetting `log.md` and `specs/index.md` via `bb spec closeout clean-break-overhaul --apply` followed by a final `make review-check`.

## 3. Documentation & OKF Knowledge Plan

Chapter 08 executes the full documentation and OKF v0.3 curation plan deferred by `ch01`–`ch07`:

1. **New ADRs & Bundle Indexes (`.agents/bundles/knowledge/decisions/`)** (`t31`, `t32`, `t33`):
   - `adr-008-wire-protocol-v2.md`, `adr-009-flattened-native-routing.md`, `adr-010-direct-db-to-http-data-plane.md`, `adr-011-route-scoped-sqlspec-plugin.md`, linked in `decisions/index.md`, `knowledge/index.md`, and `.agents/bundles/index.md`.
2. **Product, Knowledge Chapters & Review Config** (`t33`–`t44`):
   - Product, suppressions & Python layout (`t33`, `t34`): `product/product.md`, `.agents/skills/review-core/references/false-positive-suppressions.md`, `product/product-guidelines.md`, `product/tech-stack.md`, `knowledge/patterns/python/module-and-class-layout.md`.
   - IPC, HTTP & worker architecture (`t35`, `t36`): `knowledge/architecture/ipc/ring-buffers-and-shm.md`, `tiered-rings-and-batch-bridge.md`, `knowledge/architecture/http/ingress-and-routing.md`, `protocol-and-offload-modules.md`, `knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md`, `knowledge/patterns/rust/ffi-and-gil-discipline.md`, `knowledge/gotchas/pyo3-and-python-runtime.md`.
   - Serialization, dispatch & server domain (`t37`, `t41`): `knowledge/patterns/python/serialization-and-utils.md`, `knowledge/patterns/python/hot-path-and-async-dispatch.md`, `knowledge/domains/server/mounted-vertebra-apps.md`, `server-runtime-limitations.md`, `worker-and-protocols.md`.
   - SQLSpec, drivers, storage & framework (`t38`, `t39`, `t41`): `knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md`, `sqlspec-limitations.md`, `knowledge/domains/data/database-drivers-and-dialers.md`, `database-driver-limitations.md`, `knowledge/domains/storage/object-storage.md`, `knowledge/domains/framework/distributed-queues-and-email.md`, `routing-and-app.md`, `live-state.md`, `plugin-limitations.md`, `knowledge/domains/agent/mcp-and-a2a-protocol-harness.md`.
   - Frontend & TypeScript (`t40`): `knowledge/architecture/frontend/bundler-hmr-and-ssr.md`, `knowledge/domains/frontend/bundler-and-client-sdk.md`, `knowledge/patterns/typescript/client-and-adapter-subpaths.md`.
   - Remaining moved-source `knowledge/` chapters & `areas.toml` (`t43`): all 20 remaining `knowledge/` chapters referencing split monolith paths plus `areas.toml` shard globs (`channel/**`, `assets/**`, `config/**`, `response/**`).
   - Workflow, review checklist, changelog & benchmark harness (`t42`, `t44`): `knowledge/workflow.md`, `.agents/skills/review-core/references/checklist.md`, `docs/changelog/index.md`, `CHANGELOG.md`, and `knowledge/testing/benchmarks-and-free-threaded.md`.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Issues | Implementing Tasks | Primary Verification Strategy | Canonical Test / Check Targets |
| --- | --- | --- | --- | --- |
| CH08-R01 (`#355` future-annotations removal) | `#355` | `ch08:t01`–`ch08:t25`, `ch08:t27`–`ch08:t30` | `static_validation` | `ruff check`, `mypy`, `pyright`, `mypy.stubtest` (17 extensions), `src/py/tests/unit/test_typing.py`, `src/py/tests/unit/test_import_boundaries.py` |
| CH08-R02 (`specs/index.md` link-integrity check) | Clean-Break | `ch08:t26` | `behavior_tdd` | `src/py/tests/unit/tools/test_review_setup.py`, `make review-check` (converged in `t43`) |
| CH08-R03 (ADR-008 through ADR-011) | Clean-Break | `ch08:t31`, `ch08:t32`, `ch08:t33` | `documentation_validation` | Targeted `ReviewSetupValidator` per file, converged `make review-check` and `flow okf validate` |
| CH08-R04 (OKF v0.3 knowledge & checklist sync) | Clean-Break | `ch08:t33`–`ch08:t41`, `ch08:t43`, `ch08:t42` | `documentation_validation` | Targeted `ReviewSetupValidator` in Step 2–3; full `make review-check`, `test_review_setup.py`, and `flow okf validate` in `t43` and `t42` |
| CH08-R05 (Public changelog) | `#339`–`#356`, `#359` | `ch08:t42` | `documentation_validation` | `make review-check`, `flow okf validate`, `make docs` |
| CH08-R06 (`#352` / `#353` test stability) | `#352`, `#353` | `ch08:t43` | `regression_tdd` | `src/py/tests/integration/server/`, `src/py/tests/unit/server/`, `src/py/tests/unit/framework/test_response_content_type.py`, `src/py/tests/unit/testing/` |
| CH08-R07 (Full release, `3.14t`/`3.15t`, benchmarks & PR prep) | `#339`–`#356`, `#359` | `ch08:t44` | `integration_acceptance` | `make check`, `make docs`, `.venv-ft` 17-extension `test_freethreaded_gil.py`, `make bench-ft`, `make bench`, `make bench-diff`, `make review-check`, `flow okf validate` |

## 5. Implementation Plan

Tasks are partitioned into seven dependency steps so every parallel worker edits completely separate file subtrees and separate test targets, with every worksheet sized at `<= 245` LOC.

### Execution Order

1. **Step 1 (Parallel roots — 22 tasks)**:
   - `#355` leaf subtrees in `src/py/vertebra/`: `ch08:t01`–`ch08:t06`, `ch08:t08`, `ch08:t10` (non-MCP `agent` subpackages/root files + `telemetry`, eliminating the prior Step 3 serial bottleneck), `ch08:t11`–`ch08:t15`, `ch08:t17`–`ch08:t19`, `ch08:t21`–`ch08:t25`.
   - `review_setup` link-integrity check: `ch08:t26` (edits `tools/scripts/review_setup/validator.py` and runs isolated `test_review_setup.py -k "not test_real_repo"`).
2. **Step 2 (Parallel after Step 1 — 15 tasks)**:
   - `#355` parent sweeps: `ch08:t07` (`framework`), `ch08:t09` (`agent/mcp`), `ch08:t16` (`db`), `ch08:t20` (`extensions/sqlspec`), `ch08:t27` (`tools`, after `ch08:t26`).
   - New ADRs and OKF knowledge curation (after `ch08:t26` completes `validator.py` edits so `ReviewSetupValidator` runs against final link rules without read-write races): `ch08:t31`, `ch08:t32`, `ch08:t34`–`ch08:t41` (using targeted per-file `ReviewSetupValidator` validation).
3. **Step 3 (Parallel after Step 2 — 3 tasks)**:
   - `#355` test sweeps (after all `src/py/vertebra/` and `tools/` `#355` tasks): `ch08:t28` (`src/py/tests/unit/db/adapters`), `ch08:t29` (`src/py/tests/unit/extensions` + `src/py/tests/unit/framework`).
   - Bundle indexes, product overview & suppressions sync (after `ch08:t26`, `ch08:t31`, and `ch08:t32`): `ch08:t33` (links ADR-008..011 in `decisions/index.md`, `knowledge/index.md`, and `.agents/bundles/index.md`; updates `product/product.md` and `false-positive-suppressions.md` with targeted `ReviewSetupValidator` checks).
4. **Step 4 (1 task)**:
   - `ch08:t30` (remaining `src/py/tests/unit` + `src/py/tests/integration` `#355` sweep + repo-wide zero-occurrence check + full Ruff/Mypy/Pyright/`check_extras`/17-extension stubtest verification).
5. **Step 5 (Convergence check — 1 task)**:
   - `ch08:t43` (`#352` and `#353` 3x repeated + parallel stability verification, remaining 20 OKF `knowledge/` chapters + `areas.toml` sweep, full repo-wide `make review-check`, full unfiltered `test_review_setup.py`, and `flow okf validate`).
6. **Step 6 (Workflow, checklist & public changelog — 1 task)**:
   - `ch08:t42` (runs after `ch08:t43` on a quiet source tree with verified `#355`/`#352`/`#353` results; updates `workflow.md`, `checklist.md`, `docs/changelog/index.md`, and `CHANGELOG.md` under `## 0.12.0`, passing `make review-check`, `flow okf validate`, and `make docs`).
7. **Step 7 (Final release verification & PR prep — 1 task)**:
   - `ch08:t44` (`make check`, `make docs`, Linux x86_64 `CXXFLAGS` + `.venv-ft` `--frozen --no-install-local --group build --group test` + `CARGO_TARGET_DIR="$(pwd)/src/rs/target-ft"` 17-extension `maturin develop --uv` + `-X gil=0` pytest + `make bench-ft`, release before/after benchmarks, `benchmarks-and-free-threaded.md` harness/config update, `make review-check`, `flow okf validate`, and single clean PR preparation before `bb spec closeout clean-break-overhaul --apply`).

### Task Checklist

- [x] [30416beb] ch08:t01 — Remove future annotations in `_typing.py`, `typing.py`, and `_valkey.pyi` (tasks/t01-annotations-root-typing-and-valkey-stub.md)
- [x] [30416beb] ch08:t02 — Remove future annotations in `vertebra/server`, `supervisor`, and `testing` (tasks/t02-annotations-server-supervisor-testing.md)
- [x] [30416beb] ch08:t03 — Remove future annotations in `vertebra/cache`, `storage`, and `utils` (tasks/t03-annotations-cache-storage-utils.md)
- [x] [30416beb] ch08:t04 — Remove future annotations in `vertebra/build`, `cli`, and `embeddings` (tasks/t04-annotations-build-cli-embeddings.md)
- [x] [30416beb] ch08:t05 — Remove future annotations in `framework/auth`, `security`, and `email` (tasks/t05-annotations-framework-auth-security-email.md)
- [x] [30416beb] ch08:t06 — Remove future annotations in `framework/queues`, `di`, and `params` (tasks/t06-annotations-framework-queues-di-params.md)
- [x] [30416beb] ch08:t07 — Remove remaining future annotations across `vertebra/framework` (tasks/t07-annotations-framework-root.md)
- [x] [30416beb] ch08:t08 — Remove future annotations in `agent/mcp/_core` and `agent/mcp/transports` (tasks/t08-annotations-agent-mcp-core-transports.md)
- [x] [30416beb] ch08:t09 — Remove remaining future annotations across `vertebra/agent/mcp` (tasks/t09-annotations-agent-mcp-root.md)
- [x] [30416beb] ch08:t10 — Remove future annotations across non-MCP `vertebra/agent` and `telemetry` (tasks/t10-annotations-agent-and-telemetry.md)
- [x] [30416beb] ch08:t11 — Remove future annotations in `db/adapters/postgres` and `sqlite` (tasks/t11-annotations-db-postgres-sqlite.md)
- [x] [30416beb] ch08:t12 — Remove future annotations in `db/adapters/oracle`, `spanner`, and `bigquery` (tasks/t12-annotations-db-oracle-spanner-bigquery.md)
- [x] [30416beb] ch08:t13 — Remove future annotations in `db/adapters/mongodb`, `redis`, and `valkey` (tasks/t13-annotations-db-mongodb-redis-valkey.md)
- [x] [30416beb] ch08:t14 — Remove future annotations in `db/adapters/db2`, `mssql`, and `mysql` (tasks/t14-annotations-db-db2-mssql-mysql.md)
- [x] [30416beb] ch08:t15 — Remove future annotations in `db/adapters/databricks`, `duckdb`, and `sybase` (tasks/t15-annotations-db-databricks-duckdb-sybase.md)
- [x] [30416beb] ch08:t16 — Remove remaining future annotations across `vertebra/db` core and `datafusion` (tasks/t16-annotations-db-core.md)
- [x] [30416beb] ch08:t17 — Remove future annotations in `sqlspec/adapters/bigquery`, `duckdb`, and `mssql` (tasks/t17-annotations-sqlspec-bq-duckdb-mssql.md)
- [x] [30416beb] ch08:t18 — Remove future annotations in `sqlspec/adapters/mysql`, `oracle`, and `postgres` (tasks/t18-annotations-sqlspec-mysql-oracle-pg.md)
- [x] [30416beb] ch08:t19 — Remove future annotations in `sqlspec/adapters/spanner`, `sqlite`, and `_adk` (tasks/t19-annotations-sqlspec-spanner-sqlite-adk.md)
- [x] [30416beb] ch08:t20 — Remove remaining future annotations across `vertebra/extensions/sqlspec` (tasks/t20-annotations-sqlspec-core.md)
- [x] [30416beb] ch08:t21 — Remove future annotations in `vertebra/extensions/litestar` (tasks/t21-annotations-ext-litestar.md)
- [x] [30416beb] ch08:t22 — Remove future annotations in `extensions/django`, `_web`, and `starlette` (tasks/t22-annotations-ext-django-web-starlette.md)
- [x] [30416beb] ch08:t23 — Remove future annotations in `extensions/fastapi`, `flask`, and `grpc` (tasks/t23-annotations-ext-fastapi-flask-grpc.md)
- [x] [30416beb] ch08:t24 — Remove future annotations in `extensions/alchemy` and `apex` (tasks/t24-annotations-ext-alchemy-apex.md)
- [x] [30416beb] ch08:t25 — Remove future annotations in `extensions/sqlalchemy`, `broker`, and `_storage_common.py` (tasks/t25-annotations-ext-sqlalchemy-broker.md)
- [x] [1c83b632] ch08:t26 — Add `.agents/bundles/specs/index.md` link-integrity check to `ReviewSetupValidator` (tasks/t26-review-setup-specs-index-links.md)
- [x] [30416beb] ch08:t27 — Remove future annotations in `tools/benchmarks` and `tools/scripts` (tasks/t27-annotations-tools.md)
- [x] [73515656] ch08:t28 — Remove future annotations in `src/py/tests/unit/db/adapters` (tasks/t28-annotations-tests-db-adapters.md)
- [x] [73515656] ch08:t29 — Remove future annotations in `src/py/tests/unit/extensions` and `framework` (tasks/t29-annotations-tests-ext-framework.md)
- [x] [73515656] ch08:t30 — Remove remaining test future annotations and verify repo-wide `#355` checks (tasks/t30-annotations-tests-remaining-and-verify.md)
- [x] [a053cd41] ch08:t31 — Author ADR-008 (Wire Protocol v2) and ADR-009 (Flattened Native Routing) (tasks/t31-adr-008-wire-v2-and-adr-009-routing.md)
- [x] [a053cd41] ch08:t32 — Author ADR-010 (Direct DB-to-HTTP Data Plane) and ADR-011 (Route-Scoped SQLSpecPlugin) (tasks/t32-adr-010-data-plane-and-adr-011-sqlspec-plugin.md)
- [x] [a053cd41] ch08:t33 — Link ADR-008 through ADR-011 in all three bundle indexes, curate `product.md`, and update `false-positive-suppressions.md` (tasks/t33-link-adrs-in-bundle-indexes.md)
- [x] [a053cd41] ch08:t34 — Curate `product-guidelines.md`, `tech-stack.md`, and `module-and-class-layout.md` (tasks/t34-okf-product-and-python-layout.md)
- [x] [a053cd41] ch08:t35 — Curate IPC ring, batch-bridge, and HTTP ingress-routing architecture chapters (tasks/t35-okf-arch-ipc-and-http-routing.md)
- [x] [a053cd41] ch08:t36 — Curate HTTP offload, worker PyO3 FFI, Rust FFI discipline, and `pyo3-and-python-runtime.md` chapters (tasks/t36-okf-arch-offload-worker-and-rust-ffi.md)
- [x] [a053cd41] ch08:t37 — Curate serialization patterns, mounted apps, server limitations, and `hot-path-and-async-dispatch.md` chapters (tasks/t37-okf-serialization-mounts-limitations.md)
- [x] [a053cd41] ch08:t38 — Curate SQLSpec, SQLSpec limitations, and database driver chapters (tasks/t38-okf-sqlspec-and-drivers.md)
- [x] [a053cd41] ch08:t39 — Curate object storage, distributed queues/email, framework routing, and `live-state.md` chapters (tasks/t39-okf-storage-queues-and-routing.md)
- [x] [a053cd41] ch08:t40 — Curate frontend bundler/HMR, client SDK domain, and TypeScript pattern chapters (tasks/t40-okf-frontend-and-typescript.md)
- [x] [a053cd41] ch08:t41 — Curate worker protocols, MCP/A2A harness, database driver limitations, and `plugin-limitations.md` chapters (tasks/t41-okf-worker-agent-and-db-limitations.md)
- [x] [eb00bd21] ch08:t43 — Verify `#352`/`#353` test stability and audit remaining OKF `sources` and `areas.toml` via `make review-check` (tasks/t43-stability-352-353-and-okf-audit.md)
- [x] [4fd5f786] ch08:t42 — Curate `workflow.md`, `checklist.md`, `docs/changelog/index.md`, and `CHANGELOG.md` under `## 0.12.0` (tasks/t42-okf-workflow-checklist-and-changelog.md)
- [x] [8847377d] ch08:t44 — Run full release, `3.14t`/`3.15t`, and benchmark checks and prepare consolidated PR (tasks/t44-full-release-verification-benchmarks-and-pr.md)

### Quiet Chapter Verification Commands

Run these quiet checks after completing the chapter tasks:

```bash
rg -n "from __future__ import annotations" src/py/vertebra src/py/tests tools && exit 1 || true
make review-check
flow okf validate
make check
make docs
make bench-ft
make bench
make bench-diff
```

## 6. Verification

The staged release gate covers all 17 native modules, lint and type checks, 2,376 Rust tests, 381 TypeScript tests and 20,348 Python tests with 542 skips. The locked SQLSpec 0.76.0 wheel emits 142 deprecation warnings. The compiled SQLSpec patch at the same tree as `2181f9a6` passes the full Python suite with zero warnings. Both upstream regression probes pass with that wheel.

All 17 modules retain GIL-disabled execution on 3.14.10t and 3.15.2t. Each interpreter passes the 169-test GIL and hot-path gate with zero skips. Linux-specific shared memory checks require Linux CI.

The release comparison uses the same host, records both release profiles and reports concurrent compilation. All 17 staged wheels pass native module isolation checks. The final release reinstallation and packaging run continues independently at user request. The PR draft and ignored benchmark output hold the measurements. The separate benchmark plan remains pending.
