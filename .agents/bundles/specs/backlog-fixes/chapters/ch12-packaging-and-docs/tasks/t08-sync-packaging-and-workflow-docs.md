---
type: Task
id: "ch12:t08"
chapter_id: ch12-packaging-and-docs
title: "Update packaging knowledge docs and workflow for core data extensions (#529, #552)"
description: "Sync client-and-packaging-limitations.md, packaging-and-pgo.md, and workflow.md with the #552 vertebra-core vs vertebra-server data extension split and ch03 TSGO_CHECKSUMS updates."
worksheet_format: compact
status: draft
state: pending
priority: medium
verification_strategy: documentation_validation
depends_on:
  - "ch12:t02"
  - "ch12:t03"
  - "ch12:t04"
read_set:
  - ".agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md:80-133"
  - ".agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md:137-185"
  - ".agents/bundles/knowledge/workflow.md:188-205"
files:
  - .agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md
  - .agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md
  - .agents/bundles/knowledge/workflow.md
tests: []
estimated_loc: 120
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: client-pkg-limits
    resource: "repo:.agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md"
    title: "Client, bundler, WASM, and packaging limitations chapter"
  - id: pkg-and-pgo
    resource: "repo:.agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md"
    title: "Standalone, onefile, wheel matrix, and PGO tooling chapter"
  - id: workflow-doc
    resource: "repo:.agents/bundles/knowledge/workflow.md"
    title: "Project workflow and wheel isolation rules"
tags:
  - okf-docs
  - packaging
  - workflow
  - issue-529
  - issue-552
---

## Objective & Scope Boundary

Update `client-and-packaging-limitations.md`, `packaging-and-pgo.md`, and `workflow.md` to document the `#552` core vs server data extension wheel split, aligned `[project.entry-points]`, updated `verify_wheels` / `test_import_boundaries` checks, and `ch03` `TSGO_CHECKSUMS` changes.

Scope boundaries:
- Edit only `.agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md`, `.agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md`, and `.agents/bundles/knowledge/workflow.md`.
- Preserve `<!-- truth: start --> ... <!-- truth: end -->` bounds (`<= 40` lines), valid `sources:` `repo:` URIs, inline `[^id]` citations, and zero standalone `---` rules.

## Bounded Read Manifest

- `.agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md:80-133` — `TSGO_CHECKSUMS` (`92`, `113`) and slim core vs server exclusions (`96`, `111`)[^client-pkg-limits]
- `.agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md:137-185` — `§3 Core/Server Split, Companion Wheel Isolation & Extras Parity` (`139-142`)[^pkg-and-pgo]
- `.agents/bundles/knowledge/workflow.md:188-205` — `Wheel Isolation & Release Guards` (`192`)[^workflow-doc]

## Contracts & Edge Cases

1. **`client-and-packaging-limitations.md`**:
   - Update lines 96 and 111 to record that `vertebra-core` now ships `vertebra/extensions/__init__.py`, `storage_common.py`, and framework-free `sqlalchemy`, `sqlspec`, `alchemy`, and `broker` modules alongside `[project.entry-points."sqlalchemy.dialects"]`, while `vertebra-server` keeps host/protocol extensions (`apex`, `django`, `fastapi`, `flask`, `grpc`, `litestar`, `starlette`, `web`) and the seven framework-coupled files (`alchemy/{native,providers,exceptions}.py`, `sqlspec/{native,store}.py`, `sqlalchemy/store.py`, `broker/plugin.py`) plus `vertebra.agent.host_adapters`, `vertebra.cli.*`, and `vertebra.server.lifespan_hooks`.
   - Verify `TSGO_CHECKSUMS` on lines 92 and 113 against live `src/py/vertebra/build/typecheck.py` after `ch03` and update accordingly.
2. **`packaging-and-pgo.md`**:
   - Update `## 3. Core/Server Split, Companion Wheel Isolation & Extras Parity` to describe the exact `#552` core vs server extension split, separate entry-point groups, and core-plus-driver isolated venv verification in `verify_wheels.py`.
3. **`workflow.md`**:
   - Update `Wheel Isolation & Release Guards` to note the `#552` core vs server `extensions/` partition and `test_import_boundaries.py` core-wheel checks alongside `verify_wheels.py` and `check_package_metadata.py`.

## Test Matrix

- All three documents match live `pyproject.toml`, `src/rs/vertebra-http/pyproject.toml`, `_wheel_verify.py`, and `build/typecheck.py`.
- `bb okf validate --strict --json` and `make review-check` pass.

## Verification

- `bb okf validate --strict --json`
- `make review-check`

## Acceptance Criteria

- Packaging OKF docs accurately reflect `#552` and `ch03` behavior.
- `bb okf validate --strict --json` and `make review-check` pass with zero findings.
