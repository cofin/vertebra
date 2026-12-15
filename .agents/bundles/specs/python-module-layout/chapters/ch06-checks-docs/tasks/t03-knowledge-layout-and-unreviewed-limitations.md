---
type: Task
id: "ch06:t03"
chapter_id: ch06-checks-docs
title: "Update module-and-class-layout.md and add unreviewed-limitations.md knowledge chapter"
description: "Update .agents/bundles/knowledge/patterns/python/module-and-class-layout.md with the new Python module layout rules and create .agents/bundles/knowledge/domains/unreviewed-limitations.md linked from domains/index.md."
worksheet_format: compact
status: draft
state: completed
priority: P1
verification_strategy: documentation_validation
depends_on:
  - "ch06:t01"
read_set:
  - ".agents/bundles/knowledge/patterns/python/module-and-class-layout.md:1-140"
  - ".agents/bundles/knowledge/domains/index.md:1-66"
  - ".agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md:1-45"
files:
  - .agents/bundles/knowledge/patterns/python/module-and-class-layout.md
  - .agents/bundles/knowledge/domains/unreviewed-limitations.md
  - .agents/bundles/knowledge/domains/index.md
tests: []
estimated_loc: 150
plan_revision: 2
plan_commit: "85a6ab7"
state_revision: 1
claimed_by: null
claimed_at: null
commit: c2662fbd
sources:
  - id: ch06-spec
    resource: "repo:.agents/bundles/specs/python-module-layout/chapters/ch06-checks-docs/spec.md"
    title: "Chapter 06 specification"
  - id: layout-pattern
    resource: "repo:.agents/bundles/knowledge/patterns/python/module-and-class-layout.md"
    title: "Existing Python module layout knowledge chapter"
  - id: domains-index
    resource: "repo:.agents/bundles/knowledge/domains/index.md"
    title: "Domain knowledge index"
tags:
  - okf-docs
  - python-layout
  - limitations
completed_at: 2026-12-15T05:31:39Z
blocked_reason: null
---

# `ch06:t03` — Update `module-and-class-layout.md` and add `unreviewed-limitations.md`

## Objective & Scope Boundary

Update `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md`[^layout-pattern] with the reorganized Python layout rules, author `.agents/bundles/knowledge/domains/unreviewed-limitations.md` listing the areas without a limitation review yet and linking issues `#427`–`#430`, and register the new chapter in `.agents/bundles/knowledge/domains/index.md`[^domains-index] per Chapter 06[^ch06-spec].

## Bounded Read Manifest

- `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md:1-140` — Current layout truth block, lazy-export section, typing rules, and source links.
- `.agents/bundles/knowledge/domains/index.md:1-66` — Existing limitation chapter links and section formatting (must remain frontmatter-free).
- `.agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md:1-45` — Reference frontmatter and truth-block style for limitation chapters.

## Contracts & Edge Cases

- **`module-and-class-layout.md` updates**:
  - Update the `truth:` block (`<= 40` lines) and Section 1 (`## 1. Module Layout, PEP 810 __lazy_modules__ & PEP 562 Lazy Root Exports`) to document:
    - leading-underscore modules and subpackages are private to their containing directory (imports are allowed from that same directory or from inside that underscore package itself);
    - the four reserved names (`_sync.py`, `_async.py`, `_common.py`, `_typing.py`) may be imported anywhere inside the same top-level package or same extension under `vertebra.extensions.<ext>` (keeping `vertebra._typing` restricted to `vertebra/typing.py`);
    - new subpackage `__init__.py` files hold a docstring only;
    - top-level package layer order and upward-import bans (including the neutral `server` boundary) enforced by `src/py/tests/unit/test_import_boundaries.py`.
  - Verify every `sources[].resource` entry and relative Markdown link in `module-and-class-layout.md` points to valid post-Chapter 05 paths on disk (for example `src/py/vertebra/framework/routing/router.py` and `src/py/vertebra/framework/realtime/live.py`, while `utils/serializers/_json.py`, `extensions/broker/_config.py`, and `framework/queues/base.py` retain their paths).
- **`domains/unreviewed-limitations.md` creation**:
  - OKF `v0.3` frontmatter: `type: Concept`, `title`, `description`, `status: draft`, `tags: [domains, limitations, coverage]`, `sources:` pointing to existing repo files (`domains/index.md`, `areas.toml`, `src/ts/vertebra-client/package.json`, `src/py/vertebra/agent/providers/__init__.py`, `src/py/vertebra/agent/ui/__init__.py`, `src/py/vertebra/agent/workflow.py`, `src/py/vertebra/build/codegen/__init__.py`, `src/py/vertebra/extensions/grpc/__init__.py`, `src/py/vertebra/extensions/apex/__init__.py`, `src/py/vertebra/extensions/broker/__init__.py`), zero `human:` verification entries, `<= 40`-line truth block, zero standalone `---` body rules, and inline `[^id]` citations backed by `sources:` without manual `[^id]:` body definitions.
  - Table listing every area that has no limitation review yet (`Area`, `Scope / Packages`, `Status`, `Tracking Issue`), linking the exact GitHub issues:
    1. TypeScript client (`src/ts/vertebra-client/`) -> `[#427](https://github.com/cofin/vertebra/issues/427)`
    2. Rust driver crates (`src/rs/vertebra-{postgres,mysql,mssql,oracle,sqlite,duckdb,bigquery,spanner,databricks,db2,mongodb,sybase,redis,valkey,resp}/`) -> `[#428](https://github.com/cofin/vertebra/issues/428)`
    3. Agent provider packages (`src/py/vertebra/agent/providers/`) -> `[#429](https://github.com/cofin/vertebra/issues/429)`
    4. Agent UI packages (`src/py/vertebra/agent/ui/`) -> `[#429](https://github.com/cofin/vertebra/issues/429)`
    5. Agent workflow packages (`src/py/vertebra/agent/workflow.py`, `src/py/vertebra/agent/workflow_store.py`) -> `[#429](https://github.com/cofin/vertebra/issues/429)`
    6. Codegen (`src/py/vertebra/build/codegen/`) -> `[#430](https://github.com/cofin/vertebra/issues/430)`
    7. gRPC (`src/py/vertebra/extensions/grpc/`, `src/rs/vertebra-http/src/grpc.rs`) -> `[#430](https://github.com/cofin/vertebra/issues/430)`
    8. APEX (`src/py/vertebra/extensions/apex/`) -> `[#430](https://github.com/cofin/vertebra/issues/430)`
    9. Broker extension (`src/py/vertebra/extensions/broker/`) -> `[#430](https://github.com/cofin/vertebra/issues/430)`
- **`domains/index.md` update**:
  - Keep `.agents/bundles/knowledge/domains/index.md` frontmatter-free and add a link to `unreviewed-limitations.md` under a concise `## Unreviewed Areas` section.

## Test Matrix

Verified by running `uv run --no-sync python -m tools.scripts.review_setup validate --rules bundles` here and full `bb okf validate --strict` plus `make review-check` in `ch06:t04`.

## Verification

```bash
uv run --no-sync python -m tools.scripts.review_setup validate --rules bundles
```

## Acceptance Criteria

- `module-and-class-layout.md` accurately describes the post-reorganization module privacy, reserved names, docstring-only `__init__.py`, and import-boundary rules with valid `sources:`.
- `domains/unreviewed-limitations.md` lists all nine unreviewed areas mapped to issues `#427`–`#430` with valid OKF `v0.3` metadata.
- `domains/index.md` links to `unreviewed-limitations.md` without frontmatter or broken relative links.
