---
type: Task
id: "ch08:t34"
chapter_id: ch08-annotations-docs-verification
title: "Curate product-guidelines.md, tech-stack.md, and module-and-class-layout.md"
description: "Update OKF v0.3 product guidelines, tech stack, and Python layout pattern chapters to reflect BaseStruct gc=True default, msgspec>=0.23.0, zero future annotations (#355), PY-03 TYPE_CHECKING-only PEP 747 TypeForm exception (zero runtime dependency), removed [profile.ci]/tokio-test, locked [profile.release], minified client wheel assets, and ch06 split module paths."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: documentation_validation
depends_on:
  - "ch08:t26"
read_set:
  - ".agents/bundles/product/product-guidelines.md:55-125"
  - ".agents/bundles/product/tech-stack.md:115-203"
  - ".agents/bundles/knowledge/patterns/python/module-and-class-layout.md:60-125"
files:
  - .agents/bundles/product/product-guidelines.md
  - .agents/bundles/product/tech-stack.md
  - .agents/bundles/knowledge/patterns/python/module-and-class-layout.md
tests: []
estimated_loc: 145
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: a053cd41
sources:
  - id: product-guidelines
    resource: "repo:.agents/bundles/product/product-guidelines.md"
    title: "Product and engineering guidelines"
  - id: tech-stack
    resource: "repo:.agents/bundles/product/tech-stack.md"
    title: "Technology stack chapter"
  - id: py-layout
    resource: "repo:.agents/bundles/knowledge/patterns/python/module-and-class-layout.md"
    title: "Python module layout and typing patterns"
tags:
  - okf-docs
  - product
  - python
  - conventions
---

# ch08:t34 — Curate `product-guidelines.md`, `tech-stack.md`, and `module-and-class-layout.md`

## Objective & Scope Boundary

Update `.agents/bundles/product/product-guidelines.md`, `.agents/bundles/product/tech-stack.md`, and `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` to reflect shipped `ch01`–`ch07` and `#355` contracts in present tense[^product-guidelines][^tech-stack][^py-layout].

## Bounded Read Manifest

- `.agents/bundles/product/product-guidelines.md:55-125` — truth block, hot-path value objects, and Python module layout sections.
- `.agents/bundles/product/tech-stack.md:115-203` — Python/Rust/TS dependency floors, Cargo profiles, and client build settings.
- `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md:60-125` — typing rules, `BaseStruct`/`FrozenBaseStruct` GC defaults, and module paths.

## Contracts & Edge Cases

- **`product-guidelines.md`**:
  - Update `BaseStruct`/`FrozenBaseStruct` default to `gc=True` (`#344`) and document the explicit `gc=False` audit rule (strictly flat primitive or acyclic structs only).
  - Remove deleted `TransportArena`/`DataSlab`/`BufferPool` reference (`ch05`), update `from __future__ import annotations` ban (`#355`), and update any `sources[].resource` paths moved by `ch06` (`framework/app/`, `server/responses/`, `server/worker/`).
- **`tech-stack.md`**:
  - Update `msgspec>=0.23.0` (`#345`), record the locked `[profile.release]` measured in `ch04:t26`, remove `[profile.ci]` and `tokio-test` references (`ch05`), and record minified `@vertebra/client` wheel assets without wheel sourcemaps while keeping all 18 root exports (`ch07`).
- **`module-and-class-layout.md`**:
  - Update `BaseStruct`/`FrozenBaseStruct` `gc=True` default vs audited acyclic `gc=False` (`ch02`), record zero `from __future__ import annotations` repo-wide (`#355`), and update moved `sources:` (`framework/app/`, `queues/service/`).
  - Update the `PY-03` typing guidance (lines 66 and 103) to record the `TYPE_CHECKING`-only PEP 747 `from typing_extensions import TypeForm` exception with zero runtime dependency. Quote `"TypeForm[T]"` per `ch02:t03`–`t05`, mirroring existing `TYPE_CHECKING`-only imports in `framework/auth/accounts.py` and `framework/security/_principal.py`.
- Keep truth blocks `<= 40` lines, stamp `verified[0]` with `verified[0].at >= generated.at` and the implementation commit SHA (OKF section 5.3 trust currency), keep current-state prose only (`DOC-05`), and verify zero broken `sources:` or links (`channel.rs` -> `channel/mod.rs`, `framework/_app.py` -> `framework/app/__init__.py`).

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| OKF, links & privacy | Targeted `ReviewSetupValidator` (`bundles`, `privacy`) on these 3 files | Exits `0` |

## Verification

```bash
uv run --no-sync python -c 'from pathlib import Path; import sys; from tools.scripts.review_setup.validator import ReviewSetupValidator; targets = set(sys.argv[1:]); issues = [i for i in ReviewSetupValidator(Path.cwd()).validate(frozenset({"bundles", "privacy"})) if i.path in targets]; print("\n".join(i.format() for i in issues)); sys.exit(1 if issues else 0)' .agents/bundles/product/product-guidelines.md .agents/bundles/product/tech-stack.md .agents/bundles/knowledge/patterns/python/module-and-class-layout.md
```

## Acceptance Criteria

- [x] All three files accurately reflect `gc=True` defaults, `msgspec>=0.23.0`, zero future annotations, the `PY-03` `TYPE_CHECKING`-only PEP 747 `TypeForm` exception (zero runtime dependency), locked release profile, post-`ch06` module paths, and `verified[0].at >= generated.at`.
- [x] Targeted `ReviewSetupValidator` (`bundles`, `privacy`) exits `0` with zero broken `sources[].resource` entries and truth blocks `<= 40` lines.
