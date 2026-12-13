---
type: Task
id: "ch08:t33"
chapter_id: ch08-annotations-docs-verification
title: "Link ADR-008 through ADR-011 in all three bundle indexes, curate product.md, and update false-positive-suppressions.md"
description: "Link ADR-008 through ADR-011 in decisions/index.md, knowledge/index.md, and .agents/bundles/index.md, update broken split-module links and 17-extension count in product/product.md, and update FP-RT-01/FP-RT-02 channel scopes in false-positive-suppressions.md."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: documentation_validation
depends_on:
  - "ch08:t26"
  - "ch08:t31"
  - "ch08:t32"
read_set:
  - ".agents/bundles/knowledge/decisions/index.md:1-11"
  - ".agents/bundles/knowledge/index.md:109-118"
  - ".agents/bundles/index.md:45-57"
  - ".agents/bundles/product/product.md:110-160"
  - ".agents/skills/review-core/references/false-positive-suppressions.md:1-25"
files:
  - .agents/bundles/knowledge/decisions/index.md
  - .agents/bundles/knowledge/index.md
  - .agents/bundles/index.md
  - .agents/bundles/product/product.md
  - .agents/skills/review-core/references/false-positive-suppressions.md
tests: []
estimated_loc: 95
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: a053cd41
sources:
  - id: decisions-index
    resource: "repo:.agents/bundles/knowledge/decisions/index.md"
    title: "ADR directory index"
  - id: knowledge-index
    resource: "repo:.agents/bundles/knowledge/index.md"
    title: "Knowledge base catalog index"
  - id: bundles-index
    resource: "repo:.agents/bundles/index.md"
    title: "Root OKF v0.3 bundle index"
  - id: product-def
    resource: "repo:.agents/bundles/product/product.md"
    title: "Vertebra product definition"
  - id: fp-suppressions
    resource: "repo:.agents/skills/review-core/references/false-positive-suppressions.md"
    title: "Review false-positive suppressions catalog"
tags:
  - adr
  - okf-docs
  - index
  - product
  - suppressions
---

# ch08:t33 — Link ADR-008 Through ADR-011 in All Three Bundle Indexes, Curate `product.md`, and Update `false-positive-suppressions.md`

## Objective & Scope Boundary

Add catalog links for `adr-008-wire-protocol-v2.md`, `adr-009-flattened-native-routing.md`, `adr-010-direct-db-to-http-data-plane.md`, and `adr-011-route-scoped-sqlspec-plugin.md` to `.agents/bundles/knowledge/decisions/index.md`, `.agents/bundles/knowledge/index.md`, and `.agents/bundles/index.md`[^decisions-index][^knowledge-index][^bundles-index]. In the same Step 3 pass, repair moved monolith links and the stale extension count in `.agents/bundles/product/product.md`[^product-def] and update `FP-RT-01` and `FP-RT-02` `Scope` paths in `.agents/skills/review-core/references/false-positive-suppressions.md` for `ch06`'s `channel.rs` -> `channel/` split[^fp-suppressions].

## Bounded Read Manifest

- `.agents/bundles/knowledge/decisions/index.md:1-11` — existing ADR-001 through ADR-007 bullet format (must stay frontmatter-free).
- `.agents/bundles/knowledge/index.md:109-118` — `## Decisions (decisions/)` section cataloging ADR-001 through ADR-007 (must stay frontmatter-free).
- `.agents/bundles/index.md:45-57` — existing `Decisions` bullet and `Specifications` section (retains `okf_version: "0.3"` root frontmatter).
- `.agents/bundles/product/product.md:110-160` — truth block referencing deleted `_app.py`, `bridge.rs`, `worker.py`, `channel.rs`, `_store.py` and stale `All 13 PyO3 extensions` count at line 123.
- `.agents/skills/review-core/references/false-positive-suppressions.md:1-25` — `FP-RT-01` and `FP-RT-02` `Scope:` paths referencing deleted `src/rs/vertebra-core/src/channel.rs`.

## Contracts & Edge Cases

- **`.agents/bundles/knowledge/decisions/index.md`**: Append four bullets linking ADR-008 through ADR-011 matching ADR-001..ADR-007 style without YAML frontmatter or standalone `---` rules.
- **`.agents/bundles/knowledge/index.md`**: Append links for ADR-008 through ADR-011 under `## Decisions (decisions/)` without YAML frontmatter or standalone `---` rules.
- **`.agents/bundles/index.md`**: Append links for ADR-008 through ADR-011 on the `Decisions` bullet line, keeping `okf_version: "0.3"` intact.
- **`.agents/bundles/product/product.md`**: Update broken links (`framework/_app.py` -> `framework/app/__init__.py`, `vertebra-core/src/bridge.rs` -> `vertebra-core/src/bridge/mod.rs`, `server/worker.py` -> `server/worker/__init__.py`, `vertebra-core/src/channel.rs` -> `vertebra-core/src/channel/mod.rs`, `storage/_store.py` -> `storage/_store/__init__.py`), fix line 123 from `All 13 PyO3 extensions` to `All 17 PyO3 extensions`, keep the truth block `<= 40` lines, and stamp `verified[0].at >= generated.at`.
- **`.agents/skills/review-core/references/false-positive-suppressions.md`**: Update `FP-RT-01` (`Scope: src/rs/vertebra-core/src/channel/**, src/rs/vertebra-core/src/ipc.rs`) and `FP-RT-02` (`Scope: src/rs/vertebra-core/src/channel/**`) so `check_suppressions` matches tracked files after `ch06:t42`.

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| Link resolution, reserved-file & suppression rules | Targeted `ReviewSetupValidator` (`bundles`, `suppressions`, `privacy`) on the 5 owned files | Exits `0` |

## Verification

```bash
uv run --no-sync python -c 'from pathlib import Path; import sys; from tools.scripts.review_setup.validator import ReviewSetupValidator; targets = set(sys.argv[1:]); issues = [i for i in ReviewSetupValidator(Path.cwd()).validate(frozenset({"bundles", "suppressions", "privacy"})) if i.path in targets]; print("\n".join(i.format() for i in issues)); sys.exit(1 if issues else 0)' .agents/bundles/knowledge/decisions/index.md .agents/bundles/knowledge/index.md .agents/bundles/index.md .agents/bundles/product/product.md .agents/skills/review-core/references/false-positive-suppressions.md
```

## Acceptance Criteria

- [x] ADR-008 through ADR-011 are linked in `decisions/index.md`, `knowledge/index.md`, and `.agents/bundles/index.md`, with zero frontmatter on subdirectory indexes.
- [x] `product/product.md` carries live post-`ch06` links, reports 17 PyO3 extensions, and stamps `verified[0].at >= generated.at`.
- [x] `false-positive-suppressions.md` updates `FP-RT-01` and `FP-RT-02` `Scope` to `src/rs/vertebra-core/src/channel/**`, and the targeted `ReviewSetupValidator` check exits `0`.
