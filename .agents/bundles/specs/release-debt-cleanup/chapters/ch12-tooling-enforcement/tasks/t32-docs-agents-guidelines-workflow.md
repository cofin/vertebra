---
type: Task
id: "ch12-tooling-enforcement:t32"
chapter_id: ch12-tooling-enforcement
title: "Sync AGENTS.md, guidelines, workflow, checklist, and changelog"
description: "Update the root-spec section 3 rows owned by ch12 and add CHANGELOG entries for the chapter's tooling and approved register rows."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch12-tooling-enforcement:t05"
  - "ch12-tooling-enforcement:t06"
  - "ch12-tooling-enforcement:t17"
  - "ch12-tooling-enforcement:t18"
  - "ch12-tooling-enforcement:t26"
  - "ch12-tooling-enforcement:t27"
  - "ch12-tooling-enforcement:t28"
  - "ch12-tooling-enforcement:t29"
  - "ch12-tooling-enforcement:t30"
read_set:
  - "AGENTS.md"
  - ".agents/bundles/product/product-guidelines.md"
  - ".agents/bundles/knowledge/workflow.md"
  - ".agents/skills/review-core/references/checklist.md"
  - "CHANGELOG.md"
files:
  - "AGENTS.md"
  - ".agents/bundles/product/product-guidelines.md"
  - ".agents/bundles/knowledge/workflow.md"
  - ".agents/skills/review-core/references/checklist.md"
  - "CHANGELOG.md"
  - ".agents/bundles/knowledge/testing/agentic-review.md"
  - ".agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md"
  - ".agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md"
  - ".agents/bundles/knowledge/patterns/typescript/client-and-adapter-subpaths.md"
  - ".agents/skills/typescript-client/references/sdk-and-bundler.md"
tests: []
estimated_loc: 150
plan_revision: 2
plan_commit: a75234db
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T11:30:14Z"
last_verified_commit: 2ad16440
last_reviewed_commit: null
verification_evidence: "Synced AGENTS.md, product-guidelines.md, workflow.md, checklist.md (PY-13/PY-14), OKF docs, and CHANGELOG.md; review_setup validate exit 0"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T11:30:14Z"
commit: 2ad16440
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec, requirements, and Owner Approval Register"
  - id: agents-md
    resource: AGENTS.md
    title: "Agent instructions and Makefile target list"
  - id: guidelines
    resource: .agents/bundles/product/product-guidelines.md
    title: "Naming, layout, and hot-path rules"
  - id: workflow
    resource: .agents/bundles/knowledge/workflow.md
    title: "Makefile targets and Fast Chapter Gate"
  - id: checklist
    resource: .agents/skills/review-core/references/checklist.md
    title: "Review-core checklist"
  - id: changelog
    resource: CHANGELOG.md
    title: "Release changelog"
tags:
  - docs
  - knowledge
  - agents
---

# Sync AGENTS.md, guidelines, workflow, checklist, and changelog

## Objective & Scope Boundary

Root spec section 3 assigns four documents to this chapter [^root-spec]. This task updates them and every other reference to tools this chapter moved or deleted (R9).

## Bounded Read Manifest

- `AGENTS.md` "Quick Verification Commands" block [^agents-md]
- `product-guidelines.md` naming rule bullets that cite `review_setup.py` and `test_drop_in_names_and_generics.py` [^guidelines]
- `knowledge/workflow.md` Makefile target list and Fast Chapter Gate text [^workflow]
- `review-core/references/checklist.md` [^checklist]
- `git grep -n -E "verify_(oracle|postgres|storage)_wheel|check-overloads|review_setup\.py|agent/index\.ts|_db_drivers|tests/unit/(react|angular)" -- .agents docs AGENTS.md`

## Contracts & Edge Cases

- `AGENTS.md`: target descriptions for `lint`, `lint-all`, `py-test`, `check`, `rs-bench`, `bench-baseline`, `bench-check`, and the `*-wheel-check` line match the Makefile after `t12`, `t16`, `t17`, and `t29`. Add one sentence: validate only at untrusted boundaries; internal re-checks fail `make lint-all`.
- `product-guidelines.md`: add the boundary-only validation rule and the rule that public-surface changes need an approved register row. Name `review_setup` as the sole PY-07 naming enforcer.
- `workflow.md`: list all enabled rule families (ruff including `BLE001`/`S110`/`S112` and complexity ratchet, mypy, pyright over `src/py/vertebra` and `tools`, Clippy, Biome, tsc), the composed `lint-all`, and the PA-27 `py-test`/`check` behavior.
- `checklist.md`: add one item for internal over-checks (R1) and one for swallowed errors (R2), using the file's existing ID scheme. Run `make review-check` after.
- Other matched files: replace old paths with new ones in present tense.
- `CHANGELOG.md` [^changelog]: add one entry for the non-register `make lint-all` rule additions (`t17`, `t28`, `t29`, and `t30` already added their PA-27 and PA-28 entries; `t31` is deferred under PA-37 and gets no entry). No entry for internal tool moves.

## Test Matrix

| Case | Input | Expected |
| --- | --- | --- |
| Stale paths | The grep in the manifest | No match outside `CHANGELOG.md` |
| Review setup | `make review-check` | Exit 0 |

## Verification

```bash
make review-check && ! git grep -n -E "verify_(oracle|postgres|storage)_wheel|check-overloads|agent/index\.ts:|_db_drivers\.py" -- .agents/bundles/knowledge .agents/skills AGENTS.md
```

## Acceptance Criteria

- The four section 3 rows are satisfied and `make review-check` passes.
- No reference to a moved or deleted tool path remains outside `CHANGELOG.md`.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec, requirements, and Owner Approval Register.
[^agents-md]: `AGENTS.md` — Agent instructions and Makefile target list.
[^guidelines]: `.agents/bundles/product/product-guidelines.md` — Naming, layout, and hot-path rules.
[^workflow]: `.agents/bundles/knowledge/workflow.md` — Makefile targets and Fast Chapter Gate.
[^checklist]: `.agents/skills/review-core/references/checklist.md` — Review-core checklist.
[^changelog]: `CHANGELOG.md` — Release changelog.
