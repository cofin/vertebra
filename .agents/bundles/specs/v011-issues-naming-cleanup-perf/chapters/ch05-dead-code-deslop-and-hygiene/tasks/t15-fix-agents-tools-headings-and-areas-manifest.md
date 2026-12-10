---
type: Task
id: "ch05-dead-code-deslop-and-hygiene:t15"
chapter_id: ch05-dead-code-deslop-and-hygiene
title: "Fix all 32 agent validation errors and remove code_search from areas.toml"
description: "Remove code_search from areas.toml and all 16 .agents/agents/*.md files and convert ## subheadings to # H1 headings across all 16 agents."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: static_validation
depends_on: []
read_set:
  - ".agents/skills/review-core/references/areas.toml:1-45"
  - ".agents/agents/docs-okf-reviewer.md:1-72"
  - ".agents/agents/docs-okf-specialist.md:1-58"
  - "tools/scripts/review_setup/_agent_checks.py:259-391"
  - "src/py/tests/unit/tools/test_review_setup.py:625-640"
files:
  - .agents/skills/review-core/references/areas.toml
  - .agents/agents/docs-okf-reviewer.md
  - .agents/agents/docs-okf-specialist.md
  - .agents/agents/http-ingress-reviewer.md
  - .agents/agents/http-ingress-specialist.md
  - .agents/agents/performance-reviewer.md
  - .agents/agents/performance-specialist.md
  - .agents/agents/pyo3-bridge-reviewer.md
  - .agents/agents/pyo3-bridge-specialist.md
  - .agents/agents/python-framework-reviewer.md
  - .agents/agents/python-framework-specialist.md
  - .agents/agents/runtime-ipc-reviewer.md
  - .agents/agents/runtime-ipc-specialist.md
  - .agents/agents/tests-reviewer.md
  - .agents/agents/tests-specialist.md
  - .agents/agents/typescript-client-reviewer.md
  - .agents/agents/typescript-client-specialist.md
tests: []
estimated_loc: 85
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-areas
    resource: .agents/skills/review-core/references/areas.toml
    title: "Review capability area and tool policy manifest"
  - id: src-agent-checks
    resource: tools/scripts/review_setup/_agent_checks.py
    title: "Review agent tool and heading structural checks"
tags:
  - hygiene
  - agents
  - validation
completed_at: 2026-12-09T23:49:59Z
blocked_reason: null
---

# Task t15: Fix All 32 Agent Validation Errors

## Objective & Scope Boundary

Resolve all 32 `WS_AGENT_TOOLS` and `WS_AGENT_HEADINGS` errors reported by `bb validate --workspace . --json` while keeping `make review-check` green (`REQ-15`). This task edits `areas.toml` [^src-areas] and all 16 `.agents/agents/*.md` files atomically because `_agent_checks.py` [^src-agent-checks] validates `reviewer_required_tools` across all 16 files together. Do not edit `false-positive-suppressions.md` or `review-*/SKILL.md`; task `t16` owns those files.

## Bounded Read Manifest

- `.agents/skills/review-core/references/areas.toml:1-45` — `valid_tools` and `reviewer_required_tools` lists containing `"code_search"`.
- `.agents/agents/docs-okf-reviewer.md:1-72` — representative reviewer frontmatter `tools:` and `##` subheadings (`Scope`, `Review Process`, `Allowed Commands`, `Output`).
- `.agents/agents/docs-okf-specialist.md:1-58` — representative specialist frontmatter `tools:` and `##` subheadings (`Scope`, `Implementation Process`, `Verification`, `Flow Integration`).
- `tools/scripts/review_setup/_agent_checks.py:259-391` — required tool check and `required_sections` / `Allowed Commands` regex checks (`^#{1,2}\s+`).
- `src/py/tests/unit/tools/test_review_setup.py:625-640` — real-repo `ReviewSetupValidator` test.

## Contracts & Edge Cases

- In `.agents/skills/review-core/references/areas.toml`, remove `"code_search"` from both `valid_tools` (line 7) and `reviewer_required_tools` (line 36).
- In all 8 reviewer files (`*-reviewer.md`) under `.agents/agents/`:
  - Delete `- code_search` from the frontmatter `tools:` list.
  - Convert the four `##` section headings to `#` H1 headings: `# Scope`, `# Review Process`, `# Allowed Commands`, and `# Output`. Keep `# Role & Identity`, `# Responsibilities`, `# Verification & Constraints`, and `# Output Contract` unchanged.
- In all 8 specialist files (`*-specialist.md`) under `.agents/agents/`:
  - Delete `- code_search` from the frontmatter `tools:` list.
  - Convert the four `##` section headings to `#` H1 headings: `# Scope`, `# Implementation Process`, `# Verification`, and `# Flow Integration` (keeping the four parent H1 headings).
- Confirm zero `##` headings and zero `code_search` entries remain in `.agents/agents/*.md`. Because `_agent_checks.py` reads `doc.headings` across levels `1..6` and matches `^#{1,2}\s+Allowed Commands\s*$`, both `make review-check` and `bb validate` pass simultaneously.

## Test Matrix

| Case | Target | Observable Assertion |
| :--- | :--- | :--- |
| Zero `WS_AGENT_TOOLS` and `WS_AGENT_HEADINGS` errors | `bb validate --workspace . --json` | Returns `"valid": true` with zero `error` findings across all 16 agents. |
| Repository review setup parity | `make review-check` and `test_review_setup.py` | Both exit `0` with zero issues across `manifest`, `agents`, `skills`, `bundles`, and `privacy`. |

## Verification

Run workspace validation, review setup check, and review setup unit tests:

```bash
bb validate --workspace . --json
make review-check
uv run --no-sync pytest src/py/tests/unit/tools/test_review_setup.py -q --tb=short
```

## Acceptance Criteria

- [ ] `"code_search"` is removed from `areas.toml` and all 16 `.agents/agents/*.md` files.
- [ ] All 16 `.agents/agents/*.md` files contain H1 (`# `) headings only.
- [ ] `bb validate --workspace . --json` reports `"valid": true` with zero `WS_AGENT_*` findings, and `make review-check` plus `test_review_setup.py` pass.

[^src-areas]: `.agents/skills/review-core/references/areas.toml` — Review capability area and tool policy manifest.
[^src-agent-checks]: `tools/scripts/review_setup/_agent_checks.py` — Review agent tool and heading structural checks.
