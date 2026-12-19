---
type: Task
id: "t06"
chapter_id: ch01-doc-sync
title: "Describe catalog validation and checkpoint expiry"
description: "Describe catalog validation and checkpoint expiry against the current implementation."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: documentation_validation
depends_on: []
read_set:
  - ".agents/bundles/knowledge/domains/agent/providers-ui-and-workflow-limitations.md:154-162"
  - ".agents/bundles/knowledge/domains/agent/providers-ui-and-workflow-limitations.md:194-199"
  - ".agents/bundles/knowledge/domains/agent/providers-ui-and-workflow-limitations.md:236-239"
  - "src/py/vertebra/agent/workflow/plan.py:231-283"
  - "src/py/vertebra/agent/ui/a2ui.py:405-416"
  - "src/py/vertebra/agent/providers/_http.py:200-213"
  - "src/py/vertebra/agent/ui/a2ui.py::validate_a2ui_peer_settings"
files:
  - ".agents/bundles/knowledge/domains/agent/providers-ui-and-workflow-limitations.md"
tests: []
estimated_loc: 22
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: agent-record
    resource: "repo:src/py/vertebra/agent/ui/a2ui.py::validate_a2ui_peer_settings"
    title: "Describe catalog validation and checkpoint expiry"
tags: [documentation, compatibility]
---
# Describe catalog validation and checkpoint expiry

## Objective & Scope Boundary

Describe catalog validation and checkpoint expiry. Edit only the listed documentation. Use existing suites without changing tests.

## Bounded Read Manifest

- `.agents/bundles/knowledge/domains/agent/providers-ui-and-workflow-limitations.md:154-162`
- `.agents/bundles/knowledge/domains/agent/providers-ui-and-workflow-limitations.md:194-199`
- `.agents/bundles/knowledge/domains/agent/providers-ui-and-workflow-limitations.md:236-239`
- `src/py/vertebra/agent/workflow/plan.py:231-283`
- `src/py/vertebra/agent/ui/a2ui.py:405-416`
- `src/py/vertebra/agent/providers/_http.py:200-213`
- `src/py/vertebra/agent/ui/a2ui.py::validate_a2ui_peer_settings`

## Contracts & Edge Cases

Treat valid custom catalog URIs as supported. Distinguish the two built-in identifiers from a closed list. Replace the watchdog question with its default checkpoint TTL role and 24-hour default minimum. Explicit TTL overrides the calculation. Keep extra sandboxes and bots deferred. Separate missing hop usage from partial cache-write counts. [^agent-record]

## Test Matrix

A custom urn with a path passes. Empty catalogs require inline acceptance. Whitespace and unsafe schemes fail. No periodic watchdog runs. A missing hop yields unknown usage, while omitted cache-write counts can still understate the total.

## Verification

Run the focused checks and compare the edited passages with the cases above.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/agent/ui/test_a2ui_extensions.py src/py/tests/unit/agent/workflow/test_workflow.py src/py/tests/unit/agent/providers/test_http.py
git diff --check -- .agents/bundles/knowledge/domains/agent/providers-ui-and-workflow-limitations.md
```

## Acceptance Criteria

- [ ] The text matches each case above. Each changed knowledge claim cites its implementation.
- [ ] The focused checks pass. Report skipped cases separately from verified behavior.
