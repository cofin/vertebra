---
type: Task
id: "t11"
chapter_id: ch04-agent-and-apex
title: "Validate every A2UI resource target"
description: "Validate every A2UI resource target and verify the public behavior offline."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: regression_tdd
depends_on: ["ch04-agent-and-apex:t10"]
read_set:
  - "src/py/vertebra/agent/mcp/registry/catalog.py::validate_ui_links_for"
  - "src/py/vertebra/agent/mcp/registry/catalog.py:248-278"
  - "src/py/vertebra/agent/mcp/validator.py:1156-1193"
  - "src/py/vertebra/agent/ui/a2ui.py::extract_a2ui_resource_uris"
  - "src/py/tests/unit/agent/ui/test_a2ui_extensions.py:182-222"
files: ["src/py/vertebra/agent/mcp/registry/catalog.py","src/py/vertebra/agent/mcp/validator.py"]
tests: ["src/py/tests/unit/agent/ui/test_a2ui_extensions.py"]
estimated_loc: 126
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: seam
    resource: "repo:src/py/vertebra/agent/mcp/registry/catalog.py::validate_ui_links_for"
    title: "Validate every A2UI resource target"
tags: [agents, compatibility]
---
# Validate every A2UI resource target

## Objective & Scope Boundary

Validate every A2UI resource target through `validate_ui_links_for`.[^seam] Change only the listed implementation and tests. Keep unrelated defaults intact.

## Bounded Read Manifest

- `src/py/vertebra/agent/mcp/registry/catalog.py::validate_ui_links_for`
- `src/py/vertebra/agent/mcp/registry/catalog.py:248-278`
- `src/py/vertebra/agent/mcp/validator.py:1156-1193`
- `src/py/vertebra/agent/ui/a2ui.py::extract_a2ui_resource_uris`
- `src/py/tests/unit/agent/ui/test_a2ui_extensions.py:182-222`

## Contracts & Edge Cases

Use extract_a2ui_resource_uris for registry validation and MCP findings. Remove the duplicate extractor. Convert malformed inputs into ImproperConfigurationError for registration and a2ui.invalid_resource_uri for validation. Resolve every URI against static resources then templates. Keep existing missing-resource and MIME errors. Do not fetch external catalogs.

## Test Matrix

A missing second target, wrong MIME or malformed member fails both paths. Register a mixed list with one template match. A duplicate valid URI produces no extra finding.

## Verification

Run the focused suite and lint the changed paths.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/agent/ui/test_a2ui_extensions.py
uv run --no-sync ruff check src/py/vertebra/agent/mcp/registry/catalog.py src/py/vertebra/agent/mcp/validator.py src/py/tests/unit/agent/ui/test_a2ui_extensions.py
```

## Acceptance Criteria

- [ ] A missing second target, wrong MIME or malformed member fails both paths.
- [ ] The remaining matrix cases pass without skips or external services. Both commands exit successfully.
