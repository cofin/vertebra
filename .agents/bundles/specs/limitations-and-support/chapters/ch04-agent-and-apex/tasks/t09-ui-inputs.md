---
type: Task
id: "t09"
chapter_id: ch04-agent-and-apex
title: "Normalize typed A2UI payloads and exact names"
description: "Normalize typed A2UI payloads and exact names and verify the public behavior offline."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/agent/ui/a2ui.py::is_reserved_a2ui_tool"
  - "src/py/vertebra/agent/ui/a2ui.py:78-85"
  - "src/py/vertebra/agent/ui/a2ui.py:114-132"
  - "src/py/vertebra/agent/ui/a2ui.py:149-186"
  - "src/py/vertebra/agent/ui/a2ui.py:224-257"
  - "src/py/vertebra/agent/ui/a2ui.py:392-416"
  - "src/py/vertebra/agent/mcp/validator.py:1203-1218"
  - "src/py/tests/unit/agent/ui/test_a2ui_extensions.py:149-181"
  - "src/py/tests/unit/agent/ui/test_a2ui_extensions.py:527-532"
files:
  - "src/py/vertebra/agent/ui/a2ui.py"
  - "src/py/vertebra/agent/core/schema.py"
tests: ["src/py/tests/unit/agent/ui/test_a2ui_extensions.py"]
estimated_loc: 160
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 20626e04
sources:
  - id: seam
    resource: "repo:src/py/vertebra/agent/ui/a2ui.py::is_reserved_a2ui_tool"
    title: "Normalize typed A2UI payloads and exact names"
tags: [agents, compatibility]
---
# Normalize typed A2UI payloads and exact names

## Objective & Scope Boundary

Normalize typed A2UI payloads and exact names through `is_reserved_a2ui_tool`.[^seam] Change only the listed implementation and tests. Keep unrelated defaults intact.

## Bounded Read Manifest

- `src/py/vertebra/agent/ui/a2ui.py::is_reserved_a2ui_tool`
- `src/py/vertebra/agent/ui/a2ui.py:78-85`
- `src/py/vertebra/agent/ui/a2ui.py:114-132`
- `src/py/vertebra/agent/ui/a2ui.py:149-186`
- `src/py/vertebra/agent/ui/a2ui.py:224-257`
- `src/py/vertebra/agent/ui/a2ui.py:392-416`
- `src/py/vertebra/agent/mcp/validator.py:1203-1218`
- `src/py/tests/unit/agent/ui/test_a2ui_extensions.py:149-181`
- `src/py/tests/unit/agent/ui/test_a2ui_extensions.py:527-532`

## Contracts & Edge Cases

Use exact A2UI_RESERVED_TOOLS membership. Accept `Mapping[str, Any] | msgspec.Struct | None` for extract_renderer_data_model, extract_a2a_a2ui_metadata and extract_a2ui_resource_uris. Convert structs with msgspec.to_builtins respecting aliases. Preserve metadata precedence and from_arguments. Extract nested resourceUri, uri, surfaceUri, resourceUris then flat aliases in validator order. Accept a scalar extension URI too. Return an ordered unique tuple[str, ...]. Require nonempty a2ui:// locations without controls or whitespace. Raise ValueError for malformed entries or non-list resourceUris. Missing metadata gives empty results. Keep custom catalog URI validation distinct and return False for malformed authorities.

Extract ONE shared `extract_a2ui_resource_uris` in `agent/core/schema.py` eliminating duplicate/divergent loops across `catalog.py` and `validator.py`.

## Test Matrix

Typed payloads match equivalent mappings. A custom URN passes, unsafe schemes fail, one malformed member rejects the list and a custom prefixed tool is not reserved.

## Verification

Run the focused suite and lint the changed paths.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/agent/ui/test_a2ui_extensions.py
uv run --no-sync ruff check src/py/vertebra/agent/ui/a2ui.py src/py/tests/unit/agent/ui/test_a2ui_extensions.py
```

## Acceptance Criteria

- [ ] Typed payloads match equivalent mappings.
- [ ] The remaining matrix cases pass without skips or external services. Both commands exit successfully.
