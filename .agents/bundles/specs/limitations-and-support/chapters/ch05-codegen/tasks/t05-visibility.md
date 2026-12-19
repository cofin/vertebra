---
type: Task
id: "t05"
chapter_id: ch05-codegen
title: "Resolve public parameters before generation"
description: "Resolve public parameters before generation."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: ["t04"]
read_set: ["src/py/vertebra/build/codegen/metadata.py::RouteCollector","src/py/vertebra/build/codegen/metadata.py:157-198","src/py/vertebra/build/codegen/metadata.py:419-519","src/py/vertebra/build/codegen/_json_schema.py:153-181"]
files: ["src/py/vertebra/build/codegen/metadata.py","src/py/vertebra/build/codegen/_json_schema.py"]
tests:
  - "src/py/tests/unit/build/codegen/test_codegen_components.py"
estimated_loc: 185
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 24f72351
sources:
  - id: seam
    resource: "repo:src/py/vertebra/build/codegen/metadata.py::RouteCollector"
    title: "RouteCollector"
tags: [codegen, compatibility]
---
# Resolve public parameters before generation

## Objective & Scope Boundary

Resolve public parameters before generation. Limit edits to the listed modules and their regression test.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/build/codegen/metadata.py::RouteCollector`
- `src/py/vertebra/build/codegen/metadata.py:157-198`
- `src/py/vertebra/build/codegen/metadata.py:419-519`
- `src/py/vertebra/build/codegen/_json_schema.py:153-181`

## Contracts & Edge Cases

Add `visible_parameters(route: RouteMetadata) -> tuple[ParameterResolution, ...]` in metadata. Pass brace, typed, star, angle and colon path names to resolve_parameter_node. Require path values. Use external_name and exclude hidden parameters, dependencies and framework seeds in all supported collectors. Honor signature defaults. Reject duplicate aliases per location. Prefer the shorter slash alias only for identical handlers. Raise ValueError naming both handlers for conflicting explicit IDs or normalized method and path pairs.

Also add Django `URLResolver.url_patterns` collection to `RouteCollector.collect()` (`metadata.py:131-152`) for 5/5 host-framework parity.

## Test Matrix

Compare collected HTTP and socket parameters for hidden injection, renamed headers, optional queries and path converters. Reverse conflicting registrations and check both fail. Keep distinct methods.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/build/codegen/test_codegen_extractor.py
uv run --no-sync ruff check src/py/vertebra/build/codegen/metadata.py src/py/vertebra/build/codegen/_json_schema.py src/py/tests/unit/build/codegen/test_codegen_extractor.py
```

## Acceptance Criteria

- [ ] Compare collected HTTP and socket parameters for hidden injection, renamed headers, optional queries and path converters.
- [ ] All listed cases pass through the public interface. Report skipped dependencies separately.
