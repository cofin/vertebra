---
type: Task
id: "t01"
chapter_id: ch05-codegen
title: "Load generation settings from project configuration"
description: "Load generation settings from project configuration."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set: ["src/py/vertebra/build/codegen/plugin.py::CodegenConfig","src/py/vertebra/build/config.py:283-322","src/py/vertebra/build/codegen/plugin.py:88-144","src/py/vertebra/build/codegen/plugin.py:315-326"]
files: ["src/py/vertebra/build/config.py","src/py/vertebra/build/codegen/plugin.py"]
tests:
  - "src/py/tests/unit/build/codegen/test_codegen_config.py"
estimated_loc: 185
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 24f72351
sources:
  - id: seam
    resource: "repo:src/py/vertebra/build/codegen/plugin.py::CodegenConfig"
    title: "CodegenConfig"
tags: [codegen, compatibility]
---
# Load generation settings from project configuration

## Objective & Scope Boundary

Load generation settings from project configuration. Limit edits to the listed modules and their regression test.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/build/codegen/plugin.py::CodegenConfig`
- `src/py/vertebra/build/config.py:283-322`
- `src/py/vertebra/build/codegen/plugin.py:88-144`
- `src/py/vertebra/build/codegen/plugin.py:315-326`

## Contracts & Edge Cases

Add typed BuildConfig fields under `[tool.vertebra]` with `codegen_` prefix and equivalent hyphenated spelling. Reject conflicting values. Keep codegen_output and codegen_targets. Delegate load to `CodegenConfig.from_build(config: BuildConfig) -> CodegenConfig`. Apply from_targets defaults then explicit booleans enable_typescript, enable_routes, enable_manifest, enable_procedures, enable_inertia_types, enable_asyncapi, enable_channels, enable_zod, enable_valibot, enable_openapi and enable_protobuf. Convert only_routes and exclude_routes arrays of nonblank strings to tuples. Exclusions win. Require nonblank openapi_title, openapi_version, csrf_cookie_name and csrf_header_name, dotted protobuf_package identifiers and a single protobuf_service identifier. Raise ValueError naming bad keys before writes. App CSRF takes precedence.

Default all 11 `codegen_enable_*` fields on `BuildConfig` to `bool | None = None` and allow single-segment `protobuf_package` such as `"vertebra"`.

## Test Matrix

Compare emitted files, filtered paths, CSRF literals, document info and service names for both spellings. Check omitted defaults, false overrides, conflicting aliases and invalid arrays.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/build/codegen/test_codegen_suite.py
uv run --no-sync ruff check src/py/vertebra/build/config.py src/py/vertebra/build/codegen/plugin.py src/py/tests/unit/build/codegen/test_codegen_suite.py
```

## Acceptance Criteria

- [ ] Compare emitted files, filtered paths, CSRF literals, document info and service names for both spellings.
- [ ] All listed cases pass through the public interface. Report skipped dependencies separately.
