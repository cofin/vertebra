---
type: Task
id: "t03"
chapter_id: ch02-drivers-and-runtime
title: "Reject unknown Spanner parameter types"
description: "Reject unknown Spanner parameter types."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set: ["src/rs/vertebra-spanner/src/codec.rs::parse_spanner_parameters_value"]
files: ["src/rs/vertebra-spanner/src/codec.rs"]
tests: ["src/rs/vertebra-spanner/src/codec.rs"]
estimated_loc: 145
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 2e5df178
sources:
  - id: spanner-types
    resource: "repo:src/rs/vertebra-spanner/src/codec.rs::parse_spanner_parameters_value"
    title: "Reject unknown Spanner parameter types"
tags: [compatibility]
---
# Reject unknown Spanner parameter types

## Objective & Scope Boundary

Reject unknown Spanner parameter types.[^spanner-types] Preserve unrelated driver defaults.

## Bounded Read Manifest

- `src/rs/vertebra-spanner/src/codec.rs::parse_spanner_parameters_value`

## Contracts & Edge Cases

Return Result<Self, SpannerError> from SpannerTypeCode::from_type_str. Propagate InvalidArgument through scalar, typed, inferred array and mutation parsing. Preserve aliases and inference for untyped values. Treat objects with type and value as descriptors unless inside explicit JSON. Reject missing or invalid array element tags and empty or non-string explicit tags even on null values. Never echo payloads.

Preserve existing `untyped_event_arr` (`[{"type": "click_event", "value": 42}]` -> `ARRAY<JSON>`) at `codec.rs:1798,1852-1865`; enforce strict unknown-type rejection on array-form explicit descriptors and `array_type`.

## Test Matrix

Assert unknown scalar and array tags fail through parse_spanner_parameters_json in list and object forms. Check typed JSON containing a type field, nullable known tags, aliases and inferred strings.

## Verification

```sh
cargo test -q --manifest-path src/rs/Cargo.toml -p vertebra-spanner
```

## Acceptance Criteria

- [x] Assert unknown scalar and array tags fail through parse_spanner_parameters_json in list and object forms.
- [x] Run the listed checks and identify any skipped live cases.
