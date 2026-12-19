---
type: Task
id: "t01"
chapter_id: ch02-drivers-and-runtime
title: "Reject lossy Sybase decimal conversion"
description: "Reject lossy Sybase decimal conversion."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set: ["src/rs/vertebra-sybase/src/arrow_export.rs::rescale_decimal"]
files: ["src/rs/vertebra-sybase/src/arrow_export.rs"]
tests: ["src/rs/vertebra-sybase/src/arrow_export.rs"]
estimated_loc: 65
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 2e5df178
sources:
  - id: sybase-scale
    resource: "repo:src/rs/vertebra-sybase/src/arrow_export.rs::rescale_decimal"
    title: "Reject lossy Sybase decimal conversion"
tags: [compatibility]
---
# Reject lossy Sybase decimal conversion

## Objective & Scope Boundary

Reject lossy Sybase decimal conversion.[^sybase-scale] Preserve unrelated driver defaults.

## Bounded Read Manifest

- `src/rs/vertebra-sybase/src/arrow_export.rs::rescale_decimal`

## Contracts & Edge Cases

Keep checked i128 scaling. Before division reject a nonzero signed remainder with SybaseError::data. Avoid absolute values on the minimum mantissa.

## Test Matrix

Assert rows_to_record_batch converts both signs of 1.230 to scale two and rejects both signs of 1.231. Cover null, zero, unchanged scale, factor and multiplication overflow without partial output.

## Verification

```sh
cargo test -q --manifest-path src/rs/Cargo.toml -p vertebra-sybase
```

## Acceptance Criteria

- [ ] Assert rows_to_record_batch converts both signs of 1.230 to scale two and rejects both signs of 1.231.
- [ ] Run the listed checks and identify any skipped live cases.
