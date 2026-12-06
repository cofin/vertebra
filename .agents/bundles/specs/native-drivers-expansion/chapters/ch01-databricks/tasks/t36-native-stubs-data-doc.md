---
type: Task
id: "ch01-databricks:t36"
chapter_id: ch01-databricks
title: "Document vertebra._databricks in the data stub reference"
description: "Add the Databricks SQL client and cursor mkdocstrings entries to docs/reference/native-stubs/data.md."
worksheet_format: compact
status: stable
state: pending
priority: P3
verification_strategy: documentation_validation
depends_on:
  - "ch01-databricks:t34"
read_set:
  - "docs/reference/native-stubs/data.md:35-65"
  - "docs/reference/native-stubs/data.md:135-167"
files:
  - docs/reference/native-stubs/data.md
tests: []
estimated_loc: 25
plan_revision: 3
plan_commit: ca4b96e4
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: stubs-data
    resource: docs/reference/native-stubs/data.md
    title: "Storage and database driver stub reference directives"
tags:
  - databricks
  - docs
---

# Document vertebra._databricks in the data stub reference

## Objective & Scope Boundary

Add a `## Databricks SQL` section with `mkdocstrings` directives to `docs/reference/native-stubs/data.md` (`REQ-05`).

Edit only that file.

## Bounded Read Manifest

- `docs/reference/native-stubs/data.md:35-65` — `BigQuery & Spanner` directive format.
- `docs/reference/native-stubs/data.md:135-167` — `Redis` and `Valkey` sections at the end of the file.

## Contracts & Edge Cases

- One intro sentence naming REST v2.0, HiveServer2 Thrift over HTTP, and shared-memory Arrow output.
- `:::` directives for `vertebra._databricks.SyncDatabricksClient`, `AsyncDatabricksClient`, `SyncDatabricksCursor`, and `AsyncDatabricksCursor`.
- Match the `options:` indentation of neighboring sections.

## Test Matrix

| Check | Expected Result |
| --- | --- |
| `grep` for directives | Four `vertebra._databricks.` entries |

## Verification

```bash
grep -c "::: vertebra\._databricks\." docs/reference/native-stubs/data.md
```

`make docs` runs at `/flow:finish`.

## Acceptance Criteria

- `data.md` lists all four `vertebra._databricks` classes.

[^stubs-data]: `docs/reference/native-stubs/data.md` — Database native stub API reference page.
