---
type: Task
id: "ch01-databricks:t27"
chapter_id: ch01-databricks
title: "Document vertebra._databricks in native stubs data reference"
description: "Add the Databricks SQL client and cursor mkdocstrings entries to docs/reference/native-stubs/data.md."
worksheet_format: compact
status: draft
state: pending
priority: P3
verification_strategy: documentation_validation
depends_on:
  - "ch01-databricks:t25"
read_set:
  - "docs/reference/native-stubs/data.md:35-65"
  - "docs/reference/native-stubs/data.md:135-167"
files:
  - docs/reference/native-stubs/data.md
tests: []
estimated_loc: 25
plan_revision: 2
plan_commit: 1e737c47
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

# Document vertebra._databricks in native stubs data reference

## Objective & Scope Boundary

Add a `## Databricks SQL` section with `mkdocstrings` directives for `vertebra._databricks` clients and cursors in `docs/reference/native-stubs/data.md` so generated API docs include the new extension (`REQ-05`).

Edit only `docs/reference/native-stubs/data.md`.

## Bounded Read Manifest

- `docs/reference/native-stubs/data.md:35-65` — `BigQuery & Spanner` `:::` directive formatting.
- `docs/reference/native-stubs/data.md:135-167` — `Redis` and `Valkey` section formatting at end of file.

## Contracts & Edge Cases

- Add `## Databricks SQL` with a brief intro sentence describing REST v2.0, HiveServer2 Thrift over HTTP, and shared-memory Arrow output.
- Include `:::` directives for:
  - `vertebra._databricks.SyncDatabricksClient`
  - `vertebra._databricks.AsyncDatabricksClient`
  - `vertebra._databricks.SyncDatabricksCursor`
  - `vertebra._databricks.AsyncDatabricksCursor`
- Follow the exact `options:` indentation used by the neighboring database sections.

## Test Matrix

| Check | Expected Result |
| --- | --- |
| `make docs` (or docstring/mkdocstrings build) | Resolves all four `vertebra._databricks` symbols cleanly |

## Verification

Confirm directives match exported `_databricks.pyi` symbols and run the docs check.

```bash
grep -n "vertebra\._databricks\." docs/reference/native-stubs/data.md
make docs
```

## Acceptance Criteria

- `docs/reference/native-stubs/data.md` lists all four `vertebra._databricks` client and cursor classes.
- `make docs` succeeds without unresolved symbol warnings for `vertebra._databricks`.

[^stubs-data]: `docs/reference/native-stubs/data.md` — Database native stub API reference page.
