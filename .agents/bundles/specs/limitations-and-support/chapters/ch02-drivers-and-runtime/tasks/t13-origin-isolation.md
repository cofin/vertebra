---
type: Task
id: "t13"
chapter_id: ch02-drivers-and-runtime
title: "Prove download and redirect origin isolation"
description: "Prove download and redirect origin isolation."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: regression_tdd
depends_on: ["t12"]
read_set: ["src/rs/vertebra-databricks/src/download.rs::PresignedDownloader","src/rs/vertebra-databricks/src/rest_client.rs:75-100","src/rs/vertebra-databricks/src/thrift_client.rs:92-115","src/py/tests/unit/db/adapters/databricks/test_driver.py:1-35"]
files: ["src/rs/vertebra-databricks/src/download.rs"]
tests: ["src/py/tests/unit/db/adapters/databricks/test_driver.py"]
estimated_loc: 235
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: origin-isolation
    resource: "repo:src/rs/vertebra-databricks/src/download.rs::PresignedDownloader"
    title: "Prove download and redirect origin isolation"
tags: [compatibility]
---
# Prove download and redirect origin isolation

## Objective & Scope Boundary

Prove download and redirect origin isolation.[^origin-isolation] Preserve unrelated driver defaults.

## Bounded Read Manifest

- `src/rs/vertebra-databricks/src/download.rs::PresignedDownloader`
- `src/rs/vertebra-databricks/src/rest_client.rs:75-100`
- `src/rs/vertebra-databricks/src/thrift_client.rs:92-115`
- `src/py/tests/unit/db/adapters/databricks/test_driver.py:1-35`

## Contracts & Edge Cases

Use local HTTPS listeners with temporary certificates from the existing cryptography dependency. Require client authentication on the workspace and request optional certificates on the second origin. Exercise REST external links and Thrift Cloud Fetch through public clients. Include a download redirect and a workspace 302. Keep download redirects manual and strip Authorization case-insensitively on initial and subsequent requests. Close listeners in finally.

## Test Matrix

Assert both workspace calls present the expected certificate and bearer. Verify the second origin receives downloads with neither peer certificate nor Authorization on every hop. Workspace redirects produce no follow-up. Reject mismatched keys and a TLS 1.2-only workspace under strict mode.

## Verification

```sh
make databricks-test
uv run --no-sync ruff check src/py/tests/unit/db/adapters/databricks/test_driver.py
```

## Acceptance Criteria

- [ ] Assert both workspace calls present the expected certificate and bearer.
- [ ] Run the listed checks and identify any skipped live cases.
