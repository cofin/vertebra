---
type: Task
id: "t11"
chapter_id: ch02-drivers-and-runtime
title: "Expose matching native workspace TLS options"
description: "Expose matching native workspace TLS options."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: ["t10"]
read_set: ["src/rs/vertebra-databricks/src/sync_client.rs::build_client","src/rs/vertebra-databricks/src/async_client.rs:45-100","src/py/vertebra/_databricks.pyi:204-360"]
files: ["src/rs/vertebra-databricks/src/sync_client.rs","src/rs/vertebra-databricks/src/async_client.rs","src/py/vertebra/_databricks.pyi"]
tests: ["src/rs/vertebra-databricks/src/sync_client.rs"]
estimated_loc: 135
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 60b9a1b1
sources:
  - id: native-tls
    resource: "repo:src/rs/vertebra-databricks/src/sync_client.rs::build_client"
    title: "Expose matching native workspace TLS options"
tags: [compatibility]
---
# Expose matching native workspace TLS options

## Objective & Scope Boundary

Expose matching native workspace TLS options.[^native-tls] Preserve unrelated driver defaults.

## Bounded Read Manifest

- `src/rs/vertebra-databricks/src/sync_client.rs::build_client`
- `src/rs/vertebra-databricks/src/async_client.rs:45-100`
- `src/py/vertebra/_databricks.pyi:204-360`

## Contracts & Edge Cases

Append keyword arguments client_cert_pem and client_key_pem of bytes | str | None defaulting to None and tls_profile: str defaulting to compatible to both constructors and stubs. Extend ClientArgs. Convert text as UTF-8 before detaching. Reject unknown profiles and incomplete pairs with ValueError. Build WorkspaceTls and call DatabricksClient::new_with_tls. Preserve positional parameters and custom CA handling.

Unify invalid TLS argument errors on `InterfaceError` (via `DatabricksError::InvalidArgument`) matching `sync_client.rs:68-120`.

## Test Matrix

Construct both native clients with defaults and invalid pairs without requests. Check redaction and stub signatures.

## Verification

```sh
gmake dev-ext EXT=databricks && gmake databricks-test
uv run --no-sync ruff check src/py/vertebra/_databricks.pyi
```

## Acceptance Criteria

- [x] Construct both native clients with defaults and invalid pairs without requests.
- [x] Run the listed checks and identify any skipped live cases.
