---
type: Task
id: "t10"
chapter_id: ch02-drivers-and-runtime
title: "Limit client identity to workspace HTTP clients"
description: "Limit client identity to workspace HTTP clients."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set: ["src/rs/vertebra-databricks/src/client.rs::DatabricksClient","src/rs/vertebra-databricks/src/rest_client.rs::RestStatementClient","src/rs/vertebra-databricks/src/thrift_client.rs::ThriftHttpClient","src/rs/vertebra-databricks/src/download.rs:67-108"]
files: ["src/rs/vertebra-databricks/src/client.rs","src/rs/vertebra-databricks/src/rest_client.rs","src/rs/vertebra-databricks/src/thrift_client.rs"]
tests: ["src/rs/vertebra-databricks/src/client.rs"]
estimated_loc: 235
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 60b9a1b1
sources:
  - id: workspace-tls
    resource: "repo:src/rs/vertebra-databricks/src/client.rs::DatabricksClient"
    title: "Limit client identity to workspace HTTP clients"
tags: [compatibility]
---
# Limit client identity to workspace HTTP clients

## Objective & Scope Boundary

Limit client identity to workspace HTTP clients.[^workspace-tls] Preserve unrelated driver defaults.

## Bounded Read Manifest

- `src/rs/vertebra-databricks/src/client.rs::DatabricksClient`
- `src/rs/vertebra-databricks/src/rest_client.rs::RestStatementClient`
- `src/rs/vertebra-databricks/src/thrift_client.rs::ThriftHttpClient`
- `src/rs/vertebra-databricks/src/download.rs:67-108`

## Contracts & Edge Cases

Add crate-private WorkspaceTls with optional reqwest::Identity and strict: bool, without Debug. Parse paired nonempty PEM certificate chain and key with Identity::from_pem. Use a fixed configuration error on invalid material. Add new_with_tls to all three clients with existing arguments plus tls: WorkspaceTls. Keep new using compatible defaults. Validate the normalized scheme before I/O. Strict requires HTTPS with minimum TLS 1.3. Compatible keeps verified defaults. Apply identity only to api_http with redirects disabled on all warehouse and cluster branches. Never pass the builder or identity to PresignedDownloader or token acquisition.

Validate `CERTIFICATE` and `PRIVATE KEY` PEM markers separately before `reqwest::Identity::from_pem` so swapped `(key, cert)` pairs fail loud.

## Test Matrix

Reject unpaired, malformed and plaintext identity inputs and strict HTTP. Check default constructors and both forced protocols. Assert errors omit PEM, token and signed query values.

## Verification

```sh
cargo test -q --manifest-path src/rs/Cargo.toml -p vertebra-databricks
```

## Acceptance Criteria

- [ ] Reject unpaired, malformed and plaintext identity inputs and strict HTTP.
- [ ] Run the listed checks and identify any skipped live cases.
