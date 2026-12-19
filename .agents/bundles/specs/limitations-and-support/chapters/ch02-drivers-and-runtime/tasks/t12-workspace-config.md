---
type: Task
id: "t12"
chapter_id: ch02-drivers-and-runtime
title: "Separate Databricks pools by TLS identity"
description: "Separate Databricks pools by TLS identity."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: ["t11"]
read_set: ["src/py/vertebra/db/adapters/databricks/config.py::DatabricksConfig","src/py/vertebra/db/adapters/databricks/core.py::DatabricksCore","src/py/tests/unit/db/adapters/databricks/test_config.py:1-35"]
files: ["src/py/vertebra/db/adapters/databricks/config.py","src/py/vertebra/db/adapters/databricks/core.py"]
tests: ["src/py/tests/unit/db/adapters/databricks/test_config.py"]
estimated_loc: 175
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: bcca37b7
sources:
  - id: workspace-config
    resource: "repo:src/py/vertebra/db/adapters/databricks/config.py::DatabricksConfig"
    title: "Separate Databricks pools by TLS identity"
tags: [compatibility]
---
# Separate Databricks pools by TLS identity

## Objective & Scope Boundary

Separate Databricks pools by TLS identity.[^workspace-config] Preserve unrelated driver defaults.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/databricks/config.py::DatabricksConfig`
- `src/py/vertebra/db/adapters/databricks/core.py::DatabricksCore`
- `src/py/tests/unit/db/adapters/databricks/test_config.py:1-35`

## Contracts & Edge Cases

Add client_cert_pem and client_key_pem: bytes | str | None = None and tls_profile: Literal["compatible", "strict"] = "compatible". Require nonempty pairs and HTTPS on the effective host for identity or strict. Reject unknown profiles and identity URL parameters with ImproperConfigurationError. Hash length-prefixed UTF-8 or raw PEM components with SHA-256. Append fingerprint or None and profile to pool_key preserving token-provider bypass. Omit identity from repr. Forward options to native sync and async constructors on both auth branches only.

## Test Matrix

Check equal text and bytes share a key and changes to either PEM component or profile separate pools. Exercise DSN, explicit host, provider bypass, malformed pairs, repr and both client paths.

## Verification

```sh
make databricks-test
uv run --no-sync ruff check src/py/vertebra/db/adapters/databricks/config.py src/py/vertebra/db/adapters/databricks/core.py src/py/tests/unit/db/adapters/databricks/test_config.py
```

## Acceptance Criteria

- [x] Check equal text and bytes share a key and changes to either PEM component or profile separate pools.
- [x] Run the listed checks and identify any skipped live cases.
