---
type: Task
id: "ch01-naming-sweep:t23"
chapter_id: ch01-naming-sweep
title: "Synchronize active docs/ pages and doc example tests with clean-break names"
description: "Update all 19 active user and reference documentation pages under docs/ plus test_examples.py to use the renamed Python, Rust stub, and TypeScript SDK symbols while leaving historical changelog entries intact."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: documentation_validation
depends_on:
  - "ch01-naming-sweep:t02"
  - "ch01-naming-sweep:t03"
  - "ch01-naming-sweep:t06"
  - "ch01-naming-sweep:t07"
  - "ch01-naming-sweep:t21"
read_set:
  - "docs/reference/native-stubs/bundler.md:35-49"
  - "docs/reference/native-stubs/core.md:1-59"
  - "docs/reference/native-stubs/data.md:1-80"
  - "docs/reference/native-stubs/http.md:1-55"
  - "docs/reference/typescript-client.md:1-90"
  - "src/py/tests/unit/docs/test_examples.py:1-60"
files:
  - docs/getting-started/migration.md
  - docs/reference/database-capabilities.md
  - docs/reference/extensions.md
  - docs/reference/native-stubs/bundler.md
  - docs/reference/native-stubs/core.md
  - docs/reference/native-stubs/data.md
  - docs/reference/native-stubs/http.md
  - docs/reference/typescript-client.md
  - docs/usage/a2a-and-workflows.md
  - docs/usage/analytics-and-cdc.md
  - docs/usage/cloud-dialers.md
  - docs/usage/databases.md
  - docs/usage/embeddings-and-vectors.md
  - docs/usage/extensions.md
  - docs/usage/framework-features.md
  - docs/usage/litestar-migration.md
  - docs/usage/native-webview-identity.md
  - docs/usage/storage.md
  - docs/usage/testing.md
tests:
  - src/py/tests/unit/docs/test_examples.py
estimated_loc: 115
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-docs-core
    resource: docs/reference/native-stubs/core.md
    title: "Core extension reference page"
  - id: src-docs-ts
    resource: docs/reference/typescript-client.md
    title: "TypeScript client reference page"
  - id: src-docs-examples-test
    resource: src/py/tests/unit/docs/test_examples.py
    title: "Documentation example validation tests"
tags:
  - naming
  - docs
  - reference
completed_at: 2026-12-09T20:41:38Z
blocked_reason: null
---

# Task t23 — Synchronize active docs/ pages and doc example tests with clean-break names

## Objective & Scope Boundary

Update all 19 active `docs/` reference and usage pages [^src-docs-core] [^src-docs-ts] plus `src/py/tests/unit/docs/test_examples.py` [^src-docs-examples-test] so `mkdocstrings` directives, TypeScript tables, and usage examples match the clean-break names from `t01` through `t21`. Do not edit `docs/changelog/index.md` so historical release notes stay accurate.

## Bounded Read Manifest

- `docs/reference/native-stubs/{bundler,core,data,http}.md` — `mkdocstrings` directives for `TypeDeclarationGenerator`, `SharedCache`, `SharedCacheStats`, `SyncDB2*`/`AsyncDB2*`, `AWSSigV4`, `ProviderHttpError`.
- `docs/reference/typescript-client.md` — `MCP*` and `A2A*` symbol tables and examples.
- `docs/reference/{database-capabilities,extensions}.md`, `docs/getting-started/migration.md`, and `docs/usage/{a2a-and-workflows,analytics-and-cdc,cloud-dialers,databases,embeddings-and-vectors,extensions,framework-features,litestar-migration,native-webview-identity,storage,testing}.md` — usage prose and code samples.
- `src/py/tests/unit/docs/test_examples.py:1-60` — `PushdownEmbedder` -> `DatabaseEmbedder` check.

## Contracts & Edge Cases

- Replace every legacy symbol reference in the 19 listed `docs/` files:
  - `IsolatedDeclarationsGenerator` -> `TypeDeclarationGenerator` (`native-stubs/bundler.md`)
  - `ShmCache`, `ShmCacheStats` -> `SharedCache`, `SharedCacheStats` (`native-stubs/core.md`)
  - `SyncDb2Client`, `AsyncDb2Client`, `SyncDb2Cursor`, `AsyncDb2Cursor`, `SyncDb2Pool`, `AsyncDb2Pool` -> `SyncDB2*`/`AsyncDB2*` (`native-stubs/data.md`)
  - `AwsSigV4`, `ProviderHTTPError` -> `AWSSigV4`, `ProviderHttpError` (`native-stubs/http.md`)
  - `Mcp*`, `A2a*` -> `MCP*`, `A2A*` (`reference/typescript-client.md`)
  - `MsgspecView` -> `StructuredView` (`getting-started/migration.md`)
  - `PostgresChangeSource` -> `AsyncPostgresChangeStreamSource` (`reference/database-capabilities.md`, `usage/analytics-and-cdc.md`)
  - `SyncSHMBrokerTransport` -> `SyncBrokerTransport` (`reference/extensions.md`, `usage/extensions.md`)
  - `AwsCredentials` -> `AWSCredentials` (`usage/a2a-and-workflows.md`)
  - `SyncAwsRdsDialer`, `SyncAwsAuroraDsqlDialer` -> `SyncAWSRDSDialer`, `SyncAWSAuroraDSQLDialer` (`usage/cloud-dialers.md`)
  - `OracleDrcpConfig`, `PgJson`, `PushdownEmbedder` -> `OracleDRCPConfig`, `PgJSON`, `DatabaseEmbedder` (`usage/databases.md`, `usage/embeddings-and-vectors.md`, `test_examples.py`)
  - `AlchemyAsyncConfig`, `AlchemySyncConfig`, `MsgspecJSON` -> `AsyncAlchemyConfig`, `SyncAlchemyConfig`, `StructuredJSON` (`usage/extensions.md`, `usage/litestar-migration.md`)
  - `StoreRateLimiter`, `TestClient` -> `KVRateLimitStore`, `SyncTestClient` (`usage/framework-features.md`, `usage/litestar-migration.md`, `usage/testing.md`). Keep Litestar-side `from litestar.testing import TestClient` migration "before" snippets intact.
  - `PasskeyMemoryStore` -> `MemoryPasskeyStore` (`usage/native-webview-identity.md`)
  - `ObjectStoreLitestarStore` -> `ObjectKVStore` (`usage/storage.md`)
- Never include contributor `make` commands in user-facing `docs/` pages.

## Test Matrix

- Documentation example test suite (`src/py/tests/unit/docs/test_examples.py`).
- Full documentation build (`make docs`) verifying `.pyi` docstring scans, `mkdocstrings` symbol resolution, diagrams, CLI docs, and Zensical build.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/docs/test_examples.py -q --tb=short
make docs
```

## Acceptance Criteria

- All 19 active `docs/` files reference only clean-break names (preserving "before" Litestar examples in `litestar-migration.md` and leaving `docs/changelog/index.md` untouched).
- `make docs` succeeds with zero unresolved `mkdocstrings` symbols.
- All verification commands exit `0`.

[^src-docs-core]: `docs/reference/native-stubs/core.md` — Core extension reference page.
[^src-docs-ts]: `docs/reference/typescript-client.md` — TypeScript client reference page.
[^src-docs-examples-test]: `src/py/tests/unit/docs/test_examples.py` — Documentation example validation tests.
