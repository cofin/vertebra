---
type: Task
id: t01-remove-built-ins
title: Remove the OKF and Catalog Modules
description: Delete retired Python code, keep native transport tests, and remove obsolete reference material.
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/agent/__init__.py
  - src/py/vertebra/agent/okf.py
  - src/py/vertebra/agent/_yaml.py
  - src/py/vertebra/agent/knowledge_catalog.py
  - src/py/tests/unit/agent/test_knowledge_catalog_client.py
files:
  - src/py/vertebra/agent/__init__.py
  - src/py/vertebra/agent/okf.py
  - src/py/vertebra/agent/_yaml.py
  - src/py/vertebra/agent/knowledge_catalog.py
  - docs/reference/okf-and-catalog.md
  - docs/reference/agent.md
  - docs/reference/index.md
  - docs/stylesheets/extra.css
  - docs/changelog/index.md
  - CHANGELOG.md
  - zensical.toml
  - .agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md
tests:
  - src/py/tests/unit/agent/test_core_and_observability.py
  - src/py/tests/unit/agent/test_knowledge_catalog_client.py
  - src/py/tests/unit/agent/test_okf_bundle_serializer.py
  - src/py/tests/unit/embeddings/test_gcp_http_transport.py
estimated_loc: 120
plan_revision: 1
plan_commit: 0a74de73
commit: 130cc93fd2d831911dd90b3d1aaeddccb226c1f2
last_verified_commit: 130cc93fd2d831911dd90b3d1aaeddccb226c1f2
last_verified_at: "2026-11-28T20:32:09Z"
verification_evidence: "455 affected Python tests, docs build, native stubs, and both independent reviews passed."
sources: []
tags: [agent, okf, dataplex]
---

## Objective & Scope Boundary

Implement R1–R3 for immediate removal.

## Bounded Read Manifest

Check agent lazy imports, native transport tests, feature docs and agent knowledge references.

## Contracts & Edge Cases

Preserve native GCP transport and the agent package's existing MCP, A2A and runtime exports. Remove public and private modules owned only by the retired features. Preserve historical release notes.

## Test Matrix

- Removed module imports and lazy exports are absent.
- Remaining public agent symbols still resolve.
- Native sync and async transport pass their original behavioral coverage.
- Strict docs build and OKF bundle validation accept the remaining references.

## Verification

Run Ruff on the changed Python files. Run focused pytest for agent and GCP HTTP transport tests and run the strict docs build and bundle validator.

## Acceptance Criteria

Repository source contains no production caller or documentation reference to removed APIs outside historical release notes. The retained interfaces pass their tests.
