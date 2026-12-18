---
type: Task
id: "ch07:t11"
chapter_id: ch07-live-cloud-and-db-tests
title: "Sync embeddings limitations and polyglot test matrix, and run final OKF and lint checks (#396, #415)"
description: "Update embeddings-limitations.md and polyglot-test-matrix.md for opt-in live GCP embeddings, expanded ConformanceGate, live_* markers, CockroachDB, and cloud targets, and validate the complete OKF bundle and repo checks."
worksheet_format: compact
status: complete
state: completed
priority: high
verification_strategy: documentation_validation
depends_on:
  - "ch07:t01"
  - "ch07:t02"
  - "ch07:t03"
  - "ch07:t04"
  - "ch07:t05"
  - "ch07:t06"
  - "ch07:t07"
  - "ch07:t08"
  - "ch07:t09"
  - "ch07:t10"
read_set:
  - ".agents/bundles/knowledge/domains/agent/embeddings-limitations.md:47-64"
  - ".agents/bundles/knowledge/testing/polyglot-test-matrix.md:271-365"
files:
  - .agents/bundles/knowledge/domains/agent/embeddings-limitations.md
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
tests: []
estimated_loc: 90
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 7d76117f3
sources:
  - id: embeddings-limits
    resource: "repo:.agents/bundles/knowledge/domains/agent/embeddings-limitations.md"
    title: "Embeddings Limitations chapter"
  - id: test-matrix
    resource: "repo:.agents/bundles/knowledge/testing/polyglot-test-matrix.md"
    title: "Polyglot Test Matrix and Environment Setup chapter"
  - id: gcp-emb-live
    resource: "repo:src/py/vertebra/embeddings/_google.py::VertexEmbedder"
    title: "Google Cloud Vertex AI and Gemini embedder contracts"
  - id: conformance-gate
    resource: "repo:src/py/tests/integration/conformance_gate.py::ConformanceGate"
    title: "Expanded ConformanceGate engine allowlist"
tags:
  - okf-docs
  - embeddings
  - testing
  - conformance
  - validation
---

## Objective & Scope Boundary

Update `embeddings-limitations.md` [^embeddings-limits] (`Refs #396`) and `polyglot-test-matrix.md` [^test-matrix] (`Refs #415`), then execute final OKF, review, wheel, and lint checks across the completed `ch07` tree.

Scope boundaries:
- Edit only `embeddings-limitations.md` and `polyglot-test-matrix.md`.
- Run `bb validate --okf --strict --json`, `make review-check`, `make core-wheel-check`, and `make lint-all` once edits land.

## Bounded Read Manifest

- `.agents/bundles/knowledge/domains/agent/embeddings-limitations.md:47-64` — loopback CI verification limit [^embeddings-limits]
- `.agents/bundles/knowledge/testing/polyglot-test-matrix.md:271-365` — `db-conformance`, `ci-full.yml`, and integration test layout [^test-matrix]

## Contracts & Edge Cases

1. **`embeddings-limitations.md` (`#396`)**:
   - Document `src/py/tests/integration/embeddings/test_gcp_embeddings_live.py` [^gcp-emb-live] gated behind `VERTEBRA_LIVE_GCP_EMBEDDINGS=1` (`GOOGLE_CLOUD_PROJECT`, `GEMINI_API_KEY` / ADC, `VERTEBRA_LIVE_GCP_OIDC_AUDIENCE`), while stating explicitly that default CI skips live calls and executes loopback unit tests only (`Refs #396`).
2. **`polyglot-test-matrix.md` (`#415`)**:
   - Document expanded `ConformanceGate.SUPPORTED_ENGINES` (`bigquery`, `cockroachdb`, `databricks`, `spanner`, keeping Spangres under `spanner`) [^conformance-gate], pytest markers (`live_cloud`, `live_gcp`, `live_cockroachdb`), `make live-cloud-test`, `ci-full.yml` `cockroachdb` + `run_live_cloud` dispatch, `test_cockroachdb_live.py`, `test_gcp_cloud_db_live.py`, and `test_multicloud_and_named_instance_live.py`.

## Test Matrix

- Run `bb validate --okf --strict --json`, `make review-check`, `make core-wheel-check`, `make lint-all`, and offline skip verification for all new integration suites.

## Verification

- `bb validate --okf --strict --json`
- `make review-check`
- `make core-wheel-check`
- `make lint-py`
- `uv run --no-sync pytest src/py/tests/unit/db/test_conformance_gate.py src/py/tests/integration/embeddings/test_gcp_embeddings_live.py src/py/tests/integration/db/test_cockroachdb_live.py src/py/tests/integration/db/test_gcp_cloud_db_live.py src/py/tests/integration/db/test_multicloud_and_named_instance_live.py -q --tb=short -rs`

## Acceptance Criteria

- `bb validate --okf --strict --json` reports `"valid": true` with zero `BUNDLE_*` errors.
- `make review-check`, `make core-wheel-check`, and `make lint-all` pass with zero errors.
- All opt-in live suites skip cleanly offline and all unit suites pass.
