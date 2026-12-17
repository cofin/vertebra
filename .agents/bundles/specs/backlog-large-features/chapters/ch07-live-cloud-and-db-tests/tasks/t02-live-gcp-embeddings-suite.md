---
type: Task
id: "ch07:t02"
chapter_id: ch07-live-cloud-and-db-tests
title: "Add opt-in live GCP embeddings integration suite and env-config tests (#396)"
description: "Create src/py/tests/integration/embeddings/test_gcp_embeddings_live.py exercising VertexEmbedder, GeminiEmbedder, multimodal inputs, and OIDC/OAuth token caches under VERTEBRA_LIVE_GCP_EMBEDDINGS=1, plus offline env-gate tests."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch07:t01"
read_set:
  - "src/py/vertebra/embeddings/_google.py:344-455"
  - "src/py/vertebra/embeddings/_google.py:663-782"
  - "src/py/vertebra/embeddings/__init__.py:1-60"
files:
  - src/py/tests/integration/embeddings/__init__.py
tests:
  - src/py/tests/integration/embeddings/test_gcp_embeddings_live.py
estimated_loc: 210
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 7d76117f3
sources:
  - id: google-embedder
    resource: "repo:src/py/vertebra/embeddings/_google.py::VertexEmbedder"
    title: "Vertex AI REST and Gemini gRPC cloud embedders"
  - id: gemini-embedder
    resource: "repo:src/py/vertebra/embeddings/_google.py::GeminiEmbedder"
    title: "Gemini Developer API gRPC embedder"
  - id: gcp-id-token
    resource: "repo:src/rs/vertebra-core/src/gcp_identity.rs::GcpIdTokenSnapshot"
    title: "GCP OIDC ID token cache"
tags:
  - embeddings
  - gcp
  - vertex-ai
  - gemini
  - oidc
  - issue-396
---

## Objective & Scope Boundary

Create the opt-in live Google Cloud embeddings integration suite in `src/py/tests/integration/embeddings/test_gcp_embeddings_live.py` (`Refs #396`) verifying `VertexEmbedder`, `GeminiEmbedder`, multimodal inputs, and OAuth/OIDC token caches against real Google Cloud endpoints when `VERTEBRA_LIVE_GCP_EMBEDDINGS=1` is set. Place unmarked offline env-resolution unit tests in the same module [^google-embedder] [^gemini-embedder].

Scope boundaries:
- Edit only `src/py/tests/integration/embeddings/__init__.py` and `src/py/tests/integration/embeddings/test_gcp_embeddings_live.py` (never import `test_*.py` across test modules).
- Never execute real network requests or construct `AsyncGcpTokenCache` unless `VERTEBRA_LIVE_GCP_EMBEDDINGS` equals `"1"`.
- Omit `from __future__ import annotations` and inline `#` comments.

## Bounded Read Manifest

- `src/py/vertebra/embeddings/_google.py:344-455` — `VertexEmbedder.__init__`, `embed_multimodal`, `_require_project` [^google-embedder]
- `src/py/vertebra/embeddings/_google.py:663-782` — `GeminiEmbedder.__init__`, `embed_multimodal`, `_dispatch_gemini`, `_embed_batch_impl` [^gemini-embedder]
- `src/py/vertebra/embeddings/__init__.py:1-60` — public `vertebra.embeddings` exports [^google-embedder]

## Symbol & Signature Contracts

1. **Package Init (`src/py/tests/integration/embeddings/__init__.py`)**:
   - Minimal package docstring (`"""Opt-in live integration tests for cloud embedding providers."""`).
2. **Env Config Resolvers & Live Tests (`src/py/tests/integration/embeddings/test_gcp_embeddings_live.py`)**:
   - Do NOT set a module-level `pytestmark`; apply `@pytest.mark.live_cloud` and `@pytest.mark.live_gcp` per live test function so offline env-resolver unit tests in the same module run under `-m "not live_cloud"` without cross-test imports.
   - `class VertexLiveConfig(NamedTuple)` or `msgspec.Struct`: `(project: str, location: str, model: str, dimensions: int, quota_project_id: str | None, target_service_account: str | None, multimodal_model: str | None, gcs_uri: str | None)`.
   - `def resolve_vertex_live_config(environ: Mapping[str, str] | None = None) -> VertexLiveConfig | None`: returns `None` unless `VERTEBRA_LIVE_GCP_EMBEDDINGS == "1"` and a project is configured (`VERTEBRA_LIVE_GCP_PROJECT` or `GOOGLE_CLOUD_PROJECT` or `GCP_PROJECT`).
   - `class GeminiLiveConfig(NamedTuple)` or `msgspec.Struct`: `(model: str, dimensions: int, api_key: str | None, use_adc: bool)`.
   - `def resolve_gemini_live_config(environ: Mapping[str, str] | None = None) -> GeminiLiveConfig | None`: returns `None` unless `VERTEBRA_LIVE_GCP_EMBEDDINGS == "1"` and either `GEMINI_API_KEY`/`GOOGLE_API_KEY` or `VERTEBRA_LIVE_GCP_GEMINI_USE_ADC == "1"` is set.
   - `def resolve_oidc_live_audience(environ: Mapping[str, str] | None = None) -> str | None`: returns stripped `VERTEBRA_LIVE_GCP_OIDC_AUDIENCE` when `VERTEBRA_LIVE_GCP_EMBEDDINGS == "1"`, else `None`.
   - Live async tests (`@pytest.mark.anyio`):
     - `test_live_vertex_embedder_text_and_adc`: embeds a single query and a 2-document batch via `VertexEmbedder`, verifying `VectorView.dimensions == cfg.dimensions`, `batch.count == 2`, finite values, and L2 norm near `1.0`.
     - `test_live_vertex_embedder_multimodal`: requires `cfg.multimodal_model` (or `VERTEBRA_LIVE_GCP_EMBEDDINGS_MULTIMODAL == "1"` -> `"gemini-embedding-2"`), embeds `[MultimodalPart(data=_TINY_PNG, mime_type="image/png", text="vertebra live test")]` plus `MultimodalPart(uri=cfg.gcs_uri, mime_type=...)` when `VERTEBRA_LIVE_GCP_EMBEDDINGS_GCS_URI` is set, verifying dimensions and finite unit vectors.
     - `test_live_gemini_embedder_grpc_and_multimodal`: embeds query, batch, and inline multimodal part via `GeminiEmbedder`, verifying dimensions and finite unit vectors.
     - `test_live_gcp_oidc_id_token_cache`: resolves a token from `SyncGcpIdTokenCache` and `AsyncGcpIdTokenCache` for `audience`, asserting `snap.audience == audience` and 3 dot-separated JWT segments [^gcp-id-token].

## Edge Cases & Error Semantics

- Offline safety: when `VERTEBRA_LIVE_GCP_EMBEDDINGS` is unset or `"0"`, all three resolver helpers return `None` and every live test immediately calls `pytest.skip(...)` without loading ADC files or dialing metadata servers.
- Invalid `VERTEBRA_LIVE_GCP_EMBEDDINGS_DIMENSIONS` (non-integer or `<= 0`) raises `ValueError` explicitly rather than silently falling back.
- Multimodal PNG fixture: embed a tiny valid 1x1 PNG byte literal (`_TINY_PNG`) in the test file so no external asset files are needed.

## Public-Seam Test Blueprint

- **`src/py/tests/integration/embeddings/test_gcp_embeddings_live.py`** (unmarked offline unit tests, running unconditionally without `@pytest.mark.live_cloud` or `@pytest.mark.live_gcp`):
  - Test `resolve_vertex_live_config({}) is None`, `resolve_vertex_live_config({"GOOGLE_CLOUD_PROJECT": "p"}) is None` (missing opt-in flag), and populated `VERTEBRA_LIVE_GCP_EMBEDDINGS=1` parsing (`quota_project_id`, `target_service_account`, `gcs_uri`).
  - Test `resolve_gemini_live_config({}) is None` and valid `GEMINI_API_KEY` vs `VERTEBRA_LIVE_GCP_GEMINI_USE_ADC=1` modes.
  - Test `resolve_oidc_live_audience({}) is None` and populated `VERTEBRA_LIVE_GCP_OIDC_AUDIENCE`.

## Verification

- `uv run --no-sync ruff check src/py/tests/integration/embeddings/`
- `uv run --no-sync ruff format --check src/py/tests/integration/embeddings/`
- `uv run --no-sync mypy src/py/tests/integration/embeddings/`
- `uv run --no-sync pytest src/py/tests/integration/embeddings/test_gcp_embeddings_live.py -q --tb=short -rs`

## Acceptance Criteria

- Running `pytest src/py/tests/integration/embeddings/test_gcp_embeddings_live.py` offline passes all offline env-resolution unit tests and skips all 4 `@pytest.mark.live_gcp` tests cleanly (`0` failures, `0` network calls).
- Running `pytest src/py/tests/integration/embeddings/test_gcp_embeddings_live.py -m "not live_cloud"` executes only the offline env-resolution unit tests with `0` skips.
- Ruff and Mypy pass cleanly on all touched files.

## Notes & Discoveries

- Links to `#396` with `Refs #396` (never `Closes #396`) because live Google Cloud credentials are absent from automated PR CI.
