---
type: Task
id: "ch07-agent:t22"
chapter_id: ch07-agent
title: "Replace the Embedder factory and sync twins"
description: "Remove the Embedder.__new__ factory that returns a VertexEmbedder, the _initialized re-entry guards it forces, and the *_sync embedder methods. Recommendation: decline for this release."
worksheet_format: compact
status: stable
state: deferred
priority: P3
verification_strategy: regression_tdd
depends_on:
  - "ch07-agent:t14"
  - "ch07-agent:t19"
  - "ch07-agent:t21"
read_set:
  - "src/py/vertebra/embeddings/_base.py::Embedder"
  - "src/py/vertebra/embeddings/_google.py::VertexEmbedder"
  - "src/py/vertebra/embeddings/__init__.py"
files:
  - "src/py/vertebra/embeddings/_base.py"
  - "src/py/vertebra/embeddings/_google.py"
  - "src/py/vertebra/embeddings/__init__.py"
  - "src/py/tests/unit/embeddings/test_google_embedders.py"
  - "docs/usage/embeddings-and-vectors.md"
  - "docs/examples/embeddings_app.py"
  - "CHANGELOG.md"
tests:
  - "src/py/tests/unit/embeddings/test_google_embedders.py"
  - "src/py/tests/unit/embeddings/test_embedding_broker.py"
  - "src/py/tests/unit/embeddings/test_vector_views.py"
estimated_loc: 120
plan_revision: 1
plan_commit: 83450587
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
deferred_by: "user"
deferred_reason: "Owner declined PA-20 for this release"
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
commit: null
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification contract, and Owner Approval Register"
  - id: scout-agent
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-agent.md
    title: "Scout audit: Agent and Embeddings"
  - id: embedder-base
    resource: src/py/vertebra/embeddings/_base.py
    title: "Embedder factory constructor and sync twins"
tags:
  - embeddings
  - public-api
---

# Replace the Embedder factory and sync twins

## Objective & Scope Boundary

`Embedder.__new__` returns a `VertexEmbedder`, which forces an `_initialized` re-entry guard in four `__init__` methods; `embed_query_sync`, `embed_document_sync`, and the batch sync method run through a private portal loop (scout finding 23)[^scout-agent][^embedder-base]. Both are documented public API. The register recommends declining PA-20 for this release[^root-spec]. If the owner declines, this task becomes `deferred` with `deferred_by: "user"`.

## Bounded Read Manifest

- `src/py/vertebra/embeddings/_base.py::Embedder` (`__new__`, `__init__`, `_run_sync`, `*_sync` methods)
- `src/py/vertebra/embeddings/_google.py` classes with `_initialized` guards
- `docs/usage/embeddings-and-vectors.md`, `docs/examples/embeddings_app.py`, and any other `docs/**` page that shows `Embedder(` or a `*_sync` call

## Contracts & Edge Cases

- Applies only if PA-20 is approved.
- `Embedder` becomes a plain base class; `Embedder(...)` no longer returns a `VertexEmbedder`. Callers construct `VertexEmbedder(...)` directly.
- Delete the four `if getattr(self, "_initialized", False): return` guards and the `_initialized` assignments.
- Delete `embed_query_sync`, `embed_document_sync`, the batch `*_sync` method, and `_run_sync`.
- Update docs examples and add a `CHANGELOG.md` entry naming the removed constructor behavior and methods.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Direct construction | `VertexEmbedder(...)` | Initialized once. |
| Base construction | `Embedder(...)` | Returns an `Embedder`, not a `VertexEmbedder`. |
| Removed sync method | `embedder.embed_query_sync("x")` | `AttributeError`. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/embeddings/test_google_embedders.py src/py/tests/unit/embeddings/test_embedding_broker.py src/py/tests/unit/embeddings/test_vector_views.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/embeddings
uv run --no-sync mypy src/py/vertebra/embeddings
```

## Acceptance Criteria

- `git grep -n "_initialized\|_sync(self" src/py/vertebra/embeddings` returns nothing.
- Docs and `CHANGELOG.md` reflect the change.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification contract, and Owner Approval Register.
[^scout-agent]: `.agents/bundles/specs/release-debt-cleanup/research/scout-agent.md` — Scout audit: Agent and Embeddings.
[^embedder-base]: `src/py/vertebra/embeddings/_base.py` — Embedder factory constructor and sync twins.
