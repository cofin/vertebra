---
type: Task
id: "ch07-agent:t14"
chapter_id: ch07-agent
title: "Cut embeddings Google and remote backend debt"
description: "Tighten token cache typing, export list, and decode error handling in embeddings/_google.py and delete _fetch_id_token in embeddings/_remote.py."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/embeddings/_google.py"
  - "src/py/vertebra/embeddings/_remote.py"
  - "src/py/vertebra/embeddings/_base.py::Embedder"
files:
  - "src/py/vertebra/embeddings/_google.py"
  - "src/py/vertebra/embeddings/_remote.py"
tests:
  - "src/py/tests/unit/embeddings/test_google_embedders.py"
  - "src/py/tests/unit/embeddings/test_embedding_broker.py"
  - "src/py/tests/unit/embeddings/test_vector_views.py"
  - "src/py/tests/unit/embeddings/test_gcp_http_transport.py"
estimated_loc: 70
plan_revision: 2
plan_commit: a75234db
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T00:25:00Z"
last_verified_commit: f112e766
last_reviewed_commit: null
verification_evidence: "ruff/mypy/pyright + 180 embeddings tests"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T00:25:00Z"
commit: 18af67bd
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification contract, and Owner Approval Register"
  - id: scout-agent
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-agent.md
    title: "Scout audit: Agent and Embeddings"
tags:
  - embeddings
  - audit
---

# Cut embeddings Google and remote backend debt

## Objective & Scope Boundary

Apply concrete `equivalent` cuts in `embeddings/_google.py` and `embeddings/_remote.py` (`embeddings/_local.py` audited clean)[^scout-agent][^root-spec]. The `Embedder.__new__` factory, `_initialized` guards, and `*_sync` methods stay untouched (PA-20 is deferred in `t22`).

## Bounded Read Manifest

- `src/py/vertebra/embeddings/_google.py:38,106,272,314,535`
- `src/py/vertebra/embeddings/_remote.py:6,83,102-105,131,136`
- `src/py/vertebra/embeddings/_base.py::Embedder` to preserve the deferred `t22` surface

## Contracts & Edge Cases

- `src/py/vertebra/embeddings/_google.py:38,106,272,314,535`:
  - Remove private `"_GoogleEmbedder"` from `__all__` (`:38`).
  - Type `_token_cache`, `_ensure_token_cache`, and `_acquire_token_snapshot` against `AsyncGcpTokenCache | GcpTokenCachePort` (`:106,272,314`).
  - Narrow the `decode_json` exception catch at `:535` to `except msgspec.DecodeError as exc:`.
- `src/py/vertebra/embeddings/_remote.py:6,83,102-105,131,136`:
  - Type `self._id_token_cache: AsyncGcpIdTokenCache | None` (`:83`).
  - Delete `_fetch_id_token` (`:102-105`) and `await self._id_token_cache.get_token(...)` directly (`:131,136`).
  - Drop unused `import inspect` and `Any` (`:6`).
- Keep `suppress` and `Exception`/`BaseException` pairs in `embeddings/_broker.py`, HTTP/gRPC decode checks, and optional-import guards.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Vertex embed | Mocked transport and malformed JSON payload | Same vectors; `msgspec.DecodeError` handled identically. |
| Remote embed | gRPC service double with ID token cache | Same response; token fetched directly. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/embeddings/test_google_embedders.py src/py/tests/unit/embeddings/test_embedding_broker.py src/py/tests/unit/embeddings/test_vector_views.py src/py/tests/unit/embeddings/test_gcp_http_transport.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/embeddings/_google.py src/py/vertebra/embeddings/_remote.py
uv run --no-sync mypy src/py/vertebra/embeddings/_google.py src/py/vertebra/embeddings/_remote.py
```

## Acceptance Criteria

- `"_GoogleEmbedder"` is absent from `embeddings/_google.py::__all__`, token cache helpers are typed, and `:535` catches `msgspec.DecodeError`.
- `_fetch_id_token`, unused `import inspect`, and unused `Any` are gone from `embeddings/_remote.py`.
- `Embedder.__new__`, `_initialized` guards, and `*_sync` methods are unchanged.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification contract, and Owner Approval Register.
[^scout-agent]: `.agents/bundles/specs/release-debt-cleanup/research/scout-agent.md` — Scout audit: Agent and Embeddings.
