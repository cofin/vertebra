---
type: Task
id: "ch01-naming-sweep:t07"
chapter_id: ch01-naming-sweep
title: "Update core Python callers for embeddings, HTTP providers, and typing"
description: "Update remaining Python callers of t01 _vertebra bindings (StaticTextEmbedder, ProviderHttpError, AWSSigV4), rename PushdownEmbedder to DatabaseEmbedder, AwsCredentials to AWSCredentials, and BaseModelStub to _FallbackBaseModel."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: characterization
depends_on:
  - "ch01-naming-sweep:t01"
  - "ch01-naming-sweep:t15"
read_set:
  - "src/py/vertebra/embeddings/__init__.py:1-55"
  - "src/py/vertebra/embeddings/_local.py:1-60"
  - "src/py/vertebra/embeddings/_pushdown.py:1-40"
  - "src/py/vertebra/agent/providers/__init__.py:1-40"
  - "src/py/vertebra/agent/providers/_http.py:1-55"
  - "src/py/vertebra/agent/providers/bedrock.py:1-45"
  - "src/py/vertebra/agent/providers/google.py:1-45"
  - "src/py/vertebra/_typing.py:25-45"
  - "src/py/vertebra/_typing.py:185-205"
  - "src/py/vertebra/_typing.py:300-365"
  - "src/py/vertebra/typing.py:15-80"
  - "src/py/vertebra/utils/type_guards.py:20-35"
  - "src/py/vertebra/utils/type_guards.py:90-115"
files:
  - src/py/vertebra/embeddings/__init__.py
  - src/py/vertebra/embeddings/_local.py
  - src/py/vertebra/embeddings/_pushdown.py
  - src/py/vertebra/agent/providers/__init__.py
  - src/py/vertebra/agent/providers/_http.py
  - src/py/vertebra/agent/providers/bedrock.py
  - src/py/vertebra/agent/providers/google.py
  - src/py/vertebra/_typing.py
  - src/py/vertebra/typing.py
  - src/py/vertebra/utils/type_guards.py
tests:
  - src/py/tests/unit/embeddings/test_vector_views.py
  - src/py/tests/unit/embeddings/test_google_embedders.py
  - src/py/tests/unit/db/adapters/bigquery/test_embeddings.py
  - src/py/tests/unit/agent/providers/test_google.py
  - src/py/tests/unit/agent/providers/test_http.py
  - src/py/tests/unit/agent/providers/test_bedrock.py
estimated_loc: 62
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-embeddings
    resource: src/py/vertebra/embeddings/_pushdown.py
    title: "SQL database embedder implementation"
  - id: src-typing
    resource: src/py/vertebra/_typing.py
    title: "Internal typing fallbacks"
  - id: src-bedrock
    resource: src/py/vertebra/agent/providers/bedrock.py
    title: "Bedrock provider and AWS credentials"
tags:
  - naming
  - python
  - embeddings
  - telemetry
  - typing
---

# Task t07 — Update core Python callers for embeddings, HTTP providers, and typing

## Objective & Scope Boundary

Update remaining Python callers for `t01` bindings (`StaticTextEmbedder`, `ProviderHttpError`, `AWSSigV4`), rename `PushdownEmbedder` -> `DatabaseEmbedder` [^src-embeddings], rename `AwsCredentials` -> `AWSCredentials` [^src-bedrock], and make `BaseModelStub` private as `_FallbackBaseModel` [^src-typing] with zero aliases. Top-level imports in `telemetry/otel.py` and `utils/http_client.py` were already updated atomically in `t01`.

## Bounded Read Manifest

- `src/py/vertebra/embeddings/__init__.py:1-55`, `_local.py:1-60`, `_pushdown.py:1-40` — `StaticEmbedderCore` and `PushdownEmbedder` definitions and exports.
- `src/py/vertebra/agent/providers/{__init__,_http,bedrock,google}.py` — `ProviderHTTPError`, `AwsSigV4`, and `AwsCredentials` exports and usages.
- `src/py/vertebra/_typing.py:25-45,185-205,300-365`, `typing.py:15-80`, `utils/type_guards.py:20-35,90-115` — `BaseModelStub` definition, facade export, and `TypeGuard` annotations.

## Contracts & Edge Cases

- Replace `StaticEmbedderCore` -> `StaticTextEmbedder` in `embeddings/_local.py` and `test_vector_views.py`.
- Rename `PushdownEmbedder` -> `DatabaseEmbedder` in `embeddings/_pushdown.py`, `embeddings/__init__.py`, `test_google_embedders.py`, and `bigquery/test_embeddings.py`.
- Replace `ProviderHTTPError` -> `ProviderHttpError` and `AwsSigV4` -> `AWSSigV4` in `agent/providers/{_http,google,bedrock}.py` plus provider tests.
- Rename `AwsCredentials` -> `AWSCredentials` in `agent/providers/bedrock.py`, `agent/providers/__init__.py`, and `test_bedrock.py`.
- Rename `BaseModelStub` -> `_FallbackBaseModel` in `src/py/vertebra/_typing.py`, and remove `"BaseModelStub"` from `src/py/vertebra/typing.py` imports and `__all__`.
- In `src/py/vertebra/utils/type_guards.py`, import `BaseModel` from `vertebra.typing` inside `if TYPE_CHECKING:` (line `25`) and annotate `is_pydantic_model` -> `TypeGuard[BaseModel]` (line `93`) and `is_pydantic_model_type` -> `TypeGuard[type[BaseModel]]` (line `106`). Never import from private `vertebra._typing` (enforced by Ruff `TID251` and `PY-08`).
- Keep all `__all__` tuples sorted alphabetically (Ruff `RUF022`).

## Test Matrix

- Unit tests for vector views, Google and BigQuery embedders, and HTTP/Google/Bedrock agent providers.
- Ruff, Mypy, and Pyright static checks on touched modules and tests.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/embeddings/ src/py/tests/unit/db/adapters/bigquery/test_embeddings.py src/py/tests/unit/agent/providers/ -q --tb=short
uv run --no-sync ruff check src/py/vertebra/embeddings/ src/py/vertebra/agent/providers/ src/py/vertebra/utils/type_guards.py src/py/vertebra/_typing.py src/py/vertebra/typing.py
```

## Acceptance Criteria

- Zero occurrences of `StaticEmbedderCore`, `PushdownEmbedder`, `ProviderHTTPError`, `AwsSigV4`, `AwsCredentials`, or `BaseModelStub` remain in owned files and tests.
- `vertebra.typing` no longer exports `BaseModelStub`, and `utils/type_guards.py` passes Ruff `TID251` using `BaseModel` from `vertebra.typing`.
- All verification commands exit `0`.

[^src-embeddings]: `src/py/vertebra/embeddings/_pushdown.py` — SQL database embedder implementation.
[^src-typing]: `src/py/vertebra/_typing.py` — Internal typing fallbacks.
[^src-bedrock]: `src/py/vertebra/agent/providers/bedrock.py` — Bedrock provider and AWS credentials.
