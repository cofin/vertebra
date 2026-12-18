---
type: Task
id: "ch02:t10"
chapter_id: ch02-agent-protocols
title: "Fix GoogleGenAIProvider and BedrockProvider auth, replay keys, and controls (#543)"
description: "Fix GoogleGenAIProvider thinking/base_url/401-retry/next_hop-auth bugs and BedrockProvider region replay_key, and add per-request generation controls to both."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch02:t09"
read_set:
  - "src/py/vertebra/agent/providers/google.py:26-160"
  - "src/py/vertebra/agent/providers/google.py:161-205"
  - "src/py/vertebra/agent/providers/bedrock.py:46-135"
  - "src/py/tests/unit/agent/providers/test_google.py::test_google_unauthorized_invalidates_token_generation"
  - "src/py/tests/unit/agent/providers/test_bedrock.py::test_bedrock_requires_one_credential_source"
files:
  - src/py/vertebra/agent/providers/google.py
  - src/py/vertebra/agent/providers/bedrock.py
tests:
  - src/py/tests/unit/agent/providers/test_google.py
  - src/py/tests/unit/agent/providers/test_bedrock.py
estimated_loc: 160
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: provider-google
    resource: repo:src/py/vertebra/agent/providers/google.py::GoogleGenAIProvider
    title: "GoogleGenAIProvider auth, thinking, and replay_key"
  - id: provider-bedrock
    resource: repo:src/py/vertebra/agent/providers/bedrock.py::BedrockProvider
    title: "BedrockProvider region and replay_key"
tags:
  - providers
  - google
  - bedrock
completed_at: 2026-12-16T00:56:51Z
blocked_reason: null
---

# Task ch02:t10 — Fix GoogleGenAIProvider and BedrockProvider auth, replay keys, and controls (#543)

## Objective & Scope Boundary

Fix the `GoogleGenAIProvider`[^provider-google] `thinking=True`, `base_url` `replay_key`, HTTP 401 retry, and `next_hop` continuation header bugs; normalize `BedrockProvider`[^provider-bedrock] `replay_key` to `self.region` with eager region validation; and support per-request `GenerationOptions` (`temperature`, `max_tokens`, `top_p`, `top_k`, `stop_sequences`) in both adapters. Covers the Google and Bedrock portion of GitHub issue `#543`.

## Bounded Read Manifest

- `src/py/vertebra/agent/providers/google.py:26-160` (`__init__`, `stream_chat_batches`, `_auth_headers`)
- `src/py/vertebra/agent/providers/google.py:161-205` (`_generate_content_payload`, `_interactions_payload`)
- `src/py/vertebra/agent/providers/bedrock.py:46-135` (`__init__`, `stream_chat_batches`, `_auth`)
- `src/py/tests/unit/agent/providers/test_google.py::test_google_unauthorized_invalidates_token_generation`
- `src/py/tests/unit/agent/providers/test_bedrock.py::test_bedrock_requires_one_credential_source`

## Contracts & Edge Cases

- In `GoogleGenAIProvider` (`google.py`):
  - Set `self._thinking_level = "HIGH" if thinking else ("LOW" if model is None else None)` so explicit `model=` with `thinking=True` still enables thinking config (and accept explicit `thinking=False` without overriding default model unless requested).
  - Include `self.base_url or ""` in `self.replay_key` (`f"{self.provider_name}:{api_mode}:rest:{project or ''}:{location or ''}:{self.base_url or ''}:{scope}"`).
  - On HTTP 401 before yielding any delta (`not yielded_any`), invalidate `self._token_cache.invalidate(snapshot.generation)`, fetch fresh `_auth_headers()`, and retry once; if a second 401 occurs or output already started, re-raise.
  - Refresh `_auth_headers()` on each `next_hop` continuation hop (`async def next_hop(...)` or fresh header fetch) instead of reusing the initial `headers` snapshot.
  - Read `GenerationOptions` from `context.metadata.get(GENERATION_OPTIONS_CONTEXT_KEY)` (plus optional constructor defaults `temperature`, `max_tokens`, `top_p`, `top_k`, `stop_sequences`): map to `generationConfig` (`temperature`, `maxOutputTokens`, `topP`, `topK`, `stopSequences`) in `generate_content` and `generation_config` (`temperature`, `max_output_tokens`, `top_p`, `top_k`, `stop_sequences`) in `interactions`.
- In `BedrockProvider` (`bedrock.py`):
  - Validate `if not self.region: raise ValueError("Bedrock requires a region")` consistently and always use resolved `self.region or ''` in `self.replay_key`.
  - Map `GenerationOptions` (plus constructor defaults `temperature`, `max_tokens`, `top_p`, `stop_sequences`) into `payload["inferenceConfig"]` (`temperature`, `maxTokens`, `topP`, `stopSequences`).

## Test Matrix

- Extend `src/py/tests/unit/agent/providers/test_google.py`:
  - `thinking=True` with explicit `model="gemini-2.5-pro"` emits `thinkingConfig`.
  - Distinct `base_url` produces distinct `replay_key`.
  - First 401 invalidates `_token_cache`, retries once with refreshed bearer token, and succeeds; `next_hop` continuation uses refreshed bearer token.
  - Per-request `GenerationOptions` populate `generationConfig` / `generation_config`.
- Extend `src/py/tests/unit/agent/providers/test_bedrock.py`:
  - Environment-derived and explicit `region` produce identical `replay_key`.
  - Per-request `GenerationOptions` populate `inferenceConfig`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/providers/google.py src/py/vertebra/agent/providers/bedrock.py src/py/tests/unit/agent/providers/test_google.py src/py/tests/unit/agent/providers/test_bedrock.py && uv run --no-sync mypy src/py/vertebra/agent/providers/google.py src/py/vertebra/agent/providers/bedrock.py src/py/tests/unit/agent/providers/test_google.py src/py/tests/unit/agent/providers/test_bedrock.py && uv run --no-sync pytest src/py/tests/unit/agent/providers/test_google.py src/py/tests/unit/agent/providers/test_bedrock.py -q --tb=short
```

## Acceptance Criteria

- All GoogleGenAI and Bedrock bugs in `#543` are resolved and verified against local `WireServer` doubles.
- `ruff`, `mypy`, `test_google.py`, and `test_bedrock.py` pass with zero errors.
