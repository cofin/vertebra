---
type: Task
id: "ch02:t11"
chapter_id: ch02-agent-protocols
title: "Add per-request generation controls to Anthropic and Responses providers (#543)"
description: "Support constructor defaults and per-request GenerationOptions (temperature, max_tokens, top_p, top_k, stop_sequences) in AnthropicProvider and OpenAIProvider/AzureOpenAIProvider."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch02:t09"
read_set:
  - "src/py/vertebra/agent/providers/anthropic.py:49-125"
  - "src/py/vertebra/agent/providers/responses.py:40-105"
  - "src/py/tests/unit/agent/providers/test_responses.py::test_anthropic_keeps_signed_blocks_and_replays_tool_errors"
files:
  - src/py/vertebra/agent/providers/anthropic.py
  - src/py/vertebra/agent/providers/responses.py
tests:
  - src/py/tests/unit/agent/providers/test_responses.py
estimated_loc: 110
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: provider-anthropic
    resource: repo:src/py/vertebra/agent/providers/anthropic.py::AnthropicProvider
    title: "Anthropic Messages streaming adapter"
  - id: provider-responses
    resource: repo:src/py/vertebra/agent/providers/responses.py::OpenAIProvider
    title: "OpenAI and Azure OpenAI Responses adapter"
tags:
  - providers
  - anthropic
  - openai
completed_at: 2026-12-16T00:53:21Z
blocked_reason: null
---

# Task ch02:t11 — Add per-request generation controls to Anthropic and Responses providers (#543)

## Objective & Scope Boundary

Add optional constructor defaults and per-request `GenerationOptions` overrides (`temperature`, `max_tokens`, `top_p`, `top_k`, `stop_sequences`) to `AnthropicProvider`[^provider-anthropic] and `OpenAIProvider` / `AzureOpenAIProvider`[^provider-responses]. Covers the Anthropic and Responses portion of GitHub issue `#543`.

## Bounded Read Manifest

- `src/py/vertebra/agent/providers/anthropic.py:49-125` (`AnthropicProvider.__init__`, `stream_chat_batches`)
- `src/py/vertebra/agent/providers/responses.py:40-105` (`OpenAIProvider.__init__`, `stream_chat_batches`)
- `src/py/tests/unit/agent/providers/test_responses.py::test_anthropic_keeps_signed_blocks_and_replays_tool_errors`

## Contracts & Edge Cases

- In `AnthropicProvider` (`anthropic.py`):
  - Accept optional defaults `temperature: float | None = None`, `top_p: float | None = None`, `top_k: int | None = None`, `stop_sequences: Sequence[str] | None = None`.
  - Resolve effective options by overlaying `context.metadata.get(GENERATION_OPTIONS_CONTEXT_KEY)` on top of constructor defaults (`max_tokens` falls back to `self.max_tokens`).
  - Emit `"max_tokens"`, `"temperature"`, `"top_p"`, `"top_k"`, and `"stop_sequences"` in the JSON payload when set.
- In `OpenAIProvider` and `AzureOpenAIProvider` (`responses.py`):
  - Accept optional defaults `max_output_tokens: int | None = None`, `temperature: float | None = None`, `top_p: float | None = None`.
  - Overlay `GenerationOptions` (`max_tokens` -> `"max_output_tokens"`, `temperature` -> `"temperature"`, `top_p` -> `"top_p"`; ignore unsupported `top_k`/`stop_sequences` or validate cleanly without mutating Responses wire format).

## Test Matrix

- Extend `src/py/tests/unit/agent/providers/test_responses.py` with parameterized tests verifying `AnthropicProvider`, `OpenAIProvider`, and `AzureOpenAIProvider` forward constructor defaults and per-request `GenerationOptions` overrides in wire JSON payloads.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/providers/anthropic.py src/py/vertebra/agent/providers/responses.py src/py/tests/unit/agent/providers/test_responses.py && uv run --no-sync mypy src/py/vertebra/agent/providers/anthropic.py src/py/vertebra/agent/providers/responses.py src/py/tests/unit/agent/providers/test_responses.py && uv run --no-sync pytest src/py/tests/unit/agent/providers/test_responses.py -q --tb=short
```

## Acceptance Criteria

- Both `AnthropicProvider` and `OpenAIProvider`/`AzureOpenAIProvider` honor per-request `GenerationOptions` and constructor defaults without changing existing replay behavior.
- `ruff`, `mypy`, and `test_responses.py` pass with zero errors.
