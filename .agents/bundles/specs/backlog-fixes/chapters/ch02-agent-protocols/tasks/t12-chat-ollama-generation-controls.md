---
type: Task
id: "ch02:t12"
chapter_id: ch02-agent-protocols
title: "Add per-request generation controls to Chat and Ollama providers (#543)"
description: "Support per-request GenerationOptions (temperature, max_tokens, top_p, top_k, stop_sequences) in OpenAICompatibleProvider, OpenRouterProvider, and OllamaProvider."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch02:t09"
read_set:
  - "src/py/vertebra/agent/providers/chat.py:33-102"
  - "src/py/vertebra/agent/providers/chat.py:180-205"
  - "src/py/vertebra/agent/providers/ollama.py:28-75"
  - "src/py/tests/unit/agent/providers/test_chat.py::test_openrouter_replays_streamed_reasoning_and_reports_gateway_usage"
files:
  - src/py/vertebra/agent/providers/chat.py
  - src/py/vertebra/agent/providers/ollama.py
tests:
  - src/py/tests/unit/agent/providers/test_chat.py
estimated_loc: 95
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: provider-chat
    resource: repo:src/py/vertebra/agent/providers/chat.py::OpenAICompatibleProvider
    title: "OpenAICompatibleProvider and OpenRouterProvider"
  - id: provider-ollama
    resource: repo:src/py/vertebra/agent/providers/ollama.py::OllamaProvider
    title: "OllamaProvider /api/chat NDJSON adapter"
tags:
  - providers
  - openai
  - ollama
completed_at: 2026-12-16T00:57:41Z
blocked_reason: null
---

# Task ch02:t12 — Add per-request generation controls to Chat and Ollama providers (#543)

## Objective & Scope Boundary

Forward per-request `GenerationOptions` (`temperature`, `max_tokens`, `top_p`, `top_k`, `stop_sequences`) and optional constructor defaults in `OpenAICompatibleProvider` / `OpenRouterProvider`[^provider-chat] and `OllamaProvider`[^provider-ollama]. Covers the Chat Completions and Ollama portion of GitHub issue `#543`.

## Bounded Read Manifest

- `src/py/vertebra/agent/providers/chat.py:33-102` (`OpenAICompatibleProvider.__init__`, `stream_chat_batches`)
- `src/py/vertebra/agent/providers/chat.py:180-205` (`OpenRouterProvider.__init__`)
- `src/py/vertebra/agent/providers/ollama.py:28-75` (`OllamaProvider.__init__`, `stream_chat_batches`)
- `src/py/tests/unit/agent/providers/test_chat.py` (Chat Completions and Ollama wire fixtures)

## Contracts & Edge Cases

- In `OpenAICompatibleProvider` (`chat.py`):
  - Read `GenerationOptions` from `context.metadata.get(GENERATION_OPTIONS_CONTEXT_KEY)` and overlay onto payload alongside `self._options` (without mutating `self._options`): `temperature`, `max_tokens`, `top_p`, and `stop` (`list(options.stop_sequences)`). Enforce `_REQUEST_FIELDS` protection.
- In `OllamaProvider` (`ollama.py`):
  - Accept optional `options: Mapping[str, Any] | None = None` in `__init__`.
  - Overlay `GenerationOptions` into `payload["options"]` (`temperature`, `num_predict` from `max_tokens`, `top_p`, `top_k`, `stop` from `stop_sequences`) without mutating constructor `options`.

## Test Matrix

- Extend `src/py/tests/unit/agent/providers/test_chat.py` with parameterized tests verifying `OpenAICompatibleProvider`, `OpenRouterProvider`, and `OllamaProvider` emit per-request `GenerationOptions` on wire payloads without cross-request mutation.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/providers/chat.py src/py/vertebra/agent/providers/ollama.py src/py/tests/unit/agent/providers/test_chat.py && uv run --no-sync mypy src/py/vertebra/agent/providers/chat.py src/py/vertebra/agent/providers/ollama.py src/py/tests/unit/agent/providers/test_chat.py && uv run --no-sync pytest src/py/tests/unit/agent/providers/test_chat.py -q --tb=short
```

## Acceptance Criteria

- Issue `#543` per-request generation controls work across `OpenAICompatibleProvider`, `OpenRouterProvider`, and `OllamaProvider`.
- `ruff`, `mypy`, and `test_chat.py` pass with zero errors.

## Notes & Discoveries

- `OpenAICompatibleProvider` / `OpenRouterProvider` (`src/py/vertebra/agent/providers/chat.py`) map `GenerationOptions` fields `temperature`, `max_tokens`, `top_p`, and `stop_sequences` -> `stop` (`list`), omitting `top_k` from Chat Completions wire payloads. An empty `stop_sequences=()` clears any default `"stop"` entry from `self._options` for that request without mutating `self._options`.
- `OllamaProvider` (`src/py/vertebra/agent/providers/ollama.py`) accepts `options: Mapping[str, Any] | None = None`, deep-copies it, and overlays `GenerationOptions` (`temperature`, `max_tokens` -> `num_predict`, `top_p`, `top_k`, `stop_sequences` -> `stop`) into `payload["options"]` when non-empty.
- Both providers share `context_generation_options` (`src/py/vertebra/agent/providers/chat.py`) and fail loudly with `TypeError` if `context.metadata["agent.generation_options"]` is present and not a `GenerationOptions` instance.
- Verification ran with `UV_CACHE_DIR=/tmp/uv-cache` (read-only `~/.cache/uv` in sandbox); global `make lint` was not run to avoid mutating files owned by concurrent tasks.
