---
type: Task
id: "ch07-agent:t07"
chapter_id: ch07-agent
title: "Share provider stream_chat through one mixin"
description: "Replace six identical stream_chat bodies that flatten stream_chat_batches with one provider mixin."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/agent/providers/anthropic.py::AnthropicProvider.stream_chat"
  - "src/py/vertebra/agent/providers/chat.py::OpenAICompatibleProvider.stream_chat"
  - "src/py/vertebra/agent/providers/ollama.py::OllamaProvider.stream_chat"
  - "src/py/vertebra/agent/providers/responses.py::OpenAIProvider.stream_chat"
  - "src/py/vertebra/agent/providers/bedrock.py::BedrockProvider.stream_chat"
  - "src/py/vertebra/agent/runtime.py::GoogleGenAIProvider.stream_chat"
  - "src/py/vertebra/agent/runtime.py::ModelProvider"
files:
  - "src/py/vertebra/agent/providers/_stream.py"
  - "src/py/vertebra/agent/providers/anthropic.py"
  - "src/py/vertebra/agent/providers/chat.py"
  - "src/py/vertebra/agent/providers/ollama.py"
  - "src/py/vertebra/agent/providers/responses.py"
  - "src/py/vertebra/agent/providers/bedrock.py"
  - "src/py/vertebra/agent/runtime.py"
tests:
  - "src/py/tests/unit/agent/test_provider_chat.py"
  - "src/py/tests/unit/agent/test_provider_responses.py"
  - "src/py/tests/unit/agent/test_provider_bedrock.py"
  - "src/py/tests/unit/agent/test_provider_transport.py"
  - "src/py/tests/unit/agent/test_runtime_and_workflows.py"
estimated_loc: 110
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
verification_evidence: "ruff/mypy/pyright + 195 provider tests"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T00:25:00Z"
commit: 12d853b0
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification contract, and Owner Approval Register"
  - id: scout-agent
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-agent.md
    title: "Scout audit: Agent and Embeddings"
tags:
  - agent
  - providers
  - dedupe
---

# Share provider stream_chat through one mixin

## Objective & Scope Boundary

Six providers define the same `stream_chat` that flattens `stream_chat_batches` (scout finding 15)[^scout-agent]. Replace them with one mixin. Moving `GoogleGenAIProvider` out of `runtime.py` belongs to `t20`. Class: `equivalent`[^root-spec].

## Bounded Read Manifest

- The six `stream_chat` methods named in `read_set`
- `runtime.py::ModelProvider` and `BatchedModelProvider` protocols

## Contracts & Edge Cases

- New private module `src/py/vertebra/agent/providers/_stream.py` with `class BatchStreamMixin` and `__slots__ = ()`. It defines `async def stream_chat(self, messages, tools, system_instruction, *, context=None) -> AsyncIterator[ModelDelta]` with the shared body (`aclosing` over `stream_chat_batches`).
- Declare `stream_chat_batches` on the mixin as an abstract-style annotation or `TYPE_CHECKING` stub so Pyright resolves it. Add no runtime `NotImplementedError` method that would shadow the providers.
- `AnthropicProvider`, `OpenAICompatibleProvider`, `OllamaProvider`, `OpenAIProvider`, `BedrockProvider`, and `GoogleGenAIProvider` inherit the mixin and drop their `stream_chat`. Subclasses (`OpenRouterProvider`, `AzureOpenAIProvider`) need no change.
- Each provider-specific docstring sentence (for example, "hold tool calls until the native done frame arrives") moves to that provider's `stream_chat_batches` docstring.
- No extra call frame per delta: the mixin body is the same generator.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Flattened stream | Provider with two batches | Deltas yielded in order. |
| Early close | Consumer breaks after one delta | Batch generator closed through `aclosing`. |
| Protocol check | `isinstance(provider, ModelProvider)` where tests use it | Still true. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_provider_chat.py src/py/tests/unit/agent/test_provider_responses.py src/py/tests/unit/agent/test_provider_bedrock.py src/py/tests/unit/agent/test_provider_transport.py src/py/tests/unit/agent/test_runtime_and_workflows.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent/providers src/py/vertebra/agent/runtime.py
uv run --no-sync mypy src/py/vertebra/agent/providers src/py/vertebra/agent/runtime.py
```

## Acceptance Criteria

- `git grep -n "async def stream_chat(" src/py/vertebra/agent` returns only the mixin.
- The listed tests pass unchanged.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification contract, and Owner Approval Register.
[^scout-agent]: `.agents/bundles/specs/release-debt-cleanup/research/scout-agent.md` — Scout audit: Agent and Embeddings.
