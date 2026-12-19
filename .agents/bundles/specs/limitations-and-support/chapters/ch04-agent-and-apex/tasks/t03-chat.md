---
type: Task
id: "t03"
chapter_id: ch04-agent-and-apex
title: "Keep local chat endpoints keyless"
description: "Keep local chat endpoints keyless and verify the public behavior offline."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: regression_tdd
depends_on: ["ch04-agent-and-apex:t02"]
read_set:
  - "src/py/vertebra/agent/providers/chat.py::OpenAICompatibleProvider"
  - "src/py/vertebra/agent/providers/chat.py:47-87"
  - "src/py/vertebra/agent/providers/chat.py:127-178"
  - "src/py/vertebra/agent/providers/chat.py:235-259"
  - "src/py/vertebra/agent/providers/_http.py::ProviderTransport"
  - "src/py/vertebra/agent/providers/_http.py::stream_batches"
  - "src/py/tests/unit/agent/providers/test_chat.py:93-124"
  - "src/py/tests/unit/agent/providers/test_chat.py:862-893"
files: ["src/py/vertebra/agent/providers/chat.py"]
tests: ["src/py/tests/unit/agent/providers/test_chat.py"]
estimated_loc: 111
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: seam
    resource: "repo:src/py/vertebra/agent/providers/chat.py::OpenAICompatibleProvider"
    title: "Keep local chat endpoints keyless"
tags: [agents, compatibility]
---
# Keep local chat endpoints keyless

## Objective & Scope Boundary

Keep local chat endpoints keyless through `OpenAICompatibleProvider`.[^seam] Change only the listed implementation and tests. Keep unrelated defaults intact.

## Bounded Read Manifest

- `src/py/vertebra/agent/providers/chat.py::OpenAICompatibleProvider`
- `src/py/vertebra/agent/providers/chat.py:47-87`
- `src/py/vertebra/agent/providers/chat.py:127-178`
- `src/py/vertebra/agent/providers/chat.py:235-259`
- `src/py/vertebra/agent/providers/_http.py::ProviderTransport`
- `src/py/vertebra/agent/providers/_http.py::stream_batches`
- `src/py/tests/unit/agent/providers/test_chat.py:93-124`
- `src/py/tests/unit/agent/providers/test_chat.py:862-893`

## Contracts & Edge Cases

Add keyword-only `max_frame_bytes: int = 16_777_216`, `max_buffered_bytes: int = 1_048_576`, `timeout_s: float | None = None` and `max_hops: int = 16` to each constructor. Pass all four into ProviderTransport and pass its max_hops to stream_batches. Reject missing, empty or whitespace-only tool_call_id on tool messages with ValueError before request I/O. Include OpenRouterProvider. Resolve environment keys only for default endpoints. Require a nonblank key before sending to built-in hosted origins. Permit vllm and explicitly configured self-hosted endpoints without a key. Compare normalized origins including default ports. Omit Authorization for absent or blank keys. Keep Mistral aliases stable.

## Test Matrix

A local server receives no bearer even with a hosted key in the environment. Clear environment keys and verify missing hosted keys fail locally with ValueError. Check explicit keys and OpenRouter forwarding. Capture custom limits and assert zero requests for invalid IDs.

## Verification

Run the focused suite and lint the changed paths.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/agent/providers/test_chat.py
uv run --no-sync ruff check src/py/vertebra/agent/providers/chat.py src/py/tests/unit/agent/providers/test_chat.py
```

## Acceptance Criteria

- [ ] A local server receives no bearer even with a hosted key in the environment.
- [ ] The remaining matrix cases pass without skips or external services. Both commands exit successfully.
