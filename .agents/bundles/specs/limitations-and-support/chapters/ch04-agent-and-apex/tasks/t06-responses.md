---
type: Task
id: "t06"
chapter_id: ch04-agent-and-apex
title: "Separate Responses instructions from input"
description: "Separate Responses instructions from input and verify the public behavior offline."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: regression_tdd
depends_on: ["ch04-agent-and-apex:t05"]
read_set:
  - "src/py/vertebra/agent/providers/responses.py::OpenAIProvider"
  - "src/py/vertebra/agent/providers/responses.py:54-87"
  - "src/py/vertebra/agent/providers/responses.py:103-128"
  - "src/py/vertebra/agent/providers/responses.py:188-217"
  - "src/py/vertebra/agent/providers/responses.py:241-299"
  - "src/py/vertebra/agent/providers/_http.py::ProviderTransport"
  - "src/py/vertebra/agent/providers/_http.py::stream_batches"
  - "src/py/tests/unit/agent/providers/test_responses.py:78-117"
  - "src/py/tests/unit/agent/providers/test_responses.py:186-208"
files: ["src/py/vertebra/agent/providers/responses.py"]
tests: ["src/py/tests/unit/agent/providers/test_responses.py"]
estimated_loc: 143
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: seam
    resource: "repo:src/py/vertebra/agent/providers/responses.py::OpenAIProvider"
    title: "Separate Responses instructions from input"
tags: [agents, compatibility]
---
# Separate Responses instructions from input

## Objective & Scope Boundary

Separate Responses instructions from input through `OpenAIProvider`.[^seam] Change only the listed implementation and tests. Keep unrelated defaults intact.

## Bounded Read Manifest

- `src/py/vertebra/agent/providers/responses.py::OpenAIProvider`
- `src/py/vertebra/agent/providers/responses.py:54-87`
- `src/py/vertebra/agent/providers/responses.py:103-128`
- `src/py/vertebra/agent/providers/responses.py:188-217`
- `src/py/vertebra/agent/providers/responses.py:241-299`
- `src/py/vertebra/agent/providers/_http.py::ProviderTransport`
- `src/py/vertebra/agent/providers/_http.py::stream_batches`
- `src/py/tests/unit/agent/providers/test_responses.py:78-117`
- `src/py/tests/unit/agent/providers/test_responses.py:186-208`

## Contracts & Edge Cases

Add keyword-only `max_frame_bytes: int = 16_777_216`, `max_buffered_bytes: int = 1_048_576`, `timeout_s: float | None = None` and `max_hops: int = 16` to each constructor. Pass all four into ProviderTransport and pass its max_hops to stream_batches. Reject missing, empty or whitespace-only tool_call_id on tool messages with ValueError before request I/O. Include AzureOpenAIProvider. Join nonempty system_instruction then inline system text in transcript order with two newlines. Remove system messages from input. Reject nontext system content. Accept `previous_response_id: str | None = None` as a keyword on stream_chat_batches and read the same key from context.metadata for stream_chat. Explicit non-null wins. Reject blank IDs. Send only the supplied non-system delta on continuation. Never persist a returned ID on the provider. Keep store false.

## Test Matrix

Only the requested turn carries previous_response_id. Check both dialects with multiple system messages, empty instructions, tool outputs, continuation and an unrelated subsequent request. Capture custom limits and assert zero requests for invalid IDs.

## Verification

Run the focused suite and lint the changed paths.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/agent/providers/test_responses.py
uv run --no-sync ruff check src/py/vertebra/agent/providers/responses.py src/py/tests/unit/agent/providers/test_responses.py
```

## Acceptance Criteria

- [ ] Only the requested turn carries previous_response_id.
- [ ] The remaining matrix cases pass without skips or external services. Both commands exit successfully.
