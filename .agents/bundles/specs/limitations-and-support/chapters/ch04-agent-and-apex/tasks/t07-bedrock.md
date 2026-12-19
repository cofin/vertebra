---
type: Task
id: "t07"
chapter_id: ch04-agent-and-apex
title: "Encode Bedrock errors and cache points"
description: "Encode Bedrock errors and cache points and verify the public behavior offline."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: ["t02"]
read_set:
  - "src/py/vertebra/agent/providers/bedrock.py::BedrockProvider"
  - "src/py/vertebra/agent/providers/bedrock.py:95-136"
  - "src/py/vertebra/agent/providers/bedrock.py:173-218"
  - "src/py/vertebra/agent/providers/bedrock.py:309-340"
  - "src/py/vertebra/agent/providers/bedrock.py:404-416"
  - "src/py/vertebra/agent/providers/_http.py::ProviderTransport"
  - "src/py/vertebra/agent/providers/_http.py::stream_batches"
  - "src/py/tests/unit/agent/providers/test_bedrock.py:59-115"
files: ["src/py/vertebra/agent/providers/bedrock.py"]
tests: ["src/py/tests/unit/agent/providers/test_bedrock.py"]
estimated_loc: 157
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 20626e04
sources:
  - id: seam
    resource: "repo:src/py/vertebra/agent/providers/bedrock.py::BedrockProvider"
    title: "Encode Bedrock errors and cache points"
tags: [agents, compatibility]
---
# Encode Bedrock errors and cache points

## Objective & Scope Boundary

Encode Bedrock errors and cache points through `BedrockProvider`.[^seam] Change only the listed implementation and tests. Keep unrelated defaults intact.

## Bounded Read Manifest

- `src/py/vertebra/agent/providers/bedrock.py::BedrockProvider`
- `src/py/vertebra/agent/providers/bedrock.py:95-136`
- `src/py/vertebra/agent/providers/bedrock.py:173-218`
- `src/py/vertebra/agent/providers/bedrock.py:309-340`
- `src/py/vertebra/agent/providers/bedrock.py:404-416`
- `src/py/vertebra/agent/providers/_http.py::ProviderTransport`
- `src/py/vertebra/agent/providers/_http.py::stream_batches`
- `src/py/tests/unit/agent/providers/test_bedrock.py:59-115`

## Contracts & Edge Cases

Add keyword-only `max_frame_bytes: int = 16_777_216`, `max_buffered_bytes: int = 1_048_576`, `timeout_s: float | None = None` and `max_hops: int = 16` to each constructor. Pass all four into ProviderTransport and pass its max_hops to stream_batches. Reject missing, empty or whitespace-only tool_call_id on tool messages with ValueError before request I/O. Emit toolResult.status error and a fixed text block `Tool failed` for failed results. Encode strings as text and structured successes as json. Retain toolUseId. Preserve ephemeral TextPart cache points after text and outside toolResult. Add keyword-only `cache_system: bool = False`. Append a default cachePoint only after a nonempty system block without a trailing cache point. Keep request signing unchanged.

Forward `result.error or "Tool failed"` (matching Anthropic/Chat/Responses/Google while redaction stays in `AgentRuntime`).

## Test Matrix

A private failure marker never enters the request. Check text, object, two adjacent results, signed replay and cache placement. Empty system content produces no cache point. Capture custom limits and assert zero requests for invalid IDs.

## Verification

Run the focused suite and lint the changed paths.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/agent/providers/test_bedrock.py
uv run --no-sync ruff check src/py/vertebra/agent/providers/bedrock.py src/py/tests/unit/agent/providers/test_bedrock.py
```

## Acceptance Criteria

- [x] A private failure marker never enters the request.
- [x] The remaining matrix cases pass without skips or external services. Both commands exit successfully.
