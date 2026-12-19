---
type: Task
id: "t04"
chapter_id: ch04-agent-and-apex
title: "Correlate named Ollama results"
description: "Correlate named Ollama results and verify the public behavior offline."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: regression_tdd
depends_on: ["ch04-agent-and-apex:t03"]
read_set:
  - "src/py/vertebra/agent/providers/ollama.py::OllamaProvider"
  - "src/py/vertebra/agent/providers/ollama.py:31-60"
  - "src/py/vertebra/agent/providers/ollama.py:103-139"
  - "src/py/vertebra/agent/providers/_http.py::ProviderTransport"
  - "src/py/vertebra/agent/providers/_http.py::stream_batches"
  - "src/py/tests/unit/agent/providers/test_chat.py:448-468"
  - "src/py/tests/unit/agent/providers/test_chat.py:806-831"
files: ["src/py/vertebra/agent/providers/ollama.py"]
tests: ["src/py/tests/unit/agent/providers/test_chat.py"]
estimated_loc: 78
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: seam
    resource: "repo:src/py/vertebra/agent/providers/ollama.py::OllamaProvider"
    title: "Correlate named Ollama results"
tags: [agents, compatibility]
---
# Correlate named Ollama results

## Objective & Scope Boundary

Correlate named Ollama results through `OllamaProvider`.[^seam] Change only the listed implementation and tests. Keep unrelated defaults intact.

## Bounded Read Manifest

- `src/py/vertebra/agent/providers/ollama.py::OllamaProvider`
- `src/py/vertebra/agent/providers/ollama.py:31-60`
- `src/py/vertebra/agent/providers/ollama.py:103-139`
- `src/py/vertebra/agent/providers/_http.py::ProviderTransport`
- `src/py/vertebra/agent/providers/_http.py::stream_batches`
- `src/py/tests/unit/agent/providers/test_chat.py:448-468`
- `src/py/tests/unit/agent/providers/test_chat.py:806-831`

## Contracts & Edge Cases

Add keyword-only `max_frame_bytes: int = 16_777_216`, `max_buffered_bytes: int = 1_048_576`, `timeout_s: float | None = None` and `max_hops: int = 16` to each constructor. Pass all four into ProviderTransport and pass its max_hops to stream_batches. Reject missing, empty or whitespace-only tool_call_id on tool messages with ValueError before request I/O. Keep API keys optional. Resolve tool names from result, message or prior call by ID. Retain the error for unresolved names. Keep transport options outside the model body.

## Test Matrix

A named result without an ID fails. A matching call resolves the name and streams without authorization. An unknown ID without a name fails. Capture custom limits and assert zero requests for invalid IDs.

## Verification

Run the focused suite and lint the changed paths.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/agent/providers/test_chat.py
uv run --no-sync ruff check src/py/vertebra/agent/providers/ollama.py src/py/tests/unit/agent/providers/test_chat.py
```

## Acceptance Criteria

- [ ] A named result without an ID fails.
- [ ] The remaining matrix cases pass without skips or external services. Both commands exit successfully.
