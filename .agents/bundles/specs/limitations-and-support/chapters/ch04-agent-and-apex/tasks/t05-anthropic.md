---
type: Task
id: "t05"
chapter_id: ch04-agent-and-apex
title: "Protect Anthropic request headers"
description: "Protect Anthropic request headers and verify the public behavior offline."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: regression_tdd
depends_on: ["ch04-agent-and-apex:t02"]
read_set:
  - "src/py/vertebra/agent/providers/anthropic.py::AnthropicProvider"
  - "src/py/vertebra/agent/providers/anthropic.py:62-99"
  - "src/py/vertebra/agent/providers/anthropic.py:183-199"
  - "src/py/vertebra/agent/providers/anthropic.py:255-264"
  - "src/py/vertebra/agent/providers/_http.py::ProviderTransport"
  - "src/py/vertebra/agent/providers/_http.py::stream_batches"
  - "src/py/tests/unit/agent/providers/test_responses.py:308-333"
  - "src/py/tests/unit/agent/providers/test_responses.py:398-415"
files: ["src/py/vertebra/agent/providers/anthropic.py"]
tests: ["src/py/tests/unit/agent/providers/test_responses.py"]
estimated_loc: 125
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: seam
    resource: "repo:src/py/vertebra/agent/providers/anthropic.py::AnthropicProvider"
    title: "Protect Anthropic request headers"
tags: [agents, compatibility]
---
# Protect Anthropic request headers

## Objective & Scope Boundary

Protect Anthropic request headers through `AnthropicProvider`.[^seam] Change only the listed implementation and tests. Keep unrelated defaults intact.

## Bounded Read Manifest

- `src/py/vertebra/agent/providers/anthropic.py::AnthropicProvider`
- `src/py/vertebra/agent/providers/anthropic.py:62-99`
- `src/py/vertebra/agent/providers/anthropic.py:183-199`
- `src/py/vertebra/agent/providers/anthropic.py:255-264`
- `src/py/vertebra/agent/providers/_http.py::ProviderTransport`
- `src/py/vertebra/agent/providers/_http.py::stream_batches`
- `src/py/tests/unit/agent/providers/test_responses.py:308-333`
- `src/py/tests/unit/agent/providers/test_responses.py:398-415`

## Contracts & Edge Cases

Add keyword-only `max_frame_bytes: int = 16_777_216`, `max_buffered_bytes: int = 1_048_576`, `timeout_s: float | None = None` and `max_hops: int = 16` to each constructor. Pass all four into ProviderTransport and pass its max_hops to stream_batches. Reject missing, empty or whitespace-only tool_call_id on tool messages with ValueError before request I/O. Accept keyword-only `anthropic_beta: Sequence[str] = ()` and `extra_headers: Mapping[str, str] | None = None`. Copy inputs. Emit distinct beta tokens in order as one comma-separated anthropic-beta header. Reject a bare string, blank tokens, embedded commas, invalid field names, line breaks and duplicate names ignoring case. Reserve host, content-length, transfer-encoding, content-type, authorization, x-api-key, anthropic-version and anthropic-beta. Raise ValueError without values. Keep keyless custom endpoints.

## Test Matrix

Wire headers retain configured values after caller mutation. Defaults omit beta. Mixed-case collisions and invalid tokens fail before I/O without echoing values. Capture custom limits and assert zero requests for invalid IDs.

## Verification

Run the focused suite and lint the changed paths.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/agent/providers/test_responses.py
uv run --no-sync ruff check src/py/vertebra/agent/providers/anthropic.py src/py/tests/unit/agent/providers/test_responses.py
```

## Acceptance Criteria

- [ ] Wire headers retain configured values after caller mutation.
- [ ] The remaining matrix cases pass without skips or external services. Both commands exit successfully.
