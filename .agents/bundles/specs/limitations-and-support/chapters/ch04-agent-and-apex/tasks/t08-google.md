---
type: Task
id: "t08"
chapter_id: ch04-agent-and-apex
title: "Bound Google continuations and isolate history"
description: "Bound Google continuations and isolate history and verify the public behavior offline."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: ["t02"]
read_set:
  - "src/py/vertebra/agent/providers/google.py::GoogleGenAIProvider"
  - "src/py/vertebra/agent/providers/google.py:43-111"
  - "src/py/vertebra/agent/providers/google.py:177-211"
  - "src/py/vertebra/agent/providers/google.py:299-322"
  - "src/py/vertebra/agent/providers/google.py:500-547"
  - "src/py/vertebra/agent/providers/google.py:581-654"
  - "src/py/vertebra/agent/providers/_http.py::ProviderTransport"
  - "src/py/vertebra/agent/providers/_http.py::stream_batches"
  - "src/py/tests/unit/agent/providers/test_google.py:70-102"
  - "src/py/tests/unit/agent/providers/test_google.py:305-357"
files: ["src/py/vertebra/agent/providers/google.py"]
tests: ["src/py/tests/unit/agent/providers/test_google.py"]
estimated_loc: 222
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 20626e04
sources:
  - id: seam
    resource: "repo:src/py/vertebra/agent/providers/google.py::GoogleGenAIProvider"
    title: "Bound Google continuations and isolate history"
tags: [agents, compatibility]
---
# Bound Google continuations and isolate history

## Objective & Scope Boundary

Bound Google continuations and isolate history through `GoogleGenAIProvider`.[^seam] Change only the listed implementation and tests. Keep unrelated defaults intact.

## Bounded Read Manifest

- `src/py/vertebra/agent/providers/google.py::GoogleGenAIProvider`
- `src/py/vertebra/agent/providers/google.py:43-111`
- `src/py/vertebra/agent/providers/google.py:177-211`
- `src/py/vertebra/agent/providers/google.py:299-322`
- `src/py/vertebra/agent/providers/google.py:500-547`
- `src/py/vertebra/agent/providers/google.py:581-654`
- `src/py/vertebra/agent/providers/_http.py::ProviderTransport`
- `src/py/vertebra/agent/providers/_http.py::stream_batches`
- `src/py/tests/unit/agent/providers/test_google.py:70-102`
- `src/py/tests/unit/agent/providers/test_google.py:305-357`

## Contracts & Edge Cases

Add keyword-only `max_frame_bytes: int = 16_777_216`, `max_buffered_bytes: int = 1_048_576`, `timeout_s: float | None = None` and `max_hops: int = 16` to each constructor. Pass all four into ProviderTransport and pass its max_hops to stream_batches. Reject missing, empty or whitespace-only tool_call_id on tool messages with ValueError before request I/O. Rename the local deferred timeout to avoid shadowing timeout_s. Retain its polling deadline. Count the deferred POST and subsequent polls against max_hops excluding the existing single authentication refresh. Before the next excess request raise ValueError. Add keyword-only `safety_settings: Sequence[Mapping[str, str]] | None = None`. Copy category and threshold pairs, require nonblank strings and unique categories, and emit safetySettings only in generate_content. Reject non-null settings in interactions. Memoize per-message fragments with WireHistoryMemo.fragment keyed by API mode, model and replay scope. Merge into fresh containers. Resolve tool IDs before authentication.

Include resolved `native_id` from replay `call_ids` in `WireHistoryMemo` variant key for tool messages (`google.py:591-597`).

## Test Matrix

Both stream modes stop at the limit and combine two valid hops. A pending deferred response cannot poll indefinitely. Repeat history with different tails and check unchanged replay, isolated settings and no leaked history. Capture custom limits and assert zero requests for invalid IDs.

## Verification

Run the focused suite and lint the changed paths.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/agent/providers/test_google.py
uv run --no-sync ruff check src/py/vertebra/agent/providers/google.py src/py/tests/unit/agent/providers/test_google.py
```

## Acceptance Criteria

- [ ] Both stream modes stop at the limit and combine two valid hops.
- [ ] The remaining matrix cases pass without skips or external services. Both commands exit successfully.
