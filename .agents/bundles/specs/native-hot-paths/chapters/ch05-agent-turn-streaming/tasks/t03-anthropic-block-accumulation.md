---
type: Task
id: native-hot-paths:ch05:t03
chapter_id: ch05-agent-turn-streaming
title: Linear Anthropic block accumulation
description: Accumulate Anthropic text, thinking, and signature deltas in fragment lists and join once per content block.
status: draft
state: completed
priority: medium
verification_strategy: wire-level-provider-tests-plus-timing-script
worksheet_format: compact
depends_on: []
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch05-agent-turn-streaming/spec.md
  - src/py/vertebra/agent/providers/anthropic.py
  - src/py/tests/unit/agent/test_provider_responses.py
files:
  - src/py/vertebra/agent/providers/anthropic.py
tests:
  - src/py/tests/unit/agent/test_provider_responses.py
estimated_loc: 45
plan_revision: 1
plan_commit: null
commit: b45d97e1
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch05-agent-turn-streaming/spec.md
    title: Chapter spec, section 2.3
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Section 6, item 2
tags: [agent, anthropic, provider-replay, performance]
---
# Linear Anthropic block accumulation

## Objective & Scope Boundary

`AnthropicProvider.stream_chat` stops rebuilding `block[field]` by concatenation on every delta. [^research] Only the accumulation inside the `content_block_start`, `content_block_delta`, and `content_block_stop` branches changes. The transport call, `iter_sse`, and error mapping belong to ch07 and stay as they are.

## Bounded Read Manifest

- Chapter spec section 2.3. [^chapter-spec]
- `providers/anthropic.py`: `AnthropicProvider.stream_chat`, `_history`, `_tool_call`, and the constant `_BLOCK_DELTAS`.
- `test_provider_responses.py`: the Anthropic tests and their fake client.

## Contracts & Edge Cases

- Add `fragments: dict[int, dict[str, list[str]]]` next to `blocks`, keyed by block index then field (`text`, `thinking`, `signature`).
- On a field delta, get or create the list for that index and field. When creating it, seed it with `block[field]` if the block already has a non-empty value from `content_block_start`.
- Append the delta value to the list. Do not write `block[field]` on the delta.
- Emitted `ModelDelta` values do not change: `delta` for non-empty text, `thought` for non-empty thinking.
- At `content_block_stop`, pop the index from `fragments` and set `block[field] = "".join(parts)` for each field, before the existing `input` assignment.
- `message_stop` reads `blocks` exactly as today, so `provider_metadata["content"]` is unchanged in shape and content.

| Edge case | Behavior |
| --- | --- |
| Block starts with text, then deltas | Joined value is the start text followed by the deltas. |
| Empty-string delta | Appended; no frame emitted; a field delta with only empty values still yields the field set to `""`, as today. |
| Signature split across several deltas | Joined in order. |
| `redacted_thinking` block with no deltas | Unchanged. |
| Stream ends with a block still open | Fails as today; fragments are discarded. |
| Delta for a closed or unknown block | Raises as today. |

Repository rules: no inline `#` comments, Google-style docstrings, PEP 585/604/695 types, JSON through `vertebra.utils.serializers`.

## Test Matrix

Add to `test_provider_responses.py`, using the existing fake client:

| Test | Asserts |
| --- | --- |
| `test_anthropic_joins_fragmented_blocks_once` | A stream with a text block started with `"He"` then 500 one-character deltas, a thinking block with thinking and split signature deltas, and a tool-use block yields replay `content` equal to the fully joined blocks. |
| same test | The second request's `messages` replays that content byte-for-byte. |
| Existing Anthropic tests | Pass unchanged. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_provider_responses.py -q
uv run --no-sync ruff check src/py/vertebra/agent/providers/anthropic.py src/py/tests/unit/agent/test_provider_responses.py
uv run --no-sync mypy src/py/vertebra/agent/providers/anthropic.py
```

Measurement: with the test module's fake client, drive `AnthropicProvider.stream_chat` over one text block of 64,000 `text_delta` events and time the full iteration with `time.perf_counter`. Run it at 32,000 and 64,000 deltas, before and after.

## Acceptance Criteria

- Total time attributable to accumulation at 64,000 deltas drops by at least 20 times against the pre-change run. The brief measured 266 ms against 1.5 ms for the concatenation alone.
- The 64,000-delta run costs no more than 2.5 times the 32,000-delta run.
- Both before and after numbers are recorded in this section when the task completes.
- Replay content is identical to the pre-change output for the existing fixtures.

## Notes & Discoveries

Timings are best of 5 on CPython 3.12 (darwin), one text block of six-character `text_delta` events, driven through `AnthropicProvider.stream_chat` with the test module's `_sse` fake and `httpx.MockTransport`.

| Measurement | 32,000 deltas | 64,000 deltas | 64k / 32k |
| --- | --- | --- | --- |
| Full iteration, before | 571.0 ms | 1214.4 ms | 2.13 |
| Full iteration, after | 507.4 ms | 1008.7 ms | 1.99 |
| Accumulation loop alone, `block[field] = block.get(field, "") + value` | 111.6–120.9 ms | 247.9–262.3 ms | 2.2 |
| Accumulation loop alone, fragment list plus one join | 1.85–1.88 ms | 3.70–3.73 ms | 2.0 |

- The accumulation figures come from a standalone loop that replicates each statement form outside the provider; the provider itself is not instrumented. The 64,000-delta ratio is 67 to 71 times. The full-iteration saving at 64,000 deltas is 206 ms, consistent with that figure.
- The fake client's 13-byte wire chunks make SSE parsing and JSON decode the dominant cost of the full iteration, which is why the end-to-end gain is 17%.
- The walrus target in the `content_block_stop` branch is `partial_json`, because `fragments` now names the per-block field lists.

[^chapter-spec]: [Chapter spec](../spec.md), section 2.3.
[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 6 item 2.
