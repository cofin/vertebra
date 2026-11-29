---
type: Task
id: native-hot-paths:ch05:t11
chapter_id: ch05-agent-turn-streaming
title: Wire history memo for Anthropic, Bedrock, and Responses
description: Reuse per-message wire fragments in the Anthropic, Bedrock, and Responses history builders through WireHistoryMemo.
status: draft
state: completed
priority: low
verification_strategy: payload-equality-tests-plus-history-timing
worksheet_format: compact
depends_on: ["native-hot-paths:ch05:t03", "native-hot-paths:ch05:t10"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch05-agent-turn-streaming/spec.md
  - src/py/vertebra/agent/providers/_history.py
  - src/py/vertebra/agent/providers/anthropic.py
  - src/py/vertebra/agent/providers/bedrock.py
  - src/py/vertebra/agent/providers/responses.py
  - src/py/tests/unit/agent/test_provider_responses.py
  - src/py/tests/unit/agent/test_provider_bedrock.py
files:
  - src/py/vertebra/agent/providers/anthropic.py
  - src/py/vertebra/agent/providers/bedrock.py
  - src/py/vertebra/agent/providers/responses.py
tests:
  - src/py/tests/unit/agent/test_provider_responses.py
  - src/py/tests/unit/agent/test_provider_bedrock.py
estimated_loc: 110
plan_revision: 1
plan_commit: null
commit: b45d97e1
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch05-agent-turn-streaming/spec.md
    title: Chapter spec, section 2.8
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Section 6, item 8
tags: [agent, providers, wire-history, performance]
---
# Wire history memo for Anthropic, Bedrock, and Responses

## Objective & Scope Boundary

The three remaining history builders reuse per-message fragments across the steps of a turn. [^research] Each provider instance owns one `WireHistoryMemo` from t10. [^chapter-spec]

In scope: `AnthropicProvider._history`, `BedrockProvider._transcript`, and `OpenAIProvider._history` (inherited by `AzureOpenAIProvider`). Out of scope: `stream_chat` bodies, the Bedrock thread hop, and `_http.py` (ch07).

## Bounded Read Manifest

- `providers/_history.py`: `WireHistoryMemo.fragment`.
- `providers/anthropic.py`: `__init__`, `_history`, `_tool_output`.
- `providers/bedrock.py`: `__init__`, `_transcript`.
- `providers/responses.py`: `OpenAIProvider.__init__`, `_history`.
- The fake clients in `test_provider_responses.py` and `test_provider_bedrock.py`.

## Contracts & Edge Cases

Each provider sets `self._history_memo = WireHistoryMemo()` in `__init__` and uses variant `self.model`.

Anthropic:

- Extract `_content_blocks(self, message) -> tuple[str, list[dict[str, Any]]]` returning the wire role and that message's content blocks. Cache it through the memo.
- `_history` merges adjacent same-role messages as today. It always extends a list it created in this call: `history.append({"role": role, "content": list(content)})`, then `history[-1]["content"].extend(content)`. A cached block list is never extended.
- System messages and messages with empty content are skipped as today.

Bedrock:

- `_replay_blocks(message) -> list[dict[str, Any]]` returns the blocks an assistant message replays, with redacted reasoning decoded by `b64decode`. Only an assistant message whose replay matches this provider's `replay_key` and model goes through the memo.
- Tool results and text plus tool-use blocks are built on every step. They are a few small dicts that cost less to build than to look up.
- `_transcript` merges adjacent roles into a list created in this call and tracks the open role and list in locals. A cached replay list is copied with `list(...)` before it opens a message, so no cached fragment is extended.

Responses:

- Extract `_input_items(self, message) -> list[dict[str, Any]]` returning the items one message contributes. Cache it through the memo. `_history` extends its own list with each fragment.
- The missing-call-id `ValueError` is raised from the builder, so nothing is cached for that message.

| Edge case | Behavior |
| --- | --- |
| Adjacent tool results merged into one user message | Wire output equals today's; cached fragments are unchanged after the call. |
| History built twice from the same message objects | Second result equals the first, and the first is not mutated by the second. |
| Replay for another provider or model | Variant or replay check rebuilds; no stale signed content is sent. |
| Bedrock redacted reasoning | Decoded bytes are cached with the replay fragment; payload equals today's. |
| `AzureOpenAIProvider` | Inherits the memo; no extra code. |

Repository rules: no inline `#` comments, Google-style docstrings, PEP 585/604/695 types, JSON through `vertebra.utils.serializers`.

## Test Matrix

| File | Test | Asserts |
| --- | --- | --- |
| `test_provider_responses.py` | `test_anthropic_history_reuse_keeps_merged_content_stable` | Three steps with two tool results in one round. Each request's `messages` equals a fresh provider's, and the step-two payload is unchanged after step three. |
| `test_provider_responses.py` | `test_responses_history_encodes_each_tool_output_once_per_turn` | A counting wrapper on `vertebra.agent.providers.responses.encode_json` shows one encode per tool output and per call arguments across three steps; payloads equal a fresh provider's. |
| `test_provider_bedrock.py` | `test_bedrock_transcript_reuse_does_not_mutate_cached_blocks` | Two adjacent tool results merge into one user message on each of three steps, and the merged content length does not grow between steps. |
| all three | Existing tests | Pass unchanged. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_provider_responses.py src/py/tests/unit/agent/test_provider_bedrock.py src/py/tests/unit/agent/test_provider_chat.py -q
uv run --no-sync ruff check src/py/vertebra/agent/providers src/py/tests/unit/agent/test_provider_responses.py src/py/tests/unit/agent/test_provider_bedrock.py
uv run --no-sync mypy src/py/vertebra/agent/providers
```

Measurement: the t10 script, pointed at `AnthropicProvider._history`, `BedrockProvider._transcript`, and `OpenAIProvider._history` with the same 60-message transcript.

## Acceptance Criteria

- The tenth history build over an unchanged transcript is at least 3 times faster than before for Anthropic and Responses, and faster than before for Bedrock, whose builder does no JSON encoding.
- No test observes a cached fragment growing or changing between steps.
- Before and after timings are recorded here when the task completes.

[^chapter-spec]: [Chapter spec](../spec.md), section 2.8.
[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 6 item 8.

## Notes & Discoveries

Tenth history build over the unchanged t10 transcript (60 messages: 20 user, 20 assistant with one tool call, 20 tool results of 16.1 KiB encoded each), median of 200 fresh providers, best of 5 runs on a busy development host, CPython debug-extension environment:

| Builder | Before | After | Speedup |
| --- | --- | --- | --- |
| `AnthropicProvider._history` | 216.5 us | 24.9 us | 8.7x |
| `OpenAIProvider._history` | 214.9 us | 18.8 us | 11.4x |
| `BedrockProvider._transcript` | 22.8 us | 21.2 us | 1.08x |

- Bedrock routes only replaying assistant messages through the memo, through `_replay_blocks`. Sixty `WireHistoryMemo.fragment` hits cost 19.3 us (lock, key tuple, `move_to_end`), more than building the t10 transcript's small dicts, so tool results and plain messages are built on every step. The Bedrock row is an interleaved A/B in one process (median of 300, best of 7, load average 17).
- With 20 assistant messages replaying redacted reasoning, the tenth build falls from 70.1 us to 22.1 us at 1 KiB per block and from 199.1 us to 22.4 us at 4 KiB per block, because `b64decode` runs once per message.
- `BedrockProvider._transcript` tracks the open merged role and list in locals instead of indexing `transcript[-1]` per message.
- Assistant messages produced inside a turn carry a replay for the same provider, so the Responses call-argument encode only runs for history messages without one. `test_responses_history_encodes_each_tool_output_once_per_turn` seeds such a history, as the t10 chat test does.
- Each new test fails when its builder drops the `list(content)` copy or bypasses the memo.
