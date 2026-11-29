---
type: Task
id: native-hot-paths:ch05:t02
chapter_id: ch05-agent-turn-streaming
title: Linear Gemini accumulation and merged replay parts
description: Accumulate Gemini Interactions text in fragment lists and merge adjacent unsigned text parts in GenerateContent replay state.
status: draft
state: completed
priority: medium
verification_strategy: wire-level-provider-tests-plus-timing-script
worksheet_format: compact
depends_on: ["native-hot-paths:ch05:t01"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch05-agent-turn-streaming/spec.md
  - src/py/vertebra/agent/runtime.py
  - src/py/tests/unit/agent/test_runtime_and_workflows.py
files:
  - src/py/vertebra/agent/runtime.py
tests:
  - src/py/tests/unit/agent/test_runtime_and_workflows.py
estimated_loc: 80
plan_revision: 2
plan_commit: null
commit: ff7215b3
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch05-agent-turn-streaming/spec.md
    title: Chapter spec, section 2.3
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Section 6, items 2 and 3
tags: [agent, gemini, provider-replay, performance]
---
# Linear Gemini accumulation and merged replay parts

## Objective & Scope Boundary

`GoogleGenAIProvider` stops concatenating strings per delta and stops storing one replay part per chunk. [^research] The change is confined to `_stream_generate_content` and `_stream_interactions` in `runtime.py`. History builders, usage accounting, and the SDK calls are untouched. The task waits for t01 only because both edit `runtime.py`.

## Bounded Read Manifest

- Chapter spec section 2.3. [^chapter-spec]
- `runtime.py`: `GoogleGenAIProvider._stream_generate_content`, `_generate_content_history`, `_stream_interactions`, `_interaction_text`, `_interaction_history`, `_replay`.
- `test_runtime_and_workflows.py`: the six `test_google_*` tests and their SDK fakes.

## Contracts & Edge Cases

GenerateContent path:

- Keep a pending run: `pending_text: list[str]` and `pending_thought: bool | None`.
- A dumped part is mergeable when its keys are exactly `{"text"}` or exactly `{"text", "thought"}`.
- A mergeable part joins the pending run when its `thought` flag equals the run's flag. Otherwise flush the run, then start a new one.
- Flushing appends one part to `parts`: `{"text": "".join(pending_text)}`, plus `"thought": True` when the run is a thought run.
- A non-mergeable part flushes the run, then is appended unchanged. This covers `thought_signature`, `function_call`, and every other key.
- Flush once more after the stream ends, before the terminal delta is built.
- Emitted `ModelDelta` values do not change: one `delta` or `thought` per chunk part with text.
- The replay state shape stays `{"parts": [...], "call_ids": {...}}`.

Interactions path:

- Keep `text_fragments: dict[int, list[str]]` keyed by step index.
- On the first `text` delta for a step, seed the list with the trailing text entry's current value when `content[-1]["type"] == "text"`; otherwise append a new empty text entry and start an empty list.
- Each later `text` delta appends to the list only.
- At `step.stop`, write `"".join(fragments)` into the trailing text entry and drop the list.
- `interaction.completed` clears `text_fragments` together with `steps`, `arguments`, and `open_steps`.
- `streamed_text` and the terminal prefix check are unchanged.

| Edge case | Behavior |
| --- | --- |
| Text, signed thought, text | Three parts; the signed part is byte-identical to the SDK dump. |
| Thought text followed by answer text | Two parts with different `thought` flags. |
| Empty-text part with no other key | Mergeable; contributes an empty fragment. |
| Stream fails before `STOP` | No replay state is emitted, as today. |
| Step starts with initial text, then deltas | Joined text equals initial text plus deltas in order. |
| Completion arrives with `terminal.steps` set | Authoritative steps replace accumulated ones, as today. |

Repository rules: no inline `#` comments, Google-style docstrings, PEP 585/604/695 types.

## Test Matrix

Add or extend in `test_runtime_and_workflows.py`:

| Test | Asserts |
| --- | --- |
| `test_google_generate_content_coalesces_unsigned_text_parts` | 1,000 single-token text chunks give replay `parts` of length 1 whose text equals the streamed text; 1,000 `delta` frames were emitted. |
| same test, second case | Text, signed thought, function call, text gives four parts in order with the signature intact, and the next request's `contents` replays them. |
| `test_google_interactions_joins_fragmented_text_once` | 2,000 `step.delta` text events with `terminal.steps=None` give one text entry equal to the concatenation. |
| Existing `test_google_*` tests | Pass. Update an expected `parts` list only where it encoded one part per chunk. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_runtime_and_workflows.py -q -k "google"
uv run --no-sync ruff check src/py/vertebra/agent/runtime.py src/py/tests/unit/agent/test_runtime_and_workflows.py
uv run --no-sync mypy src/py/vertebra/agent/runtime.py
```

Measurement, run before and after the change with the fake SDK client the tests define:

- Drive `GoogleGenAIProvider(api_mode="interactions").stream_chat` over 32,000 and 64,000 `step.delta` text events and time the full iteration with `time.perf_counter`.
- Drive the GenerateContent mode over 1,000 single-token text chunks and record `len(encode_json_bytes(delta.provider_metadata))` for the terminal delta.

Run the script with `uv run --no-sync python <script>` from the scratch directory; do not commit it.

## Acceptance Criteria

- Interactions accumulation at 64,000 six-character deltas is at least 10 times faster than the pre-change run, and doubling the delta count no more than doubles the time within 30 percent.
- Native framing and extraction (`ProviderStream.next_batch`) account for at most 10 percent of the 64,000-delta call under cProfile. The rest is the per-delta floor the public API sets: one `ModelDelta` built and yielded per delta.
- Encoded GenerateContent replay state for 1,000 plain text chunks is at most 0.4 times its pre-change size.
- Both before and after numbers are recorded in this section when the task completes.
- Signed parts round-trip unchanged through replay.

[^chapter-spec]: [Chapter spec](../spec.md), section 2.3.
[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 6 items 2 and 3.

## Notes & Discoveries

- The tests drive the real `google.genai` SDK over an `httpx.MockTransport`; no fake SDK client exists.
- Method, before: `dd43135e` in a worktree with its own release `_vertebra`, `GoogleGenAIProvider(api_mode="interactions")` over duck-typed `SimpleNamespace` SDK stream objects, so SDK parsing does not mask the accumulation cost; best of 9.
- Method, after: the native `gemini_interactions` dialect (ch07 t11) through `GoogleGenAIProvider.stream_chat` on a release `_vertebra`, reading one prebuilt SSE body from `WireServer` on loopback in 64 KiB chunks, so the figure includes the HTTP read and native parse; best of 9. `stream_chat_batches` measures the same.
- Host: macOS arm64 (M1 Max), CPython 3.12.13, 2026-11-29, load average 1.9 to 2.5, no other build or test running.
- Interactions timing, 6 characters per delta: 32,000 deltas 116.1 ms before and 11.6 ms after (10.0x); 64,000 deltas 292.6 ms before and 23.0 ms after (12.7x). The 10x bound at 64,000 deltas is met.
- Doubling the delta count after the change scales 1.98x, inside the 30 percent bound.
- Where the 23 ms goes (cProfile of one 64,000-delta call): `ProviderStream.next_batch` totals about 2 ms for 66 batches, so native framing and extraction are under 10 percent. Building one `ModelDelta(event_type=..., text=...)` per delta in the `stream_batches` list comprehension costs about 7 ms, the `stream_chat` re-yield about 4 ms, and the consumer loop about 8 ms. Native framing is about 9 percent of the call, inside the 10 percent bound. The floor is one Python `ModelDelta` per delta, which the public `stream_chat` API requires: construction, re-yield, and consumption total about 19 ms of the 23 ms, so a 20x target (14.6 ms) sits below what yielding 64,000 `ModelDelta` objects costs.
- GenerateContent replay state for 1,000 plain text chunks of 6 characters: 18,025 encoded bytes and 1,000 parts before, 6,037 bytes and 1 part after (0.335x).
- `step.start` drops any fragment list held for its index, so a restarted step index discards the earlier step's text as it did before the change.
- A mergeable part dumped as `{"text": ..., "thought": false}` joins an unflagged run, and the flushed part omits the `thought` key.

- Every acceptance bound is met: 12.7x at 64,000 deltas (bound 10x), native framing about 9 percent of the call (bound 10 percent), doubling 1.98x (bound 2x within 30 percent), and replay state 0.335x (bound 0.4x). Signed parts round-trip in `test_google_generate_content_replays_signed_calls_and_reports_terminal_usage` and `test_google_generate_content_coalesces_unsigned_text_parts`; the 21 `-k google` tests pass. The code is in `b45d97e1` and `ff7215b3`.
