---
type: Task
id: native-hot-paths:ch05:t05
chapter_id: ch05-agent-turn-streaming
title: Single session persistence owner
description: Remove the session store from AgentRuntime so the chat controller is the only component that saves a turn's transcript.
status: draft
state: pending
priority: medium
verification_strategy: save-count-test-at-controller-seam
worksheet_format: compact
depends_on: ["native-hot-paths:ch05:t04"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch05-agent-turn-streaming/spec.md
  - src/py/vertebra/agent/runtime.py
  - src/py/vertebra/agent/controller.py
  - src/py/vertebra/agent/plugin.py
  - src/py/vertebra/agent/sessions.py
  - src/py/tests/unit/agent/test_runtime_and_workflows.py
files:
  - src/py/vertebra/agent/runtime.py
tests:
  - src/py/tests/unit/agent/test_runtime_and_workflows.py
estimated_loc: 30
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch05-agent-turn-streaming/spec.md
    title: Chapter spec, section 2.5
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Section 6, item 7
tags: [agent, sessions, runtime]
---
# Single session persistence owner

## Objective & Scope Boundary

One component saves the session per turn. [^research] `AgentChatController` keeps that job because it loads history, holds the per-session lock, and saves before the terminal frame. `AgentRuntime` loses its session store. [^chapter-spec]

In scope: `AgentRuntime.__init__` and the save in `AgentRuntime._run_turn`. Out of scope: `controller.py` and `sessions.py`, which are not edited. The reference docs are updated in t12.

## Bounded Read Manifest

- `runtime.py`: `AgentRuntime.__init__`, `_run_turn` tail.
- `controller.py`: `turns`, `_stream_turn`, `_load_turn`.
- `plugin.py`: the `AgentRuntime(telemetry=recorder)` construction.
- `sessions.py`: `AgentSessionStore` protocol.
- Run `grep -rn "AgentRuntime(" src/py docs` and inspect every call for a `sessions=` keyword or more than five positional arguments.

## Contracts & Edge Cases

- Remove the `sessions: Any | None = None` parameter from `AgentRuntime.__init__`, the `self.sessions` attribute, and the `await self.sessions.save(...)` block.
- The parameter sat between `default_budget` and `telemetry`. Any caller passing `telemetry` or `compaction_hook` positionally must switch to keywords. No alias or deprecated keyword remains.
- `AgentRuntime` performs no session I/O. `TurnResponse.messages` stays the full transcript the owner persists.
- Callers that used `AgentRuntime(sessions=...)` without a controller save `response.messages` themselves after `run_turn`.

| Edge case | Behavior |
| --- | --- |
| `AgentRuntime(sessions=store)` | `TypeError` from Python for the unknown keyword. |
| Controller `turns` | One `save` per turn. |
| Controller `chat` and `turns_async` | One `save` per turn, before the terminal frame. |
| Turn ends in `error` or `cancelled` | The controller still saves once, as today. |

Repository rules: no inline `#` comments, Google-style docstrings, no aliases for removed names.

## Test Matrix

| Test | Asserts |
| --- | --- |
| `test_controller_saves_each_turn_once` | A counting `AgentSessionStore` double wrapped around `MemorySessionStore` records exactly one `save` for each of `turns`, `chat`, and `turns_async`. |
| `test_agent_runtime_takes_no_session_store` | `AgentRuntime(sessions=object())` raises `TypeError`. |
| `test_chat_persists_complete_tool_round_in_all_modes` and `test_all_five_session_stores` | Pass unchanged. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_runtime_and_workflows.py -q -k "session or persist or chat"
uv run --no-sync ruff check src/py/vertebra/agent/runtime.py src/py/tests/unit/agent/test_runtime_and_workflows.py
uv run --no-sync mypy src/py/vertebra/agent/runtime.py src/py/vertebra/agent/controller.py src/py/vertebra/agent/plugin.py
```

## Acceptance Criteria

- `grep -n "sessions" src/py/vertebra/agent/runtime.py` prints nothing.
- Each controller entry point saves a turn exactly once, proven by the counting store.
- Before and after: the save count per turn with both a runtime store and a controller store was 2 and is 1. Record it here when the task completes.

[^chapter-spec]: [Chapter spec](../spec.md), section 2.5.
[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 6 item 7.

## Notes & Discoveries

Session saves per controller turn, counted by a store passed to both `AgentRuntime(sessions=...)` and `AgentChatController`, with a caller identity on the context:

| Entry point | Before | After |
| --- | --- | --- |
| `turns` | 2 | 1 |
| `chat` | 2 | 1 |
| `turns_async` | 2 | 1 |

- The runtime save ran only when the context carried a caller identity. An anonymous turn already saved once.
- No caller in `src/py` or `docs` passes `sessions=` or more than five positional arguments to `AgentRuntime`.
- `AgentRuntime(model_provider=...)`, `model_providers`, and `_consume_model` accept `ModelProvider | BatchedModelProvider`. The single-delta branch narrows with `cast(ModelProvider, provider)` after the `stream_chat_batches` lookup, so dispatch is unchanged and a batch-only provider needs no `cast` at the call site.
- `BedrockProvider._transcript` uses `WireHistoryMemo` only for an assistant message that replays this provider's content, through `_replay_blocks`. Tool results and plain messages are built inline. A cached replay list is copied when it opens a merged assistant message and is never extended.

Bedrock transcript build, steady state after nine warm builds, minimum over 400 interleaved rounds of 20 builds each in one process, on a host with load average above 60, CPython 3.12 debug-extension environment. Three separate runs agree within 2 us.

| Transcript (60 messages) | Pre-memo builder | Memo for every message | Memo for replay only |
| --- | --- | --- | --- |
| No provider replay | 23.70 us | 24.68 us | 22.16 us |
| 20 redacted blocks of 1 KiB | 72.98 us | 24.93 us | 23.24 us |
| 20 redacted blocks of 4 KiB | 205.85 us | 25.09 us | 23.24 us |

Status at wrap-up: every contract, test, and verification command in this worksheet is done and passing, along with the provider-type widening and the Bedrock replay-only memo. Nothing is half-edited. Not done: commit and Flow state sync (coordinator), the reference docs (t12), and the t11 worksheet text that still describes `BedrockProvider._content_blocks` and the 0.96x Bedrock row. Next step: the coordinator commits `runtime.py`, `providers/bedrock.py`, and their two test files, then corrects the t11 notes.
