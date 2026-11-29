---
type: Task
id: native-hot-paths:ch05:t04
chapter_id: ch05-agent-turn-streaming
title: Turn relay and batched providers
description: Replace the two pump tasks and memory streams in AgentRuntime with one deque relay, run the turn as a coroutine, and accept providers that deliver every ready delta per wake.
status: draft
state: pending
priority: high
verification_strategy: public-seam-stream-tests-plus-per-token-timing
worksheet_format: full
depends_on: ["native-hot-paths:ch05:t02"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch05-agent-turn-streaming/spec.md
  - .agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
  - src/py/vertebra/agent/runtime.py
  - src/py/vertebra/agent/controller.py
  - src/py/vertebra/agent/planning.py
  - src/py/vertebra/agent/telemetry.py
  - src/py/tests/unit/agent/test_runtime_and_workflows.py
files:
  - src/py/vertebra/agent/runtime.py
tests:
  - src/py/tests/unit/agent/test_runtime_and_workflows.py
estimated_loc: 240
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch05-agent-turn-streaming/spec.md
    title: Chapter spec, section 2.2
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Section 6, item 1, and section 8 boundary
tags: [agent, streaming, runtime, performance]
---
# Turn relay and batched providers

## Objective & Scope Boundary

A streamed delta crosses one task boundary instead of two, and `run_turn` crosses none. [^research] `AgentRuntime._owned_stream` and `AgentRuntime._model_deltas` are removed. A provider that defines `stream_chat_batches` hands the runtime every ready delta per wake.

In scope: `ModelProvider` neighbors and `AgentRuntime` in `runtime.py`. Out of scope: `controller.py` (read only, its use of `stream_turn(on_complete=...)` must keep working), the built-in providers (they gain `stream_chat_batches` in ch07), `GoogleGenAIProvider`, and `ConfirmationGate`. Exporting `BatchedModelProvider` from `vertebra.agent` is t12.

## Bounded Read Manifest

- Chapter spec section 2.2, including the ch07 contract table. [^chapter-spec]
- `runtime.py`: `ModelDelta`, `ModelProvider`, `AgentStreamFrame`, `_TurnCancelled`, and all of `AgentRuntime`.
- `controller.py`: `AgentChatController.turns`, `_stream_turn`, `turns_async`.
- `planning.py`: `WorkflowPlanner._generate` (calls `run_turn`).
- `telemetry.py`: `span_turn`, `span_model`, and how `observation` is read on exit.
- `test_runtime_and_workflows.py`: tests named `test_stream_turn_retries_only_before_visible_output`, `test_agent_stream_keeps_inference_span_out_of_consumer_context`, `test_runtime_preserves_provider_stream_scopes_and_incremental_usage`, `test_caller_cancellation_closes_idle_provider`, `test_chat_persists_complete_tool_round_in_all_modes`, `test_chat_persists_successful_tool_after_model_failure`.

## Symbol & Signature Contracts

Public, added to `__all__` in `runtime.py`:

```python
@runtime_checkable
class BatchedModelProvider(Protocol):
    """Protocol for providers that deliver every ready delta per wake."""

    def stream_chat_batches(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        system_instruction: str,
        *,
        context: AgentContext | None = None,
    ) -> AsyncIterator[Sequence[ModelDelta]]: ...
```

Unchanged public signatures: `AgentRuntime.run_turn`, `AgentRuntime.stream_turn`, `ModelProvider.stream_chat`.

Module-private, exactly as listed in chapter spec section 2.2: class `_TurnRelay` (`push`, `congested`, `wait_drained`, `close`, `take`), `AgentRuntime._run_turn` as a coroutine returning `TurnResponse`, and `AgentRuntime._consume_model`.

`_TurnRelay`:

- `__slots__ = ("_closed", "_items", "_limit", "_reader", "_writer")`; `_items` is a `collections.deque`.
- `push(frame)` appends. If `_reader` is a pending future, it resolves it and clears the slot.
- `take()` returns `tuple(_items)` after clearing when non-empty. When empty and closed it returns `()`. Otherwise it parks on a new future and repeats. After taking, it resolves a pending `_writer`.
- `congested` is `len(_items) >= _limit`. `wait_drained()` parks on `_writer` while congested and not closed.
- `close()` sets `_closed` and resolves both futures.
- Futures come from `asyncio.get_running_loop().create_future()`. The relay is built inside `stream_turn`, so it never crosses loops.

`_run_turn(request, context, relay)`:

- Same body as today with each `yield frame` replaced by `relay.push(frame)` when `relay` is not `None`.
- It returns the `TurnResponse` instead of yielding it.
- After a tool round emits its `tool_call` or `tool_result` frames, it awaits `relay.wait_drained()` when `relay.congested`.
- The model step calls `_consume_model` with an `on_delta` closure that records replay state, appends to `step_text`, and pushes the `delta` or `thought` frame.

`_consume_model(...)`:

- One retry loop with the rules of the removed `_model_deltas`: `observation["attempt"]`, time to first chunk, `raw_started` skip, usage, response model, finish reason, cost, `progress`, duplicate or invalid tool-call rejection, and the retry decision.
- Each attempt runs one inner coroutine through `self._await_operation(attempt, deadline, context)`. The inner coroutine opens the stream, iterates it, and closes it in `finally` with `aclose` when present.
- Batched path: `async for batch in provider.stream_chat_batches(...)`, then a plain `for delta in batch`, then one congestion check per batch.
- Single path: `async for delta in provider.stream_chat(...)`, with one congestion check per delta.
- `on_delta` receives non-tool deltas, and a synthetic `ModelDelta(event_type="usage", provider_metadata=...)` for a tool call that carried replay metadata, as today.
- It returns the validated tool-call deltas with `provider_metadata` cleared, only after a successful attempt.

`run_turn`: `return await self._run_turn(request, context, None)`.

`stream_turn`:

```python
relay = _TurnRelay()

async def produce() -> TurnResponse:
    try:
        return await self._run_turn(request, context, relay)
    finally:
        relay.close()

producer = asyncio.create_task(produce())
```

The consumer loops `while frames := await relay.take()`, yields each frame, then awaits `producer`, awaits `on_complete(response)` when given, and yields `self._terminal_frame(response)`. Its `finally` cancels a running producer and awaits it under `anyio.CancelScope(shield=True)` with `suppress(asyncio.CancelledError)`.

Repository rules: no inline `#` comments, Google-style docstrings, PEP 585/604/695 types, `msgspec.Struct(frozen=True, gc=False)` for value objects, no `Native*` or `Vertebra*` names.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| Provider wraps yields in `anyio.fail_after` | Works; the generator is iterated and closed in one task. |
| Provider raises before any visible output | Retried per `RetryPolicy`; `observation["attempt"]` counts attempts. |
| Provider raises after visible output | No retry; status `error`; frames already pushed are delivered before the terminal frame. |
| Context cancellation while the provider is idle | `_await_operation` cancels the attempt; the provider `finally` runs; status `cancelled`. |
| Deadline passes mid-stream | Status `budget_exceeded`. |
| Consumer closes `stream_turn` from another task | Producer cancelled and awaited; the caller's current tracing span is unchanged. |
| Consumer stops reading | Producer parks in `wait_drained` at 64 queued frames. |
| `_run_turn` raises | The consumer drains queued frames, then the exception surfaces from `await producer`. |
| `on_complete` raises | The exception propagates; no terminal frame is yielded. |
| Batched provider yields an empty batch | Treated as no progress; iteration continues. |
| Provider defines both methods | `stream_chat_batches` is used. |
| `run_turn` | No relay, no task, no `AgentStreamFrame` built for deltas. |

## Public-Seam Test Blueprint

Add to `test_runtime_and_workflows.py`:

1. `test_stream_turn_delivers_batched_provider_deltas_in_order` — a provider with `stream_chat_batches` yields `[raw_started, "a", "b"]`, `["c"]`, then `[usage, tool_call]`. Assert frame order, final text, tool execution, and that `stream_chat` was never called.
2. `test_batched_provider_retries_only_before_visible_output` — parametrize failure before and after the first text delta. Assert attempts and terminal frame match the single-delta rule.
3. `test_stream_turn_applies_backpressure_and_resumes` — provider emits 1,000 deltas with no await. Read one frame, yield to the loop, and assert the provider has produced no more than 64 plus one batch. Then drain and assert all 1,000 arrive in order.
4. `test_stream_turn_surfaces_turn_failure_after_queued_frames` — a `compaction_hook` that raises on the second step. Assert frames from the first step arrive before the exception.
5. `test_run_turn_runs_in_the_callers_task` — a provider records `asyncio.current_task()`. Assert it equals the task that awaited `run_turn`.
6. Every test listed in the read manifest passes unchanged.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_runtime_and_workflows.py -q
uv run --no-sync pytest src/py/tests/unit/agent/test_workflow_planning.py src/py/tests/unit/agent/test_provider_chat.py src/py/tests/unit/agent/test_provider_responses.py -q
uv run --no-sync ruff check src/py/vertebra/agent/runtime.py src/py/tests/unit/agent/test_runtime_and_workflows.py
uv run --no-sync mypy src/py/vertebra/agent/runtime.py
```

Measurement script, run before and after from the scratch directory with `uv run --no-sync python <script>`:

- A provider whose `stream_chat` yields 20,000 one-word `ModelDelta` text deltas with no awaits.
- Time `[frame async for frame in runtime.stream_turn(TurnRequest(prompt="x"))]` and divide by 20,000.
- Repeat with a provider exposing `stream_chat_batches` in batches of 32 (after only).
- Repeat with `run_turn`.

## Acceptance Criteria

- `grep -n "_owned_stream\|_model_deltas\|create_memory_object_stream" src/py/vertebra/agent/runtime.py` prints nothing.
- Per-token cost through `stream_turn` with the single-delta provider drops by at least 4 times against the pre-change run. The brief measured about 33 µs of plumbing per token on a debug build.
- Per-token cost with the batched provider is lower than with the single-delta provider.
- Per-token cost through `run_turn` drops by at least 4 times.
- The before and after numbers are recorded under Notes & Discoveries.
- The five new tests pass and every existing test in the four listed files passes unchanged.

## Notes & Discoveries

Per-token cost, 20,000 one-word deltas, debug build, CPython 3.12. Each figure is the minimum of 25 rounds with the before and after runtimes interleaved in one process, because the host was under heavy load.

| Path | Before | After | Ratio |
| --- | --- | --- | --- |
| `stream_turn`, single-delta provider | 46.27 µs | 1.01 µs | 45.6x |
| `stream_turn`, batches of 32 | n/a | 0.89 µs | |
| `run_turn`, single-delta provider | 17.73 µs | 0.29 µs | 60.7x |
| `run_turn`, batches of 32 | n/a | 0.17 µs | |

- `_run_turn` defines `on_delta` once per turn, ahead of the step loop. `step_text`, `replay`, `provider_key`, and `model` are turn locals that each step rebinds, so no closure is built per step.
- `_consume_model` defines the per-delta rules once in a local `accept` function shared by the single and batched loops. The retry loop is `while True` with an attempt counter; the last attempt always re-raises, as in the removed generator.
- A relay congestion wait inside a model step runs inside `_await_operation`, so the turn deadline and context cancellation both interrupt it. The waits after `tool_call` and `tool_result` frames run outside it and end when the consumer reads or closes.
- `stream_turn` retrieves the exception of a producer that finished with a failure the consumer never awaited, so an early close logs no "exception was never retrieved" warning.
- `take` hands the consumer up to 64 frames at once, so a provider that never awaits has produced at most 128 deltas while the consumer holds its first frame.
- `AgentRuntime(model_provider=...)` and `model_providers` are still typed `ModelProvider`. A provider that defines only `stream_chat_batches` works at runtime and needs a `cast` under a type checker. Widening the annotation belongs with the ch07 provider work or t12.

[^chapter-spec]: [Chapter spec](../spec.md), section 2.2.
[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 6 item 1 and section 8.
