---
type: Spec
flow_id: native-hot-paths
parent_flow: native-hot-paths
chapter_id: ch05-agent-turn-streaming
title: Agent turn streaming
description: Cut per-token plumbing in agent turns, make provider accumulation linear, run ready workflow steps in parallel, and persist workflow checkpoints by integer revision with per-step output rows on the native SQLite driver.
status: draft
state: completed
planning_quality: standard
planning_degraded_reason: null
planning_status: complete
has_chapters: false
depends_on_chapters: [ch01-protocol-naming]
replan_trigger: null
plan_revision: 1
plan_commit: null
current_task: null
last_verified_checkpoint: ff7215b3
last_reviewed_commit: "b4dcd32a2e2f7a6b17bbd5ea86e0c2239840c450"
generated: {by: flow/0.35.0, at: "2026-11-29T03:31:56Z"}
verified: []
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Branch hot-path and naming review, section 6
  - id: root-spec
    resource: .agents/bundles/specs/native-hot-paths/spec.md
    title: Root spec, requirements R5 and R13
  - id: runtime
    resource: src/py/vertebra/agent/runtime.py
    title: AgentRuntime, ConfirmationGate, and GoogleGenAIProvider
  - id: workflow
    resource: src/py/vertebra/agent/workflow.py
    title: WorkflowEngine and the plan runner
  - id: workflow-store
    resource: src/py/vertebra/agent/workflow_store.py
    title: Workflow checkpoint stores
  - id: sqlite-client
    resource: src/py/vertebra/_sqlite.pyi
    title: Native AsyncSQLiteClient stub
  - id: sqlite-worker
    resource: src/rs/vertebra-sqlite/src/worker.rs
    title: Atomic pipeline on the single writer connection
  - id: loop-rule
    resource: .agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
    title: Loop-sharded resources on free-threaded Python
tags: [agent, streaming, workflow, sqlite, free-threading, performance]
---
# Agent turn streaming

<!-- truth: start -->
A streamed agent turn crosses one task boundary through a deque relay that wakes the consumer once per batch. `run_turn` crosses none. A provider may hand the runtime every ready delta per wake through `stream_chat_batches`; ch07's native provider stream plugs in there with no extra queue. Provider accumulation appends fragments to lists and joins once. Gemini replay state merges adjacent unsigned text parts. `ConfirmationGate` verifies and consumes a ticket under one thread lock. The chat controller is the only owner of session persistence; `AgentRuntime` takes no session store. Workflow checkpoints are stored as a small state row with an integer store revision, a plan row written only when the plan changes, and one row per step output. `SQLiteWorkflowCheckpointStore` uses the native `vertebra._sqlite.AsyncSQLiteClient` and creates its three tables on first use; it performs no migration. The plan runner loads once, carries the decoded checkpoint forward, reserves every ready step in one write, and dispatches them concurrently. No task is deferred.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 What changes

Section 6 of the review brief lists eight cost findings and two correctness notes for agent turns and workflows. [^research] The root spec assigns them to R5 and requires evidence under R13. [^root-spec] This chapter fixes all ten.

### 1.2 Baseline

Work starts after ch01 on `feat/agents-update`. None of this chapter's production files contain a ch01 rename target. Commits stay local, signed, and conventional.

### 1.3 Verified findings

| Brief item | Verified in current code | Task |
| --- | --- | --- |
| 1 | `AgentRuntime._owned_stream` adds a pump task and a 16-slot memory stream. `stream_turn` and `_model_deltas` both apply it, so each delta crosses two tasks. [^runtime] | t04 |
| 2 | `AnthropicProvider.stream_chat` rebuilds `block[field]` by string concatenation per delta. The Gemini Interactions path does the same on `content[-1]["text"]`. [^runtime] | t02, t03 |
| 3 | `_stream_generate_content` appends one dumped part per chunk to the replay state. [^runtime] | t02 |
| 4 | `_PlanRun.advance` awaits `_execute` for `ready[0]` only. [^workflow] | t09 |
| 5 | Each step loads twice and swaps twice against the whole blob. `_notify` loads a third time. `from_bytes` decodes then converts. [^workflow] | t06, t07, t08 |
| 6 | `SQLiteWorkflowCheckpointStore._connection` opens a connection and runs DDL per call. [^workflow-store] | t07 |
| 7 | `_run_turn` saves through `self.sessions` and the controller saves again through `on_complete` or `turns`. [^runtime] | t05 |
| 8 | Each provider rebuilds its wire history from the full transcript on every step. | t10, t11 |
| Correctness | `ConfirmationGate.consume` and `consume_call_approval` check then write with no lock. [^runtime] | t01 |
| Correctness | `WorkflowEngine._plan_notification_lock` is one `anyio.Lock` shared by every loop. [^workflow] | t08 |

`workflow_store.py` is absent from `origin/main`, so no released database holds the earlier `workflow_checkpoints` table. The store neither reads nor migrates that table.

### 1.4 Ownership boundary with ch07

This chapter owns `runtime.py`, `workflow.py`, `workflow_store.py`, `planning.py`, and the accumulation and history code inside `providers/*.py`. ch07 owns `providers/_http.py`, the transport loops inside each `stream_chat`, and the Bedrock thread hop. ch07 runs after this chapter because both edit `providers/*.py`.

### 1.5 Knowledge and skills

Read the loop-sharding rule before touching any lock. [^loop-rule] Use `.agents/skills/python-framework` for the Python edits and `.agents/skills/review-performance` for the measurements. SQLite limits are in `knowledge/domains/data/sqlite-limitations.md`.

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Requirements

- **R5.1** A streamed delta crosses at most one task boundary between the provider and the `stream_turn` consumer. `run_turn` crosses none.
- **R5.2** A provider can deliver all ready deltas per wake, and the runtime consumes that batch with no queue of its own between provider and relay.
- **R5.3** Provider text, thinking, and signature accumulation is linear in delta count.
- **R5.4** Gemini GenerateContent replay state holds one part per run of adjacent unsigned text.
- **R5.5** Every step that is ready in the same round is reserved in one store write and dispatched concurrently, up to `max_concurrent_steps`.
- **R5.6** Checkpoint writes compare an integer store revision. Step outputs are written once, in their own rows.
- **R5.7** The plan runner loads a run once per call and reloads only after a lost swap.
- **R5.8** The SQLite store keeps one native client per store instance and runs DDL once.
- **R5.9** One component persists the session per turn.
- **R5.10** Wire history fragments for unchanged messages are reused across the steps of a turn.
- **R5.11** A single-use approval is consumed exactly once under concurrent threads on 3.14t and 3.15t.
- **R5.12** No lock created in `WorkflowEngine.__init__` is awaited from more than one event loop.

### 2.2 Turn relay and batched providers

`_owned_stream` and `_model_deltas` are removed. `_run_turn` becomes a coroutine that returns the `TurnResponse` and reports frames through a callback. No cancel scope encloses a generator `yield`.

```python
@runtime_checkable
class BatchedModelProvider(Protocol):
    def stream_chat_batches(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        system_instruction: str,
        *,
        context: AgentContext | None = None,
    ) -> AsyncIterator[Sequence[ModelDelta]]: ...
```

Module-private pieces in `runtime.py`:

```python
class _TurnRelay:
    def __init__(self, limit: int = 64) -> None: ...
    def push(self, frame: AgentStreamFrame) -> None: ...
    @property
    def congested(self) -> bool: ...
    async def wait_drained(self) -> None: ...
    def close(self) -> None: ...
    async def take(self) -> Sequence[AgentStreamFrame]: ...

async def _run_turn(
    self, request: TurnRequest, context: AgentContext | None, relay: _TurnRelay | None
) -> TurnResponse: ...

async def _consume_model(
    self, provider: ModelProvider, messages: Sequence[AgentMessage], tools: list[Tool], agent: Agent,
    context: AgentContext | None, deadline: float, observation: dict[str, Any],
    on_delta: Callable[[ModelDelta], None], relay: _TurnRelay | None,
) -> list[ModelDelta]: ...
```

Rules:

- `_TurnRelay` is a `collections.deque` plus one reader future and one writer future from `loop.create_future()`. It serves one producer and one consumer on one loop, and each `stream_turn` call builds its own.
- `push` appends and resolves the reader future only when the reader is parked. `take` returns every queued frame in one sequence and returns an empty sequence after `close` with nothing queued.
- `wait_drained` parks the producer while the queue length is at or above `limit`. The producer checks `congested` first so the uncongested path creates no coroutine.
- `run_turn` awaits `_run_turn(request, context, None)` in the caller's task. With no relay, delta and thought frames are not constructed.
- `stream_turn` starts one producer task that awaits `_run_turn` and closes the relay in `finally`. The consumer loops on `take`, then awaits the producer, then awaits `on_complete`, then yields the terminal frame.
- When the consumer generator closes early, it cancels the producer and awaits it under a shielded scope.
- `_consume_model` holds the retry loop. Each attempt opens the provider stream, iterates it, and closes it inside one `_await_operation` call, in the task that runs `_run_turn`.
- It calls `stream_chat_batches` when the provider defines it and `stream_chat` otherwise. It validates tool calls and returns them only after a successful attempt.
- Retry, `raw_started`, usage, cost, time-to-first-chunk, and duplicate-call rules are unchanged from `_model_deltas`.

Contract for ch07's native provider stream:

| Rule | Detail |
| --- | --- |
| Shape | Each `__anext__` returns a non-empty sequence holding every delta ready at that wake, in upstream order. |
| First batch | It starts with `ModelDelta(event_type="usage", raw_started=True)`. |
| Terminal order | The terminal `usage` delta precedes all `tool_call` deltas, as in `stream_chat`. |
| Errors | Failures raise `ConnectionError`, `TimeoutError`, or an exception with an integer `status_code`. |
| Ownership | The runtime iterates and calls `aclose` in one task. Task cancellation at `__anext__` must abort the upstream request. |
| Backpressure | The runtime may delay the next `__anext__` while the relay is congested. The source bounds its own buffer. |
| Precedence | A provider that defines both methods is driven through `stream_chat_batches`. |

### 2.3 Accumulation and replay state

- `AnthropicProvider` keeps fragments per block index and field in lists. It seeds a list with any value present at `content_block_start` and writes the joined string into the block at `content_block_stop`.
- The Gemini Interactions path keeps text fragments per step index and joins them into the trailing text entry at `step.stop`.
- The Gemini GenerateContent path merges a dumped part into the previous one when both contain only `text`, or only `text` and `thought` with the same flag. Fragments are held in a list and joined when a non-mergeable part arrives or the stream ends.
- A part with a `thought_signature`, a function call, or any other key is never merged, and never absorbs a neighbor.
- The replay state shape stays `{"parts": [...], "call_ids": {...}}`. Stored sessions with unmerged parts stay valid.

### 2.4 ConfirmationGate atomicity

`ConfirmationGate` gains one `threading.Lock`. Every public method that reads or writes `_tickets` or `_wildcard_payload_tokens` holds it for the whole call. `consume` and `consume_call_approval` verify and mark `consumed` inside one acquisition. Internal helpers assume the lock is held and never re-acquire it. `deepcopy` of arguments runs before the lock is taken. The lock is a thread lock, so it is valid on every loop of an `EventLoopPool`.

`ConfirmationGate.consume_call_approvals(approvals, *, owner_id)` consumes a batch all-or-nothing under the same acquisition. `AgentRuntime._confirm_step_calls` uses it so a lost race cannot consume part of a tool batch.

```python
def consume_call_approvals(
    self,
    approvals: Sequence[tuple[str, str, Mapping[str, Any], tuple[str, str, str] | None]],
    *,
    owner_id: str | None = None,
) -> bool: ...
```

Each tuple is `(token, tool_name, arguments, scope)`.

### 2.5 Session persistence owner

`AgentChatController` owns session persistence. It already loads history, holds the session lock, and saves the terminal transcript. `AgentRuntime` loses its `sessions` parameter, its `sessions` attribute, and the save in `_run_turn`. `controller.py` is not edited.

### 2.6 Checkpoint store contract

```python
class StoredCheckpoint(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    revision: int
    state: bytes
    outputs: dict[str, bytes]
    plan: bytes = b""

class WorkflowCheckpointStore(Protocol):
    async def load(self, owner_id: str, run_id: str) -> StoredCheckpoint | None: ...
    async def compare_and_swap(
        self,
        owner_id: str,
        run_id: str,
        expected_revision: int | None,
        state: bytes,
        outputs: Mapping[str, bytes] | None = None,
        plan: bytes | None = None,
    ) -> bool: ...
```

- `revision` is the store revision. It counts writes to one run. `WorkflowPlanCheckpoint.revision` still counts plan revisions and lives inside `state`.
- `expected_revision=None` inserts at revision 1 when the run is absent. Any other value writes only when it equals the stored revision, and the stored revision becomes `expected_revision + 1`.
- `outputs` upserts the named step rows in the same atomic write. Rows not named are untouched. A lost swap writes nothing.
- `plan` replaces the stored plan document in the same write. `None` keeps the stored plan.
- `load` returns state, plan, and outputs from one consistent revision.
- `state` is the checkpoint without `node_outputs`, `plan`, and `action_versions`. `plan` is the JSON object `{"plan", "action_versions"}`. Each output value is the JSON encoding of one step output.

`WorkflowPlanCheckpoint` gains `to_stored() -> tuple[bytes, dict[str, bytes], bytes]`, returning the `state`, `outputs`, and `plan` arguments, and `from_stored(stored: StoredCheckpoint) -> WorkflowPlanCheckpoint`. `from_stored` joins the state and plan objects and decodes them in one typed pass. The plan runner passes `plan` on insert and whenever `WorkflowPlanCheckpoint.revision` changes. `to_bytes` and `from_bytes` keep the single-document form for callers that export a checkpoint.

SQLite schema:

```sql
CREATE TABLE IF NOT EXISTS workflow_runs (
    owner_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    revision INTEGER NOT NULL,
    state BLOB NOT NULL,
    PRIMARY KEY (owner_id, run_id)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS workflow_plans (
    owner_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    plan BLOB NOT NULL,
    PRIMARY KEY (owner_id, run_id)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS workflow_step_outputs (
    owner_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    step_id TEXT NOT NULL,
    output BLOB NOT NULL,
    PRIMARY KEY (owner_id, run_id, step_id)
) WITHOUT ROWID;
```

Driver choice: `SQLiteWorkflowCheckpointStore` uses `vertebra._sqlite.AsyncSQLiteClient`, loaded with `ensure_module("vertebra._sqlite", package="vertebra-core[sqlite]", extra="sqlite")`. [^sqlite-client] Stdlib `sqlite3`, `anyio.to_thread`, and the shared thread limiter leave this module.

- One client per store instance, created on first use under a `threading.Lock`, with `wal_mode=True`, `synchronous="NORMAL"`, and `max_readers=2`. The constructor takes `busy_timeout_ms: int = 5000`.
- The native awaitable binds to the loop that is running at call time, so one client serves every loop. No loop sharding is needed.
- Each `load` is one `fetch_rows` call of a three-branch `UNION ALL` over the state, plan, and output rows. It runs on a reader connection and takes no write lock.
- Each `compare_and_swap` is one `execute_pipeline` call. The pipeline runs `BEGIN IMMEDIATE` to `COMMIT` as one closure on the single writer connection. [^sqlite-worker]
- The swap is the first statement. The plan upsert and each output upsert are `INSERT ... SELECT ... WHERE changes() = 1 ON CONFLICT ... DO UPDATE`, so each applies only when the statement before it changed one row.
- `compare_and_swap` awaits its pipeline under `anyio.CancelScope(shield=True)`. A commit is never applied without the caller seeing the result.
- `aclose()` closes the client. A closed store raises on use.
- `":memory:"` is still rejected in the constructor.

Schema setup runs once per store instance before its first statement. A file that also holds the earlier `workflow_checkpoints` table opens normally, and that table is neither read nor dropped.

### 2.7 Plan runner

`_PlanRun` holds the head `(store_revision, checkpoint)` and one `anyio.Lock` created inside the running call.

- `_commit(run_id, build, outputs)` takes the lock, applies `build` to the head, and swaps. On success it advances the head and notifies with the committed checkpoint. On a lost swap it reloads and retries. `build` returns `None` to abandon.
- `advance` loads once. Each round it prepares ready steps in plan order, up to `WorkflowEngine(max_concurrent_steps=16)`.
- Preparing a step checks visibility and version, resolves bindings, derives the idempotency key, awaits `tool.authorize`, and resolves approval. It yields a running reservation, an approval-required reservation, or a rejected-approval failure.
- One `_commit` writes every prepared result. Its `build` abandons when the head is no longer the checkpoint the round was prepared from. Attempt ids are registered in `_ACTIVE_DISPATCHES` before that write.
- After the write, steps with a running reservation consume their approval and dispatch concurrently in one task group. Each outcome is its own `_commit` under a shielded scope, and writes only that step's output row.
- If the reservation write is abandoned or lost, proposed tickets are rejected and attempt ids are unregistered.
- If preparing a step raises, the steps prepared before it are still reserved and dispatched, and the error is re-raised after they finish.
- The lease starts when the reservation is written. The round size is capped instead of queueing behind a limiter, so no lease runs while a step waits.
- `_notify` takes the committed checkpoint and performs no load. `WorkflowEngine` holds `SyncLoopShardedResource(anyio.Lock)` in place of `_plan_notification_lock`, so each loop awaits its own lock. The factory is synchronous, which is why the sync variant of the loop-sharding rule applies. [^loop-rule]

### 2.8 Wire history memo

`providers/_history.py` defines `WireHistoryMemo`, a thread-safe LRU of 256 entries keyed by `(id(message), variant)`. Each entry holds the message, so the id stays unique while cached, and a hit requires `entry_message is message`.

```python
class WireHistoryMemo:
    def __init__(self, capacity: int = 256) -> None: ...
    def fragment[T](self, message: AgentMessage, variant: Hashable, build: Callable[[AgentMessage], T]) -> T: ...
```

Each provider instance owns one memo. `variant` carries everything besides the message that shapes the fragment: the model, and for Mistral the call-id aliases, and for Ollama the resolved tool name. Cached fragments are read-only. A builder that merges adjacent messages copies the list it extends. Bedrock sends only assistant messages that replay its own content through the memo, because decoding their redacted reasoning is its one costly step; its other messages cost less to build than to look up.

### 2.9 Edge cases

| Case | Required behavior |
| --- | --- |
| Provider wraps its yields in a cancel scope | Still valid: the stream is iterated and closed in one task. |
| Consumer closes `stream_turn` from another task | Producer is cancelled and awaited; the caller's tracing span stays current. |
| Turn cancelled while the provider is idle | Provider generator is closed; status is `cancelled`. |
| Failure after visible output | No retry; terminal frame is `error`. |
| Two threads consume one approved ticket | Exactly one returns `True`. |
| Lost swap carrying an output | No output row is written. |
| Sibling steps finish together | Commits serialize on the runner lock; no swap is lost between siblings. |
| Peer revises the plan mid-dispatch | The outcome commit reloads once and finalizes against the revised checkpoint. |
| Step cancelled during dispatch | Outcome is `uncertain` or `not_applied` under a shielded commit, as today. |
| File holds the earlier `workflow_checkpoints` table | Opens normally; that table is neither read nor dropped. |
| Two engines in one process share a live room | Each publishes its own committed checkpoint; delivery stays advisory. |
| Transcript mixes providers | Messages whose replay is filtered are rebuilt each step; results stay correct. |

### 2.10 Alternatives considered

- Keeping one task per model attempt and only swapping the memory stream for a deque leaves two task hops per delta.
- Per-thread stdlib `sqlite3` connections with a dedicated limiter keep a thread hop pool the native driver already replaces.
- Output rows written before the header swap need garbage collection for abandoned attempts. The `changes()` guard avoids that.
- A capacity limiter for parallel steps starts leases before dispatch. Capping the round does not.

## 3. Documentation & OKF Knowledge Plan

[3/3 files documented]

- `docs/usage/a2a-and-workflows.md` — store contract, `sqlite` extra, `aclose`, parallel steps, `max_concurrent_steps`, and `stream_chat_batches`.
- `docs/reference/agent.md` — `StoredCheckpoint`, `BatchedModelProvider`, `ConfirmationGate.consume_call_approvals`, and removal of `AgentRuntime(sessions=...)`.
- `knowledge/domains/agent/mcp-and-a2a-protocol-harness.md` — turn runner relay, session owner, store revision, and parallel dispatch.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Brief item | Task |
| --- | --- | --- |
| R5.1, R5.2 | 1 | t04 |
| R5.3 | 2 | t02, t03 |
| R5.4 | 3 | t02 |
| R5.5 | 4 | t09 |
| R5.6 | 5 | t06, t07 |
| R5.7 | 5 | t08 |
| R5.8 | 6 | t07 |
| R5.9 | 7 | t05 |
| R5.10 | 8 | t10, t11 |
| R5.11 | Correctness | t01 |
| R5.12 | Correctness | t08 |
| R13 | Evidence | t02, t03, t04, t07, t08, t09, t10, t11 |
| Docs | Section 3 | t12 |

## 5. Implementation Plan

- [x] [b45d97e1] t01 — Make ConfirmationGate atomic (tasks/t01-confirmation-gate-atomicity.md)
- [x] [ff7215b3] t02 — Linear Gemini accumulation and merged replay parts (tasks/t02-gemini-accumulation-and-replay.md)
- [x] [b45d97e1] t03 — Linear Anthropic block accumulation (tasks/t03-anthropic-block-accumulation.md)
- [x] [b45d97e1] t04 — Turn relay and batched providers (tasks/t04-turn-relay-and-batched-providers.md)
- [x] [b45d97e1] t05 — Single session persistence owner (tasks/t05-session-persistence-owner.md)
- [x] [b45d97e1] t06 — Typed checkpoint decode (tasks/t06-typed-checkpoint-decode.md)
- [x] [86c4f6f8] t07 — Revisioned checkpoint store on native SQLite (tasks/t07-checkpoint-store-revisions.md)
- [x] [86c4f6f8] t08 — Carried checkpoint and loop-safe notify (tasks/t08-carried-checkpoint-and-notify.md)
- [x] [86c4f6f8] t09 — Parallel ready steps (tasks/t09-parallel-ready-steps.md)
- [x] [b45d97e1] t10 — Wire history memo for Chat Completions and Ollama (tasks/t10-wire-history-memo-chat-ollama.md)
- [x] [b45d97e1] t11 — Wire history memo for Anthropic, Bedrock, and Responses (tasks/t11-wire-history-memo-anthropic-bedrock-responses.md)
- [x] [86c4f6f8] t12 — Exports, docs, and knowledge (tasks/t12-exports-docs-and-knowledge.md)

Independent lanes: `t01 → t02 → t04 → t05`, `t06 → t07 → t08 → t09`, `t03`, and `t10`. t11 follows t03 and t10. t12 runs last.

### Chapter Recovery Checkpoint

No Rust changes. If `import vertebra._sqlite` fails, run `make dev` once first.

```bash
uv run --no-sync ruff check src/py/vertebra/agent src/py/tests/unit/agent
uv run --no-sync ruff format --check src/py/vertebra/agent src/py/tests/unit/agent
uv run --no-sync mypy src/py/vertebra/agent/runtime.py src/py/vertebra/agent/workflow.py src/py/vertebra/agent/workflow_store.py src/py/vertebra/agent/planning.py src/py/vertebra/agent/providers
uv run --no-sync pytest src/py/tests/unit/agent/test_runtime_and_workflows.py src/py/tests/unit/agent/test_workflow_planning.py src/py/tests/unit/agent/test_workflow_store.py src/py/tests/unit/agent/test_provider_chat.py src/py/tests/unit/agent/test_provider_responses.py src/py/tests/unit/agent/test_provider_bedrock.py -q
```

## 6. Current State & Remaining Plan Snapshot

All twelve tasks are completed, in `b45d97e1`, `86c4f6f8`, and `ff7215b3`. t02 Interactions accumulation at 64,000 six-character deltas is 12.7 times faster against a 10 times bound; native framing is about 9 percent of the call, and the rest is the one-`ModelDelta`-per-delta floor the public API sets. t07 `load` latency is 4.2 times lower and swap latency 7.8 times lower against a 3 times bound on a quiet host with release builds, and bytes written for the 200-step plan are 139 times lower with t08's carried checkpoint. The `ConfirmationGate` thread tests run on the GIL build with forced thread switches; their 3.14t and 3.15t run applies once `.venv-ft` exists.

[^research]: [Branch hot-path and naming review](../../../../research/native-hot-paths_20261128.md), section 6.
[^root-spec]: [Root spec](../../spec.md), requirements R5 and R13.
[^runtime]: `src/py/vertebra/agent/runtime.py` — `AgentRuntime`, `ConfirmationGate`, and `GoogleGenAIProvider`.
[^workflow]: `src/py/vertebra/agent/workflow.py` — `WorkflowEngine` and `_PlanRun`.
[^workflow-store]: `src/py/vertebra/agent/workflow_store.py` — checkpoint stores.
[^sqlite-client]: `src/py/vertebra/_sqlite.pyi` — `AsyncSQLiteClient.execute_pipeline`.
[^sqlite-worker]: `src/rs/vertebra-sqlite/src/worker.rs` — `execute_pipeline_internal` wraps the operations in `BEGIN IMMEDIATE` and `COMMIT`.
[^loop-rule]: [Hot path and async dispatch](../../../../knowledge/patterns/python/hot-path-and-async-dispatch.md) — loop-sharded resources.
