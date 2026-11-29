# Planner notes: ch05-agent-turn-streaming

## Files Written

- `chapters/ch05-agent-turn-streaming/spec.md`
- `chapters/ch05-agent-turn-streaming/tasks/t01-confirmation-gate-atomicity.md`
- `chapters/ch05-agent-turn-streaming/tasks/t02-gemini-accumulation-and-replay.md`
- `chapters/ch05-agent-turn-streaming/tasks/t03-anthropic-block-accumulation.md`
- `chapters/ch05-agent-turn-streaming/tasks/t04-turn-relay-and-batched-providers.md`
- `chapters/ch05-agent-turn-streaming/tasks/t05-session-persistence-owner.md`
- `chapters/ch05-agent-turn-streaming/tasks/t06-typed-checkpoint-decode.md`
- `chapters/ch05-agent-turn-streaming/tasks/t07-checkpoint-store-revisions.md`
- `chapters/ch05-agent-turn-streaming/tasks/t08-carried-checkpoint-and-notify.md`
- `chapters/ch05-agent-turn-streaming/tasks/t09-parallel-ready-steps.md`
- `chapters/ch05-agent-turn-streaming/tasks/t10-wire-history-memo-chat-ollama.md`
- `chapters/ch05-agent-turn-streaming/tasks/t11-wire-history-memo-anthropic-bedrock-responses.md`
- `chapters/ch05-agent-turn-streaming/tasks/t12-exports-docs-and-knowledge.md`
- `chapters/ch05-agent-turn-streaming/planner-notes.md`

## Task Summaries

| Id | Title | Files | LOC | Depends on |
| --- | --- | --- | --- | --- |
| t01 | Make ConfirmationGate atomic (correctness note) | `agent/runtime.py` | 110 | none |
| t02 | Linear Gemini accumulation and merged replay parts (items 2, 3) | `agent/runtime.py` | 80 | t01 |
| t03 | Linear Anthropic block accumulation (item 2) | `agent/providers/anthropic.py` | 45 | none |
| t04 | Turn relay and batched providers (item 1, ch07 contract) | `agent/runtime.py` | 240 | t02 |
| t05 | Single session persistence owner (item 7) | `agent/runtime.py` | 30 | t04 |
| t06 | Typed checkpoint decode (item 5, `from_bytes`) | `agent/workflow.py`, `agent/planning.py` | 45 | none |
| t07 | Revisioned checkpoint store on native SQLite (items 5, 6) | `agent/workflow_store.py`, `agent/workflow.py` | 280 | t06 |
| t08 | Carried checkpoint and loop-safe notify (item 5, lock correctness note) | `agent/workflow.py` | 130 | t07 |
| t09 | Parallel ready steps (item 4) | `agent/workflow.py` | 190 | t08 |
| t10 | Wire history memo for Chat Completions and Ollama (item 8) | `agent/providers/_history.py`, `chat.py`, `ollama.py` | 140 | none |
| t11 | Wire history memo for Anthropic, Bedrock, and Responses (item 8) | `agent/providers/anthropic.py`, `bedrock.py`, `responses.py` | 110 | t03, t10 |
| t12 | Exports, docs, and knowledge | `agent/__init__.py`, two docs, one knowledge chapter | 90 | t01, t04, t05, t07, t09, t11 |

Independent lanes: `t01 → t02 → t04 → t05`, `t06 → t07 → t08 → t09`, `t03`, `t10`. Dependencies between tasks in one lane exist because they share a production or test file.

## Root Spec Issues

- **ch07 must depend on ch05.** Both edit `agent/providers/anthropic.py`, `chat.py`, `responses.py`, `bedrock.py`, and `ollama.py`. ch05 changes accumulation and history builders; ch07 replaces the transport loops in the same `stream_chat` bodies. The root spec's section 6 says ch02 through ch05 run on separate files and does not order ch05 before ch07.
- **Shared contract ch05 gives ch07:** `BatchedModelProvider.stream_chat_batches` in `agent/runtime.py`, with the rules in chapter spec section 2.2. It belongs in the root spec's shared-contract table (owner ch05, consumer ch07). ch07's providers implement it on top of the native provider stream.
- **Accumulation overlap with ch07.** If ch07's native stream returns a terminal summary that already holds joined content blocks, the Python accumulation fixed in t02 and t03 becomes dead code for that dialect. ch07 should delete it then, not keep both.
- **`agent/__init__.py`** is edited by t12 (two export names). ch01 and ch03, ch04, ch06, and ch07 plausibly edit its export lists too.
- **`docs/usage/a2a-and-workflows.md`, `docs/reference/agent.md`, and `knowledge/domains/agent/mcp-and-a2a-protocol-harness.md`** are edited by t12 and by ch01, ch03, ch04, and ch06. t12 limits itself to the workflow, runtime, and session paragraphs.
- **`src/py/tests/unit/agent/test_runtime_and_workflows.py`** is edited by t01, t02, t04, and t05. ch06 plausibly edits its chat-controller stream tests when it moves turn streams onto the SSE hub.
- **`agent/controller.py` is not edited by ch05.** The controller stays the session owner and keeps calling `stream_turn(on_complete=...)`. ch06 can rely on that signature.
- **`vertebra-sqlite` becomes a runtime need of `SQLiteWorkflowCheckpointStore`.** It is loaded through `ensure_module` with the existing `sqlite` extra. No `pyproject.toml` edit is planned. If the root spec wants an `agent` extra that pulls `sqlite`, that is a root decision.
- No `_vertebra` symbol is added and no Rust is changed in this chapter.

## Open Questions

- **Migration scope.** `agent/workflow_store.py` does not exist on `origin/main`; it first appears on this branch in commit `4ab96345`. No released database file has the `workflow_checkpoints` table. t07 still plans the in-place migration as instructed. If the user prefers, the migration and its two tests can be dropped with no effect on other tasks.
- **Mixed-version workers on one file are unsupported.** A worker on pre-migration code recreates the empty old table and cannot see migrated runs. The plan documents "stop old workers first" instead of adding a version gate. Confirm that is acceptable.
- **Native async SQLite latency.** The repo's own sample puts the native async point select at about 43 µs because each call crosses Tokio. The brief's 4 µs and 18 µs figures are for a persistent stdlib connection without the thread hop. t07 sets its acceptance at 3 times faster than today, not at the brief's figures. The sync native client is about 1 µs per read but would block the loop for up to `busy_timeout_ms` under writer contention, so it is not used.
- **`changes()` guard.** The output upsert relies on SQLite `changes()` reflecting the previous statement inside one pipeline on the single writer connection. I read `execute_pipeline_internal` and `execute_statement` and believe this holds. t07's `test_lost_swap_writes_no_outputs` proves it. If it fails, the replacement is a per-write token column on `workflow_runs` checked with `EXISTS`.
- **Shape of a pipeline query result in Python.** I did not confirm how `PipelineResultItem::Query` converts to Python. t07's read manifest sends the executor to `py_client.rs` for it.
- **Plan size still travels in every state write.** Per-step output rows remove the quadratic output traffic. The state row still contains the whole plan, so a 200-step run writes roughly 400 copies of a plan document. Moving the plan to its own row is not planned because the brief asks only for outputs per row. Say so if it should be added.
- **`ConfirmationGate.consume_call_approvals` is new public surface.** The brief's note is fixed by the lock alone. I added the batch method because `_confirm_step_calls` checks then consumes across separate gate calls, which can consume part of a tool batch under the same race. Drop it from t01 if the smaller change is preferred.
- **`WorkflowEngine(max_concurrent_steps=16)` is new public surface.** It bounds fan-out for model-authored plans and keeps leases honest. The default of 16 is a judgment call.
- **Live room across event loops.** The notification lock becomes per loop. Whether one `LiveStateRoom` may be mutated from two loops is a property of `framework/live.py`, which ch05 does not own. Two engines sharing one room in one process can also publish checkpoints out of order now that `_notify` no longer reloads; delivery was already advisory.
- **Item 8 benefit is modest and partial.** The memo misses on the first step of every turn (messages are freshly loaded) and on messages whose replay or pending fields the runtime rewrites each step. It also keeps up to 256 messages alive per provider instance. The brief marks the item low priority; it is planned in full as t10 and t11.
- **Gemini history builders are not memoized.** Item 8 names five providers. `GoogleGenAIProvider` lives in `runtime.py`, and importing `providers/_history.py` there would invert the package's import direction. Its two history builders still rebuild per step.
- **Free-threaded verification.** t01's race tests only exercise real parallelism on 3.14t or 3.15t. The worksheet runs them under `.venv-ft` when present. I did not check that this environment exists on the planning host.
- **Finding 3 detail.** The brief cites `runtime.py:244` and `:275`; line 275 only packages the list built at line 244. Both are covered by t02.
