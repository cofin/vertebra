---
type: Task
id: native-hot-paths:ch05:t12
chapter_id: ch05-agent-turn-streaming
title: Exports, docs, and knowledge
description: Export the new agent symbols and bring the usage guide, API reference, and agent knowledge chapter in line with the turn relay, session owner, store contract, and parallel workflow steps.
status: draft
state: completed
priority: medium
verification_strategy: import-check-plus-doc-example-review
worksheet_format: compact
depends_on:
  - "native-hot-paths:ch05:t01"
  - "native-hot-paths:ch05:t04"
  - "native-hot-paths:ch05:t05"
  - "native-hot-paths:ch05:t07"
  - "native-hot-paths:ch05:t09"
  - "native-hot-paths:ch05:t11"
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch05-agent-turn-streaming/spec.md
  - src/py/vertebra/agent/__init__.py
  - docs/usage/a2a-and-workflows.md
  - docs/reference/agent.md
  - .agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md
  - src/py/tests/unit/agent/test_workflow_store.py
files:
  - src/py/vertebra/agent/__init__.py
  - docs/usage/a2a-and-workflows.md
  - docs/reference/agent.md
  - .agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md
tests:
  - src/py/tests/unit/agent/test_workflow_store.py
estimated_loc: 90
plan_revision: 1
plan_commit: null
commit: 86c4f6f8
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch05-agent-turn-streaming/spec.md
    title: Chapter spec, sections 2 and 3
tags: [agent, docs, knowledge, exports]
---
# Exports, docs, and knowledge

## Objective & Scope Boundary

Readers and importers see the contracts this chapter ships. [^chapter-spec] `vertebra.agent` exports `StoredCheckpoint` and `BatchedModelProvider`. The usage guide, API reference, and agent knowledge chapter describe current behavior in present tense.

In scope: the four files listed. Other chapters also edit these files; touch only the lines named below. Out of scope: MCP and A2A sections, and any ch01 rename.

## Bounded Read Manifest

- Chapter spec sections 2.2 and 2.4 through 2.7.
- `agent/__init__.py`: the `TYPE_CHECKING` imports, `__all__`, the lazy-name sets, and `__getattr__`, to see how `ModelProvider` and `WorkflowCheckpointStore` are wired.
- `docs/usage/a2a-and-workflows.md`: the durable workflow section and the model provider section.
- `docs/reference/agent.md`: the runtime, workflow store, and session store entries.
- The knowledge chapter: the paragraphs on the shared turn runner and on `WorkflowEngine`, with their footnotes.

## Contracts & Edge Cases

`agent/__init__.py`:

- Add `BatchedModelProvider` wherever `ModelProvider` appears, and `StoredCheckpoint` wherever `WorkflowCheckpointStore` appears: type-checking import, `__all__`, and the lazy lookup set.
- Keep `__all__` sorted as the file already is. Add no alias.

`docs/usage/a2a-and-workflows.md`:

- State that `SQLiteWorkflowCheckpointStore` needs the `sqlite` extra and is closed with `await store.aclose()`. Update the example to close it.
- Describe the store contract in two sentences: integer store revision, plan document, one row per step output.
- State that steps ready in the same round run concurrently, capped by `WorkflowEngine(max_concurrent_steps=16)`, and that each step keeps its own lease and reservation.
- State that custom stores implement `load` and `compare_and_swap` from `WorkflowCheckpointStore`.
- In the provider section, state that a provider may define `stream_chat_batches` to deliver several deltas per wake.

`docs/reference/agent.md`:

- Add reference entries for `vertebra.agent.workflow_store.StoredCheckpoint`, `vertebra.agent.workflow_store.WorkflowCheckpointStore`, and `vertebra.agent.runtime.BatchedModelProvider`, in the style of the neighboring `:::` entries.
- Remove any mention of `AgentRuntime(sessions=...)`. State that `AgentChatController` persists sessions.

Knowledge chapter:

- Turn runner paragraph: one relay per streamed turn, batched provider support, controller as the single session owner.
- Workflow paragraph: store revision swap, per-step output rows, native SQLite client, one load per run call, parallel ready steps.
- `ConfirmationGate`: thread-safe single-use consumption.
- Keep every source in frontmatter matched 1:1 with a `[^id]:` footnote. Update `verified` per the chapter's existing convention.

Writing rules: present tense, no history notes, no standalone `---` rules, no `legacy`, `fallback`, `compat`, or `modern` wording, sentences of at most 35 words.

| Edge case | Behavior |
| --- | --- |
| `from vertebra.agent import StoredCheckpoint, BatchedModelProvider` | Succeeds without importing provider SDKs. |
| `vertebra-sqlite` not installed | Importing `vertebra.agent` still works; only using the SQLite store raises. |
| Doc example run as written | Uses only public names and closes the store. |

## Test Matrix

| Test | Asserts |
| --- | --- |
| `test_store_contract_names_are_exported` in `test_workflow_store.py` | `vertebra.agent.StoredCheckpoint` is the class from `workflow_store`, and `vertebra.agent.BatchedModelProvider` is the protocol from `runtime`. |
| Existing tests in the file | Pass unchanged. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_workflow_store.py -q
uv run --no-sync python -c "from vertebra.agent import BatchedModelProvider, StoredCheckpoint"
uv run --no-sync ruff check src/py/vertebra/agent/__init__.py src/py/tests/unit/agent/test_workflow_store.py
uv run --no-sync mypy src/py/vertebra/agent/__init__.py
grep -rn "sessions=" docs/usage/a2a-and-workflows.md docs/reference/agent.md
```

The `grep` prints nothing. `make docs` is slower than 60 seconds and runs at `/flow:finish`.

## Acceptance Criteria

- Both names import from `vertebra.agent`.
- The three documentation files describe the shipped contracts and nothing removed.
- The chapter spec's documentation counter reads `[3/3 files documented]`.

[^chapter-spec]: [Chapter spec](../spec.md), sections 2 and 3.

## Notes & Discoveries

- **Done.** `vertebra.agent` exports `BatchedModelProvider` and `StoredCheckpoint` through the type-checking imports, `__all__`, `_RUNTIME_EXPORTS`, and `_WORKFLOW_STORE_EXPORTS`. `test_store_contract_names_are_exported` checks both identities and `__all__`.
- **No upgrade note.** The store performs no migration (t07), and no released database holds the earlier table, so the usage guide carries no upgrade note.
- **Docs.** `docs/usage/a2a-and-workflows.md` closes the store in the example, describes parallel rounds and `max_concurrent_steps`, adds a "Checkpoint stores" subsection (extra, one client per store, `aclose`, store contract, custom stores), and describes `stream_chat_batches`. `docs/reference/agent.md` adds `WorkflowCheckpointStore`, `StoredCheckpoint`, and `BatchedModelProvider` entries, lists `consume_call_approvals` under `ConfirmationGate`, and states that `AgentChatController` persists sessions.
- **Knowledge.** `mcp-and-a2a-protocol-harness.md` describes the relay, batched providers, the thread-safe gate, the controller as session owner, the carried head, parallel rounds, per-loop notification locks, and the revisioned store. The `workflow-checkpoint-store` source title and footnote match, and `verified` has a new entry at `dd43135e`.
- **Verified.** `pytest test_workflow_store.py`: 14 passed. `python -c "from vertebra.agent import BatchedModelProvider, StoredCheckpoint"` succeeds and imports no provider SDK. `ruff check` and `mypy` pass on `agent/__init__.py` and `test_workflow_store.py`. `grep -rn "sessions=" docs/usage/a2a-and-workflows.md docs/reference/agent.md` prints nothing. `make docs` runs at `/flow:finish`.

