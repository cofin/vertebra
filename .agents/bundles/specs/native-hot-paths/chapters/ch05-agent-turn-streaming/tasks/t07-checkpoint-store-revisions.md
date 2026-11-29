---
type: Task
id: native-hot-paths:ch05:t07
chapter_id: ch05-agent-turn-streaming
title: Revisioned checkpoint store on native SQLite
description: Change the workflow checkpoint store contract to an integer-revision swap with per-step output rows, move the SQLite store onto the native driver with one long-lived client, and migrate existing files.
status: draft
state: in_progress
priority: high
verification_strategy: store-contract-tests-on-both-backends-plus-migration-fixture
worksheet_format: full
depends_on: ["native-hot-paths:ch05:t06"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch05-agent-turn-streaming/spec.md
  - .agents/bundles/knowledge/domains/data/sqlite-limitations.md
  - src/py/vertebra/agent/workflow_store.py
  - src/py/vertebra/agent/workflow.py
  - src/py/vertebra/_sqlite.pyi
  - src/py/vertebra/db/adapters/sqlite/_async.py
  - src/rs/vertebra-sqlite/src/worker.rs
  - src/rs/vertebra-sqlite/src/py_client.rs
  - src/py/vertebra/utils/module_loader.py
  - src/py/tests/unit/agent/test_workflow_store.py
  - src/py/tests/unit/agent/test_workflow_planning.py
files:
  - src/py/vertebra/agent/workflow_store.py
  - src/py/vertebra/agent/workflow.py
tests:
  - src/py/tests/unit/agent/test_workflow_store.py
  - src/py/tests/unit/agent/test_workflow_planning.py
estimated_loc: 280
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch05-agent-turn-streaming/spec.md
    title: Chapter spec, section 2.6
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Section 6, items 5 and 6
  - id: sqlite-client
    resource: src/py/vertebra/_sqlite.pyi
    title: AsyncSQLiteClient.execute_pipeline and fetch_value
tags: [agent, workflow, sqlite, persistence, performance]
---
# Revisioned checkpoint store on native SQLite

## Objective & Scope Boundary

Checkpoint writes compare an integer and carry only the small state document plus the outputs that changed. [^research] The SQLite store keeps one native client and runs DDL once. An existing database file is migrated in place on first use.

In scope: all of `workflow_store.py`, and in `workflow.py` only `WorkflowPlanCheckpoint.to_stored`, `WorkflowPlanCheckpoint.from_stored`, `_PlanRun.load`, `_PlanRun.compare_and_swap`, and the call sites that pass `raw`. The runner still reloads per step after this task; t08 removes the reloads. Exporting `StoredCheckpoint` from `vertebra.agent` is t12. No Rust is changed.

## Bounded Read Manifest

- Chapter spec section 2.6 in full. [^chapter-spec]
- `workflow_store.py`: everything.
- `workflow.py`: `WorkflowCheckpoint`, `WorkflowPlanCheckpoint`, all of `_PlanRun`, and `WorkflowEngine.run_plan`, `revise_plan`, `reconcile_plan`.
- `_sqlite.pyi`: `AsyncSQLiteClient.__new__`, `execute_pipeline`, `fetch_value`, `close`. [^sqlite-client]
- `db/adapters/sqlite/_async.py`: `_create_client` for the `ensure_module` call shape.
- `worker.rs`: `execute_pipeline_internal` and `execute_statement`. `py_client.rs`: `extract_operations` and the Python shape of a pipeline query result.
- `sqlite-limitations.md`: single-writer and cancellation rules.

## Symbol & Signature Contracts

`workflow_store.py`, `__all__ = ("MemoryWorkflowCheckpointStore", "SQLiteWorkflowCheckpointStore", "StoredCheckpoint", "WorkflowCheckpointStore")`:

```python
class StoredCheckpoint(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    revision: int
    state: bytes
    outputs: dict[str, bytes]

class WorkflowCheckpointStore(Protocol):
    async def load(self, owner_id: str, run_id: str) -> StoredCheckpoint | None: ...
    async def compare_and_swap(
        self,
        owner_id: str,
        run_id: str,
        expected_revision: int | None,
        state: bytes,
        outputs: Mapping[str, bytes] | None = None,
    ) -> bool: ...

class MemoryWorkflowCheckpointStore:
    def __init__(self) -> None: ...

class SQLiteWorkflowCheckpointStore:
    def __init__(self, path: str | Path, *, busy_timeout_ms: int = 5000) -> None: ...
    async def aclose(self) -> None: ...
```

`workflow.py`:

```python
class WorkflowPlanCheckpoint(WorkflowCheckpoint, ...):
    def to_stored(self) -> tuple[bytes, dict[str, bytes]]: ...
    @classmethod
    def from_stored(cls, stored: "StoredCheckpoint") -> Self: ...
```

- `to_stored` returns `encode_json_bytes(msgspec.structs.replace(self, node_outputs={}))` and `{step_id: encode_json_bytes(value)}` for every output.
- `from_stored` decodes `stored.state` with `type=cls` and replaces `node_outputs` with each stored output decoded by `decode_json`.
- `_PlanRun.load(run_id)` returns `tuple[int, WorkflowPlanCheckpoint]`: the store revision and the decoded checkpoint. It keeps the `KeyError` and run-id mismatch checks.
- `_PlanRun.compare_and_swap(revision, checkpoint, changed_outputs=())` takes `revision: int | None` and the step ids whose outputs changed. It encodes state once and encodes only the named outputs.
- `finalize` callers pass the completed step id as the changed output. All other writes pass none.
- Every variable named `raw` in `workflow.py` becomes the integer revision.

SQLite statements, all parameterized:

| Purpose | Statement |
| --- | --- |
| Load | Pipeline of two queries: `SELECT revision, state FROM workflow_runs WHERE owner_id = ? AND run_id = ?` and `SELECT step_id, output FROM workflow_step_outputs WHERE owner_id = ? AND run_id = ?`. |
| Insert | `INSERT INTO workflow_runs (owner_id, run_id, revision, state) VALUES (?, ?, 1, ?) ON CONFLICT (owner_id, run_id) DO NOTHING` |
| Swap | `UPDATE workflow_runs SET revision = revision + 1, state = ? WHERE owner_id = ? AND run_id = ? AND revision = ?` |
| Output | `INSERT INTO workflow_step_outputs (owner_id, run_id, step_id, output) SELECT ?, ?, ?, ? WHERE changes() = 1 ON CONFLICT (owner_id, run_id, step_id) DO UPDATE SET output = excluded.output` |

- A write is one `execute_pipeline` call: the insert or swap first, then one output statement per changed output. The write applied when the first result row count is 1.
- The client is created on first use under a `threading.Lock`: `ensure_module("vertebra._sqlite", package="vertebra-core[sqlite]", extra="sqlite").AsyncSQLiteClient(path=str(path), wal_mode=True, synchronous="NORMAL", busy_timeout_ms=busy_timeout_ms, max_readers=2)`.
- Schema setup and migration run before the first statement of an instance. A plain `bool` records completion. The setup is idempotent, so two loops racing it is safe.
- `compare_and_swap` awaits its pipeline inside `anyio.CancelScope(shield=True)`.
- `aclose` awaits `client.close()` once and marks the store closed. Later calls raise `RuntimeError("Workflow checkpoint store is closed")`.
- `import sqlite3`, `anyio.to_thread`, and `_connection` are removed.

Migration, in this order:

1. `execute_script` with both `CREATE TABLE IF NOT EXISTS` statements from the chapter spec.
2. `fetch_value("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'workflow_checkpoints'")`. Stop when it returns nothing.
3. `fetch_value` counting rows where `CASE WHEN json_valid(CAST(checkpoint AS TEXT)) THEN json_type(CAST(checkpoint AS TEXT)) END IS NOT 'object'`. A non-zero count raises `ValueError` naming the count.
4. One `execute_pipeline` with three statements:

```sql
INSERT OR IGNORE INTO workflow_runs (owner_id, run_id, revision, state)
SELECT owner_id, run_id, 1, CAST(json_remove(CAST(checkpoint AS TEXT), '$.node_outputs') AS BLOB)
FROM workflow_checkpoints;

INSERT OR IGNORE INTO workflow_step_outputs (owner_id, run_id, step_id, output)
SELECT c.owner_id, c.run_id, j.key, CAST(CAST(c.checkpoint AS TEXT) -> j.fullkey AS BLOB)
FROM workflow_checkpoints AS c, json_each(CAST(c.checkpoint AS TEXT), '$.node_outputs') AS j;

DROP TABLE IF EXISTS workflow_checkpoints;
```

Repository rules: no inline `#` comments, Google-style docstrings, PEP 585/604/695 types, JSON through `vertebra.utils.serializers`, `msgspec.Struct(frozen=True, gc=False)` value objects, no `Native*` names, no aliases for the old signature.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| `expected_revision=None`, run absent | Inserted at revision 1; returns `True`. |
| `expected_revision=None`, run present | Returns `False`; nothing written. |
| Revision mismatch | Returns `False`; state and output rows unchanged. |
| Unknown run with an integer revision | Returns `False`. |
| Two stores on one file swap from the same revision | Exactly one returns `True`. |
| Lost swap that carried outputs | No output row is inserted or updated. |
| Swap with three outputs | All three rows are written with the header. |
| Empty `state` or empty output bytes | Stored and returned as empty bytes. |
| Same run id under two owners | Independent revisions and outputs. |
| Caller cancelled during a swap | The swap result is still observed; the cancellation is delivered after. |
| Writer lock held past `busy_timeout_ms` | The native `OperationalError` propagates. |
| `vertebra-sqlite` not installed | `MissingDependencyError` naming the `sqlite` extra, on first use. |
| `path=":memory:"` | `ValueError` in the constructor, as today. |
| Old table with a non-object blob | `ValueError`; `workflow_checkpoints` is untouched; no new rows. |
| Old table already migrated by another instance | Second run copies nothing and drops nothing. |
| Old checkpoint without `node_outputs` | Migrated with no output rows. |
| Output key containing a dot or quote | Migrated under the exact key, through `fullkey`. |

## Public-Seam Test Blueprint

Rewrite `test_workflow_store.py` on the new contract, parametrized over memory and SQLite:

1. `test_checkpoint_swap_is_revisioned_atomic_and_owner_scoped` — insert, duplicate insert, other owner, two concurrent swaps from revision 1 through two store instances, unknown run, and a final swap from the winning revision.
2. `test_lost_swap_writes_no_outputs` — two swaps from one revision carry different outputs for the same step. Assert the stored output is the winner's and the loser added no row.
3. `test_swap_writes_only_named_outputs` — outputs for `a` then `b`; assert both load, `a` unchanged.
4. `test_swap_with_several_outputs_is_atomic` — three outputs in one swap.

SQLite only:

5. `test_sqlite_store_reuses_one_client` — count `AsyncSQLiteClient` constructions through a wrapped `ensure_module` result across 50 operations. Assert one.
6. `test_sqlite_store_migrates_checkpoint_table` — build the old table with stdlib `sqlite3` in the test, holding a plan checkpoint with outputs keyed `plain`, `with.dot`, and `quo"te`, and values of each JSON type. Open the store. Assert `WorkflowPlanCheckpoint.from_stored` equals the original, revision is 1, and the old table is gone.
7. `test_sqlite_store_refuses_to_migrate_foreign_blobs` — an old row holding `b"initial"` raises `ValueError` and leaves the old table in place.
8. `test_sqlite_store_closes` — `aclose` then `load` raises `RuntimeError`.

`test_workflow_planning.py`: replace `store.compare_and_swap("orders:alice", "crash", None, checkpoint.to_bytes())` with the two values from `checkpoint.to_stored()`, and `WorkflowPlanCheckpoint.from_bytes(stored)` with `from_stored(stored)`. Close each SQLite store the test opens. No assertion on lease, reservation, or status changes.

## Verification

If `uv run --no-sync python -c "import vertebra._sqlite"` fails, run `make dev` once.

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_workflow_store.py src/py/tests/unit/agent/test_workflow_planning.py -q
uv run --no-sync ruff check src/py/vertebra/agent/workflow_store.py src/py/vertebra/agent/workflow.py src/py/tests/unit/agent/test_workflow_store.py src/py/tests/unit/agent/test_workflow_planning.py
uv run --no-sync mypy src/py/vertebra/agent/workflow_store.py src/py/vertebra/agent/workflow.py
```

Measurement script, before and after, from the scratch directory:

- Time 2,000 `load` calls and 2,000 swaps of a 2 KiB state on a temp file, per operation.
- Run a 200-step linear plan of side-effect-free actions with 4 KiB outputs through a wrapper store that sums `len(state)` and output bytes passed to `compare_and_swap`.

## Acceptance Criteria

- `grep -n "sqlite3\|to_thread" src/py/vertebra/agent/workflow_store.py` prints nothing.
- Per-operation `load` and swap latency are each at least 3 times lower than before. The brief measured 217 µs and 565 µs with a connection per call.
- Bytes written for the 200-step plan are at least 20 times lower than before, and each output's bytes are written once. The brief measured 265 MB.
- Before and after numbers are recorded under Notes & Discoveries.
- All eight store tests pass, and `test_workflow_planning.py` passes with only the store-seeding and decode lines changed.

## Notes & Discoveries

- **No migration.** By coordinator decision the store creates `workflow_runs` and `workflow_step_outputs` only. `workflow_store.py` is absent from `origin/main`, so no released database holds `workflow_checkpoints`. A file that has that table is opened normally and the table is neither read nor dropped. Blueprint tests 6 and 7 and the migration edge-case rows do not apply; `test_workflow_store.py` holds four contract tests on both backends plus `test_sqlite_store_reuses_one_client` and `test_sqlite_store_closes`.
- **`changes()` guard holds.** `test_lost_swap_writes_no_outputs` passes on SQLite for a lost race, a stale revision that follows a successful write on the same connection, a duplicate insert, and an unknown run. No token column is needed.
- **Pipeline result shape.** `PipelineResultItem::Query` converts through `QueryResult::to_py_dicts`, so a query operation yields `list[dict[str, Any]]` keyed by column name, and a non-query operation yields the `sqlite3_changes()` integer. `load` reads `runs[0]["revision"]` and `row["step_id"]`.
- **`load` runs on the writer.** `execute_pipeline` always dispatches through `dispatch_write` and `BEGIN IMMEDIATE`, so the two reader connections serve nothing for this store and a load waits behind a concurrent swap.
- **Local names.** `_PlanRun.compare_and_swap` takes `revision` as specified. Locals and the `_execute` and `_get_approval` parameters are named `store_revision`, because `revise_plan` also handles the plan revision.
- **Changed outputs.** `_commit_outcome` and `reconcile_plan` pass `(step_id,)` only when the outcome is `completed`; other outcomes store no output for the step.
- **Bytes written, 200-step linear plan with 4 KiB outputs** (`scratchpad/t07_measure.py`): before 172.29 MB in 401 writes; after 8.87 MB (8.05 MB state, 0.82 MB outputs, each output written once). The ratio is 19.4, under the 20 in the acceptance criteria. The rest is the plan document repeated in every state write, about 20 KB by 401 writes.
- **Latency, 2,000 operations of a 2 KiB state** (`scratchpad/t07old/latency.py`, old store from `HEAD` and new store run back to back, eight rounds). The host ran other builds at a load average above 50, so rounds vary widely. The five quiet rounds: `load` 189 to 373 µs before and 88 to 101 µs after; swap 521 to 635 µs before and 101 to 119 µs after. Swap is about 5 times lower. `load` is about 2.1 times lower, under the 3 in the acceptance criteria. A bare `fetch_value("SELECT 1")` on the same client cost about 100 µs under that load, so the native awaitable crossing sets the floor for `load`, not the statement shape.

- Bytes written are met through t08: 172.29 MB before and 1.24 MB after, 139 times lower, with each output written once.
- Remaining: per-operation `load` latency is 2.1 times lower, short of the 3 times bound, measured at load average above 50 where a bare `SELECT 1` costs about 100 µs. t08 moves `load` to one `fetch_rows` call on a reader connection. Re-run `scratchpad/t07old/latency.py` against the current store on a quiet host and record `load` and swap latency here. The store code is in `b45d97e1` and `86c4f6f8`.

[^chapter-spec]: [Chapter spec](../spec.md), section 2.6.
[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 6 items 5 and 6.
[^sqlite-client]: `src/py/vertebra/_sqlite.pyi` — `AsyncSQLiteClient`.
