"""Workflow checkpoint persistence, revisions, and owner isolation."""

from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import anyio
import pytest

from vertebra.agent import (
    AgentContext,
    CallerIdentity,
    Tool,
    WorkflowAction,
    WorkflowEngine,
    WorkflowPlan,
    WorkflowPlanCheckpoint,
    WorkflowPlanStep,
    workflow_store,
)
from vertebra.agent.workflow_store import (
    MemoryWorkflowCheckpointStore,
    SQLiteWorkflowCheckpointStore,
    StoredCheckpoint,
    WorkflowCheckpointStore,
)
from vertebra.db import OperationalError
from vertebra.utils.module_loader import ensure_module

backends = pytest.mark.parametrize("persistent", [False, True], ids=["memory", "sqlite"])


@asynccontextmanager
async def open_stores(
    tmp_path: Path,
    persistent: bool,
    *,
    clock: Callable[[], float] | None = None,
) -> AsyncGenerator[tuple[MemoryWorkflowCheckpointStore | SQLiteWorkflowCheckpointStore, ...]]:
    """Yield two handles on one checkpoint database, closing native clients on exit."""
    if not persistent:
        memory = MemoryWorkflowCheckpointStore() if clock is None else MemoryWorkflowCheckpointStore(clock=clock)
        yield memory, memory
        return
    path = tmp_path / "workflows.db"
    stores = (
        (SQLiteWorkflowCheckpointStore(path), SQLiteWorkflowCheckpointStore(path))
        if clock is None
        else (SQLiteWorkflowCheckpointStore(path, clock=clock), SQLiteWorkflowCheckpointStore(path, clock=clock))
    )
    try:
        yield stores
    finally:
        for store in stores:
            await store.aclose()


async def race(
    stores: tuple[WorkflowCheckpointStore, ...], revision: int, writes: list[tuple[bytes, dict[str, bytes]]]
) -> list[bool]:
    """Swap one run from the same revision through each store handle at once."""
    applied = [False] * len(writes)

    async def swap(index: int) -> None:
        state, outputs = writes[index]
        applied[index] = await stores[index].compare_and_swap("owner", "run", revision, state, outputs)

    async with anyio.create_task_group() as group:
        for index in range(len(writes)):
            group.start_soon(swap, index)
    return applied


@pytest.mark.anyio
@backends
async def test_checkpoint_swap_is_revisioned_atomic_and_owner_scoped(tmp_path: Path, persistent: bool) -> None:
    async with open_stores(tmp_path, persistent) as (store, competing_store):
        assert await store.load("owner", "run") is None
        assert await store.compare_and_swap("owner", "run", None, b"initial")
        assert not await store.compare_and_swap("owner", "run", None, b"duplicate")
        assert await store.compare_and_swap("other-owner", "run", None, b"other", {"step": b'"theirs"'})
        assert await store.load("owner", "run") == StoredCheckpoint(revision=1, state=b"initial", outputs={})

        states = [b"\x00first", b"\x00second"]
        applied = await race((store, competing_store), 1, [(state, {}) for state in states])
        assert sorted(applied) == [False, True]
        winner = StoredCheckpoint(revision=2, state=states[applied.index(True)], outputs={})
        assert await competing_store.load("owner", "run") == winner

        assert not await store.compare_and_swap("owner", "unknown-run", 1, b"missing")
        assert await store.load("owner", "unknown-run") is None
        assert not await store.compare_and_swap("owner", "run", 1, b"stale")
        assert await store.compare_and_swap("owner", "run", 2, b"")
        assert await competing_store.load("owner", "run") == StoredCheckpoint(revision=3, state=b"", outputs={})
        assert await store.load("other-owner", "run") == StoredCheckpoint(
            revision=1, state=b"other", outputs={"step": b'"theirs"'}
        )


@pytest.mark.anyio
@backends
async def test_lost_swap_writes_no_outputs(tmp_path: Path, persistent: bool) -> None:
    async with open_stores(tmp_path, persistent) as (store, competing_store):
        assert await store.compare_and_swap("owner", "run", None, b"initial")
        writes = [
            (b"first", {"step": b'"first"', "only-first": b"1"}),
            (b"second", {"step": b'"second"', "only-second": b"2"}),
        ]
        applied = await race((store, competing_store), 1, writes)
        assert sorted(applied) == [False, True]
        state, outputs = writes[applied.index(True)]
        winner = StoredCheckpoint(revision=2, state=state, outputs=outputs)
        assert await store.load("owner", "run") == winner

        assert not await store.compare_and_swap("owner", "run", 1, b"stale", {"step": b'"stale"', "stale": b"0"})
        assert not await store.compare_and_swap("owner", "run", None, b"again", {"step": b'"again"', "again": b"0"})
        assert not await store.compare_and_swap("owner", "absent", 1, b"absent", {"step": b'"absent"'})
        assert await competing_store.load("owner", "run") == winner
        assert await store.load("owner", "absent") is None


@pytest.mark.anyio
@backends
async def test_swap_writes_only_named_outputs(tmp_path: Path, persistent: bool) -> None:
    async with open_stores(tmp_path, persistent) as (store, competing_store):
        assert await store.compare_and_swap("owner", "run", None, b"one", {"a": b'{"n":1}'})
        assert await store.compare_and_swap("owner", "run", 1, b"two", {"b": b"[2]"})
        assert await store.compare_and_swap("owner", "run", 2, b"three")
        assert await competing_store.load("owner", "run") == StoredCheckpoint(
            revision=3, state=b"three", outputs={"a": b'{"n":1}', "b": b"[2]"}
        )
        assert await store.compare_and_swap("owner", "run", 3, b"four", {"a": b"null"})
        loaded = await competing_store.load("owner", "run")
        assert loaded is not None
        assert loaded.outputs == {"a": b"null", "b": b"[2]"}


@pytest.mark.anyio
@backends
async def test_swap_with_several_outputs_is_atomic(tmp_path: Path, persistent: bool) -> None:
    async with open_stores(tmp_path, persistent) as (store, competing_store):
        outputs = {"a": b'"x"', "with.dot": b"", 'quo"te': b"\x00\xff"}
        assert await store.compare_and_swap("owner", "run", None, b"initial")
        assert await store.compare_and_swap("owner", "run", 1, b"next", outputs)
        assert await competing_store.load("owner", "run") == StoredCheckpoint(
            revision=2, state=b"next", outputs=outputs
        )
        assert await store.compare_and_swap("other-owner", "run", None, b"other", outputs)
        assert await store.load("other-owner", "run") == StoredCheckpoint(revision=1, state=b"other", outputs=outputs)


@pytest.mark.anyio
@backends
async def test_plan_is_replaced_only_by_an_applied_write_that_names_one(tmp_path: Path, persistent: bool) -> None:
    async with open_stores(tmp_path, persistent) as (store, competing_store):
        assert await store.compare_and_swap("owner", "run", None, b"one", {"a": b"1"}, b"first plan")
        assert await store.compare_and_swap("owner", "run", 1, b"two", {"b": b"2"})
        assert await competing_store.load("owner", "run") == StoredCheckpoint(
            revision=2, state=b"two", outputs={"a": b"1", "b": b"2"}, plan=b"first plan"
        )
        assert not await store.compare_and_swap("owner", "run", 1, b"stale", None, b"stale plan")
        assert not await store.compare_and_swap("owner", "run", None, b"again", None, b"duplicate plan")
        assert not await store.compare_and_swap("owner", "absent", 1, b"absent", None, b"orphan plan")
        assert await store.load("owner", "absent") is None
        assert await competing_store.compare_and_swap("owner", "run", 2, b"three", {"c": b"3"}, b"second plan")
        assert await store.load("owner", "run") == StoredCheckpoint(
            revision=3, state=b"three", outputs={"a": b"1", "b": b"2", "c": b"3"}, plan=b"second plan"
        )
        assert await store.compare_and_swap("owner", "run", 3, b"four", None, b"")
        assert await store.load("owner", "run") == StoredCheckpoint(
            revision=4, state=b"four", outputs={"a": b"1", "b": b"2", "c": b"3"}
        )
        assert await store.compare_and_swap("other-owner", "run", None, b"other", None, b"their plan")
        assert await store.load("other-owner", "run") == StoredCheckpoint(
            revision=1, state=b"other", outputs={}, plan=b"their plan"
        )


@pytest.mark.anyio
async def test_sqlite_load_takes_no_write_lock(tmp_path: Path) -> None:
    path = tmp_path / "workflows.db"
    store = SQLiteWorkflowCheckpointStore(path, busy_timeout_ms=50)
    assert await store.compare_and_swap("owner", "run", None, b"state", {"step": b"1"}, b"plan")
    native = ensure_module("vertebra._sqlite")
    writer = native.AsyncSQLiteClient(path=str(path), wal_mode=True, busy_timeout_ms=50)
    await writer.begin("IMMEDIATE")
    try:
        await writer.execute(
            "UPDATE workflow_runs SET revision = 9, state = ? WHERE owner_id = ? AND run_id = ?",
            (b"uncommitted", "owner", "run"),
        )
        with anyio.fail_after(30):
            assert await store.load("owner", "run") == StoredCheckpoint(
                revision=1, state=b"state", outputs={"step": b"1"}, plan=b"plan"
            )
            assert await store.load("owner", "absent") is None
        with pytest.raises(OperationalError, match="locked"):
            await store.compare_and_swap("owner", "run", 1, b"blocked")
    finally:
        await writer.rollback()
        await writer.close()
    assert await store.compare_and_swap("owner", "run", 1, b"next")
    await store.aclose()


@pytest.mark.anyio
async def test_sqlite_store_reuses_one_client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    native = ensure_module("vertebra._sqlite")
    constructed: list[Any] = []

    def construct(**options: Any) -> Any:
        constructed.append(options)
        return native.AsyncSQLiteClient(**options)

    monkeypatch.setattr(workflow_store, "ensure_module", lambda *_, **__: SimpleNamespace(AsyncSQLiteClient=construct))
    store = SQLiteWorkflowCheckpointStore(tmp_path / "workflows.db", busy_timeout_ms=250)
    assert constructed == []
    assert await store.compare_and_swap("owner", "run", None, b"0")
    for revision in range(1, 26):
        loaded = await store.load("owner", "run")
        assert loaded is not None and loaded.revision == revision
        assert await store.compare_and_swap("owner", "run", revision, b"%d" % revision, {"step": b"%d" % revision})
    await store.aclose()
    assert [(options["path"], options["busy_timeout_ms"]) for options in constructed] == [
        (str(tmp_path / "workflows.db"), 250)
    ]


@pytest.mark.anyio
async def test_sqlite_store_closes(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="MemoryWorkflowCheckpointStore"):
        SQLiteWorkflowCheckpointStore(":memory:")
    path = tmp_path / "workflows.db"
    store = SQLiteWorkflowCheckpointStore(path)
    assert await store.compare_and_swap("owner", "run", None, b"kept", {"step": b"1"})
    await store.aclose()
    await store.aclose()
    with pytest.raises(RuntimeError, match="Workflow checkpoint store is closed"):
        await store.load("owner", "run")
    with pytest.raises(RuntimeError, match="Workflow checkpoint store is closed"):
        await store.compare_and_swap("owner", "run", 1, b"late")

    reopened = SQLiteWorkflowCheckpointStore(path)
    assert await reopened.load("owner", "run") == StoredCheckpoint(revision=1, state=b"kept", outputs={"step": b"1"})
    await reopened.aclose()
    unused = SQLiteWorkflowCheckpointStore(tmp_path / "unused.db")
    await unused.aclose()
    assert not (tmp_path / "unused.db").exists()


@pytest.mark.anyio
async def test_sqlite_store_initializes_schema_once_under_concurrency(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    native = ensure_module("vertebra._sqlite")
    real_client = native.AsyncSQLiteClient(path=str(tmp_path / "concurrent.db"), wal_mode=True, busy_timeout_ms=250)
    script_calls = 0
    original_execute_script = real_client.execute_script
    entered = anyio.Event()
    release = anyio.Event()

    async def counting_execute_script(sql: str) -> None:
        nonlocal script_calls
        script_calls += 1
        entered.set()
        await release.wait()
        await original_execute_script(sql)

    wrapped = SimpleNamespace(
        execute_script=counting_execute_script,
        fetch_rows=real_client.fetch_rows,
        execute=real_client.execute,
        execute_pipeline=real_client.execute_pipeline,
        close=real_client.close,
    )
    monkeypatch.setattr(
        workflow_store,
        "ensure_module",
        lambda *_, **__: SimpleNamespace(AsyncSQLiteClient=lambda **__: wrapped),
    )

    store = SQLiteWorkflowCheckpointStore(tmp_path / "concurrent.db")
    results: list[Any] = []

    async def call_load(idx: int) -> None:
        results.append(("load", idx, await store.load("owner", f"missing-{idx}")))

    async def call_swap(idx: int) -> None:
        results.append(("swap", idx, await store.compare_and_swap("owner", f"run-{idx}", None, b"s")))

    async def controller() -> None:
        await entered.wait()
        await anyio.sleep(0.01)
        release.set()

    try:
        async with anyio.create_task_group() as group:
            for idx in range(4):
                group.start_soon(call_load, idx)
                group.start_soon(call_swap, idx)
            group.start_soon(controller)
    finally:
        await store.aclose()

    assert script_calls == 1
    assert len(results) == 8
    monkeypatch.undo()
    verify_store = SQLiteWorkflowCheckpointStore(tmp_path / "concurrent.db")
    try:
        assert sorted(await verify_store.list_runs("owner")) == [
            "run-0",
            "run-1",
            "run-2",
            "run-3",
        ]
    finally:
        await verify_store.aclose()


@pytest.mark.anyio
async def test_sqlite_store_aclose_drains_inflight_operations(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    native = ensure_module("vertebra._sqlite")
    real_client = native.AsyncSQLiteClient(path=str(tmp_path / "drain.db"), wal_mode=True, busy_timeout_ms=250)
    await real_client.execute_script(workflow_store._SCHEMA)
    fetch_entered = anyio.Event()
    fetch_release = anyio.Event()
    closed = False

    async def slow_fetch_rows(sql: str, params: Any = ()) -> Any:
        if "workflow_runs" in sql and "SELECT 0" in sql:
            fetch_entered.set()
            await fetch_release.wait()
        return await real_client.fetch_rows(sql, params)

    async def tracked_close() -> None:
        nonlocal closed
        closed = True
        await real_client.close()

    wrapped = SimpleNamespace(
        execute_script=real_client.execute_script,
        fetch_rows=slow_fetch_rows,
        execute=real_client.execute,
        execute_pipeline=real_client.execute_pipeline,
        close=tracked_close,
    )
    monkeypatch.setattr(
        workflow_store,
        "ensure_module",
        lambda *_, **__: SimpleNamespace(AsyncSQLiteClient=lambda **__: wrapped),
    )

    store = SQLiteWorkflowCheckpointStore(tmp_path / "drain.db")
    loaded: list[StoredCheckpoint | None] = []
    close_finished = False

    async def do_load() -> None:
        loaded.append(await store.load("owner", "absent"))

    async def do_close() -> None:
        nonlocal close_finished
        await fetch_entered.wait()
        await store.aclose()
        close_finished = True

    async with anyio.create_task_group() as group:
        group.start_soon(do_load)
        group.start_soon(do_close)
        await fetch_entered.wait()
        await anyio.sleep(0.01)
        assert not closed
        assert not close_finished
        with pytest.raises(RuntimeError, match="Workflow checkpoint store is closed"):
            await store.load("owner", "late")
        fetch_release.set()

    assert loaded == [None]
    assert closed is True
    assert close_finished is True


@pytest.mark.anyio
async def test_sqlite_store_migrates_legacy_table_without_metadata_columns(tmp_path: Path) -> None:
    path = tmp_path / "legacy.db"
    native = ensure_module("vertebra._sqlite")
    legacy = native.AsyncSQLiteClient(path=str(path), wal_mode=True, busy_timeout_ms=250)
    await legacy.execute_script(
        """
        CREATE TABLE workflow_runs (
            owner_id TEXT NOT NULL,
            run_id TEXT NOT NULL,
            revision INTEGER NOT NULL,
            state BLOB NOT NULL,
            PRIMARY KEY (owner_id, run_id)
        ) WITHOUT ROWID;
        CREATE TABLE workflow_plans (
            owner_id TEXT NOT NULL,
            run_id TEXT NOT NULL,
            plan BLOB NOT NULL,
            PRIMARY KEY (owner_id, run_id)
        ) WITHOUT ROWID;
        CREATE TABLE workflow_step_outputs (
            owner_id TEXT NOT NULL,
            run_id TEXT NOT NULL,
            step_id TEXT NOT NULL,
            output BLOB NOT NULL,
            PRIMARY KEY (owner_id, run_id, step_id)
        ) WITHOUT ROWID;
        INSERT INTO workflow_runs (owner_id, run_id, revision, state) VALUES ('owner', 'legacy-run', 1, X'61');
        INSERT INTO workflow_step_outputs (owner_id, run_id, step_id, output) VALUES ('owner', 'legacy-run', 's1', X'62');
        """
    )
    await legacy.close()

    now = [1_000.0]
    store = SQLiteWorkflowCheckpointStore(path, clock=lambda: now[0])
    try:
        loaded = await store.load("owner", "legacy-run")
        assert loaded == StoredCheckpoint(revision=1, state=b"a", outputs={"s1": b"b"})
        assert await store.list_runs("owner") == ("legacy-run",)
        assert await store.prune_expired(max_age_seconds=60.0, now_ms=1_030_000) == 0
        now[0] += 50.0
        assert await store.compare_and_swap("owner", "fresh-run", None, b"new")
        assert await store.prune_expired(max_age_seconds=60.0, now_ms=1_065_000) == 1
        assert await store.list_runs("owner") == ("fresh-run",)

        client = await store._ready_client()
        await client.execute("UPDATE workflow_runs SET updated_at_ms = 0 WHERE run_id = ?", ("fresh-run",))
        assert await store.prune_expired(max_age_seconds=60.0, now_ms=2_000_000) == 0
        assert await store.list_runs("owner") == ("fresh-run",)
    finally:
        await store.aclose()


@pytest.mark.anyio
async def test_workflow_engine_resumes_migrated_legacy_sqlite_run(tmp_path: Path) -> None:
    """Verify WorkflowEngine.resume_plan preserves and completes a migrated legacy SQLite run."""
    path = tmp_path / "legacy-resume.db"
    context = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="acme"))
    actions = {"step_op": WorkflowAction(tool=Tool(lambda: "done", name="step_op"), version="1", side_effecting=False)}
    plan = WorkflowPlan(name="legacy_plan", steps=(WorkflowPlanStep(id="s1", action="step_op"),))
    checkpoint = WorkflowPlanCheckpoint(
        run_id="legacy-resume-1",
        workflow_name=plan.name,
        plan=plan,
        action_versions={"s1": "1"},
        status="running",
    )
    state_blob, _, plan_blob = checkpoint.to_stored()
    assert plan_blob is not None

    native = ensure_module("vertebra._sqlite")
    legacy = native.AsyncSQLiteClient(path=str(path), wal_mode=True, busy_timeout_ms=250)
    await legacy.execute_script(
        """
        CREATE TABLE workflow_runs (
            owner_id TEXT NOT NULL,
            run_id TEXT NOT NULL,
            revision INTEGER NOT NULL,
            state BLOB NOT NULL,
            PRIMARY KEY (owner_id, run_id)
        ) WITHOUT ROWID;
        CREATE TABLE workflow_plans (
            owner_id TEXT NOT NULL,
            run_id TEXT NOT NULL,
            plan BLOB NOT NULL,
            PRIMARY KEY (owner_id, run_id)
        ) WITHOUT ROWID;
        CREATE TABLE workflow_step_outputs (
            owner_id TEXT NOT NULL,
            run_id TEXT NOT NULL,
            step_id TEXT NOT NULL,
            output BLOB NOT NULL,
            PRIMARY KEY (owner_id, run_id, step_id)
        ) WITHOUT ROWID;
        """
    )
    await legacy.execute(
        "INSERT INTO workflow_runs (owner_id, run_id, revision, state) VALUES (?, ?, 1, ?)",
        ("acme:alice", "legacy-resume-1", state_blob),
    )
    await legacy.execute(
        "INSERT INTO workflow_plans (owner_id, run_id, plan) VALUES (?, ?, ?)",
        ("acme:alice", "legacy-resume-1", plan_blob),
    )
    await legacy.close()

    store = SQLiteWorkflowCheckpointStore(path)
    try:
        engine = WorkflowEngine(store_ttl_seconds=60)
        resumed = await engine.resume_plan("legacy-resume-1", actions=actions, store=store, context=context)
        assert resumed.status == "completed"
        assert resumed.node_outputs == {"s1": "done"}
    finally:
        await store.aclose()


@pytest.mark.anyio
@backends
async def test_checkpoint_list_runs_delete_and_prune_expired(tmp_path: Path, persistent: bool) -> None:
    now = [1_000.0]
    async with open_stores(tmp_path, persistent, clock=lambda: now[0]) as (store, peer):
        assert await store.list_runs("alice") == ()
        assert await store.delete("alice", "missing") is False

        assert await store.compare_and_swap("alice", "run-a", None, b"a1", {"s1": b"out-a"}, b"plan-a")
        now[0] += 10.0
        assert await store.compare_and_swap("alice", "run-b", None, b"b1", {"s1": b"out-b"}, ttl_seconds=5.0)
        now[0] += 10.0
        assert await store.compare_and_swap("alice", "run-c", None, b"c1", {"s1": b"out-c"})
        assert await store.compare_and_swap("bob", "run-a", None, b"bob1", {"s1": b"out-bob"})

        assert await peer.list_runs("alice") == ("run-c", "run-b", "run-a")
        assert await peer.list_runs("alice", limit=2) == ("run-c", "run-b")
        assert await peer.list_runs("bob") == ("run-a",)

        assert await store.delete("alice", "run-c") is True
        assert await store.delete("alice", "run-c") is False
        assert await peer.load("alice", "run-c") is None
        assert await peer.list_runs("alice") == ("run-b", "run-a")
        assert await peer.load("bob", "run-a") == StoredCheckpoint(
            revision=1, state=b"bob1", outputs={"s1": b"out-bob"}
        )

        assert await store.prune_expired(max_age_seconds=15.0) == 2
        assert await peer.load("alice", "run-a") is None
        assert await peer.load("alice", "run-b") is None
        assert await peer.list_runs("alice") == ()
        assert await peer.list_runs("bob") == ("run-a",)
        assert await peer.load("bob", "run-a") == StoredCheckpoint(
            revision=1, state=b"bob1", outputs={"s1": b"out-bob"}
        )
        assert await store.compare_and_swap("alice", "run-a", None, b"reborn")
        assert await peer.load("alice", "run-a") == StoredCheckpoint(revision=1, state=b"reborn", outputs={}, plan=b"")
