"""Workflow checkpoint persistence, revisions, and owner isolation."""

import asyncio
import hashlib
import time
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import msgspec
import pytest

from tests._support.http import YieldingCacheStore
from vertebra.agent import AgentContext, CallerIdentity, Tool, WorkflowEngine, workflow_store
from vertebra.agent.workflow import WorkflowAction, WorkflowPlan, WorkflowPlanCheckpoint, WorkflowPlanStep
from vertebra.agent.workflow_store import (
    CacheWorkflowCheckpointStore,
    MemoryWorkflowCheckpointStore,
    SQLiteWorkflowCheckpointStore,
    StoredCheckpoint,
    WorkflowCheckpointStore,
)
from vertebra.cache import CLAIM_LEASE_S, CLAIM_WRITE_WINDOW_S, AsyncCacheStore, SyncCacheStore, claim_revision
from vertebra.cache import lease as cache_lease
from vertebra.db import OperationalError
from vertebra.utils.concurrency import TaskGroup
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import encode_json_bytes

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

    async with TaskGroup() as group:
        for index in range(len(writes)):
            group.start_soon(swap, index)
    return applied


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


async def test_sqlite_load_takes_no_write_lock(tmp_path: Path) -> None:
    path = tmp_path / "workflows.db"
    store = SQLiteWorkflowCheckpointStore(path, busy_timeout_ms=50)
    assert await store.compare_and_swap("owner", "run", None, b"state", {"step": b"1"}, b"plan")
    native = ensure_module("vertebra.db.adapters.sqlite._native")
    writer = native.AsyncSQLiteClient(path=str(path), wal_mode=True, busy_timeout_ms=50)
    await writer.begin("IMMEDIATE")
    try:
        await writer.execute(
            "UPDATE workflow_runs SET revision = 9, state = ? WHERE owner_id = ? AND run_id = ?",
            (b"uncommitted", "owner", "run"),
        )
        async with asyncio.timeout(30):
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


async def test_sqlite_store_reuses_one_client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    native = ensure_module("vertebra.db.adapters.sqlite._native")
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


async def test_sqlite_store_initializes_schema_once_under_concurrency(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    native = ensure_module("vertebra.db.adapters.sqlite._native")
    real_client = native.AsyncSQLiteClient(path=str(tmp_path / "concurrent.db"), wal_mode=True, busy_timeout_ms=250)
    script_calls = 0
    original_execute_script = real_client.execute_script
    entered = asyncio.Event()
    release = asyncio.Event()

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
        await asyncio.sleep(0.01)
        release.set()

    try:
        async with TaskGroup() as group:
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


async def test_sqlite_store_aclose_drains_inflight_operations(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    native = ensure_module("vertebra.db.adapters.sqlite._native")
    real_client = native.AsyncSQLiteClient(path=str(tmp_path / "drain.db"), wal_mode=True, busy_timeout_ms=250)
    await real_client.execute_script(workflow_store._SCHEMA)
    fetch_entered = asyncio.Event()
    fetch_release = asyncio.Event()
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

    async with TaskGroup() as group:
        group.start_soon(do_load)
        group.start_soon(do_close)
        await fetch_entered.wait()
        await asyncio.sleep(0.01)
        assert not closed
        assert not close_finished
        with pytest.raises(RuntimeError, match="Workflow checkpoint store is closed"):
            await store.load("owner", "late")
        fetch_release.set()

    assert loaded == [None]
    assert closed is True
    assert close_finished is True


async def test_sqlite_store_migrates_legacy_table_without_metadata_columns(tmp_path: Path) -> None:
    path = tmp_path / "legacy.db"
    native = ensure_module("vertebra.db.adapters.sqlite._native")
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

    native = ensure_module("vertebra.db.adapters.sqlite._native")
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


class _HookedCacheStore(YieldingCacheStore):
    """Memory cache store that runs optional hooks around cache operations for lease testing."""

    def __init__(self, url: str = "memory://", **kwargs: Any) -> None:
        super().__init__(url, **kwargs)
        self.set_calls = 0
        self.on_get: Callable[[str, bytes | None, int], Awaitable[bytes | None]] | None = None
        self.on_set: Callable[[str, bytes, float | None, int], Awaitable[None]] | None = None
        self._get_count = 0

    async def get(self, key: str) -> bytes | None:
        value = await super().get(key)
        self._get_count += 1
        if self.on_get is not None:
            return await self.on_get(key, value, self._get_count)
        return value

    async def set(self, key: str, value: bytes, *, ttl: float | None = None) -> None:
        self.set_calls += 1
        await super().set(key, value, ttl=ttl)
        if self.on_set is not None:
            await self.on_set(key, value, ttl, self.set_calls)


def test_cache_lease_constants_and_exports() -> None:
    """Verify claim_revision and both CLAIM constants live in vertebra.cache.lease and export from vertebra.cache."""
    assert cache_lease.CLAIM_LEASE_S == 5.0
    assert cache_lease.CLAIM_WRITE_WINDOW_S == 2.5
    assert CLAIM_LEASE_S is cache_lease.CLAIM_LEASE_S
    assert CLAIM_WRITE_WINDOW_S is cache_lease.CLAIM_WRITE_WINDOW_S
    assert claim_revision is cache_lease.claim_revision


async def test_cache_checkpoint_store_race_and_partial_updates() -> None:
    """Two clients racing insert then update over YieldingCacheStore elect one winner and preserve untouched fields."""
    shared = YieldingCacheStore("memory://", key_prefix="shared:")
    store_a = CacheWorkflowCheckpointStore(shared)
    store_b = CacheWorkflowCheckpointStore(shared)
    try:
        inserts = await race((store_a, store_b), 0, [])
        assert inserts == []

        insert_outcomes = [False, False]

        async def insert_at(index: int, client: CacheWorkflowCheckpointStore, state: bytes) -> None:
            insert_outcomes[index] = await client.compare_and_swap(
                "owner",
                "run",
                None,
                state,
                {"init": b'"ok"'},
                b"initial-plan",
            )

        async with TaskGroup() as group:
            group.start_soon(insert_at, 0, store_a, b"\x00init-a")
            group.start_soon(insert_at, 1, store_b, b"\x00init-b")
        assert sorted(insert_outcomes) == [False, True]
        winning_insert = b"\x00init-a" if insert_outcomes[0] else b"\x00init-b"
        assert await store_a.load("owner", "run") == StoredCheckpoint(
            revision=1,
            state=winning_insert,
            outputs={"init": b'"ok"'},
            plan=b"initial-plan",
        )

        writes = [
            (b"\x00next-a", {"step_a": b'"a"', "shared": b"1"}),
            (b"\x00next-b", {"step_b": b'"b"', "shared": b"2"}),
        ]
        applied = await race((store_a, store_b), 1, writes)
        assert sorted(applied) == [False, True]
        win_state, win_outputs = writes[applied.index(True)]
        expected_outputs = {"init": b'"ok"', **win_outputs}
        assert await store_b.load("owner", "run") == StoredCheckpoint(
            revision=2,
            state=win_state,
            outputs=expected_outputs,
            plan=b"initial-plan",
        )

        assert await store_a.compare_and_swap("owner", "run", 2, b"three", {"step_c": b"\x00\xff"}, b"new-plan")
        assert await store_b.load("owner", "run") == StoredCheckpoint(
            revision=3,
            state=b"three",
            outputs={**expected_outputs, "step_c": b"\x00\xff"},
            plan=b"new-plan",
        )
        assert await store_b.compare_and_swap("owner", "run", 3, b"four", None, b"")
        assert await store_a.load("owner", "run") == StoredCheckpoint(
            revision=4,
            state=b"four",
            outputs={**expected_outputs, "step_c": b"\x00\xff"},
            plan=b"",
        )
    finally:
        await store_a.aclose()
        await store_b.aclose()
        await shared.aclose()


@pytest.mark.parametrize(
    ("store_prefix", "cp_prefix", "expected_relative"),
    [
        ("vtb:cache:", "vtb:workflow:cp:", "vtb:workflow:cp:"),
        ("app:", "app:cp:", "cp:"),
        ("app:cp:", "app:cp:", ""),
    ],
    ids=["unrelated-prefix", "nested-prefix", "equal-prefix"],
)
async def test_cache_checkpoint_store_key_prefix_and_owner_isolation(
    store_prefix: str,
    cp_prefix: str,
    expected_relative: str,
) -> None:
    """Verify resolve_relative_key_prefix, SHA-256 JSON [owner_id, run_id] keys, and stale-revision refusal."""
    backend = AsyncCacheStore("memory://", key_prefix=store_prefix)
    store = CacheWorkflowCheckpointStore(backend, key_prefix=cp_prefix)
    assert await store.compare_and_swap("a:b", "c", None, b"first", {"s": b"1"}, b"plan-1")
    assert await store.compare_and_swap("a", "b:c", None, b"second", {"s": b"2"}, b"plan-2")

    digest_one = hashlib.sha256(encode_json_bytes(["a:b", "c"])).hexdigest()
    digest_two = hashlib.sha256(encode_json_bytes(["a", "b:c"])).hexdigest()
    assert digest_one != digest_two
    assert await backend.get(f"{expected_relative}{digest_one}") is not None
    assert await backend.get(f"{expected_relative}{digest_two}") is not None

    assert await store.load("a:b", "c") == StoredCheckpoint(
        revision=1, state=b"first", outputs={"s": b"1"}, plan=b"plan-1"
    )
    assert await store.load("a", "b:c") == StoredCheckpoint(
        revision=1, state=b"second", outputs={"s": b"2"}, plan=b"plan-2"
    )
    assert not await store.compare_and_swap("a:b", "c", 2, b"wrong-rev")
    assert not await store.compare_and_swap("a:b", "c", 0, b"zero-rev")
    assert not await store.compare_and_swap("a:b", "c", -1, b"neg-rev")
    assert not await store.compare_and_swap("a:b", "c", True, b"bool-rev")
    assert not await store.compare_and_swap("unknown", "c", 1, b"missing")
    assert await store.load("unknown", "c") is None
    await store.aclose()
    await backend.aclose()


async def test_cache_checkpoint_store_ttl_refresh_and_backend_eviction() -> None:
    """Advancing fake backend clock past refreshed TTL evicts state, outputs, and plan together without affecting others."""
    now = [1_000.0]
    backend = AsyncCacheStore("memory://", _clock=lambda: now[0])
    store = CacheWorkflowCheckpointStore(backend, ttl_seconds=10.0)
    try:
        assert await store.compare_and_swap("alice", "run-1", None, b"s1", {"o1": b"1"}, b"plan-1")
        now[0] = 1_006.0
        assert await store.load("alice", "run-1") is not None
        assert await store.compare_and_swap("alice", "run-1", 1, b"s2", {"o2": b"2"}, ttl_seconds=20.0)

        now[0] = 1_015.0
        loaded = await store.load("alice", "run-1")
        assert loaded == StoredCheckpoint(revision=2, state=b"s2", outputs={"o1": b"1", "o2": b"2"}, plan=b"plan-1")
        now[0] = 1_020.0
        assert await store.compare_and_swap("bob", "run-1", None, b"bob-state", {"b1": b"9"}, b"bob-plan")

        now[0] = 1_026.0
        assert await store.load("alice", "run-1") is None
        assert not await store.compare_and_swap("alice", "run-1", 2, b"resurrect")
        assert await store.load("alice", "run-1") is None
        assert await store.load("bob", "run-1") == StoredCheckpoint(
            revision=1, state=b"bob-state", outputs={"b1": b"9"}, plan=b"bob-plan"
        )
    finally:
        await store.aclose()
        await backend.aclose()


@pytest.mark.parametrize(
    ("scenario", "record_ttl", "override_ttl", "advance_s", "expected_result"),
    [
        ("before_set_default_lease", 60.0, None, cache_lease.CLAIM_LEASE_S / 2, False),
        ("before_set_bounded_by_remaining", 1.2, None, 0.6, False),
        ("before_set_bounded_by_requested", 60.0, 0.8, 0.4, False),
        ("reread_evicted", 60.0, None, 0.0, False),
        ("reread_mutated_same_revision", 60.0, None, 0.0, False),
        ("after_set_expired_lease", 60.0, None, cache_lease.CLAIM_LEASE_S, RuntimeError),
        ("after_set_bounded_expired_lease", 1.2, None, 1.2, RuntimeError),
        ("after_set_readback_evicted", 60.0, None, 0.0, RuntimeError),
        ("after_set_readback_overwritten", 60.0, None, 0.0, RuntimeError),
    ],
)
async def test_cache_checkpoint_store_lease_bounds_and_delays(
    monkeypatch: pytest.MonkeyPatch,
    scenario: str,
    record_ttl: float,
    override_ttl: float | None,
    advance_s: float,
    expected_result: bool | type[Exception],
) -> None:
    """Verify monotonic lease bounds, half-lease pre-set refusal, and RuntimeError on uncertain writes."""
    mono = [0.0]
    monkeypatch.setattr(time, "monotonic", lambda: mono[0])
    backend = _HookedCacheStore("memory://", key_prefix="lease-test:")
    store = CacheWorkflowCheckpointStore(backend, ttl_seconds=record_ttl)
    assert await store.compare_and_swap("owner", "run", None, b"initial", {"a": b"1"}, b"plan")

    mutated_payload = encode_json_bytes(StoredCheckpoint(revision=1, state=b"other", outputs={"a": b"1"}, plan=b"plan"))
    overwritten_payload = encode_json_bytes(StoredCheckpoint(revision=99, state=b"raced", outputs={}, plan=b""))

    async def handle_get(_key: str, value: bytes | None, count: int) -> bytes | None:
        if count == 2:
            if scenario.startswith("before_set_"):
                mono[0] += advance_s
            elif scenario == "reread_evicted":
                return None
            elif scenario == "reread_mutated_same_revision":
                return mutated_payload
        if count == 3:
            if scenario == "after_set_readback_evicted":
                return None
            if scenario == "after_set_readback_overwritten":
                return overwritten_payload
        return value

    async def handle_set(_key: str, _value: bytes, _ttl: float | None, _count: int) -> None:
        if scenario in {"after_set_expired_lease", "after_set_bounded_expired_lease"}:
            mono[0] += advance_s

    backend.on_get = handle_get
    backend.on_set = handle_set
    backend._get_count = 0
    backend.set_calls = 0

    if isinstance(expected_result, type):
        with pytest.raises(expected_result):
            await store.compare_and_swap("owner", "run", 1, b"next", ttl_seconds=override_ttl)
        assert backend.set_calls == 1
    else:
        outcome = await store.compare_and_swap("owner", "run", 1, b"next", ttl_seconds=override_ttl)
        assert outcome is expected_result
        assert backend.set_calls == 0


@pytest.mark.parametrize(
    "payload",
    [
        b"not-json",
        b"{}",
        b'{"revision":0,"state":"","outputs":{}}',
        b'{"revision":"bad","state":"","outputs":{}}',
    ],
    ids=["invalid-json", "missing-fields", "zero-revision", "wrong-revision-type"],
)
async def test_cache_checkpoint_store_rejects_corrupt_records(payload: bytes) -> None:
    """Corrupt checkpoint JSON raises on load and compare_and_swap rather than being silently ignored."""
    backend = AsyncCacheStore("memory://", key_prefix="vtb:workflow:cp:")
    store = CacheWorkflowCheckpointStore(backend)
    digest = hashlib.sha256(encode_json_bytes(["owner", "run"])).hexdigest()
    await backend.set(digest, payload, ttl=60.0)

    with pytest.raises((msgspec.DecodeError, msgspec.ValidationError)):
        await store.load("owner", "run")
    with pytest.raises((msgspec.DecodeError, msgspec.ValidationError)):
        await store.compare_and_swap("owner", "run", 1, b"next")
    await backend.aclose()


@pytest.mark.parametrize("bad_ttl", [0.0, -1.0, float("nan"), float("inf"), True])
async def test_cache_checkpoint_store_rejects_invalid_ttl(bad_ttl: float | bool) -> None:
    """Non-positive, non-finite, or boolean ttl_seconds values are rejected."""
    with pytest.raises(ValueError, match="ttl_seconds"):
        CacheWorkflowCheckpointStore(ttl_seconds=bad_ttl)
    store = CacheWorkflowCheckpointStore()
    try:
        with pytest.raises(ValueError, match="ttl_seconds"):
            await store.compare_and_swap("owner", "run", None, b"state", ttl_seconds=bad_ttl)
    finally:
        await store.aclose()


@pytest.mark.parametrize("bad_prefix", ["", "   ", "bad:*", "bad:?", "bad:["])
def test_cache_checkpoint_store_rejects_invalid_key_prefix(bad_prefix: str) -> None:
    """Empty, whitespace, or wildcard key prefixes are rejected."""
    with pytest.raises(ValueError, match="key_prefix"):
        CacheWorkflowCheckpointStore(AsyncCacheStore("memory://"), key_prefix=bad_prefix)


@pytest.mark.parametrize(
    ("url", "l1_url"),
    [
        ("memory://", "memory://"),
        ("shm://vertebra-cp-test", None),
    ],
    ids=["l1-local-cache", "shm-backend"],
)
async def test_cache_checkpoint_store_rejects_l1_and_non_server_ttl_backends(
    url: str,
    l1_url: str | None,
) -> None:
    """Stores with local L1 caching or without server TTL / atomic add are rejected."""
    store = AsyncCacheStore(url, l1_url=l1_url)
    try:
        with pytest.raises(ValueError, match="CacheWorkflowCheckpointStore"):
            CacheWorkflowCheckpointStore(store)
    finally:
        await store.aclose()


def test_cache_checkpoint_store_rejects_object_store_urls(tmp_path: Path) -> None:
    """Object-storage cache URLs are rejected without creating an owned client."""
    with pytest.raises(ValueError, match="CacheWorkflowCheckpointStore"):
        CacheWorkflowCheckpointStore(cache_url=f"file://{tmp_path}")
    sync_file = SyncCacheStore(f"file://{tmp_path}")
    try:
        with pytest.raises(ValueError, match="CacheWorkflowCheckpointStore"):
            CacheWorkflowCheckpointStore(sync_file)
    finally:
        sync_file.close()


async def test_cache_checkpoint_store_ownership_aclose_and_from_sync(tmp_path: Path) -> None:
    """Verify aclose closes only owned clients and AsyncCacheStore.from_sync works for supported sync stores."""
    closed_calls = 0

    class _CountingCloseStore(AsyncCacheStore):
        async def aclose(self) -> None:
            nonlocal closed_calls
            closed_calls += 1
            await super().aclose()

    external = _CountingCloseStore("memory://")
    wrapper = CacheWorkflowCheckpointStore(external)
    await wrapper.compare_and_swap("owner", "run", None, b"state")
    await wrapper.aclose()
    assert closed_calls == 0
    digest = hashlib.sha256(encode_json_bytes(["owner", "run"])).hexdigest()
    assert await external.get(f"vtb:workflow:cp:{digest}") is not None
    with pytest.raises(RuntimeError, match="Workflow checkpoint store is closed"):
        await wrapper.load("owner", "run")
    await external.aclose()

    owned = CacheWorkflowCheckpointStore(cache_url="memory://")
    assert await owned.compare_and_swap("owner", "run", None, b"owned")
    await owned.aclose()
    await owned.aclose()
    with pytest.raises(RuntimeError, match="Workflow checkpoint store is closed"):
        await owned.load("owner", "run")
    with pytest.raises(RuntimeError, match="Workflow checkpoint store is closed"):
        await owned.compare_and_swap("owner", "run", 1, b"late")

    sync_mem = SyncCacheStore("memory://", key_prefix="sync:")
    from_sync_mem = CacheWorkflowCheckpointStore(sync_mem)
    try:
        assert await from_sync_mem.compare_and_swap("owner", "run", None, b"via-sync", {"s1": b"1"}, b"plan")
        assert await from_sync_mem.load("owner", "run") == StoredCheckpoint(
            revision=1, state=b"via-sync", outputs={"s1": b"1"}, plan=b"plan"
        )
    finally:
        await from_sync_mem.aclose()
        sync_mem.set("still-open", b"yes")
        assert sync_mem.get("still-open") == b"yes"
        sync_mem.close()

    sync_sql = SyncCacheStore(f"sqlite:///{tmp_path / 'cache.db'}", key_prefix="sql:")
    from_sync_sql = CacheWorkflowCheckpointStore(sync_sql)
    try:
        assert await from_sync_sql.compare_and_swap("owner", "run", None, b"sql-sync")
        assert await from_sync_sql.compare_and_swap("owner", "run", 1, b"sql-sync-2", {"x": b"2"})
        assert await from_sync_sql.load("owner", "run") == StoredCheckpoint(
            revision=2, state=b"sql-sync-2", outputs={"x": b"2"}, plan=b""
        )
    finally:
        await from_sync_sql.aclose()
        sync_sql.set("sync-alive", b"ok")
        assert sync_sql.get("sync-alive") == b"ok"
        sync_sql.close()

    unsupported_sync = SyncCacheStore.from_sql_driver(SimpleNamespace(dialect="sqlite"))
    with pytest.raises(ValueError, match="without config"):
        CacheWorkflowCheckpointStore(unsupported_sync)


async def test_memory_checkpoint_store_bounds_runs_and_expires_lazily() -> None:
    """MemoryWorkflowCheckpointStore evicts least recently updated runs and drops expired runs on load."""
    now = [100.0]
    store = MemoryWorkflowCheckpointStore(clock=lambda: now[0], max_runs=2)
    assert await store.compare_and_swap("owner", "r1", None, b"s1")
    assert await store.compare_and_swap("owner", "r2", None, b"s2")
    assert await store.compare_and_swap("owner", "r1", 1, b"s1-v2")
    assert await store.compare_and_swap("owner", "r3", None, b"s3", ttl_seconds=10.0)

    assert await store.load("owner", "r2") is None
    assert (await store.load("owner", "r1")) == StoredCheckpoint(revision=2, state=b"s1-v2", outputs={}, plan=b"")
    assert (await store.load("owner", "r3")) == StoredCheckpoint(revision=1, state=b"s3", outputs={}, plan=b"")

    now[0] = 110.0
    assert await store.load("owner", "r3") is None
    assert await store.list_runs("owner") == ("r1",)
