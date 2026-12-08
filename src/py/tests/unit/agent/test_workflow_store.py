"""Workflow checkpoint persistence, revisions, and owner isolation."""

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import anyio
import pytest

import vertebra.agent
from vertebra.agent import runtime, workflow_store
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
async def open_stores(tmp_path: Path, persistent: bool) -> AsyncGenerator[tuple[WorkflowCheckpointStore, ...]]:
    """Yield two handles on one checkpoint database, closing native clients on exit."""
    if not persistent:
        memory = MemoryWorkflowCheckpointStore()
        yield memory, memory
        return
    path = tmp_path / "workflows.db"
    stores = SQLiteWorkflowCheckpointStore(path), SQLiteWorkflowCheckpointStore(path)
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


def test_store_contract_names_are_exported() -> None:
    assert vertebra.agent.StoredCheckpoint is workflow_store.StoredCheckpoint
    assert vertebra.agent.BatchedModelProvider is runtime.BatchedModelProvider
    assert {"StoredCheckpoint", "BatchedModelProvider"} <= set(vertebra.agent.__all__)
