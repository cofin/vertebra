"""Workflow checkpoint persistence and owner isolation."""

from pathlib import Path

import anyio
import pytest

from vertebra.agent import (
    MemoryWorkflowCheckpointStore,
    SQLiteWorkflowCheckpointStore,
    WorkflowCheckpointStore,
)


@pytest.mark.anyio
@pytest.mark.parametrize("persistent", [False, True], ids=["memory", "sqlite"])
async def test_checkpoint_compare_and_swap_is_atomic_and_owner_scoped(tmp_path: Path, persistent: bool) -> None:
    """Only one writer can replace a checkpoint based on the same prior version."""
    store: WorkflowCheckpointStore
    competing_store: WorkflowCheckpointStore
    if persistent:
        path = tmp_path / "workflows.db"
        store = SQLiteWorkflowCheckpointStore(path)
        competing_store = SQLiteWorkflowCheckpointStore(path)
    else:
        store = competing_store = MemoryWorkflowCheckpointStore()

    assert await store.load("owner", "run") is None
    assert await store.compare_and_swap("owner", "run", None, b"initial")
    assert not await store.compare_and_swap("owner", "run", None, b"duplicate")
    assert await store.compare_and_swap("other-owner", "run", None, b"other")

    contenders: dict[bytes, bool] = {}

    async def replace(checkpoint: bytes, competing: bool) -> None:
        writer = competing_store if competing else store
        contenders[checkpoint] = await writer.compare_and_swap("owner", "run", b"initial", checkpoint)

    async with anyio.create_task_group() as group:
        group.start_soon(replace, b"\x00first", False)
        group.start_soon(replace, b"\x00second", True)

    (winning_checkpoint,) = [checkpoint for checkpoint, applied in contenders.items() if applied]
    assert await competing_store.load("owner", "run") == winning_checkpoint
    assert await store.load("other-owner", "run") == b"other"
    assert not await store.compare_and_swap("owner", "unknown-run", b"initial", b"missing")
    assert await store.compare_and_swap("owner", "run", winning_checkpoint, b"")
    assert await competing_store.load("owner", "run") == b""
