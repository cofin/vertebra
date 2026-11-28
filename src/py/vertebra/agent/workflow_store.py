"""Owner-scoped persistence for workflow checkpoint bytes."""

import sqlite3
import threading
from collections.abc import Iterator
from contextlib import closing, contextmanager
from pathlib import Path
from typing import Protocol

import anyio

__all__ = (
    "MemoryWorkflowCheckpointStore",
    "SQLiteWorkflowCheckpointStore",
    "WorkflowCheckpointStore",
)


class WorkflowCheckpointStore(Protocol):
    """Storage contract for checkpoint updates shared by workflow executors."""

    async def load(self, owner_id: str, run_id: str) -> bytes | None:
        """Load the current checkpoint for the owner and run."""
        ...

    async def compare_and_swap(self, owner_id: str, run_id: str, expected: bytes | None, replacement: bytes) -> bool:
        """Atomically replace the expected checkpoint, or insert when expected is None."""
        ...


class MemoryWorkflowCheckpointStore:
    """Store checkpoints with process-local atomic updates."""

    def __init__(self) -> None:
        self._checkpoints: dict[tuple[str, str], bytes] = {}
        self._lock = threading.Lock()

    async def load(self, owner_id: str, run_id: str) -> bytes | None:
        """Load the current checkpoint for the owner and run."""
        with self._lock:
            return self._checkpoints.get((owner_id, run_id))

    async def compare_and_swap(self, owner_id: str, run_id: str, expected: bytes | None, replacement: bytes) -> bool:
        """Replace the checkpoint only while it matches the expected value."""
        key = (owner_id, run_id)
        with self._lock:
            if self._checkpoints.get(key) != expected:
                return False
            self._checkpoints[key] = replacement
            return True


class SQLiteWorkflowCheckpointStore:
    """Persist checkpoints across executors sharing a SQLite database file."""

    def __init__(self, path: str | Path) -> None:
        if str(path) == ":memory:":
            raise ValueError("Use MemoryWorkflowCheckpointStore for in-memory checkpoints")
        self.path = Path(path)

    async def load(self, owner_id: str, run_id: str) -> bytes | None:
        """Load a checkpoint without blocking the event loop."""
        return await anyio.to_thread.run_sync(self._load, owner_id, run_id)

    async def compare_and_swap(self, owner_id: str, run_id: str, expected: bytes | None, replacement: bytes) -> bool:
        """Conditionally replace a checkpoint in a single database statement."""
        return await anyio.to_thread.run_sync(self._replace, owner_id, run_id, expected, replacement)

    @contextmanager
    def _connection(self) -> Iterator[sqlite3.Connection]:
        with closing(sqlite3.connect(self.path, autocommit=True)) as connection:
            connection.execute("""
                CREATE TABLE IF NOT EXISTS workflow_checkpoints (
                    owner_id TEXT NOT NULL,
                    run_id TEXT NOT NULL,
                    checkpoint BLOB NOT NULL,
                    PRIMARY KEY (owner_id, run_id)
                ) WITHOUT ROWID
                """)
            yield connection

    def _load(self, owner_id: str, run_id: str) -> bytes | None:
        with self._connection() as connection:
            row = connection.execute(
                "SELECT checkpoint FROM workflow_checkpoints WHERE owner_id = ? AND run_id = ?", (owner_id, run_id)
            ).fetchone()
            return bytes(row[0]) if row is not None else None

    def _replace(self, owner_id: str, run_id: str, expected: bytes | None, replacement: bytes) -> bool:
        with self._connection() as connection:
            if expected is None:
                cursor = connection.execute(
                    """
                    INSERT INTO workflow_checkpoints (owner_id, run_id, checkpoint) VALUES (?, ?, ?)
                    ON CONFLICT (owner_id, run_id) DO NOTHING
                    """,
                    (owner_id, run_id, replacement),
                )
            else:
                cursor = connection.execute(
                    """
                    UPDATE workflow_checkpoints SET checkpoint = ? WHERE owner_id = ? AND run_id = ? AND checkpoint = ?
                    """,
                    (replacement, owner_id, run_id, expected),
                )
            return cursor.rowcount == 1
