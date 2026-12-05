"""Owner-scoped persistence for revisioned workflow checkpoints."""

import threading
from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol, cast

import anyio
import msgspec

from vertebra.agent.core._validation import require_positive_int
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from vertebra._sqlite import AsyncSQLiteClient

__all__ = (
    "MemoryWorkflowCheckpointStore",
    "SQLiteWorkflowCheckpointStore",
    "StoredCheckpoint",
    "WorkflowCheckpointStore",
)

_SCHEMA = """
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
"""
_STATE_ROW, _PLAN_ROW = 0, 1
_LOAD = (
    "SELECT 0, revision, state FROM workflow_runs WHERE owner_id = ?1 AND run_id = ?2 "
    "UNION ALL SELECT 1, NULL, plan FROM workflow_plans WHERE owner_id = ?1 AND run_id = ?2 "
    "UNION ALL SELECT 2, step_id, output FROM workflow_step_outputs WHERE owner_id = ?1 AND run_id = ?2"
)
_INSERT = (
    "INSERT INTO workflow_runs (owner_id, run_id, revision, state) VALUES (?, ?, 1, ?) "
    "ON CONFLICT (owner_id, run_id) DO NOTHING"
)
_SWAP = "UPDATE workflow_runs SET revision = revision + 1, state = ? WHERE owner_id = ? AND run_id = ? AND revision = ?"
_PLAN = (
    "INSERT INTO workflow_plans (owner_id, run_id, plan) SELECT ?, ?, ? WHERE changes() = 1 "
    "ON CONFLICT (owner_id, run_id) DO UPDATE SET plan = excluded.plan"
)
_OUTPUT = (
    "INSERT INTO workflow_step_outputs (owner_id, run_id, step_id, output) SELECT ?, ?, ?, ? WHERE changes() = 1 "
    "ON CONFLICT (owner_id, run_id, step_id) DO UPDATE SET output = excluded.output"
)


class StoredCheckpoint(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """One consistent revision of a run: its state document, per-step outputs, and plan document."""

    revision: int
    """Store revision, counting the writes applied to the run."""
    state: bytes
    """Mutable run state: step statuses, reservations, and counters."""
    outputs: dict[str, bytes]
    """JSON encoding of each step output, keyed by step id."""
    plan: bytes = b""
    """Plan document, replaced only by a write that names one."""


class WorkflowCheckpointStore(Protocol):
    """Storage contract for checkpoint updates shared by workflow executors."""

    async def load(self, owner_id: str, run_id: str) -> StoredCheckpoint | None:
        """Load the state, outputs, and plan of the owner's run from one revision."""
        ...

    async def compare_and_swap(
        self,
        owner_id: str,
        run_id: str,
        expected_revision: int | None,
        state: bytes,
        outputs: Mapping[str, bytes] | None = None,
        plan: bytes | None = None,
    ) -> bool:
        """Atomically write state at the expected revision, or insert when it is None.

        The named outputs and the plan are written with the state. Outputs that
        are not named and a plan of None keep their stored values.
        """
        ...


class MemoryWorkflowCheckpointStore:
    """Store checkpoints with process-local atomic updates."""

    def __init__(self) -> None:
        self._runs: dict[tuple[str, str], tuple[int, bytes, dict[str, bytes], bytes]] = {}
        self._lock = threading.Lock()

    async def load(self, owner_id: str, run_id: str) -> StoredCheckpoint | None:
        """Load the state, outputs, and plan of the owner's run from one revision."""
        with self._lock:
            run = self._runs.get((owner_id, run_id))
            if run is None:
                return None
            return StoredCheckpoint(revision=run[0], state=run[1], outputs=dict(run[2]), plan=run[3])

    async def compare_and_swap(
        self,
        owner_id: str,
        run_id: str,
        expected_revision: int | None,
        state: bytes,
        outputs: Mapping[str, bytes] | None = None,
        plan: bytes | None = None,
    ) -> bool:
        """Write state, the named outputs, and any plan only while the run is at the expected revision."""
        key = (owner_id, run_id)
        with self._lock:
            run = self._runs.get(key)
            if (run[0] if run is not None else None) != expected_revision:
                return False
            stored, stored_plan = (run[2], run[3]) if run is not None else ({}, b"")
            if outputs:
                stored.update(outputs)
            self._runs[key] = ((expected_revision or 0) + 1, state, stored, stored_plan if plan is None else plan)
            return True


class SQLiteWorkflowCheckpointStore:
    """Persist checkpoints across executors sharing a SQLite database file."""

    def __init__(self, path: str | Path, *, busy_timeout_ms: int = 5000) -> None:
        if str(path) == ":memory:":
            raise ValueError("Use MemoryWorkflowCheckpointStore for in-memory checkpoints")
        self.path = Path(path)
        self.busy_timeout_ms = require_positive_int(busy_timeout_ms, "busy_timeout_ms")
        self._lock = threading.Lock()
        self._client: AsyncSQLiteClient | None = None
        self._schema_ready = False
        self._closed = False

    async def load(self, owner_id: str, run_id: str) -> StoredCheckpoint | None:
        """Load the state, outputs, and plan of the owner's run from one read snapshot.

        The single statement runs on a reader connection and takes no write
        lock, so a load neither waits for nor delays a concurrent swap.
        """
        client = await self._ready_client()
        rows, _ = await client.fetch_rows(_LOAD, (owner_id, run_id))
        header: tuple[int, bytes] | None = None
        plan = b""
        outputs: dict[str, bytes] = {}
        for kind, key, payload in rows:
            if kind == _STATE_ROW:
                header = (key, bytes(payload))
            elif kind == _PLAN_ROW:
                plan = bytes(payload)
            else:
                outputs[key] = bytes(payload)
        if header is None:
            return None
        return StoredCheckpoint(revision=header[0], state=header[1], outputs=outputs, plan=plan)

    async def compare_and_swap(
        self,
        owner_id: str,
        run_id: str,
        expected_revision: int | None,
        state: bytes,
        outputs: Mapping[str, bytes] | None = None,
        plan: bytes | None = None,
    ) -> bool:
        """Write state, the named outputs, and any plan in one transaction that applies only at the expected revision.

        Every statement after the first is guarded by `changes() = 1`, so a
        lost swap writes no plan and no output.
        """
        client = await self._ready_client()
        operations: list[tuple[bool, str, tuple[Any, ...]]] = [
            (False, _INSERT, (owner_id, run_id, state))
            if expected_revision is None
            else (False, _SWAP, (state, owner_id, run_id, expected_revision))
        ]
        if plan is not None:
            operations.append((False, _PLAN, (owner_id, run_id, plan)))
        if outputs:
            operations.extend(
                (False, _OUTPUT, (owner_id, run_id, step_id, output)) for step_id, output in outputs.items()
            )
        results: list[Any] = []
        with anyio.CancelScope(shield=True):
            results = await client.execute_pipeline(operations)
        return bool(results[0] == 1)

    async def aclose(self) -> None:
        """Close the native client; later loads and writes raise `RuntimeError`."""
        with self._lock:
            client, self._client, self._closed = self._client, None, True
        if client is not None:
            await client.close()

    async def _ready_client(self) -> "AsyncSQLiteClient":
        with self._lock:
            if self._closed:
                raise RuntimeError("Workflow checkpoint store is closed")
            if self._client is None:
                native = ensure_module("vertebra._sqlite", package="vertebra-core[sqlite]", extra="sqlite")
                self._client = cast(
                    "AsyncSQLiteClient",
                    native.AsyncSQLiteClient(
                        path=str(self.path),
                        wal_mode=True,
                        synchronous="NORMAL",
                        busy_timeout_ms=self.busy_timeout_ms,
                        max_readers=2,
                    ),
                )
            client = self._client
        if not self._schema_ready:
            await client.execute_script(_SCHEMA)
            self._schema_ready = True
        return client
