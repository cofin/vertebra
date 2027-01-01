"""Owner-scoped persistence for revisioned workflow checkpoints."""

import asyncio
import hashlib
import threading
import time
from collections import OrderedDict
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol, cast

import msgspec

from vertebra.agent.core.validation import require_non_negative_finite, require_positive_finite, require_positive_int
from vertebra.cache import AsyncCacheStore, SyncCacheStore
from vertebra.cache.keys import parse_url_scheme, resolve_relative_key_prefix
from vertebra.cache.lease import CLAIM_LEASE_S, claim_revision
from vertebra.db import OperationalError
from vertebra.utils.concurrency import shield_cleanup
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json, encode_json_bytes

if TYPE_CHECKING:
    from vertebra.db.adapters.sqlite._native import AsyncSQLiteClient

__all__ = (
    "CacheWorkflowCheckpointStore",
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
    updated_at_ms INTEGER NOT NULL DEFAULT 0,
    expires_at_ms INTEGER,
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
    "INSERT INTO workflow_runs (owner_id, run_id, revision, state, updated_at_ms, expires_at_ms) "
    "VALUES (?, ?, 1, ?, ?, ?) ON CONFLICT (owner_id, run_id) DO NOTHING"
)
_SWAP = (
    "UPDATE workflow_runs SET revision = revision + 1, state = ?, updated_at_ms = ?, expires_at_ms = ? "
    "WHERE owner_id = ? AND run_id = ? AND revision = ?"
)
_PLAN = (
    "INSERT INTO workflow_plans (owner_id, run_id, plan) SELECT ?, ?, ? WHERE changes() = 1 "
    "ON CONFLICT (owner_id, run_id) DO UPDATE SET plan = excluded.plan"
)
_OUTPUT = (
    "INSERT INTO workflow_step_outputs (owner_id, run_id, step_id, output) SELECT ?, ?, ?, ? WHERE changes() = 1 "
    "ON CONFLICT (owner_id, run_id, step_id) DO UPDATE SET output = excluded.output"
)
_DELETE_OUTPUTS = "DELETE FROM workflow_step_outputs WHERE owner_id = ? AND run_id = ?"
_DELETE_PLAN = "DELETE FROM workflow_plans WHERE owner_id = ? AND run_id = ?"
_DELETE_RUN = "DELETE FROM workflow_runs WHERE owner_id = ? AND run_id = ?"
_LIST_RUNS = "SELECT run_id FROM workflow_runs WHERE owner_id = ? ORDER BY updated_at_ms DESC, run_id ASC LIMIT ?"
_PRUNE_OUTPUTS = (
    "DELETE FROM workflow_step_outputs WHERE (owner_id, run_id) IN ("
    "SELECT owner_id, run_id FROM workflow_runs "
    "WHERE (expires_at_ms IS NOT NULL AND expires_at_ms <= ?1) OR (updated_at_ms > 0 AND updated_at_ms <= ?2))"
)
_PRUNE_PLANS = (
    "DELETE FROM workflow_plans WHERE (owner_id, run_id) IN ("
    "SELECT owner_id, run_id FROM workflow_runs "
    "WHERE (expires_at_ms IS NOT NULL AND expires_at_ms <= ?1) OR (updated_at_ms > 0 AND updated_at_ms <= ?2))"
)
_PRUNE_RUNS = (
    "DELETE FROM workflow_runs WHERE (expires_at_ms IS NOT NULL AND expires_at_ms <= ?1) "
    "OR (updated_at_ms > 0 AND updated_at_ms <= ?2)"
)


_PREFIX_WILDCARDS = frozenset("*?[")
_SUPPORTED_CACHE_SCHEMES = frozenset(
    {
        "duckdb",
        "mariadb",
        "memory",
        "mssql",
        "mysql",
        "oracle",
        "postgres",
        "postgresql",
        "redis",
        "rediss",
        "sqlite",
        "sqlite3",
        "valkey",
        "valkeys",
    }
)


class StoredCheckpoint(msgspec.Struct, frozen=True, kw_only=True):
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
        *,
        ttl_seconds: float | None = None,
    ) -> bool:
        """Atomically write state at the expected revision, or insert when it is None.

        The named outputs and the plan are written with the state. Outputs that
        are not named and a plan of None keep their stored values.
        """
        ...


class MemoryWorkflowCheckpointStore:
    """Store checkpoints with process-local atomic updates."""

    def __init__(
        self,
        *,
        clock: Callable[[], float] = time.time,
        max_runs: int = 10_000,
    ) -> None:
        self._max_runs = require_positive_int(max_runs, "max_runs")
        self._runs: OrderedDict[tuple[str, str], tuple[int, bytes, dict[str, bytes], bytes, int, int | None]] = (
            OrderedDict()
        )
        self._lock = threading.Lock()
        self._clock = clock

    async def load(self, owner_id: str, run_id: str) -> StoredCheckpoint | None:
        """Load the state, outputs, and plan of the owner's run from one revision."""
        key = (owner_id, run_id)
        now_ms = int(self._clock() * 1000)
        with self._lock:
            run = self._runs.get(key)
            if run is None:
                return None
            expires_at_ms = run[5]
            if expires_at_ms is not None and expires_at_ms <= now_ms:
                del self._runs[key]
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
        *,
        ttl_seconds: float | None = None,
    ) -> bool:
        """Write state, the named outputs, and any plan only while the run is at the expected revision."""
        key = (owner_id, run_id)
        now_ms = int(self._clock() * 1000)
        expires_at_ms = _compute_expires_at_ms(now_ms, ttl_seconds)
        with self._lock:
            run = self._runs.get(key)
            if (run[0] if run is not None else None) != expected_revision:
                return False
            stored, stored_plan = (run[2], run[3]) if run is not None else ({}, b"")
            if outputs:
                stored.update(outputs)
            self._runs[key] = (
                (expected_revision or 0) + 1,
                state,
                stored,
                stored_plan if plan is None else plan,
                now_ms,
                expires_at_ms,
            )
            self._runs.move_to_end(key)
            while len(self._runs) > self._max_runs:
                self._runs.popitem(last=False)
            return True

    async def delete(self, owner_id: str, run_id: str) -> bool:
        """Delete the owner's run, plan, and step outputs, returning True if a run existed."""
        with self._lock:
            return self._runs.pop((owner_id, run_id), None) is not None

    async def list_runs(self, owner_id: str, *, limit: int = 100) -> tuple[str, ...]:
        """List run identifiers owned by ``owner_id`` ordered from newest to oldest."""
        validated_limit = require_positive_int(limit, "limit")
        with self._lock:
            matching = [
                (run[4], run_id) for (entry_owner, run_id), run in self._runs.items() if entry_owner == owner_id
            ]
        matching.sort(key=lambda item: (-item[0], item[1]))
        return tuple(run_id for _, run_id in matching[:validated_limit])

    async def prune_expired(self, *, max_age_seconds: float, now_ms: int | None = None) -> int:
        """Delete runs older than ``max_age_seconds`` or past their explicit expiration timestamp."""
        validated_age = require_non_negative_finite(max_age_seconds, "max_age_seconds")
        current_ms = int(self._clock() * 1000) if now_ms is None else now_ms
        cutoff_ms = current_ms - int(validated_age * 1000)
        with self._lock:
            expired_keys = [
                key
                for key, run in self._runs.items()
                if (run[5] is not None and run[5] <= current_ms) or run[4] <= cutoff_ms
            ]
            for key in expired_keys:
                del self._runs[key]
            return len(expired_keys)


class SQLiteWorkflowCheckpointStore:
    """Persist checkpoints across executors sharing a SQLite database file."""

    def __init__(
        self,
        path: str | Path,
        *,
        busy_timeout_ms: int = 5000,
        clock: Callable[[], float] = time.time,
    ) -> None:
        if str(path) == ":memory:":
            raise ValueError("Use MemoryWorkflowCheckpointStore for in-memory checkpoints")
        self.path = Path(path)
        self.busy_timeout_ms = require_positive_int(busy_timeout_ms, "busy_timeout_ms")
        self._clock = clock
        self._lock = threading.Lock()
        self._init_lock = asyncio.Lock()
        self._close_lock = asyncio.Lock()
        self._client: AsyncSQLiteClient | None = None
        self._schema_ready = False
        self._closed = False
        self._inflight = 0
        self._drain_event: asyncio.Event | None = None

    async def load(self, owner_id: str, run_id: str) -> StoredCheckpoint | None:
        """Load the state, outputs, and plan of the owner's run from one read snapshot.

        The single statement runs on a reader connection and takes no write
        lock, so a load neither waits for nor delays a concurrent swap.
        """
        self._enter_operation()
        try:
            client = await self._ready_client()
            rows, _ = await client.fetch_rows(_LOAD, (owner_id, run_id))
        finally:
            self._exit_operation()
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
        *,
        ttl_seconds: float | None = None,
    ) -> bool:
        """Write state, the named outputs, and any plan in one transaction that applies only at the expected revision.

        Every statement after the first is guarded by `changes() = 1`, so a
        lost swap writes no plan and no output.
        """
        now_ms = int(self._clock() * 1000)
        expires_at_ms = _compute_expires_at_ms(now_ms, ttl_seconds)
        self._enter_operation()
        try:
            client = await self._ready_client()
            operations: list[tuple[bool, str, tuple[Any, ...]]] = [
                (False, _INSERT, (owner_id, run_id, state, now_ms, expires_at_ms))
                if expected_revision is None
                else (False, _SWAP, (state, now_ms, expires_at_ms, owner_id, run_id, expected_revision))
            ]
            if plan is not None:
                operations.append((False, _PLAN, (owner_id, run_id, plan)))
            if outputs:
                operations.extend(
                    (False, _OUTPUT, (owner_id, run_id, step_id, output)) for step_id, output in outputs.items()
                )
            results: list[Any] = await shield_cleanup(client.execute_pipeline(operations))
            return bool(results[0] == 1)
        finally:
            self._exit_operation()

    async def delete(self, owner_id: str, run_id: str) -> bool:
        """Delete the owner's run, plan, and step outputs in one atomic transaction."""
        self._enter_operation()
        try:
            client = await self._ready_client()
            operations: list[tuple[bool, str, tuple[Any, ...]]] = [
                (False, _DELETE_OUTPUTS, (owner_id, run_id)),
                (False, _DELETE_PLAN, (owner_id, run_id)),
                (False, _DELETE_RUN, (owner_id, run_id)),
            ]
            results: list[Any] = await shield_cleanup(client.execute_pipeline(operations))
            return bool(results[2] > 0)
        finally:
            self._exit_operation()

    async def list_runs(self, owner_id: str, *, limit: int = 100) -> tuple[str, ...]:
        """List run identifiers owned by ``owner_id`` ordered from newest to oldest."""
        validated_limit = require_positive_int(limit, "limit")
        self._enter_operation()
        try:
            client = await self._ready_client()
            rows, _ = await client.fetch_rows(_LIST_RUNS, (owner_id, validated_limit))
            return tuple(str(row[0]) for row in rows)
        finally:
            self._exit_operation()

    async def prune_expired(self, *, max_age_seconds: float, now_ms: int | None = None) -> int:
        """Delete runs older than ``max_age_seconds`` or past their explicit expiration timestamp."""
        validated_age = require_non_negative_finite(max_age_seconds, "max_age_seconds")
        current_ms = int(self._clock() * 1000) if now_ms is None else now_ms
        cutoff_ms = current_ms - int(validated_age * 1000)
        self._enter_operation()
        try:
            client = await self._ready_client()
            operations: list[tuple[bool, str, tuple[Any, ...]]] = [
                (False, _PRUNE_OUTPUTS, (current_ms, cutoff_ms)),
                (False, _PRUNE_PLANS, (current_ms, cutoff_ms)),
                (False, _PRUNE_RUNS, (current_ms, cutoff_ms)),
            ]
            results: list[Any] = await shield_cleanup(client.execute_pipeline(operations))
            return int(results[2])
        finally:
            self._exit_operation()

    async def aclose(self) -> None:
        """Close the native client after draining in-flight operations; later operations raise `RuntimeError`."""
        drain_event: asyncio.Event | None = None
        with self._lock:
            self._closed = True
            if self._inflight > 0:
                if self._drain_event is None:
                    self._drain_event = asyncio.Event()
                drain_event = self._drain_event
        if drain_event is not None:
            await shield_cleanup(drain_event.wait())
        async with self._close_lock:
            with self._lock:
                client, self._client = self._client, None
                self._drain_event = None
            if client is not None:
                await client.close()

    def _enter_operation(self) -> None:
        with self._lock:
            if self._closed:
                raise RuntimeError("Workflow checkpoint store is closed")
            self._inflight += 1

    def _exit_operation(self) -> None:
        with self._lock:
            self._inflight -= 1
            drain_event = self._drain_event if self._inflight == 0 else None
        if drain_event is not None:
            drain_event.set()

    async def _ready_client(self) -> "AsyncSQLiteClient":
        with self._lock:
            if self._closed:
                raise RuntimeError("Workflow checkpoint store is closed")
            if self._client is None:
                native = ensure_module(
                    "vertebra.db.adapters.sqlite._native", package="vertebra-core[sqlite]", extra="sqlite"
                )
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
            async with self._init_lock:
                if not self._schema_ready:
                    await client.execute_script(_SCHEMA)
                    await self._migrate_schema(client)
                    self._schema_ready = True
        return client

    async def _migrate_schema(self, client: "AsyncSQLiteClient") -> None:
        rows, _ = await client.fetch_rows("PRAGMA table_info(workflow_runs)")
        columns = {str(row[1]) for row in rows}
        if "updated_at_ms" not in columns:
            await self._add_column(
                client, "ALTER TABLE workflow_runs ADD COLUMN updated_at_ms INTEGER NOT NULL DEFAULT 0"
            )
        if "expires_at_ms" not in columns:
            await self._add_column(client, "ALTER TABLE workflow_runs ADD COLUMN expires_at_ms INTEGER")
        now_ms = int(self._clock() * 1000)
        if now_ms > 0:
            await client.execute("UPDATE workflow_runs SET updated_at_ms = ? WHERE updated_at_ms = 0", (now_ms,))

    @staticmethod
    async def _add_column(client: "AsyncSQLiteClient", sql: str) -> None:
        try:
            await client.execute(sql)
        except OperationalError as exc:
            if "duplicate column" not in str(exc).lower():
                raise


class CacheWorkflowCheckpointStore:
    """Owner-scoped checkpoint store backed by a shared cache with time-limited revision leases."""

    __slots__ = ("_closed", "_owns_store", "_relative_prefix", "_store", "key_prefix", "ttl_seconds")

    def __init__(
        self,
        store: AsyncCacheStore | SyncCacheStore | None = None,
        *,
        cache_url: str = "memory://",
        key_prefix: str = "vtb:workflow:cp:",
        ttl_seconds: float = 86400.0,
    ) -> None:
        """Initialize a cache-backed workflow checkpoint store.

        Args:
            store: Shared ``AsyncCacheStore`` or ``SyncCacheStore`` (converted via
                ``AsyncCacheStore.from_sync`` when supported). When omitted, a store is
                constructed from ``cache_url``.
            cache_url: Cache backend URL used when ``store`` is ``None``. Memory URLs
                are local to the current process.
            key_prefix: Namespace prefix applied to checkpoint keys.
            ttl_seconds: Default checkpoint lifetime in seconds applied on writes.

        Raises:
            ValueError: When ``ttl_seconds`` is not positive finite, ``key_prefix`` is
                invalid, or the backing store uses local L1 caching or lacks atomic
                ``add`` and TTL support.
        """
        validated_ttl = require_positive_finite(ttl_seconds, "ttl_seconds")
        if not key_prefix or not key_prefix.strip():
            msg = "key_prefix must not be empty"
            raise ValueError(msg)
        if not _PREFIX_WILDCARDS.isdisjoint(key_prefix):
            msg = f"key_prefix must not contain glob wildcards: {key_prefix!r}"
            raise ValueError(msg)
        if store is None:
            _validate_cache_scheme(parse_url_scheme(cache_url))
            resolved_store = AsyncCacheStore(cache_url, key_prefix=key_prefix)
            owns_client = True
        elif isinstance(store, SyncCacheStore):
            _validate_cache_store(store)
            resolved_store = AsyncCacheStore.from_sync(store)
            _validate_cache_store(resolved_store)
            owns_client = True
        else:
            _validate_cache_store(store)
            resolved_store = store
            owns_client = False
        self.key_prefix = key_prefix
        self.ttl_seconds = validated_ttl
        self._store: AsyncCacheStore = resolved_store
        self._owns_store = owns_client
        self._relative_prefix = resolve_relative_key_prefix(resolved_store, key_prefix, owns_store=store is None)
        self._closed = False

    async def load(self, owner_id: str, run_id: str) -> StoredCheckpoint | None:
        """Load the state, outputs, and plan of the owner's run from the cache."""
        self._ensure_open()
        return await self._load_key(self._checkpoint_key(owner_id, run_id))

    async def compare_and_swap(
        self,
        owner_id: str,
        run_id: str,
        expected_revision: int | None,
        state: bytes,
        outputs: Mapping[str, bytes] | None = None,
        plan: bytes | None = None,
        *,
        ttl_seconds: float | None = None,
    ) -> bool:
        """Write state, named outputs, and any plan under a time-limited revision lease.

        This lease does not provide transactional CAS: a delayed write, early eviction,
        or expired claim can lose updates. Use ``SQLiteWorkflowCheckpointStore`` when
        transactional persistence is required, and never reuse run IDs.

        Raises:
            RuntimeError: When the store is closed or a write's completion is uncertain
                after ``set`` (expired lease or failed readback verification).
            ValueError: When an explicit ``ttl_seconds`` override is not positive finite.
        """
        self._ensure_open()
        write_ttl = self.ttl_seconds if ttl_seconds is None else require_positive_finite(ttl_seconds, "ttl_seconds")
        key = self._checkpoint_key(owner_id, run_id)
        if expected_revision is None:
            candidate = StoredCheckpoint(
                revision=1,
                state=state,
                outputs=dict(outputs) if outputs else {},
                plan=b"" if plan is None else plan,
            )
            return await self._store.add(key, encode_json_bytes(candidate), ttl=write_ttl)
        if isinstance(expected_revision, bool) or expected_revision < 1:
            return False
        prior = await self._load_key(key)
        if prior is None or prior.revision != expected_revision:
            return False
        remaining = await self._store.remaining_ttl(key)
        if remaining is None or remaining <= 0:
            return False
        lease_seconds = min(CLAIM_LEASE_S, remaining, write_ttl)
        claimed_at = time.monotonic()
        next_revision = expected_revision + 1
        if not await claim_revision(self._store, key, next_revision, ttl=lease_seconds):
            return False
        reread = await self._load_key(key)
        if reread is None or reread != prior:
            return False
        if time.monotonic() - claimed_at >= lease_seconds / 2:
            return False
        merged_outputs = dict(reread.outputs)
        if outputs:
            merged_outputs.update(outputs)
        candidate = StoredCheckpoint(
            revision=next_revision,
            state=state,
            outputs=merged_outputs,
            plan=reread.plan if plan is None else plan,
        )
        await self._store.set(key, encode_json_bytes(candidate), ttl=write_ttl)
        if time.monotonic() - claimed_at >= lease_seconds:
            msg = f"Workflow checkpoint lease expired during write for run {run_id!r}"
            raise RuntimeError(msg)
        observed = await self._load_key(key)
        if observed != candidate:
            msg = f"Workflow checkpoint write could not be verified on readback for run {run_id!r}"
            raise RuntimeError(msg)
        return True

    async def aclose(self) -> None:
        """Close any owned cache client; caller-supplied ``AsyncCacheStore`` instances remain open."""
        if self._closed:
            return
        self._closed = True
        if self._owns_store:
            await self._store.aclose()

    def _ensure_open(self) -> None:
        if self._closed:
            raise RuntimeError("Workflow checkpoint store is closed")

    def _checkpoint_key(self, owner_id: str, run_id: str) -> str:
        digest = hashlib.sha256(encode_json_bytes([owner_id, run_id])).hexdigest()
        return f"{self._relative_prefix}{digest}"

    async def _load_key(self, key: str) -> StoredCheckpoint | None:
        raw = await self._store.get(key)
        if raw is None:
            return None
        checkpoint = decode_json(raw, type=StoredCheckpoint)
        if checkpoint.revision < 1:
            msg = "Stored checkpoint revision must be >= 1"
            raise msgspec.ValidationError(msg)
        return checkpoint


def _compute_expires_at_ms(now_ms: int, ttl_seconds: float | None) -> int | None:
    if ttl_seconds is None:
        return None
    validated = require_non_negative_finite(ttl_seconds, "ttl_seconds")
    return now_ms + int(validated * 1000)


def _validate_cache_scheme(scheme: str) -> None:
    if scheme not in _SUPPORTED_CACHE_SCHEMES:
        msg = f"CacheWorkflowCheckpointStore requires atomic add and TTL support; unsupported scheme {scheme!r}"
        raise ValueError(msg)


def _validate_cache_store(candidate: Any) -> None:
    if getattr(candidate, "_l1", None) is not None or getattr(candidate, "_l1_url", None) is not None:
        msg = "CacheWorkflowCheckpointStore requires authoritative reads without local L1 caching"
        raise ValueError(msg)
    scheme = getattr(candidate, "scheme", None)
    if not isinstance(scheme, str):
        msg = "CacheWorkflowCheckpointStore requires a cache store with a supported scheme"
        raise ValueError(msg)
    _validate_cache_scheme(scheme)
    for method in ("get", "set", "add", "remaining_ttl"):
        if not callable(getattr(candidate, method, None)) and not isinstance(candidate, SyncCacheStore):
            msg = f"CacheWorkflowCheckpointStore requires a cache store implementing {method!r}"
            raise ValueError(msg)
