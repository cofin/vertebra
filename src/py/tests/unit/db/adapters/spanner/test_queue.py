"""Unit tests for SpannerQueueBackend, queue stores, sharding, fencing, and leases."""

import asyncio
import sys
import time
import types
from collections.abc import Callable, Mapping, Sequence
from typing import Any, Literal, cast

import pytest

from tests.unit.db._doubles import settle
from vertebra._vertebra import NotSupportedError, SpannerAbortedError
from vertebra.db.adapters.spanner import (
    AsyncSpannerDriver,
    AsyncSpannerQueueStore,
    SpannerConfig,
    SpannerCore,
    SyncSpannerDriver,
    SyncSpannerQueueStore,
)
from vertebra.db.adapters.spanner._queue_schema import (
    SPANNER_QUEUE_STORE_DDL_GOOGLESQL,
    SPANNER_QUEUE_STORE_DDL_SPANGRES,
)
from vertebra.db.adapters.spanner._queue_sql import (
    _build_claim_update,
    _build_get_entry_by_key,
    _build_get_job,
    _build_insert_job,
    _build_list_jobs,
    _build_renew_claims_dml,
    _build_request_cancel_dml,
    _row_to_entry,
)
from vertebra.db.adapters.spanner.queue import (
    _build_ack_dml,
    _build_mark_dead_letter,
    _build_release_dml,
    _build_reschedule_job,
    compute_spanner_shard_id,
    farm_fingerprint64,
)
from vertebra.db.driver.capabilities import (
    AsyncQueueCancelRequestCapable,
    AsyncQueueReleaseCapable,
    AsyncQueueStore,
    QueueEntry,
    QueueHeartbeatResult,
    QueueReservation,
    SyncQueueCancelRequestCapable,
    SyncQueueReleaseCapable,
    SyncQueueStore,
)
from vertebra.db.driver.sql_queue import serialize_metadata
from vertebra.extensions.django.tasks import TaskBackend as DjangoVertebraTaskBackend
from vertebra.extensions.litestar.queues.backend import StoreQueueBackend
from vertebra.framework.queues import (
    QueueBackendSettings,
    QueueConfig,
    QueueService,
    SpannerQueueBackend,
    TaskEnvelope,
)
from vertebra.framework.queues.backends.core import SpannerQueueBackend as ExportedSpannerQueueBackend
from vertebra.typing import (
    ImproperConfigurationError,
    MissingDependencyError,
    reset_dependency_cache,
)
from vertebra.utils.serializers import decode_json, encode_json
from vertebra.utils.uuids import uuid4


@pytest.mark.anyio
async def test_spanner_queue_backend_requires_spanner_extension_and_store(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SpannerQueueBackend requires vertebra._spanner and a valid Spanner DSN, driver, or store."""
    assert ExportedSpannerQueueBackend is SpannerQueueBackend
    monkeypatch.setitem(sys.modules, "vertebra._spanner", None)
    reset_dependency_cache("vertebra._spanner")
    try:
        with pytest.raises(MissingDependencyError) as exc_info:
            SpannerQueueBackend(QueueConfig(backend_url="spanner://projects/p/instances/i/databases/d"))
        assert exc_info.value.package == "vertebra-core[spanner]"
        assert exc_info.value.install_package == "vertebra-core[spanner]"
        assert exc_info.value.hint == "Install it with: uv add vertebra-core[spanner]"

        with pytest.raises(MissingDependencyError) as svc_exc:
            QueueService(QueueConfig(backend_url="spangres://projects/p/instances/i/databases/d"))
        assert svc_exc.value.package == "vertebra-core[spanner]"

        monkeypatch.setitem(sys.modules, "vertebra._spanner", types.ModuleType("vertebra._spanner"))
        reset_dependency_cache("vertebra._spanner")
        with pytest.raises(
            ImproperConfigurationError,
            match="requires a configured spanner:// or spangres:// DSN, driver, or store",
        ) as cfg_exc:
            SpannerQueueBackend()
        assert "executor" not in str(cfg_exc.value).lower()

        with pytest.raises(ImproperConfigurationError, match="requires a spanner:// backend_url"):
            SpannerQueueBackend(QueueConfig())

        auto_backend = SpannerQueueBackend(
            QueueConfig(backend_url="spanner://projects/p/instances/i/databases/d?endpoint=http://localhost:9010")
        )
        assert isinstance(auto_backend.store, AsyncSpannerQueueStore)
        assert isinstance(auto_backend.sync_store, SyncSpannerQueueStore)

        gsql_ddls = auto_backend.ddl_statements("googlesql")
        assert any(
            "CREATE INDEX IF NOT EXISTS idx_vtb_spanner_queue_ready" in s
            and "NULL_FILTERED" not in s
            and "STORING" in s
            for s in gsql_ddls
        )
        assert any("ROW DELETION POLICY" in s for s in gsql_ddls)
        pg_ddls = auto_backend.ddl_statements("spangres")
        assert any("INCLUDE" in s for s in pg_ddls)
        assert "FOR UPDATE" in auto_backend.claim_sql()
        assert "THEN RETURN *" in auto_backend.update_claim_sql()

        settings_svc = QueueService(
            QueueBackendSettings(
                kind="spangres",
                dsn="spangres://projects/p/instances/i/databases/d?endpoint=http://localhost:9010",
            )
        )
        assert isinstance(settings_svc.backend, SpannerQueueBackend)
        assert settings_svc.backend.dialect == "spangres"
    finally:
        reset_dependency_cache("vertebra._spanner")


class _QueueRwTxHandle:
    """Interactive ReadWrite transaction double staging mutations until commit."""

    def __init__(
        self,
        backend: "_InMemorySpannerQueueWire",
        tx_id: bytes,
    ) -> None:
        self._backend = backend
        self._tx_id = tx_id
        self._closed = False
        self._jobs = {k: dict(v) for k, v in backend.jobs.items()}
        self._dlq = {k: dict(v) for k, v in backend.dlq.items()}
        self._leases = {k: dict(v) for k, v in backend.leases.items()}
        self._unique_keys = {k: dict(v) for k, v in backend.unique_keys.items()}

    @property
    def transaction_id(self) -> bytes:
        return self._tx_id

    def query(
        self,
        sql: str,
        params_json: str | None = None,
        request_tag: str | None = None,
    ) -> dict[str, Any]:
        _ = request_tag
        assert not self._closed
        return self._backend.run_sql_against(
            sql,
            params_json,
            jobs=self._jobs,
            dlq=self._dlq,
            leases=self._leases,
            unique_keys=self._unique_keys,
            tx_id=self._tx_id,
        )

    def execute_dml(
        self,
        sql: str,
        params_json: str | None = None,
        request_tag: str | None = None,
    ) -> int:
        res = self.query(sql, params_json, request_tag)
        return int(res.get("row_count_exact", 0))

    def execute_batch_dml(
        self,
        statements_json: str,
        request_tag: str | None = None,
    ) -> list[int]:
        _ = request_tag
        items = decode_json(statements_json) if statements_json else []
        counts: list[int] = []
        for stmt in items:
            p_str = encode_json(stmt["params"]) if stmt.get("params") is not None else None
            counts.append(self.execute_dml(str(stmt["sql"]), p_str))
        return counts

    def commit(self, mutations_json: str | None = None) -> dict[str, Any]:
        _ = mutations_json
        assert not self._closed
        if self._backend.abort_remaining > 0:
            self._backend.abort_remaining -= 1
            self._closed = True
            err = SpannerAbortedError("Transaction aborted due to lock contention")
            err.retry_delay_ms = 1
            raise err
        self._backend.jobs = self._jobs
        self._backend.dlq = self._dlq
        self._backend.leases = self._leases
        self._backend.unique_keys = self._unique_keys
        self._backend.commits.append(self._tx_id)
        self._closed = True
        return {"commit_timestamp_micros": int(time.time() * 1_000_000), "mutation_count": 0, "retry_count": 0}

    def rollback(self) -> None:
        if not self._closed:
            self._backend.rollbacks.append(self._tx_id)
            self._closed = True

    def cursor(
        self,
        *,
        request_tag: str | None = None,
        param_encoder: Callable[[Any], str | None] | None = None,
    ) -> "_QueueSyncCursor":
        return _QueueSyncCursor(
            tx=self,
            request_tag=request_tag,
            param_encoder=param_encoder,
        )


class _QueueSyncCursor:
    """Synchronous PEP 249 cursor double for _InMemorySpannerQueueWire."""

    def __init__(
        self,
        *,
        client: Any = None,
        tx: _QueueRwTxHandle | None = None,
        staleness_mode: str = "strong",
        staleness_value: int = 0,
        request_tag: str | None = None,
        param_encoder: Callable[[Any], str | None] | None = None,
    ) -> None:
        self._client = client
        self._tx = tx
        self._staleness_mode = staleness_mode
        self._staleness_value = staleness_value
        self._request_tag = request_tag
        self._param_encoder = param_encoder
        self._description: tuple[tuple[str, str, None, None, None, None, None], ...] | None = None
        self._rows: list[tuple[Any, ...]] = []
        self._index = 0
        self._rowcount = -1
        self._arraysize = 1

    @property
    def description(self) -> tuple[tuple[str, str, None, None, None, None, None], ...] | None:
        return self._description

    @property
    def rowcount(self) -> int:
        return self._rowcount

    @property
    def lastrowid(self) -> Any | None:
        return None

    @property
    def arraysize(self) -> int:
        return self._arraysize

    def execute(
        self,
        sql: str,
        params: str | Sequence[Any] | Mapping[str, Any] | None = (),
    ) -> "_QueueSyncCursor":
        self._description = None
        self._rows = []
        self._index = 0
        self._rowcount = -1
        if SpannerCore.is_ddl_statement(sql):
            if self._tx is not None:
                msg = "DDL statements cannot be executed inside a Spanner ReadWrite transaction"
                raise NotSupportedError(msg)
            self._client.update_ddl([sql])
            return self
        if params is None or params == () or params == [] or params == {}:
            params_json = None
        elif isinstance(params, str):
            params_json = params
        elif self._param_encoder is not None:
            params_json = self._param_encoder(params)
        else:
            params_json = None
        if self._tx is not None:
            res = self._tx.query(sql, params_json, self._request_tag)
        else:
            res = self._client.query(sql, params_json, self._staleness_mode, self._staleness_value)
        cols = res.get("columns", ())
        if cols:
            self._description = tuple((str(c), "UNKNOWN", None, None, None, None, None) for c in cols)
            self._rows = [tuple(r) for r in res.get("rows", ())]
            self._rowcount = len(self._rows)
        else:
            self._rowcount = int(res.get("row_count_exact", 0))
        return self

    def executemany(
        self,
        sql: str,
        seq_of_params: Sequence[str | Sequence[Any] | Mapping[str, Any]],
    ) -> "_QueueSyncCursor":
        total = 0
        for p in seq_of_params:
            self.execute(sql, p)
            total += max(self._rowcount, 0)
        self._rowcount = total
        return self

    def fetchone(self) -> tuple[Any, ...] | None:
        if self._index >= len(self._rows):
            return None
        row = self._rows[self._index]
        self._index += 1
        return row

    def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        count = self._arraysize if size is None else size
        if count <= 0:
            return []
        end = min(len(self._rows), self._index + count)
        batch = self._rows[self._index : end]
        self._index = end
        return batch

    def fetchall(self) -> list[tuple[Any, ...]]:
        rest = self._rows[self._index :]
        self._index = len(self._rows)
        return rest

    def close(self) -> None:
        self._rows.clear()
        self._description = None


class _QueueAsyncCursor:
    """Asynchronous PEP 249 cursor double wrapping _QueueSyncCursor."""

    def __init__(self, sync_cursor: _QueueSyncCursor) -> None:
        self._sync = sync_cursor

    @property
    def description(self) -> tuple[tuple[str, str, None, None, None, None, None], ...] | None:
        return self._sync.description

    @property
    def rowcount(self) -> int:
        return self._sync.rowcount

    @property
    def lastrowid(self) -> Any | None:
        return self._sync.lastrowid

    @property
    def arraysize(self) -> int:
        return self._sync.arraysize

    async def execute(
        self,
        sql: str,
        params: str | Sequence[Any] | Mapping[str, Any] | None = (),
    ) -> "_QueueAsyncCursor":
        self._sync.execute(sql, params)
        return self

    async def executemany(
        self,
        sql: str,
        seq_of_params: Sequence[str | Sequence[Any] | Mapping[str, Any]],
    ) -> "_QueueAsyncCursor":
        self._sync.executemany(sql, seq_of_params)
        return self

    async def fetchone(self) -> tuple[Any, ...] | None:
        return self._sync.fetchone()

    async def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        return self._sync.fetchmany(size)

    async def fetchall(self) -> list[tuple[Any, ...]]:
        return self._sync.fetchall()

    async def close(self) -> None:
        self._sync.close()


class _AsyncQueueRwTxHandle:
    """Async wrapper around _QueueRwTxHandle matching AsyncSpannerReadWriteTransaction."""

    def __init__(self, sync_tx: _QueueRwTxHandle) -> None:
        self._sync = sync_tx

    @property
    def transaction_id(self) -> bytes:
        return self._sync.transaction_id

    async def query(
        self,
        sql: str,
        params_json: str | None = None,
        request_tag: str | None = None,
    ) -> dict[str, Any]:
        return self._sync.query(sql, params_json, request_tag)

    async def execute_dml(
        self,
        sql: str,
        params_json: str | None = None,
        request_tag: str | None = None,
    ) -> int:
        return self._sync.execute_dml(sql, params_json, request_tag)

    async def execute_batch_dml(
        self,
        statements_json: str,
        request_tag: str | None = None,
    ) -> list[int]:
        return self._sync.execute_batch_dml(statements_json, request_tag)

    async def commit(self, mutations_json: str | None = None) -> dict[str, Any]:
        return self._sync.commit(mutations_json)

    async def rollback(self) -> None:
        self._sync.rollback()

    def cursor(
        self,
        *,
        request_tag: str | None = None,
        param_encoder: Callable[[Any], str | None] | None = None,
    ) -> _QueueAsyncCursor:
        return _QueueAsyncCursor(
            self._sync.cursor(
                request_tag=request_tag,
                param_encoder=param_encoder,
            )
        )


class _InMemorySpannerQueueWire:
    """Wire-faithful in-memory Spanner client validating GoogleSQL vs Spangres SQL and transactions."""

    def __init__(self, dialect: Literal["googlesql", "spangres"]) -> None:
        self.dialect = dialect
        self.jobs: dict[tuple[int, str], dict[str, Any]] = {}
        self.dlq: dict[str, dict[str, Any]] = {}
        self.leases: dict[str, dict[str, Any]] = {}
        self.unique_keys: dict[str, dict[str, Any]] = {}
        self.ddl_statements: list[str] = []
        self.tx_statements: list[tuple[bytes | None, str, dict[str, Any]]] = []
        self.previous_tx_ids: list[bytes | None] = []
        self.commits: list[bytes] = []
        self.rollbacks: list[bytes] = []
        self.abort_remaining = 0
        self._tx_seq = 0

    def begin_sync_tx(
        self,
        transaction_tag: str | None = None,
        previous_transaction_id: bytes | None = None,
        exclude_txn_from_change_streams: bool = False,
        max_commit_delay_ms: int | None = None,
    ) -> _QueueRwTxHandle:
        _ = (transaction_tag, exclude_txn_from_change_streams, max_commit_delay_ms)
        self._tx_seq += 1
        self.previous_tx_ids.append(previous_transaction_id)
        return _QueueRwTxHandle(self, f"tx-{self._tx_seq}".encode())

    def sync_client(self) -> Any:
        wire = self

        class _SyncClient:
            def begin_read_write_transaction(
                self,
                transaction_tag: str | None = None,
                previous_transaction_id: bytes | None = None,
                exclude_txn_from_change_streams: bool = False,
                max_commit_delay_ms: int | None = None,
            ) -> _QueueRwTxHandle:
                return wire.begin_sync_tx(
                    transaction_tag,
                    previous_transaction_id,
                    exclude_txn_from_change_streams,
                    max_commit_delay_ms,
                )

            def query(
                self,
                sql: str,
                params_json: str | None = None,
                staleness_mode: str = "strong",
                staleness_value: int | None = None,
            ) -> dict[str, Any]:
                _ = (staleness_mode, staleness_value)
                return wire.run_sql_against(
                    sql,
                    params_json,
                    jobs=wire.jobs,
                    dlq=wire.dlq,
                    leases=wire.leases,
                    unique_keys=wire.unique_keys,
                    tx_id=None,
                )

            def execute_dml(
                self,
                sql: str,
                params_json: str | None = None,
                request_tag: str | None = None,
                transaction_tag: str | None = None,
            ) -> int:
                _ = (request_tag, transaction_tag)
                res = self.query(sql, params_json)
                return int(res.get("row_count_exact", 0))

            def execute_batch_dml(
                self,
                statements_json: str,
                request_tag: str | None = None,
                transaction_tag: str | None = None,
            ) -> list[int]:
                _ = (request_tag, transaction_tag)
                tx = wire.begin_sync_tx()
                counts = tx.execute_batch_dml(statements_json)
                tx.commit()
                return counts

            def update_ddl(
                self,
                statements: list[str],
                operation_id: str | None = None,
                timeout_seconds: float | None = None,
            ) -> str:
                _ = (operation_id, timeout_seconds)
                wire.ddl_statements.extend(statements)
                return "op-ddl"

            def cursor(
                self,
                *,
                staleness_mode: str = "strong",
                staleness_value: int = 0,
                request_tag: str | None = None,
                transaction_tag: str | None = None,
                param_encoder: Callable[[Any], str | None] | None = None,
                lazy_begin: bool = False,
            ) -> _QueueSyncCursor:
                _ = transaction_tag
                if lazy_begin:
                    msg = "Spanner cursors do not support lazy_begin"
                    raise NotSupportedError(msg)
                return _QueueSyncCursor(
                    client=self,
                    staleness_mode=staleness_mode,
                    staleness_value=staleness_value,
                    request_tag=request_tag,
                    param_encoder=param_encoder,
                )

            def close(self) -> None:
                return None

        return _SyncClient()

    def async_client(self) -> Any:
        sync_c = self.sync_client()

        class _AsyncClient:
            async def begin_read_write_transaction(
                self,
                transaction_tag: str | None = None,
                previous_transaction_id: bytes | None = None,
                exclude_txn_from_change_streams: bool = False,
                max_commit_delay_ms: int | None = None,
            ) -> _AsyncQueueRwTxHandle:
                return _AsyncQueueRwTxHandle(
                    sync_c.begin_read_write_transaction(
                        transaction_tag,
                        previous_transaction_id,
                        exclude_txn_from_change_streams,
                        max_commit_delay_ms,
                    )
                )

            async def query(
                self,
                sql: str,
                params_json: str | None = None,
                staleness_mode: str = "strong",
                staleness_value: int | None = None,
            ) -> dict[str, Any]:
                return dict(sync_c.query(sql, params_json, staleness_mode, staleness_value))

            async def execute_dml(
                self,
                sql: str,
                params_json: str | None = None,
                request_tag: str | None = None,
                transaction_tag: str | None = None,
            ) -> int:
                return int(sync_c.execute_dml(sql, params_json, request_tag, transaction_tag))

            async def execute_batch_dml(
                self,
                statements_json: str,
                request_tag: str | None = None,
                transaction_tag: str | None = None,
            ) -> list[int]:
                return list(sync_c.execute_batch_dml(statements_json, request_tag, transaction_tag))

            async def update_ddl(
                self,
                statements: list[str],
                operation_id: str | None = None,
                timeout_seconds: float | None = None,
            ) -> str:
                return str(sync_c.update_ddl(statements, operation_id, timeout_seconds))

            def cursor(
                self,
                *,
                staleness_mode: str = "strong",
                staleness_value: int = 0,
                request_tag: str | None = None,
                transaction_tag: str | None = None,
                param_encoder: Callable[[Any], str | None] | None = None,
                lazy_begin: bool = False,
            ) -> _QueueAsyncCursor:
                return _QueueAsyncCursor(
                    sync_c.cursor(
                        staleness_mode=staleness_mode,
                        staleness_value=staleness_value,
                        request_tag=request_tag,
                        transaction_tag=transaction_tag,
                        param_encoder=param_encoder,
                        lazy_begin=lazy_begin,
                    )
                )

            async def close(self) -> None:
                sync_c.close()

        return _AsyncClient()

    @staticmethod
    def _result_from_dicts(rows: list[dict[str, Any]], row_count: int = 0) -> dict[str, Any]:
        if not rows:
            return {"columns": [], "rows": [], "row_count_exact": row_count}
        cols = list(rows[0].keys())
        return {
            "columns": cols,
            "rows": [[r.get(c) for c in cols] for r in rows],
            "row_count_exact": len(rows),
        }

    def run_sql_against(
        self,
        sql: str,
        params_json: str | None,
        *,
        jobs: dict[tuple[int, str], dict[str, Any]],
        dlq: dict[str, dict[str, Any]],
        leases: dict[str, dict[str, Any]],
        unique_keys: dict[str, dict[str, Any]],
        tx_id: bytes | None,
    ) -> dict[str, Any]:
        params: dict[str, Any] = decode_json(params_json) if params_json else {}
        if self.dialect == "spangres":
            assert "@" not in sql
            for k in params:
                assert k.startswith("p") and k[1:].isdigit()
        else:
            assert "$1" not in sql
            assert "RETURNING *" not in sql
        self.tx_statements.append((tx_id, sql.strip(), params))
        upper = " ".join(sql.strip().upper().split())

        def _p(gsql_name: str, pg_ord: int) -> Any:
            return params[f"p{pg_ord}"] if self.dialect == "spangres" else params[gsql_name]

        if upper.startswith("SELECT TASK_ID FROM") and "IDEMPOTENCY_KEY" in upper:
            idem = str(_p("idempotency_key", 1))
            for job in jobs.values():
                if job.get("idempotency_key") == idem and job.get("status") in ("pending", "running"):
                    return self._result_from_dicts([{"task_id": job["task_id"]}])
            return self._result_from_dicts([])

        if upper.startswith("INSERT INTO VERTEBRA_QUEUE_JOBS"):
            shard_id = int(_p("shard_id", 1))
            task_id = str(_p("task_id", 2))
            jobs[(shard_id, task_id)] = {
                "shard_id": shard_id,
                "task_id": task_id,
                "task_name": _p("task_name", 3),
                "lane": _p("lane", 4),
                "payload": _p("payload", 5),
                "status": _p("status", 6) if self.dialect == "googlesql" else params["p6"],
                "attempt": int(_p("attempt", 7)),
                "max_retries": int(_p("max_retries", 8)),
                "scheduled_at": _p("scheduled_at", 9),
                "enqueued_at": float(_p("enqueued_at", 10)),
                "locked_until": _p("locked_until", 11),
                "consumer_name": _p("consumer_name", 12),
                "receipt_handle": _p("receipt_handle", 13),
                "idempotency_key": _p("idempotency_key", 14),
                "traceparent": _p("traceparent", 15),
                "headers": _p("headers", 16),
                "priority": int(_p("priority", 17) or 0),
                "expires_at_ms": _p("expires_at_ms", 18),
                "completed_at_ms": _p("completed_at_ms", 19),
                "worker_id": _p("worker_id", 20),
                "heartbeat_at_ms": _p("heartbeat_at_ms", 21),
                "result": _p("result", 22),
                "error": _p("error", 23),
                "last_error": _p("error", 23),
                "metadata": _p("metadata", 24),
                "cancel_requested": False,
            }
            return self._result_from_dicts([], row_count=1)

        if upper.startswith("SELECT SHARD_ID, TASK_ID, ATTEMPT FROM") and "FOR UPDATE" in upper:
            assert tx_id is not None
            lanes = set(_p("lanes", 1))
            now_ts = float(_p("now_ts", 2))
            batch_size = int(_p("batch_size", 3))
            ordered = sorted(
                jobs.values(),
                key=lambda j: (
                    -int(j.get("priority") or 0),
                    j.get("scheduled_at") if j.get("scheduled_at") is not None else j["enqueued_at"],
                    j["enqueued_at"],
                ),
            )
            cands: list[dict[str, Any]] = []
            for job in ordered:
                if len(cands) >= batch_size:
                    break
                if job["lane"] not in lanes:
                    continue
                is_pending = job["status"] == "pending" and (
                    job["scheduled_at"] is None or float(job["scheduled_at"]) <= now_ts
                )
                is_expired = (
                    job["status"] == "running"
                    and job["locked_until"] is not None
                    and float(job["locked_until"]) <= now_ts
                )
                if is_pending or is_expired:
                    cands.append({"shard_id": job["shard_id"], "task_id": job["task_id"], "attempt": job["attempt"]})
            return self._result_from_dicts(cands)

        if upper.startswith("UPDATE VERTEBRA_QUEUE_JOBS SET STATUS = 'RUNNING'"):
            assert tx_id is not None
            locked_until = float(_p("locked_until", 1))
            consumer_name = str(_p("consumer_name", 2))
            receipt_handle = str(_p("receipt_handle", 3))
            shard_id = int(_p("shard_id", 4))
            task_id = str(_p("task_id", 5))
            claimed_job = jobs.get((shard_id, task_id))
            if claimed_job is None:
                return self._result_from_dicts([])
            claimed_job["status"] = "running"
            claimed_job["attempt"] = int(claimed_job["attempt"]) + 1
            claimed_job["locked_until"] = locked_until
            claimed_job["consumer_name"] = consumer_name
            claimed_job["worker_id"] = consumer_name
            claimed_job["receipt_handle"] = receipt_handle
            claimed_job["cancel_requested"] = False
            return self._result_from_dicts([dict(claimed_job)])

        if upper.startswith("DELETE FROM VERTEBRA_QUEUE_JOBS"):
            if "STATUS IN ('ACKED'" in upper:
                before_ms = int(_p("before_ms", 1))
                to_del = [
                    job_key
                    for job_key, j in jobs.items()
                    if j["status"] in ("acked", "completed", "cancelled", "dead_letter", "expired")
                    and (
                        int(j["completed_at_ms"])
                        if j.get("completed_at_ms") is not None
                        else round(float(j["enqueued_at"]) * 1000)
                    )
                    < before_ms
                ]
                for job_key in to_del:
                    del jobs[job_key]
                return self._result_from_dicts([], row_count=len(to_del))
            shard_id = int(_p("shard_id", 1))
            task_id = str(_p("task_id", 2))
            target_job = jobs.get((shard_id, task_id))
            if "STATUS = 'DEAD_LETTER'" in upper:
                if target_job is not None and target_job["status"] == "dead_letter":
                    del jobs[(shard_id, task_id)]
                    return self._result_from_dicts([], row_count=1)
                return self._result_from_dicts([], row_count=0)
            if "ATTEMPT =" in upper or "ATTEMPT =" in upper:
                attempt = int(_p("attempt", 3))
                if (
                    target_job is not None
                    and target_job["status"] == "running"
                    and int(target_job["attempt"]) == attempt
                ):
                    del jobs[(shard_id, task_id)]
                    return self._result_from_dicts([], row_count=1)
                return self._result_from_dicts([], row_count=0)
            if target_job is not None:
                del jobs[(shard_id, task_id)]
                return self._result_from_dicts([], row_count=1)
            return self._result_from_dicts([], row_count=0)

        if upper.startswith("UPDATE VERTEBRA_QUEUE_JOBS SET STATUS = 'ACKED'"):
            shard_id = int(_p("shard_id", 1))
            task_id = str(_p("task_id", 2))
            attempt = int(_p("attempt", 3))
            completed_at_ms = int(_p("completed_at_ms", 4))
            acked_job = jobs.get((shard_id, task_id))
            if acked_job is not None and acked_job["status"] == "running" and int(acked_job["attempt"]) == attempt:
                acked_job["status"] = "acked"
                acked_job["locked_until"] = None
                acked_job["worker_id"] = None
                acked_job["consumer_name"] = None
                acked_job["cancel_requested"] = False
                acked_job["completed_at_ms"] = completed_at_ms
                return self._result_from_dicts([], row_count=1)
            return self._result_from_dicts([], row_count=0)

        if upper.startswith("SELECT * FROM VERTEBRA_QUEUE_JOBS WHERE SHARD_ID"):
            shard_id = int(_p("shard_id", 1))
            task_id = str(_p("task_id", 2))
            found_job = jobs.get((shard_id, task_id))
            return self._result_from_dicts([dict(found_job)] if found_job is not None else [])

        if upper.startswith("SELECT * FROM VERTEBRA_QUEUE_JOBS"):
            ordered_jobs = sorted(jobs.values(), key=lambda j: float(j["enqueued_at"]))
            if "WHERE LANE =" in upper and "STATUS =" in upper:
                lane = str(_p("lane", 1))
                st = str(_p("status", 2))
                lim = int(_p("limit", 3))
                matched = [dict(j) for j in ordered_jobs if j["lane"] == lane and j["status"] == st][:lim]
            elif "WHERE LANE =" in upper:
                lane = str(_p("lane", 1))
                lim = int(_p("limit", 2))
                matched = [dict(j) for j in ordered_jobs if j["lane"] == lane][:lim]
            elif "WHERE STATUS =" in upper:
                st = str(_p("status", 1))
                lim = int(_p("limit", 2))
                matched = [dict(j) for j in ordered_jobs if j["status"] == st][:lim]
            else:
                lim = int(_p("limit", 1))
                matched = [dict(j) for j in ordered_jobs][:lim]
            return self._result_from_dicts(matched)

        if upper.startswith("SELECT J.* FROM VERTEBRA_QUEUE_JOBS J LEFT JOIN VERTEBRA_QUEUE_UNIQUE_KEYS U"):
            key = str(_p("key", 1))
            lane_filter = str(_p("lane", 2)) if "J.LANE =" in upper else None
            reserved_job_ids = {
                str(r["job_id"]) for r in unique_keys.values() if r.get("unique_key") == key and r.get("job_id")
            }
            candidates = [
                dict(j)
                for j in sorted(jobs.values(), key=lambda item: float(item["enqueued_at"]), reverse=True)
                if (j["task_id"] in reserved_job_ids or j.get("idempotency_key") == key)
                and (lane_filter is None or j["lane"] == lane_filter)
            ]
            return self._result_from_dicts(candidates[:1])

        if upper.startswith("SELECT MIN(SCHEDULED_AT) AS MIN_SCHED"):
            lanes = set(_p("lanes", 1))
            now_ts = float(_p("now_ts", 2))
            vals = [
                float(j["scheduled_at"])
                for j in jobs.values()
                if j["lane"] in lanes
                and j["status"] == "pending"
                and j["scheduled_at"] is not None
                and float(j["scheduled_at"]) > now_ts
            ]
            return self._result_from_dicts([{"min_sched": min(vals) if vals else None}])

        if upper.startswith("INSERT INTO VERTEBRA_QUEUE_DLQ"):
            dlq_id = str(_p("dlq_id", 1))
            dlq[dlq_id] = {
                "dlq_id": dlq_id,
                "shard_id": int(_p("shard_id", 2)),
                "task_id": str(_p("task_id", 3)),
                "task_name": str(_p("task_name", 4)),
                "lane": str(_p("lane", 5)),
                "payload": str(_p("payload", 6)),
                "error_type": str(_p("error_type", 7)),
                "error_message": str(_p("error_message", 8)),
                "failed_at": float(_p("failed_at", 9)),
            }
            return self._result_from_dicts([], row_count=1)

        if upper.startswith("SELECT * FROM VERTEBRA_QUEUE_DLQ ORDER BY"):
            lim = int(_p("limit", 1))
            rows = sorted(dlq.values(), key=lambda d: float(d["failed_at"]), reverse=True)[:lim]
            return self._result_from_dicts([dict(r) for r in rows])

        if upper.startswith("SELECT * FROM VERTEBRA_QUEUE_DLQ WHERE DLQ_ID"):
            dlq_id = str(_p("dlq_id", 1))
            item = dlq.get(dlq_id)
            return self._result_from_dicts([dict(item)] if item is not None else [])

        if upper.startswith("DELETE FROM VERTEBRA_QUEUE_DLQ WHERE DLQ_ID"):
            dlq_id = str(_p("dlq_id", 1))
            if dlq_id in dlq:
                del dlq[dlq_id]
                return self._result_from_dicts([], row_count=1)
            return self._result_from_dicts([], row_count=0)

        if upper.startswith("UPDATE VERTEBRA_QUEUE_JOBS SET STATUS = 'DEAD_LETTER'"):
            last_err = str(_p("last_error", 1))
            shard_id = int(_p("shard_id", 2))
            task_id = str(_p("task_id", 3))
            attempt = int(_p("attempt", 4))
            completed_at_ms = int(_p("completed_at_ms", 5))
            dlq_job = jobs.get((shard_id, task_id))
            if dlq_job is not None and int(dlq_job["attempt"]) == attempt:
                dlq_job["status"] = "dead_letter"
                dlq_job["locked_until"] = None
                dlq_job["worker_id"] = None
                dlq_job["consumer_name"] = None
                dlq_job["receipt_handle"] = None
                dlq_job["cancel_requested"] = False
                dlq_job["last_error"] = last_err
                dlq_job["error"] = last_err
                dlq_job["completed_at_ms"] = completed_at_ms
                return self._result_from_dicts([], row_count=1)
            return self._result_from_dicts([], row_count=0)

        if upper.startswith("UPDATE VERTEBRA_QUEUE_JOBS SET STATUS = 'PENDING', SCHEDULED_AT"):
            sched_at = float(_p("scheduled_at", 1))
            last_err = str(_p("last_error", 2))
            shard_id = int(_p("shard_id", 3))
            task_id = str(_p("task_id", 4))
            attempt = int(_p("attempt", 5))
            retry_job = jobs.get((shard_id, task_id))
            if retry_job is not None and int(retry_job["attempt"]) == attempt:
                retry_job["status"] = "pending"
                retry_job["scheduled_at"] = sched_at
                retry_job["locked_until"] = None
                retry_job["consumer_name"] = None
                retry_job["worker_id"] = None
                retry_job["receipt_handle"] = None
                retry_job["cancel_requested"] = False
                retry_job["last_error"] = last_err
                retry_job["error"] = last_err
                return self._result_from_dicts([], row_count=1)
            return self._result_from_dicts([], row_count=0)

        if upper.startswith("UPDATE VERTEBRA_QUEUE_JOBS SET STATUS = 'PENDING', ATTEMPT ="):
            released_attempt = int(_p("released_attempt", 1))
            scheduled_at = _p("scheduled_at", 2)
            shard_id = int(_p("shard_id", 3))
            task_id = str(_p("task_id", 4))
            attempt = int(_p("attempt", 5))
            rel_job = jobs.get((shard_id, task_id))
            if rel_job is not None and rel_job["status"] == "running" and int(rel_job["attempt"]) == attempt:
                if "CONSUMER_NAME = " in upper:
                    worker_id = str(_p("worker_id", 6))
                    if rel_job.get("consumer_name") != worker_id:
                        return self._result_from_dicts([], row_count=0)
                rel_job["status"] = "pending"
                rel_job["attempt"] = released_attempt
                rel_job["scheduled_at"] = scheduled_at
                rel_job["locked_until"] = None
                rel_job["consumer_name"] = None
                rel_job["worker_id"] = None
                rel_job["receipt_handle"] = None
                rel_job["cancel_requested"] = False
                return self._result_from_dicts([], row_count=1)
            return self._result_from_dicts([], row_count=0)

        if upper.startswith("UPDATE VERTEBRA_QUEUE_JOBS SET CANCEL_REQUESTED = TRUE"):
            shard_id = int(_p("shard_id", 1))
            task_id = str(_p("task_id", 2))
            target_job = jobs.get((shard_id, task_id))
            if target_job is not None and target_job["status"] == "running":
                target_job["cancel_requested"] = True
                return self._result_from_dicts([], row_count=1)
            return self._result_from_dicts([], row_count=0)

        if upper.startswith("UPDATE VERTEBRA_QUEUE_JOBS SET LOCKED_UNTIL"):
            if "THEN RETURN" in upper or "RETURNING" in upper:
                assert tx_id is not None
                locked_until = float(_p("locked_until", 1))
                task_ids = {str(tid) for tid in _p("task_ids", 2)}
                worker_id = str(_p("worker_id", 3))
                returned: list[dict[str, Any]] = []
                for job in jobs.values():
                    if (
                        job["task_id"] in task_ids
                        and job.get("consumer_name") == worker_id
                        and job["status"] == "running"
                    ):
                        job["locked_until"] = locked_until
                        returned.append(
                            {
                                "task_id": job["task_id"],
                                "cancel_requested": bool(job.get("cancel_requested", False)),
                            }
                        )
                return self._result_from_dicts(returned)
            locked_until = float(_p("locked_until", 1))
            shard_id = int(_p("shard_id", 2))
            task_id = str(_p("task_id", 3))
            worker_id = str(_p("worker_id", 4))
            hb_job = jobs.get((shard_id, task_id))
            if hb_job is not None and hb_job["status"] == "running" and hb_job.get("consumer_name") == worker_id:
                hb_job["locked_until"] = locked_until
                return self._result_from_dicts([], row_count=1)
            return self._result_from_dicts([], row_count=0)

        if upper.startswith("UPDATE VERTEBRA_QUEUE_JOBS SET STATUS = 'PENDING', LOCKED_UNTIL = NULL"):
            now_ts = float(_p("now_ts", 1))
            reaped = 0
            for job in jobs.values():
                if (
                    job["status"] == "running"
                    and job["locked_until"] is not None
                    and float(job["locked_until"]) <= now_ts
                ):
                    job["status"] = "pending"
                    job["locked_until"] = None
                    job["consumer_name"] = None
                    job["worker_id"] = None
                    job["receipt_handle"] = None
                    job["cancel_requested"] = False
                    reaped += 1
            return self._result_from_dicts([], row_count=reaped)

        if upper.startswith("SELECT SHARD_ID, TASK_ID FROM VERTEBRA_QUEUE_JOBS WHERE STATUS = 'PENDING'"):
            now_ts = float(_p("now_ts", 1))
            lim = int(_p("limit", 2))
            due = [
                {"shard_id": j["shard_id"], "task_id": j["task_id"]}
                for j in jobs.values()
                if j["status"] == "pending" and j["scheduled_at"] is not None and float(j["scheduled_at"]) <= now_ts
            ][:lim]
            return self._result_from_dicts(due)

        if upper.startswith("SELECT SHARD_ID, TASK_ID FROM VERTEBRA_QUEUE_JOBS WHERE STATUS IN ('ACKED'"):
            before_ms = int(_p("before_ms", 1))
            lim = int(_p("limit", 2))
            term_rows = [
                j
                for j in jobs.values()
                if j["status"] in ("acked", "completed", "cancelled", "dead_letter", "expired")
                and (
                    int(j["completed_at_ms"])
                    if j.get("completed_at_ms") is not None
                    else round(float(j["enqueued_at"]) * 1000)
                )
                < before_ms
            ]
            term_rows.sort(
                key=lambda j: (
                    int(j["completed_at_ms"])
                    if j.get("completed_at_ms") is not None
                    else round(float(j["enqueued_at"]) * 1000)
                )
            )
            return self._result_from_dicts(
                [{"shard_id": j["shard_id"], "task_id": j["task_id"]} for j in term_rows[:lim]]
            )

        if upper.startswith("SELECT SHARD_ID, TASK_ID FROM VERTEBRA_QUEUE_JOBS WHERE STATUS IN ('PENDING', 'RUNNING')"):
            now_ms = int(_p("now_ms", 1))
            lim = int(_p("limit", 2))
            overdue = [
                j
                for j in jobs.values()
                if j["status"] in ("pending", "running")
                and j.get("expires_at_ms") is not None
                and int(j["expires_at_ms"]) <= now_ms
            ]
            overdue.sort(key=lambda j: int(j["expires_at_ms"]))
            return self._result_from_dicts(
                [{"shard_id": j["shard_id"], "task_id": j["task_id"]} for j in overdue[:lim]]
            )

        if upper.startswith("UPDATE VERTEBRA_QUEUE_JOBS SET SCHEDULED_AT = NULL"):
            shard_id = int(_p("shard_id", 1))
            task_id = str(_p("task_id", 2))
            prom_job = jobs.get((shard_id, task_id))
            if prom_job is not None:
                prom_job["scheduled_at"] = None
                return self._result_from_dicts([], row_count=1)
            return self._result_from_dicts([], row_count=0)

        if upper.startswith("UPDATE VERTEBRA_QUEUE_JOBS SET STATUS = 'CANCELLED'"):
            shard_id = int(_p("shard_id", 1))
            task_id = str(_p("task_id", 2))
            completed_at_ms = int(_p("completed_at_ms", 3))
            canc_job = jobs.get((shard_id, task_id))
            if canc_job is not None and canc_job["status"] in ("pending", "running"):
                canc_job["status"] = "cancelled"
                canc_job["locked_until"] = None
                canc_job["worker_id"] = None
                canc_job["consumer_name"] = None
                canc_job["completed_at_ms"] = completed_at_ms
                if "ERROR =" in upper:
                    err_val = str(_p("error", 4))
                    canc_job["error"] = err_val
                    canc_job["last_error"] = err_val
                return self._result_from_dicts([], row_count=1)
            return self._result_from_dicts([], row_count=0)

        if upper.startswith("UPDATE VERTEBRA_QUEUE_JOBS SET WORKER_ID ="):
            worker_id = str(_p("worker_id", 1))
            shard_id = int(_p("shard_id", 2))
            task_id = str(_p("task_id", 3))
            attempt = int(_p("attempt", 4))
            target = jobs.get((shard_id, task_id))
            if target is not None and target["status"] == "running" and int(target["attempt"]) == attempt:
                target["worker_id"] = worker_id
                target["consumer_name"] = worker_id
                return self._result_from_dicts([], row_count=1)
            return self._result_from_dicts([], row_count=0)

        if upper.startswith("UPDATE VERTEBRA_QUEUE_JOBS SET HEARTBEAT_AT_MS = NULL"):
            shard_id = int(_p("shard_id", 1))
            task_id = str(_p("task_id", 2))
            target = jobs.get((shard_id, task_id))
            if target is not None:
                target["heartbeat_at_ms"] = None
                return self._result_from_dicts([], row_count=1)
            return self._result_from_dicts([], row_count=0)

        if upper.startswith("UPDATE VERTEBRA_QUEUE_JOBS SET HEARTBEAT_AT_MS ="):
            hb_ms = int(_p("heartbeat_at_ms", 1))
            shard_id = int(_p("shard_id", 2))
            task_id = str(_p("task_id", 3))
            target = jobs.get((shard_id, task_id))
            if target is not None and target["status"] == "running":
                target["heartbeat_at_ms"] = hb_ms
                return self._result_from_dicts([], row_count=1)
            return self._result_from_dicts([], row_count=0)

        if upper.startswith("UPDATE VERTEBRA_QUEUE_JOBS SET STATUS = 'EXPIRED'"):
            if "WHERE SHARD_ID =" in upper:
                shard_id = int(_p("shard_id", 1))
                task_id = str(_p("task_id", 2))
                now_ms = int(_p("now_ms", 3))
                target = jobs.get((shard_id, task_id))
                if target is not None:
                    target["status"] = "expired"
                    target["locked_until"] = None
                    target["worker_id"] = None
                    target["consumer_name"] = None
                    target["completed_at_ms"] = now_ms
                    return self._result_from_dicts([], row_count=1)
                return self._result_from_dicts([], row_count=0)
            now_ms = int(_p("now_ms", 1))
            expired_count = 0
            for job in jobs.values():
                if (
                    job["status"] in ("pending", "running")
                    and job.get("expires_at_ms") is not None
                    and int(job["expires_at_ms"]) <= now_ms
                ):
                    job["status"] = "expired"
                    job["locked_until"] = None
                    job["worker_id"] = None
                    job["consumer_name"] = None
                    job["completed_at_ms"] = now_ms
                    expired_count += 1
            return self._result_from_dicts([], row_count=expired_count)

        if "VERTEBRA_QUEUE_LEASES" in upper and "ON CONFLICT" in upper:
            lease_key = str(params["p1"])
            owner_id = str(params["p2"])
            expires_at = float(params["p3"])
            slot = params["p4"]
            now_ts = float(params["p5"])
            existing = leases.get(lease_key)
            if existing is None or float(existing["expires_at"]) <= now_ts or existing["owner_id"] == owner_id:
                rec = {
                    "lease_key": lease_key,
                    "owner_id": owner_id,
                    "expires_at": expires_at,
                    "last_slot": slot if slot is not None else (existing.get("last_slot") if existing else None),
                }
                leases[lease_key] = rec
                return self._result_from_dicts([dict(rec)])
            return self._result_from_dicts([])

        if upper.startswith("SELECT LEASE_KEY, OWNER_ID, EXPIRES_AT, LAST_SLOT FROM VERTEBRA_QUEUE_LEASES"):
            lease_key = str(params["lease_key"])
            existing = leases.get(lease_key)
            return self._result_from_dicts([dict(existing)] if existing is not None else [])

        if upper.startswith("INSERT INTO VERTEBRA_QUEUE_LEASES"):
            ins_lease_key = str(params["lease_key"])
            ins_rec: dict[str, Any] = {
                "lease_key": ins_lease_key,
                "owner_id": str(params["owner_id"]),
                "expires_at": float(params["expires_at"]),
                "last_slot": params.get("last_slot"),
            }
            leases[ins_lease_key] = ins_rec
            return self._result_from_dicts([], row_count=1)

        if upper.startswith("UPDATE VERTEBRA_QUEUE_LEASES"):
            lease_key = str(params["lease_key"])
            leases[lease_key] = {
                "lease_key": lease_key,
                "owner_id": str(params["owner_id"]),
                "expires_at": float(params["expires_at"]),
                "last_slot": params.get("last_slot"),
            }
            return self._result_from_dicts([], row_count=1)

        if upper.startswith("DELETE FROM VERTEBRA_QUEUE_LEASES"):
            lease_key = str(_p("lease_key", 1))
            owner_id = str(_p("owner_id", 2))
            existing = leases.get(lease_key)
            if existing is not None and existing["owner_id"] == owner_id:
                del leases[lease_key]
                return self._result_from_dicts([], row_count=1)
            return self._result_from_dicts([], row_count=0)

        if "VERTEBRA_QUEUE_UNIQUE_KEYS" in upper and "ON CONFLICT" in upper:
            key = str(params["p1"])
            expires_at = float(params["p2"])
            now_ts = float(params["p3"])
            existing_uk = unique_keys.get(key)
            if existing_uk is None or (
                existing_uk.get("expires_at") is not None and float(existing_uk["expires_at"]) <= now_ts
            ):
                unique_keys[key] = {"unique_key": key, "expires_at": expires_at}
                return self._result_from_dicts([{"unique_key": key}])
            return self._result_from_dicts([])

        if upper.startswith(
            "SELECT UNIQUE_KEY, EXPIRES_AT, JOB_ID, TASK_NAME, CREATED_AT_MS FROM VERTEBRA_QUEUE_UNIQUE_KEYS"
        ):
            key = str(_p("key", 1))
            existing_uk = unique_keys.get(key)
            return self._result_from_dicts([dict(existing_uk)] if existing_uk is not None else [])

        if upper.startswith("SELECT UNIQUE_KEY, JOB_ID, TASK_NAME, CREATED_AT_MS FROM VERTEBRA_QUEUE_UNIQUE_KEYS"):
            key = str(_p("key", 1))
            now_ts = float(_p("now_ts", 2))
            existing_uk = unique_keys.get(key)
            if existing_uk is not None and (
                existing_uk.get("expires_at") is None or float(existing_uk["expires_at"]) > now_ts
            ):
                return self._result_from_dicts([dict(existing_uk)])
            return self._result_from_dicts([])

        if upper.startswith("SELECT UNIQUE_KEY, EXPIRES_AT FROM VERTEBRA_QUEUE_UNIQUE_KEYS"):
            key = str(params["key"])
            existing_uk = unique_keys.get(key)
            return self._result_from_dicts([dict(existing_uk)] if existing_uk is not None else [])

        if upper.startswith("INSERT INTO VERTEBRA_QUEUE_UNIQUE_KEYS"):
            key = str(_p("key", 1))
            raw_exp = _p("expires_at", 2)
            rec_uk: dict[str, Any] = {
                "unique_key": key,
                "expires_at": float(raw_exp) if raw_exp is not None else None,
            }
            if "JOB_ID" in upper:
                rec_uk["job_id"] = _p("job_id", 3)
                rec_uk["task_name"] = _p("task_name", 4)
                rec_uk["created_at_ms"] = _p("created_at_ms", 5)
            unique_keys[key] = rec_uk
            return self._result_from_dicts([], row_count=1)

        if upper.startswith("UPDATE VERTEBRA_QUEUE_UNIQUE_KEYS"):
            key = str(_p("key", 1))
            raw_exp = _p("expires_at", 2)
            rec_uk_upd: dict[str, Any] = {
                "unique_key": key,
                "expires_at": float(raw_exp) if raw_exp is not None else None,
            }
            if "JOB_ID" in upper:
                rec_uk_upd["job_id"] = _p("job_id", 3)
                rec_uk_upd["task_name"] = _p("task_name", 4)
                rec_uk_upd["created_at_ms"] = _p("created_at_ms", 5)
            unique_keys[key] = rec_uk_upd
            return self._result_from_dicts([], row_count=1)

        if upper.startswith("DELETE FROM VERTEBRA_QUEUE_UNIQUE_KEYS"):
            if "EXPIRES_AT IS NOT NULL" in upper:
                before_s = float(_p("before_s", 1))
                to_drop = [
                    k
                    for k, v in unique_keys.items()
                    if v.get("expires_at") is not None and float(v["expires_at"]) <= before_s
                ]
                for k in to_drop:
                    del unique_keys[k]
                return self._result_from_dicts([], row_count=len(to_drop))
            key = str(_p("key", 1))
            existing_uk = unique_keys.get(key)
            if existing_uk is None:
                return self._result_from_dicts([], row_count=0)
            if "JOB_ID =" in upper:
                expected_job_id = str(_p("expected_job_id", 2))
                if existing_uk.get("job_id") != expected_job_id:
                    return self._result_from_dicts([], row_count=0)
            del unique_keys[key]
            return self._result_from_dicts([], row_count=1)

        msg = f"Unhandled SQL in _InMemorySpannerQueueWire ({self.dialect}): {sql}"
        raise AssertionError(msg)


@pytest.mark.anyio
@pytest.mark.parametrize("dialect", ["googlesql", "spangres"])
async def test_spanner_queue_stores_interactive_rw_claim_abort_retry_fencing_and_leases(
    dialect: Literal["googlesql", "spangres"],
) -> None:
    """SyncSpannerQueueStore and AsyncSpannerQueueStore claim atomically via run_in_transaction, retry Aborted, fence attempts, and prevent lease theft across GoogleSQL and Spangres."""
    wire = _InMemorySpannerQueueWire(dialect)
    cfg = SpannerConfig(
        project_id="p",
        instance_id="i",
        database_id="d",
        dialect=dialect,
        endpoint="http://localhost:9010",
    )
    sync_drv = SyncSpannerDriver(cfg, client=wire.sync_client())
    async_drv = AsyncSpannerDriver(cfg, client=wire.async_client())
    sync_store = SyncSpannerQueueStore(sync_drv, shard_count=8)
    async_store = AsyncSpannerQueueStore(async_drv, shard_count=8)

    assert isinstance(sync_store, SyncQueueStore)
    assert isinstance(async_store, AsyncQueueStore)

    await async_store.ensure_schema()
    assert len(wire.ddl_statements) == 5

    job_id = str(uuid4())
    enqueued_id = sync_store.enqueue(
        QueueEntry(
            job_id=job_id,
            queue="io",
            task_name="sync_job",
            payload=b'{"x": 1}',
            attempt=1,
            max_attempts=2,
            headers={"idempotency_key": "idem-spanner-1"},
        )
    )
    assert enqueued_id == job_id
    dup_id = await async_store.enqueue(
        QueueEntry(
            job_id=str(uuid4()),
            queue="io",
            task_name="sync_job",
            payload=b'{"x": 1}',
            attempt=1,
            max_attempts=2,
            headers={"idempotency_key": "idem-spanner-1"},
        )
    )
    assert dup_id == job_id

    wire.abort_remaining = 1
    commits_before = len(wire.commits)
    claimed = await async_store.claim(["io"], limit=2, worker_id="w-1", lease_seconds=30.0)
    assert len(claimed) == 1
    assert claimed[0].job_id == job_id
    assert claimed[0].attempt == 1
    assert len(wire.commits) == commits_before + 1
    assert any(prev is not None for prev in wire.previous_tx_ids)

    claim_tx_id = wire.commits[-1]
    claim_tx_sqls = [s for tid, s, _ in wire.tx_statements if tid == claim_tx_id]
    assert len(claim_tx_sqls) == 2
    assert "FOR UPDATE" in claim_tx_sqls[0].upper()
    if dialect == "googlesql":
        assert "THEN RETURN *" in claim_tx_sqls[1].upper()
    else:
        assert "RETURNING *" in claim_tx_sqls[1].upper()

    assert await async_store.heartbeat([job_id], worker_id="w-1", lease_seconds=60.0) == 1
    assert await async_store.ack(job_id, attempt=99) is False

    assert await async_store.nack(job_id, attempt=1, error="transient", retry_delay_s=0.0) is True
    claimed_retry = sync_store.claim(["io"], limit=1, worker_id="w-2", lease_seconds=30.0)
    assert len(claimed_retry) == 1
    assert claimed_retry[0].attempt == 2
    assert sync_store.ack(job_id, attempt=1) is False
    assert sync_store.nack(job_id, attempt=2, error="fatal", retry_delay_s=None) is True
    assert len(wire.dlq) == 1

    assert await async_store.acquire_lease("cron:hourly", owner_id="node-a", ttl_seconds=60.0) is True
    assert await async_store.acquire_lease("cron:hourly", owner_id="node-b", ttl_seconds=60.0) is False
    assert await async_store.acquire_lease("cron:hourly", owner_id="node-a", ttl_seconds=90.0) is True
    assert await async_store.release_lease("cron:hourly", owner_id="node-b") is False
    assert await async_store.release_lease("cron:hourly", owner_id="node-a") is True
    assert sync_store.acquire_lease("cron:hourly", owner_id="node-b", ttl_seconds=60.0) is True

    assert sync_store.reserve_unique_key("uk-1", ttl_seconds=60.0) is True
    assert await async_store.reserve_unique_key("uk-1", ttl_seconds=60.0) is False
    assert await async_store.release_unique_key("uk-1") is True
    assert await async_store.reserve_unique_key("uk-1", ttl_seconds=60.0) is True

    await async_store.aclose()
    sync_store.close()


@pytest.mark.anyio
@pytest.mark.parametrize("dialect", ["googlesql", "spangres"])
async def test_spanner_queue_backend_integrations_and_stateless_receipt_handles(
    dialect: Literal["googlesql", "spangres"],
) -> None:
    """SpannerQueueBackend powers QueueService, litestar-queues StoreQueueBackend, and Django TaskBackend with zero receipt-index leaks."""
    wire = _InMemorySpannerQueueWire(dialect)
    cfg = SpannerConfig(
        project_id="p",
        instance_id="i",
        database_id="d",
        dialect=dialect,
        endpoint="http://localhost:9010",
    )
    sync_drv = SyncSpannerDriver(cfg, client=wire.sync_client())
    async_drv = AsyncSpannerDriver(cfg, client=wire.async_client())

    settings = QueueBackendSettings(
        kind="spangres" if dialect == "spangres" else "spanner",
        dsn=f"{'spangres' if dialect == 'spangres' else 'spanner'}://projects/p/instances/i/databases/d",
        driver=async_drv,
        sync_driver=sync_drv,
        visibility_timeout_seconds=0.01,
        poll_interval_seconds=0.01,
    )
    qsvc = QueueService(settings)
    backend = qsvc.backend
    assert isinstance(backend, SpannerQueueBackend)

    for idx in range(25):
        await backend.enqueue(
            TaskEnvelope(
                task_id=f"timeout-{idx}",
                task_name="noop",
                lane="io",
                attempt=1,
                max_retries=3,
                enqueued_at=time.time(),
            )
        )
    batch = await backend.dequeue(("io",), batch_size=25, visibility_timeout_s=0.001)
    assert len(batch) == 25
    assert all((item.receipt_handle or "").startswith("spn:") for item in batch)
    await asyncio.sleep(0.005)
    reclaimed = await backend.dequeue(("io",), batch_size=5, visibility_timeout_s=30.0)
    assert len(reclaimed) == 5
    assert all(item.attempt == 2 for item in reclaimed)
    assert reclaimed[0].receipt_handle is not None
    await backend.ack(reclaimed[0].receipt_handle)
    for rest in reclaimed[1:]:
        await backend.ack(rest)
    for item in await backend.dequeue(("io",), batch_size=25, visibility_timeout_s=30.0):
        await backend.ack(item)

    django_backend = DjangoVertebraTaskBackend(alias=f"spanner_{dialect}", params={"OPTIONS": {"queue_service": qsvc}})

    @django_backend.task("multiply_pair")
    def multiply_pair(a: int, b: int) -> int:
        return a * b

    dj_res = django_backend.enqueue(multiply_pair, 6, 7)
    assert dj_res.id != ""
    drained = await qsvc.drain_once(("io",))
    assert drained == [42]

    assert backend.store is not None
    litestar_backend = StoreQueueBackend(store=backend.store)
    ls_rec = await litestar_backend.enqueue("audit.log", args=("ok",), queue="default", max_retries=1)
    claimed_ls = await litestar_backend.claim_task(ls_rec.id, expected_retry_count=0)
    assert claimed_ls is not None
    assert claimed_ls.id == ls_rec.id
    assert claimed_ls.status == "running"
    assert await litestar_backend.claim_task(ls_rec.id, expected_retry_count=0) is None
    await litestar_backend.complete_task(ls_rec.id, expected_retry_count=0)

    await qsvc.close()


@pytest.mark.anyio
@pytest.mark.parametrize("dialect", ["googlesql", "spangres"])
async def test_spanner_queue_store_table_validation_and_store_dlq_replay(
    dialect: Literal["googlesql", "spangres"],
) -> None:
    """Verify Spanner queue stores reject unsafe table_name and replay_dlq cleans up dead_letter rows."""
    wire = _InMemorySpannerQueueWire(dialect)
    cfg = SpannerConfig(
        project_id="p",
        instance_id="i",
        database_id="d",
        dialect=dialect,
        endpoint="http://localhost:9010",
    )
    sync_drv = SyncSpannerDriver(cfg, client=wire.sync_client())
    async_drv = AsyncSpannerDriver(cfg, client=wire.async_client())

    with pytest.raises(ValueError, match="table_name"):
        SyncSpannerQueueStore(sync_drv, table_name="bad; DROP TABLE vertebra_queue_jobs")
    with pytest.raises(ValueError, match="table_name"):
        AsyncSpannerQueueStore(async_drv, table_name="bad; DROP TABLE vertebra_queue_jobs")

    settings = QueueBackendSettings(
        kind="spangres" if dialect == "spangres" else "spanner",
        dsn=f"{'spangres' if dialect == 'spangres' else 'spanner'}://projects/p/instances/i/databases/d",
        driver=async_drv,
        sync_driver=sync_drv,
    )
    backend = SpannerQueueBackend(settings)
    env = TaskEnvelope(
        task_id="dlq-replay-1",
        task_name="flaky",
        lane="io",
        attempt=1,
        max_retries=1,
        enqueued_at=time.time(),
    )
    await backend.enqueue(env)
    claimed = await backend.dequeue(("io",), batch_size=1)
    assert len(claimed) == 1
    dlq_entry = await backend.nack(claimed[0], error="boom", send_to_dlq=True)
    assert dlq_entry is not None

    replayed = await backend.replay_dlq(dlq_entry.dlq_id)
    assert replayed is not None
    reclaimed = await backend.dequeue(("io",), batch_size=1)
    assert len(reclaimed) == 1
    assert reclaimed[0].task_id == "dlq-replay-1"
    assert reclaimed[0].attempt == 1
    await backend.ack(reclaimed[0])
    await backend.close()


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        ("", -7286425919675154353),
        (b"", -7286425919675154353),
        ("a", -5528939962900187677),
        ("abc", 2640714258260161385),
        ("abcd", 1897425971756105985),
        ("alphabet", -2427165924636348523),
        ("user-42", 5340128202724118949),
        ("hello world", 6381520714923946011),
        ("1234567890123456", -1207638713069763548),
        ("12345678901234567", -8899476072607698506),
        ("a" * 32, -1553158580277161704),
        ("a" * 40, 2168401864796137711),
        ("a" * 64, 5893282057753879417),
        ("a" * 65, 3757222151784111843),
        ("a" * 128, -1828092727725220631),
        ("café-🚀", -3691481111669660328),
    ],
)
def test_farm_fingerprint64_matches_google_reference_vectors(payload: bytes | str, expected: int) -> None:
    """farm_fingerprint64 matches Google FarmHash Fingerprint64 across all byte-length branches and UTF-8."""
    assert farm_fingerprint64(payload) == expected


@pytest.mark.parametrize(
    ("task_id", "shard_count"),
    [
        ("", 16),
        ("abc", 16),
        ("alphabet", 16),
        ("user-42", 8),
        ("café-🚀", 32),
        ("x" * 96, 64),
        ("single-shard", 1),
        ("zero-shard", 0),
    ],
)
def test_compute_spanner_shard_id_uses_farm_fingerprint_and_delegates(task_id: str, shard_count: int) -> None:
    """compute_spanner_shard_id computes MOD(ABS(FARM_FINGERPRINT), shard_count) and matches SpannerQueueBackend."""
    expected_shards = max(1, shard_count)
    expected = abs(farm_fingerprint64(task_id)) % expected_shards
    shard_id = compute_spanner_shard_id(task_id, shard_count)
    assert shard_id == expected
    assert 0 <= shard_id < expected_shards
    assert SpannerQueueBackend.compute_shard_id(task_id, shard_count) == expected


@pytest.mark.anyio
@pytest.mark.parametrize("dialect", ["googlesql", "spangres"])
async def test_spanner_queue_store_extended_capabilities_across_dialects(
    dialect: Literal["googlesql", "spangres"],
) -> None:
    """SyncSpannerQueueStore and AsyncSpannerQueueStore implement all extended AsyncQueueStore capabilities across dialects."""
    wire = _InMemorySpannerQueueWire(dialect)
    cfg = SpannerConfig(
        project_id="p",
        instance_id="i",
        database_id="d",
        dialect=dialect,
        endpoint="http://localhost:9010",
    )
    sync_drv = SyncSpannerDriver(cfg, client=wire.sync_client())
    async_drv = AsyncSpannerDriver(cfg, client=wire.async_client())
    sync_store = SyncSpannerQueueStore(sync_drv, shard_count=8, cleanup_on_ack=False)
    async_store = AsyncSpannerQueueStore(async_drv, shard_count=8, cleanup_on_ack=False)

    await async_store.ensure_schema()

    now_ms = int(time.time() * 1000)
    j1 = await async_store.enqueue(
        QueueEntry(
            job_id="ext-job-1",
            queue="q-alpha",
            task_name="task.one",
            payload=b"p1",
            priority=5,
            headers={"idempotency_key": "k-1"},
        )
    )
    j2 = sync_store.enqueue(
        QueueEntry(
            job_id="ext-job-2",
            queue="q-beta",
            task_name="task.two",
            payload=b"p2",
            priority=10,
            expires_at_ms=now_ms - 1000,
            headers={"key": "k-2"},
        )
    )
    j3 = await async_store.enqueue(
        QueueEntry(
            job_id="ext-job-3",
            queue="q-alpha",
            task_name="task.three",
            payload=b"p3",
            expires_at_ms=now_ms + 60_000,
        )
    )

    all_entries = await async_store.list_entries(queue=None, limit=10)
    assert {entry.job_id for entry in all_entries} == {j1, j2, j3}
    alpha_entries = sync_store.list_entries("q-alpha", status="ready", limit=10)
    assert {entry.job_id for entry in alpha_entries} == {j1, j3}

    by_key = await async_store.get_entry_by_key("k-1")
    assert by_key is not None
    assert by_key.job_id == j1
    assert by_key.priority == 5
    assert sync_store.get_entry_by_key("k-2", queue="q-alpha") is None
    by_key_beta = sync_store.get_entry_by_key("k-2", queue="q-beta")
    assert by_key_beta is not None
    assert by_key_beta.job_id == j2

    wire.abort_remaining = 1
    assert await async_store.reserve_identity("id-forever", job_id=j1, task_name="task.one", ttl_seconds=None) is None
    winner = sync_store.reserve_identity("id-forever", job_id="other-job", task_name="task.other", ttl_seconds=60.0)
    assert isinstance(winner, QueueReservation)
    assert winner.key == "id-forever"
    assert winner.job_id == j1
    assert winner.task_name == "task.one"

    fetched_res = await async_store.get_reservation("id-forever")
    assert fetched_res is not None
    assert fetched_res.job_id == j1

    assert sync_store.reset_identity("id-forever", expected_job_id="wrong-job") is False
    assert await async_store.get_reservation("id-forever") is not None

    assert await async_store.reserve_identity("id-temp", job_id=j3, task_name="task.three", ttl_seconds=0.001) is None
    await asyncio.sleep(0.01)
    assert await async_store.get_reservation("id-temp") is None
    assert sync_store.reserve_identity("id-temp", job_id=j3, task_name="task.three", ttl_seconds=60.0) is None
    assert await async_store.reset_identity("id-temp", expected_job_id=j3) is True
    assert await async_store.get_reservation("id-temp") is None

    claimed = await async_store.claim(["q-alpha"], limit=1, worker_id="w-init", lease_seconds=30.0)
    assert len(claimed) == 1
    assert claimed[0].job_id == j1
    assert claimed[0].worker_id == "w-init"

    assert sync_store.assign_worker(j1, worker_id="w-reassigned", attempt=1) is True
    assert await async_store.assign_worker(j1, worker_id="w-wrong", attempt=99) is False
    reloaded = await async_store.get_entry(j1)
    assert reloaded is not None
    assert reloaded.worker_id == "w-reassigned"

    assert await async_store.touch_heartbeats([j1], heartbeat_at_ms=123456) == 1
    hb_entry = sync_store.get_entry(j1)
    assert hb_entry is not None
    assert hb_entry.heartbeat_at_ms == 123456
    assert sync_store.null_heartbeats([j1]) == 1
    cleared_entry = await async_store.get_entry(j1)
    assert cleared_entry is not None
    assert cleared_entry.heartbeat_at_ms is None

    assert await async_store.ack(j1, attempt=1) is True
    assert sync_store.interrupt_task(j3, error="cancelled-by-operator") is True
    interrupted = await async_store.get_entry(j3)
    assert interrupted is not None
    assert interrupted.error == "cancelled-by-operator"

    assert await async_store.expire_overdue(now_ms=now_ms, limit=5) == 1
    expired_entry = sync_store.get_entry(j2)
    assert expired_entry is not None
    assert expired_entry.completed_at_ms == now_ms

    j4_pending = await async_store.enqueue(
        QueueEntry(
            job_id="ext-job-4",
            queue="q-alpha",
            task_name="task.four",
            payload=b"p4",
        )
    )
    future_ms = int(time.time() * 1000) + 60_000
    assert sync_store.cleanup_terminal(before_ms=future_ms, limit=2) == 2
    assert await async_store.cleanup_terminal(before_ms=future_ms) == 1

    remaining = await async_store.list_entries(queue=None, limit=10)
    assert [entry.job_id for entry in remaining] == [j4_pending]
    assert await async_store.get_reservation("id-forever") is not None

    await async_store.aclose()
    sync_store.close()


class _RecordingSyncSpannerQueueDriver:
    """Synchronous Spanner driver double recording DML executed inside ``run_in_transaction``."""

    def __init__(self, dialect: str) -> None:
        self.executed: list[tuple[str, Any]] = []
        self.dialect = dialect

    def execute(self, sql: str, params: Any = None) -> int:
        self.executed.append((sql, params))
        return 1

    def run_in_transaction(self, fn: Callable[[Any], Any]) -> Any:
        return fn(self)


class _RecordingAsyncSpannerQueueDriver:
    """Asynchronous Spanner driver double recording DML executed inside ``run_in_transaction``."""

    def __init__(self, dialect: str) -> None:
        self.executed: list[tuple[str, Any]] = []
        self.dialect = dialect

    async def execute(self, sql: str, params: Any = None) -> int:
        self.executed.append((sql, params))
        return 1

    async def run_in_transaction(self, fn: Callable[[Any], Any]) -> Any:
        return await fn(self)


@pytest.mark.parametrize("is_pg", [pytest.param(False, id="googlesql"), pytest.param(True, id="spangres")])
def test_spanner_queue_dml_builders_fence_on_consumer_name(is_pg: bool) -> None:
    """Verify ack, dead-letter, reschedule, and release DML carry the claiming worker in both dialects."""
    ack_sql, ack_params = _build_ack_dml(
        "vertebra_queue_jobs",
        shard_id=1,
        task_id="job-1",
        attempt=3,
        cleanup=False,
        completed_at_ms=1000,
        worker_id="w-1",
        is_pg=is_pg,
    )
    dlq_sql, dlq_params = _build_mark_dead_letter(
        "vertebra_queue_jobs",
        shard_id=1,
        task_id="job-1",
        attempt=3,
        last_error="err",
        completed_at_ms=1000,
        worker_id="w-1",
        is_pg=is_pg,
    )
    retry_sql, retry_params = _build_reschedule_job(
        "vertebra_queue_jobs",
        shard_id=1,
        task_id="job-1",
        attempt=3,
        scheduled_at=2000.0,
        last_error="err",
        worker_id="w-1",
        is_pg=is_pg,
    )
    release_sql, release_params = _build_release_dml(
        "vertebra_queue_jobs",
        shard_id=1,
        task_id="job-1",
        attempt=3,
        released_attempt=2,
        scheduled_at=2000.0,
        worker_id="w-1",
        is_pg=is_pg,
    )

    assert "consumer_name" in ack_sql
    assert "consumer_name" in dlq_sql
    assert "consumer_name" in retry_sql
    assert "consumer_name" in release_sql
    assert "status = 'pending'" in release_sql
    if is_pg:
        assert "w-1" in ack_params
        assert "w-1" in dlq_params
        assert "w-1" in retry_params
        assert release_params[0] == 2
        assert release_params[-1] == "w-1"
    else:
        assert ack_params["worker_id"] == "w-1"
        assert dlq_params["worker_id"] == "w-1"
        assert retry_params["worker_id"] == "w-1"
        assert release_params["released_attempt"] == 2
        assert release_params["worker_id"] == "w-1"


@pytest.mark.anyio
@pytest.mark.parametrize("dialect", ["googlesql", "spangres"])
async def test_spanner_queue_stores_release_returns_the_attempt_and_fences_on_worker(
    dialect: Literal["googlesql", "spangres"],
) -> None:
    """Verify sync and async Spanner stores release a claim back to pending with the prior attempt count."""
    sync_drv = _RecordingSyncSpannerQueueDriver(dialect)
    sync_store = SyncSpannerQueueStore(cast("Any", sync_drv), dialect=dialect)
    assert isinstance(sync_store, SyncQueueReleaseCapable)
    assert sync_store.release("job-1", attempt=2, worker_id="w-1") is True
    sync_sql, sync_params = sync_drv.executed[-1]

    async_drv = _RecordingAsyncSpannerQueueDriver(dialect)
    async_store = AsyncSpannerQueueStore(cast("Any", async_drv), dialect=dialect)
    assert isinstance(async_store, AsyncQueueReleaseCapable)
    assert await async_store.release("job-1", attempt=1, worker_id="w-1") is True
    async_sql, async_params = async_drv.executed[-1]

    assert "status = 'pending'" in sync_sql
    assert "status = 'pending'" in async_sql
    if dialect == "spangres":
        assert sync_params[0] == 1
        assert sync_params[-1] == "w-1"
        assert async_params[0] == 0
        assert async_params[-1] == "w-1"
    else:
        assert sync_params["released_attempt"] == 1
        assert sync_params["worker_id"] == "w-1"
        assert async_params["released_attempt"] == 0
        assert async_params["worker_id"] == "w-1"


@pytest.mark.parametrize("dialect", ["googlesql", "spangres"])
def test_spanner_queue_metadata_schema_insert_and_row_decoding(dialect: Literal["googlesql", "spangres"]) -> None:
    """Verify Spanner DDL, insert binding, read builders, and _row_to_entry decode metadata across dialects."""
    is_pg = dialect == "spangres"
    ddls = SPANNER_QUEUE_STORE_DDL_SPANGRES if is_pg else SPANNER_QUEUE_STORE_DDL_GOOGLESQL
    expected_col = "metadata TEXT" if is_pg else "metadata STRING(MAX)"
    expected_index_kw = "INCLUDE (" if is_pg else "STORING ("
    assert expected_col in ddls[0]
    assert expected_index_kw in ddls[1]
    assert "metadata," in ddls[1]

    serialized = serialize_metadata({"trace": "t-1", "nested": {"count": 2}, "tags": ["a", "b"]})
    sql, params = _build_insert_job(
        "vertebra_queue_jobs",
        shard_id=3,
        task_id="sp-meta-1",
        task_name="jobs.meta",
        lane="default",
        payload="{}",
        attempt=0,
        max_retries=3,
        scheduled_at=None,
        enqueued_at=100.0,
        idempotency_key=None,
        traceparent=None,
        headers=None,
        priority=0,
        expires_at_ms=None,
        completed_at_ms=None,
        worker_id=None,
        heartbeat_at_ms=None,
        result=None,
        error=None,
        metadata=serialized,
        is_pg=is_pg,
    )
    assert "metadata" in sql
    if is_pg:
        assert "$24" in sql
        assert params[23] == serialized
    else:
        assert "@metadata" in sql
        assert params["metadata"] == serialized

    get_sql, _ = _build_get_job("vertebra_queue_jobs", shard_id=3, task_id="sp-meta-1", is_pg=is_pg)
    list_sql, _ = _build_list_jobs("vertebra_queue_jobs", lane="default", status=None, limit=10, is_pg=is_pg)
    key_sql, _ = _build_get_entry_by_key("vertebra_queue_jobs", key="k-1", lane=None, is_pg=is_pg)
    assert "SELECT *" in get_sql
    assert "SELECT *" in list_sql
    assert "SELECT j.*" in key_sql

    decoded = _row_to_entry(
        {
            "task_id": "sp-meta-1",
            "lane": "default",
            "task_name": "jobs.meta",
            "payload": "{}",
            "status": "pending",
            "attempt": 0,
            "max_retries": 3,
            "metadata": serialized,
        }
    )
    assert decoded.metadata == {"trace": "t-1", "nested": {"count": 2}, "tags": ["a", "b"]}

    decoded_null = _row_to_entry(
        {
            "task_id": "sp-meta-2",
            "lane": "default",
            "task_name": "jobs.meta",
            "payload": "{}",
            "status": "pending",
            "attempt": 0,
            "max_retries": 3,
            "metadata": None,
        }
    )
    assert decoded_null.metadata == {}


@pytest.mark.parametrize("dialect", ["googlesql", "spangres"])
def test_spanner_queue_cancel_requested_schema_and_dml_builders(
    dialect: Literal["googlesql", "spangres"],
) -> None:
    """Verify cancel_requested DDL, request_cancel/renew_claims builders, and FALSE resets across dialects."""
    is_pg = dialect == "spangres"
    ddls = SPANNER_QUEUE_STORE_DDL_SPANGRES if is_pg else SPANNER_QUEUE_STORE_DDL_GOOGLESQL
    expected_col = (
        "cancel_requested BOOLEAN NOT NULL DEFAULT FALSE" if is_pg else "cancel_requested BOOL NOT NULL DEFAULT (FALSE)"
    )
    assert expected_col in ddls[0]
    assert "cancel_requested" in ddls[1]

    req_sql, req_params = _build_request_cancel_dml("vertebra_queue_jobs", shard_id=2, task_id="job-1", is_pg=is_pg)
    assert "cancel_requested = TRUE" in req_sql
    assert "status = 'running'" in req_sql
    if is_pg:
        assert req_params == (2, "job-1")
    else:
        assert req_params == {"shard_id": 2, "task_id": "job-1"}

    renew_sql, renew_params = _build_renew_claims_dml(
        "vertebra_queue_jobs",
        task_ids=["job-1", "job-2"],
        worker_id="w-1",
        locked_until=500.0,
        is_pg=is_pg,
    )
    if is_pg:
        assert "= ANY($2)" in renew_sql
        assert "RETURNING task_id, cancel_requested" in renew_sql
        assert renew_params == (500.0, ["job-1", "job-2"], "w-1")
    else:
        assert "IN UNNEST(@task_ids)" in renew_sql
        assert "THEN RETURN task_id, cancel_requested" in renew_sql
        assert renew_params == {"locked_until": 500.0, "task_ids": ["job-1", "job-2"], "worker_id": "w-1"}

    claim_sql, _ = _build_claim_update(
        "vertebra_queue_jobs",
        shard_id=2,
        task_id="job-1",
        locked_until=500.0,
        consumer_name="w-1",
        receipt_handle="spn:2:job-1:1",
        is_pg=is_pg,
    )
    ack_sql, _ = _build_ack_dml(
        "vertebra_queue_jobs",
        shard_id=2,
        task_id="job-1",
        attempt=1,
        cleanup=False,
        completed_at_ms=1000,
        is_pg=is_pg,
    )
    dlq_sql, _ = _build_mark_dead_letter(
        "vertebra_queue_jobs",
        shard_id=2,
        task_id="job-1",
        attempt=1,
        last_error="boom",
        completed_at_ms=1000,
        is_pg=is_pg,
    )
    retry_sql, _ = _build_reschedule_job(
        "vertebra_queue_jobs",
        shard_id=2,
        task_id="job-1",
        attempt=1,
        scheduled_at=200.0,
        last_error="retry",
        is_pg=is_pg,
    )
    release_sql, _ = _build_release_dml(
        "vertebra_queue_jobs",
        shard_id=2,
        task_id="job-1",
        attempt=1,
        released_attempt=0,
        scheduled_at=None,
        is_pg=is_pg,
    )
    for dml in (claim_sql, ack_sql, dlq_sql, retry_sql, release_sql):
        assert "cancel_requested = FALSE" in dml


@pytest.mark.anyio
@pytest.mark.parametrize("dialect", ["googlesql", "spangres"])
async def test_spanner_queue_stores_request_cancel_and_renew_claims(
    dialect: Literal["googlesql", "spangres"],
) -> None:
    """SyncSpannerQueueStore and AsyncSpannerQueueStore implement cooperative cancel requests and renew_claims across dialects."""
    wire = _InMemorySpannerQueueWire(dialect)
    cfg = SpannerConfig(
        project_id="p",
        instance_id="i",
        database_id="d",
        dialect=dialect,
        endpoint="http://localhost:9010",
    )
    sync_drv = SyncSpannerDriver(cfg, client=wire.sync_client())
    async_drv = AsyncSpannerDriver(cfg, client=wire.async_client())
    sync_store = SyncSpannerQueueStore(sync_drv, shard_count=8, cleanup_on_ack=False)
    async_store = AsyncSpannerQueueStore(async_drv, shard_count=8, cleanup_on_ack=False)

    assert isinstance(sync_store, SyncQueueCancelRequestCapable)
    assert isinstance(async_store, AsyncQueueCancelRequestCapable)

    await async_store.ensure_schema()

    j_running_sync = sync_store.enqueue(
        QueueEntry(job_id="cancel-sync-1", queue="q-cancel", task_name="t.run", payload=b"1", max_attempts=3)
    )
    j_running_async = await async_store.enqueue(
        QueueEntry(job_id="cancel-async-1", queue="q-cancel", task_name="t.run", payload=b"2", max_attempts=3)
    )
    j_other_worker = sync_store.enqueue(
        QueueEntry(job_id="cancel-other-1", queue="q-cancel", task_name="t.run", payload=b"3", max_attempts=3)
    )
    j_pending = await async_store.enqueue(
        QueueEntry(job_id="cancel-pending-1", queue="q-pending", task_name="t.pending", payload=b"4", max_attempts=2)
    )

    assert sync_store.request_cancel(j_pending) is False
    assert await async_store.request_cancel("does-not-exist") is False
    assert sync_store.renew_claims([], worker_id="w-1", lease_seconds=30.0) == QueueHeartbeatResult()
    assert await async_store.renew_claims(["", ""], worker_id="w-1", lease_seconds=30.0) == QueueHeartbeatResult()

    claimed_w1 = sync_store.claim(["q-cancel"], limit=2, worker_id="w-1", lease_seconds=30.0)
    assert {e.job_id for e in claimed_w1} == {j_running_sync, j_running_async}
    claimed_w2 = await async_store.claim(["q-cancel"], limit=1, worker_id="w-2", lease_seconds=30.0)
    assert [e.job_id for e in claimed_w2] == [j_other_worker]

    assert sync_store.request_cancel(j_running_sync) is True
    assert sync_store.request_cancel(j_running_sync) is True
    assert await async_store.request_cancel(j_running_async) is True

    sync_key = (sync_store._shard_for(j_running_sync), j_running_sync)
    assert wire.jobs[sync_key]["status"] == "running"
    assert wire.jobs[sync_key]["cancel_requested"] is True
    prev_locked_until = float(wire.jobs[sync_key]["locked_until"])

    wire.abort_remaining = 1
    sync_res = sync_store.renew_claims(
        [j_running_sync, j_other_worker, j_pending, "missing-id", j_running_sync],
        worker_id="w-1",
        lease_seconds=120.0,
    )
    assert sync_res == QueueHeartbeatResult(
        touched_job_ids=frozenset({j_running_sync}),
        missed_job_ids=frozenset({j_other_worker, j_pending, "missing-id"}),
        cancel_requested_job_ids=frozenset({j_running_sync}),
    )
    assert float(wire.jobs[sync_key]["locked_until"]) > prev_locked_until

    async_res = await async_store.renew_claims(
        [j_running_async, j_other_worker],
        worker_id="w-1",
        lease_seconds=90.0,
    )
    assert async_res == QueueHeartbeatResult(
        touched_job_ids=frozenset({j_running_async}),
        missed_job_ids=frozenset({j_other_worker}),
        cancel_requested_job_ids=frozenset({j_running_async}),
    )

    renew_tx_id = wire.commits[-1]
    renew_sqls = [s for tid, s, _ in wire.tx_statements if tid == renew_tx_id]
    assert len(renew_sqls) == 1
    if dialect == "googlesql":
        assert "THEN RETURN TASK_ID, CANCEL_REQUESTED" in renew_sqls[0].upper()
    else:
        assert "RETURNING TASK_ID, CANCEL_REQUESTED" in renew_sqls[0].upper()

    assert sync_store.heartbeat([j_other_worker], worker_id="w-2", lease_seconds=60.0) == 1
    w2_res = await async_store.renew_claims([j_other_worker], worker_id="w-2", lease_seconds=60.0)
    assert w2_res == QueueHeartbeatResult(
        touched_job_ids=frozenset({j_other_worker}),
        missed_job_ids=frozenset(),
        cancel_requested_job_ids=frozenset(),
    )

    assert sync_store.release(j_running_sync, attempt=1, worker_id="w-1") is True
    assert wire.jobs[sync_key]["cancel_requested"] is False
    reclaimed = sync_store.claim(["q-cancel"], limit=1, worker_id="w-1", lease_seconds=30.0)
    assert [e.job_id for e in reclaimed] == [j_running_sync]
    assert sync_store.request_cancel(j_running_sync) is True
    assert sync_store.nack(j_running_sync, attempt=1, error="unwound", retry_delay_s=0.0, worker_id="w-1") is True
    assert wire.jobs[sync_key]["cancel_requested"] is False

    reclaimed_retry = await async_store.claim(["q-cancel"], limit=1, worker_id="w-1", lease_seconds=30.0)
    assert [e.job_id for e in reclaimed_retry] == [j_running_sync]
    assert await async_store.request_cancel(j_running_sync) is True
    assert await async_store.ack(j_running_sync, attempt=2, worker_id="w-1") is True
    assert wire.jobs[sync_key]["cancel_requested"] is False
    assert await async_store.request_cancel(j_running_sync) is False

    async_key = (async_store._shard_for(j_running_async), j_running_async)
    assert (
        await async_store.nack(j_running_async, attempt=1, error="fatal", retry_delay_s=None, worker_id="w-1") is True
    )
    assert wire.jobs[async_key]["cancel_requested"] is False
    assert await async_store.request_cancel(j_running_async) is False

    await async_store.aclose()
    sync_store.close()


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("dialect", ["googlesql", "spangres"])
async def test_spanner_queue_store_enqueue_preserves_metadata(
    mode: Literal["sync", "async"],
    dialect: Literal["googlesql", "spangres"],
) -> None:
    """Verify Sync/AsyncSpannerQueueStore serialize metadata on enqueue/enqueue_many and decode on read/claim."""
    wire = _InMemorySpannerQueueWire(dialect)
    cfg = SpannerConfig(
        project_id="p",
        instance_id="i",
        database_id="d",
        dialect=dialect,
        endpoint="http://localhost:9010",
    )
    if mode == "sync":
        sync_drv = SyncSpannerDriver(cfg, client=wire.sync_client())
        store: Any = SyncSpannerQueueStore(sync_drv, shard_count=8, cleanup_on_ack=False)
    else:
        async_drv = AsyncSpannerDriver(cfg, client=wire.async_client())
        store = AsyncSpannerQueueStore(async_drv, shard_count=8, cleanup_on_ack=False)

    try:
        await settle(mode, store.ensure_schema())
        single_meta = {"tenant": "acme", "nested": {"count": 2}, "tags": ["a", "b"]}
        batch_meta = {"batch": {"index": 1}}

        await settle(
            mode,
            store.enqueue(
                QueueEntry(
                    job_id="sp-enqueue-meta-1",
                    queue="q-meta",
                    task_name="tasks.single",
                    payload=b"{}",
                    metadata=single_meta,
                )
            ),
        )
        await settle(
            mode,
            store.enqueue_many(
                [
                    QueueEntry(
                        job_id="sp-enqueue-meta-2",
                        queue="q-meta",
                        task_name="tasks.batch",
                        payload=b"{}",
                        metadata=batch_meta,
                    ),
                    QueueEntry(
                        job_id="sp-enqueue-meta-3",
                        queue="q-meta",
                        task_name="tasks.empty",
                        payload=b"{}",
                    ),
                ]
            ),
        )

        fetched_single = await settle(mode, store.get_entry("sp-enqueue-meta-1"))
        assert fetched_single is not None
        assert fetched_single.metadata == single_meta

        fetched_batch = await settle(mode, store.get_entry("sp-enqueue-meta-2"))
        assert fetched_batch is not None
        assert fetched_batch.metadata == batch_meta

        fetched_empty = await settle(mode, store.get_entry("sp-enqueue-meta-3"))
        assert fetched_empty is not None
        assert fetched_empty.metadata == {}

        listed = await settle(mode, store.list_entries("q-meta", limit=10))
        listed_by_id = {entry.job_id: entry.metadata for entry in listed}
        assert listed_by_id == {
            "sp-enqueue-meta-1": single_meta,
            "sp-enqueue-meta-2": batch_meta,
            "sp-enqueue-meta-3": {},
        }

        claimed = await settle(mode, store.claim(["q-meta"], limit=10, worker_id="w-meta"))
        claimed_by_id = {entry.job_id: entry.metadata for entry in claimed}
        assert claimed_by_id == {
            "sp-enqueue-meta-1": single_meta,
            "sp-enqueue-meta-2": batch_meta,
            "sp-enqueue-meta-3": {},
        }
    finally:
        await settle(mode, store.close() if mode == "sync" else store.aclose())
