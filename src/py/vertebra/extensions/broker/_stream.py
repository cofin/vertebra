"""Synchronous and asynchronous DBRPC streaming cursors for the SHM broker."""

import contextlib
from typing import TYPE_CHECKING, Any, cast

import msgspec

from vertebra._vertebra import BrokerEngineRegistry, DataError
from vertebra.extensions.broker.dbrpc import (
    DBRPC_VERSION,
    DBRPCOp,
    DBRPCRequest,
    DBRPCResponse,
    decode_dbrpc_response,
    encode_dbrpc_request,
)
from vertebra.extensions.broker.errors import LeaseQuarantinedError
from vertebra.utils.concurrency import SyncPool

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterable, Iterator
    from types import TracebackType

    from vertebra.extensions.broker._lease import _BaseConnectionLease
    from vertebra.extensions.broker.transport import _BaseBrokerTransport

__all__ = (
    "AsyncBrokerStream",
    "SyncBrokerStream",
)


class _BaseBrokerStream:
    """Shared streaming cursor state, DBRPC frame decoding, and cancellation helpers."""

    def __init__(
        self,
        transport: "_BaseBrokerTransport",
        dialect_tag: int,
        engine_pool_id: int | None,
        sql: str = "",
        *,
        params: tuple[Any, ...] | list[Any] | dict[str, Any] = (),
        lease: "_BaseConnectionLease | None" = None,
        chunk_size: int = 1024,
        chunk_source: "Iterable[DBRPCResponse | bytes | str] | Callable[[], Iterator[DBRPCResponse | bytes | str]] | None" = None,
        on_cancel: "Callable[[], None] | None" = None,
    ) -> None:
        self._transport = transport
        self._dialect_tag = dialect_tag
        self._engine_pool_id = engine_pool_id
        self._sql = sql
        self._params = tuple(params.values()) if isinstance(params, dict) else tuple(params)
        self._lease = lease
        self._chunk_size = chunk_size
        self._on_cancel = on_cancel
        resolved_source = chunk_source() if callable(chunk_source) else chunk_source
        self._chunk_iter: Iterator[DBRPCResponse | bytes | str] | None = (
            iter(resolved_source) if resolved_source is not None else None
        )
        self._request_id = transport._next_request_id()
        self._started = False
        self._exhausted = False
        self._cancelled = False
        self._closed = False

    @property
    def cancelled(self) -> bool:
        """Return whether ``cancel()`` has aborted this stream."""
        return self._cancelled

    @property
    def lease(self) -> "_BaseConnectionLease | None":
        """Return the broker lease bound to this stream, if any."""
        return self._lease

    def _ensure_active(self) -> None:
        if self._cancelled or (self._lease is not None and self._lease.quarantined):
            raise LeaseQuarantinedError(
                self._lease.slot_index if self._lease is not None else 0,
                self._lease.generation if self._lease is not None else 0,
                "broker stream cancelled and backing lease quarantined",
            )

    def _decode_chunk(self, chunk: DBRPCResponse | bytes | str) -> DBRPCResponse:
        if isinstance(chunk, DBRPCResponse):
            return chunk
        if isinstance(chunk, str):
            return DBRPCResponse(request_id=self._request_id, status=0, arrow_shm=chunk)
        try:
            return decode_dbrpc_response(chunk)
        except DataError:
            raise
        except (msgspec.MsgspecError, ValueError, TypeError) as exc:
            raise DataError(f"Malformed DBRPC response frame: {exc}") from exc

    def _execute_next_dbrpc(self, engine_pool_id: int) -> DBRPCResponse:
        if not self._started:
            self._started = True
            return self._transport._execute_dbrpc_impl(
                self._dialect_tag,
                engine_pool_id,
                DBRPCOp.EXECUTE,
                sql=self._sql,
                params=self._params,
                lease=self._lease,
                chunk_rows=self._chunk_size,
            )
        return self._transport._execute_dbrpc_impl(
            self._dialect_tag,
            engine_pool_id,
            DBRPCOp.FETCH_CHUNK,
            lease=self._lease,
            chunk_rows=self._chunk_size,
        )

    def _mark_exhausted_if_terminal(self, resp: DBRPCResponse) -> DBRPCResponse:
        if (
            resp.arrow_shm is not None
            or resp.rows is None
            or (self._chunk_size <= 0 or len(resp.rows) < self._chunk_size)
        ):
            self._exhausted = True
        return resp

    def _cancel_impl(self) -> None:
        if self._engine_pool_id is not None and self._dialect_tag > 0:
            with contextlib.suppress(Exception):
                req = DBRPCRequest(
                    version=DBRPC_VERSION,
                    op=int(DBRPCOp.CANCEL),
                    request_id=self._request_id,
                    lease_slot=self._lease.slot_index if self._lease is not None else 0,
                    lease_generation=self._lease.generation if self._lease is not None else 0,
                )
                BrokerEngineRegistry.execute(
                    self._dialect_tag,
                    self._engine_pool_id,
                    encode_dbrpc_request(req),
                )
        if self._on_cancel is not None:
            with contextlib.suppress(Exception):
                self._on_cancel()
        if self._lease is not None and not self._lease.quarantined:
            self._transport._quarantine_impl(self._lease)

    def _close_impl(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._started and not self._cancelled and self._engine_pool_id is not None and self._dialect_tag > 0:
            with contextlib.suppress(Exception):
                req = DBRPCRequest(
                    version=DBRPC_VERSION,
                    op=int(DBRPCOp.CLOSE),
                    request_id=self._request_id,
                    lease_slot=self._lease.slot_index if self._lease is not None else 0,
                    lease_generation=self._lease.generation if self._lease is not None else 0,
                )
                BrokerEngineRegistry.execute(
                    self._dialect_tag,
                    self._engine_pool_id,
                    encode_dbrpc_request(req),
                )

    def _detach_chunk_iter(self) -> "Iterator[DBRPCResponse | bytes | str] | None":
        self._exhausted = True
        chunk_iter = self._chunk_iter
        self._chunk_iter = None
        return chunk_iter


class SyncBrokerStream(_BaseBrokerStream):
    """Streaming cursor over DBRPC query execution or chunk sources with cancellation quarantine."""

    def __iter__(self) -> "SyncBrokerStream":
        return self

    def __next__(self) -> DBRPCResponse:
        self._ensure_active()
        if self._exhausted:
            raise StopIteration

        if self._chunk_iter is not None:
            chunk = next(self._chunk_iter, _STREAM_END)
            if chunk is _STREAM_END:
                self._exhausted = True
                raise StopIteration
            self._ensure_active()
            return self._decode_chunk(cast("DBRPCResponse | bytes | str", chunk))

        pool_id = self._engine_pool_id
        if pool_id is None:
            self._exhausted = True
            raise StopIteration

        try:
            resp = self._execute_next_dbrpc(pool_id)
        except Exception:
            self._exhausted = True
            raise
        return self._mark_exhausted_if_terminal(resp)

    def cancel(self) -> None:
        """Abort the active stream and quarantine the backing connection lease."""
        if self._cancelled:
            return
        self._cancelled = True
        chunk_iter = self._detach_chunk_iter()
        close_fn = getattr(chunk_iter, "close", None)
        if callable(close_fn):
            with contextlib.suppress(Exception):
                close_fn()
        self._cancel_impl()

    def close(self) -> None:
        """Mark the stream exhausted without quarantining unless already cancelled."""
        chunk_iter = self._detach_chunk_iter()
        close_fn = getattr(chunk_iter, "close", None)
        if callable(close_fn):
            with contextlib.suppress(Exception):
                close_fn()
        self._close_impl()

    def __enter__(self) -> "SyncBrokerStream":
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: "TracebackType | None",
    ) -> None:
        if exc_type is not None and not self._exhausted and self._lease is not None and not self._cancelled:
            self.cancel()
        else:
            self.close()


class AsyncBrokerStream(_BaseBrokerStream):
    """Asynchronous streaming cursor over DBRPC query execution or chunk sources."""

    def __aiter__(self) -> "AsyncBrokerStream":
        return self

    async def __anext__(self) -> DBRPCResponse:
        self._ensure_active()
        if self._exhausted:
            raise StopAsyncIteration

        if self._chunk_iter is not None:
            chunk = await SyncPool.default().submit_async(next, self._chunk_iter, _STREAM_END)
            if chunk is _STREAM_END:
                self._exhausted = True
                raise StopAsyncIteration
            self._ensure_active()
            return self._decode_chunk(cast("DBRPCResponse | bytes | str", chunk))

        pool_id = self._engine_pool_id
        if pool_id is None:
            self._exhausted = True
            raise StopAsyncIteration

        try:
            resp = await SyncPool.default().submit_async(self._execute_next_dbrpc, pool_id)
        except Exception:
            self._exhausted = True
            raise
        self._ensure_active()
        return self._mark_exhausted_if_terminal(resp)

    async def cancel(self) -> None:
        """Abort the active stream asynchronously and quarantine the backing connection lease."""
        if self._cancelled:
            return
        self._cancelled = True
        await self._close_chunk_iter_async()
        await SyncPool.default().submit_async(self._cancel_impl)

    async def aclose(self) -> None:
        """Mark the stream exhausted and release chunk resources idempotently."""
        await self._close_chunk_iter_async()
        await SyncPool.default().submit_async(self._close_impl)

    async def __aenter__(self) -> "AsyncBrokerStream":
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: "TracebackType | None",
    ) -> None:
        if exc_type is not None and not self._exhausted and self._lease is not None and not self._cancelled:
            await self.cancel()
        else:
            await self.aclose()

    async def _close_chunk_iter_async(self) -> None:
        chunk_iter = self._detach_chunk_iter()
        if chunk_iter is None:
            return
        aclose_fn: Callable[[], Awaitable[Any]] | None = getattr(chunk_iter, "aclose", None)
        if callable(aclose_fn):
            with contextlib.suppress(Exception):
                await aclose_fn()
            return
        close_fn: Callable[[], Any] | None = getattr(chunk_iter, "close", None)
        if callable(close_fn):
            with contextlib.suppress(Exception):
                await SyncPool.default().submit_async(close_fn)


_STREAM_END = object()
