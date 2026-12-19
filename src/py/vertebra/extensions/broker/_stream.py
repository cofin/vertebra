"""Synchronous and asynchronous DBRPC v2 streaming cursors for the SHM broker."""

import asyncio
import logging
import threading
from typing import TYPE_CHECKING, Any, cast

import msgspec

from vertebra._vertebra import BrokerEngineRegistry, DataError
from vertebra.extensions.broker.dbrpc import (
    DBRPC_VERSION,
    DBRPCOp,
    DBRPCRequest,
    DBRPCResponse,
    _raise_dbrpc_response_error,
    _validate_sqlstate,
    checked_response,
    decode_dbrpc_response,
    encode_dbrpc_request,
)
from vertebra.extensions.broker.errors import LeaseQuarantinedError
from vertebra.utils.concurrency import SyncPool
from vertebra.utils.module_loader import import_optional

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterable, Iterator
    from types import TracebackType

    from vertebra.extensions.broker._lease import _BaseConnectionLease
    from vertebra.extensions.broker.transport import _BaseBrokerTransport

__all__ = (
    "AsyncBrokerStream",
    "SyncBrokerStream",
)


logger = logging.getLogger(__name__)


def _release_arrow_shm(shm_name: str) -> None:
    """Best-effort unlink of a POSIX shared-memory Arrow IPC region."""
    clean_name = shm_name.lstrip("/")
    if not clean_name:
        return
    posixshmem = import_optional("_posixshmem")
    if posixshmem is None:
        return
    try:
        posixshmem.shm_unlink(f"/{clean_name}")
    except FileNotFoundError:
        return
    except OSError:
        logger.debug("Best-effort unlink of Arrow SHM region %r failed", shm_name, exc_info=True)


class _BaseBrokerStream:
    """Shared streaming cursor state, DBRPC v2 frame decoding, and cancellation helpers."""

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
        self._params: tuple[Any, ...] | dict[str, Any] = dict(params) if isinstance(params, dict) else tuple(params)
        self._lease = lease
        self._chunk_size = chunk_size
        self._on_cancel = on_cancel
        resolved_source = chunk_source() if callable(chunk_source) else chunk_source
        self._chunk_iter: Iterator[DBRPCResponse | bytes | str] | None = (
            iter(resolved_source) if resolved_source is not None else None
        )
        self._request_id = transport._next_request_id()
        self._source_request_id: int | None = None
        self._source_framed = False
        self._source_expect_more = False
        self._state_lock = threading.Lock()
        self._started = False
        self._exhausted = False
        self._cancelled = False
        self._closed = False
        self._pending_late_resp: DBRPCResponse | None = None

    @property
    def cancelled(self) -> bool:
        """Return whether ``cancel()`` has aborted this stream."""
        with self._state_lock:
            return self._cancelled

    @property
    def lease(self) -> "_BaseConnectionLease | None":
        """Return the broker lease bound to this stream, if any."""
        return self._lease

    def _ensure_active(self) -> None:
        with self._state_lock:
            cancelled = self._cancelled
        if cancelled or (self._lease is not None and self._lease.quarantined):
            raise LeaseQuarantinedError(
                self._lease.slot_index if self._lease is not None else 0,
                self._lease.generation if self._lease is not None else 0,
                "broker stream cancelled and backing lease quarantined",
            )

    def _decode_chunk(self, chunk: DBRPCResponse | bytes | str) -> DBRPCResponse:
        if isinstance(chunk, str):
            return DBRPCResponse(request_id=self._request_id, status=0, arrow_shm=chunk)
        if isinstance(chunk, DBRPCResponse):
            if chunk.version != DBRPC_VERSION:
                raise DataError(f"Malformed DBRPC response frame: unsupported version {chunk.version}")
            try:
                _validate_sqlstate(chunk.sqlstate)
            except ValueError as exc:
                raise DataError(f"Malformed DBRPC response frame: {exc}") from exc
            if self._source_request_id is None:
                self._source_request_id = chunk.request_id
            elif chunk.request_id != self._source_request_id:
                raise DataError(
                    f"Malformed DBRPC response frame: request_id mismatch "
                    f"(expected {self._source_request_id}, got {chunk.request_id})"
                )
            if chunk.status != 0:
                _raise_dbrpc_response_error(chunk)
            resp = chunk
        elif self._source_request_id is None:
            try:
                resp = decode_dbrpc_response(chunk)
            except (msgspec.MsgspecError, ValueError, TypeError) as exc:
                raise DataError(f"Malformed DBRPC response frame: {exc}") from exc
            self._source_request_id = resp.request_id
            if resp.status != 0:
                _raise_dbrpc_response_error(resp)
        else:
            resp = checked_response(chunk, self._source_request_id)

        self._source_framed = True
        self._source_expect_more = resp.has_more
        if not resp.has_more:
            self._exhausted = True
        return resp

    def _execute_next_dbrpc(self, engine_pool_id: int) -> DBRPCResponse:
        with self._state_lock:
            if self._cancelled:
                raise LeaseQuarantinedError(
                    self._lease.slot_index if self._lease is not None else 0,
                    self._lease.generation if self._lease is not None else 0,
                    "broker stream cancelled and backing lease quarantined",
                )
            if not self._started:
                self._started = True
                is_first = True
            else:
                is_first = False
        if is_first:
            return self._transport._execute_dbrpc_impl(
                self._dialect_tag,
                engine_pool_id,
                DBRPCOp.EXECUTE,
                sql=self._sql,
                params=self._params,
                lease=self._lease,
                chunk_rows=self._chunk_size,
                request_id=self._request_id,
            )
        return self._transport._execute_dbrpc_impl(
            self._dialect_tag,
            engine_pool_id,
            DBRPCOp.FETCH_CHUNK,
            lease=self._lease,
            chunk_rows=self._chunk_size,
            request_id=self._request_id,
        )

    def _send_close_native(self) -> None:
        if self._engine_pool_id is None or self._dialect_tag <= 0:
            return
        req = DBRPCRequest(
            version=DBRPC_VERSION,
            op=int(DBRPCOp.CLOSE),
            request_id=self._request_id,
            lease_slot=self._lease.slot_index if self._lease is not None else 0,
            lease_generation=self._lease.generation if self._lease is not None else 0,
        )
        raw = BrokerEngineRegistry.execute(
            self._dialect_tag,
            self._engine_pool_id,
            encode_dbrpc_request(req),
        )
        checked_response(raw, self._request_id)

    def _cleanup_late_response(self, resp: DBRPCResponse) -> None:
        if resp.arrow_shm is None and not resp.has_more:
            return
        if self._engine_pool_id is not None and self._dialect_tag > 0:
            try:
                self._send_close_native()
            except Exception:
                logger.debug(
                    "Broker stream late cursor CLOSE failed for request_id=%s",
                    self._request_id,
                    exc_info=True,
                )
        if resp.arrow_shm is not None:
            _release_arrow_shm(resp.arrow_shm)

    def _execute_next_dbrpc_guarded(self, engine_pool_id: int) -> DBRPCResponse:
        resp = self._execute_next_dbrpc(engine_pool_id)
        with self._state_lock:
            was_cancelled = self._cancelled
            if not was_cancelled:
                self._pending_late_resp = resp
        if was_cancelled:
            self._cleanup_late_response(resp)
        return resp

    def _claim_response(self, resp: DBRPCResponse) -> DBRPCResponse:
        with self._state_lock:
            if self._pending_late_resp is resp:
                self._pending_late_resp = None
        self._ensure_active()
        return self._mark_exhausted_if_terminal(resp)

    def _mark_exhausted_if_terminal(self, resp: DBRPCResponse) -> DBRPCResponse:
        if not resp.has_more:
            self._exhausted = True
        return resp

    def _quarantine_lease_if_needed(self) -> None:
        if self._lease is not None and not self._lease.quarantined:
            self._transport._quarantine_impl(self._lease)

    def _cancel_impl(self) -> None:
        first_error: Exception | None = None
        if self._engine_pool_id is not None and self._dialect_tag > 0:
            try:
                req = DBRPCRequest(
                    version=DBRPC_VERSION,
                    op=int(DBRPCOp.CANCEL),
                    request_id=self._request_id,
                    lease_slot=self._lease.slot_index if self._lease is not None else 0,
                    lease_generation=self._lease.generation if self._lease is not None else 0,
                )
                raw = BrokerEngineRegistry.execute(
                    self._dialect_tag,
                    self._engine_pool_id,
                    encode_dbrpc_request(req),
                )
                checked_response(raw, self._request_id)
            except Exception as exc:  # noqa: BLE001
                first_error = exc
        if self._on_cancel is not None:
            try:
                self._on_cancel()
            except Exception as exc:  # noqa: BLE001
                if first_error is None:
                    first_error = exc
        try:
            self._quarantine_lease_if_needed()
        except Exception as exc:  # noqa: BLE001
            if first_error is None:
                first_error = exc
        if first_error is not None:
            raise first_error

    def _close_impl(self) -> None:
        with self._state_lock:
            if self._closed:
                return
            self._closed = True
            should_close_native = (
                self._started and not self._cancelled and self._engine_pool_id is not None and self._dialect_tag > 0
            )
        if should_close_native:
            try:
                self._send_close_native()
            except Exception:
                try:
                    self._quarantine_lease_if_needed()
                except Exception:
                    logger.debug("Broker stream quarantine fallback during close failed", exc_info=True)
                raise

    def _detach_chunk_iter(self) -> "Iterator[DBRPCResponse | bytes | str] | None":
        with self._state_lock:
            self._exhausted = True
            chunk_iter = self._chunk_iter
            self._chunk_iter = None
            return chunk_iter

    @staticmethod
    def _close_detached_chunk_iter_sync(chunk_iter: "Iterator[DBRPCResponse | bytes | str] | None") -> None:
        if chunk_iter is None:
            return
        close_fn = getattr(chunk_iter, "close", None)
        if callable(close_fn):
            try:
                close_fn()
            except Exception:
                logger.debug("Broker stream chunk iterator close failed", exc_info=True)


class SyncBrokerStream(_BaseBrokerStream):
    """Streaming cursor over DBRPC query execution or chunk sources with cancellation quarantine."""

    def __iter__(self) -> "SyncBrokerStream":
        return self

    def __next__(self) -> DBRPCResponse:
        self._ensure_active()
        if self._exhausted:
            self._close_impl()
            raise StopIteration

        with self._state_lock:
            chunk_iter = self._chunk_iter
        if chunk_iter is not None:
            chunk = next(chunk_iter, _STREAM_END)
            if chunk is _STREAM_END:
                self._exhausted = True
                if self._source_framed and self._source_expect_more:
                    raise DataError("premature EOF on framed DBRPC stream after has_more=True")
                raise StopIteration
            self._ensure_active()
            try:
                return self._decode_chunk(cast("DBRPCResponse | bytes | str", chunk))
            except Exception:
                self._exhausted = True
                raise

        pool_id = self._engine_pool_id
        if pool_id is None:
            self._exhausted = True
            raise StopIteration

        try:
            resp = self._execute_next_dbrpc_guarded(pool_id)
        except Exception:
            self._exhausted = True
            raise
        return self._claim_response(resp)

    def cancel(self) -> None:
        """Abort the active stream and quarantine the backing connection lease."""
        with self._state_lock:
            if self._cancelled:
                return
            self._cancelled = True
            self._closed = True
            self._exhausted = True
            chunk_iter = self._chunk_iter
            self._chunk_iter = None
            late_resp = self._pending_late_resp
            self._pending_late_resp = None
        self._close_detached_chunk_iter_sync(chunk_iter)
        try:
            self._cancel_impl()
        finally:
            if late_resp is not None:
                self._cleanup_late_response(late_resp)

    def close(self) -> None:
        """Mark the stream exhausted and emit ``CLOSE`` once if started and not cancelled."""
        chunk_iter = self._detach_chunk_iter()
        self._close_detached_chunk_iter_sync(chunk_iter)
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
            await SyncPool.default().submit_async(self._close_impl)
            raise StopAsyncIteration

        with self._state_lock:
            chunk_iter = self._chunk_iter
        if chunk_iter is not None:
            try:
                chunk = await SyncPool.default().submit_async(next, chunk_iter, _STREAM_END)
            except asyncio.CancelledError:
                await self._handle_inflight_cancellation()
                raise
            if chunk is _STREAM_END:
                self._exhausted = True
                if self._source_framed and self._source_expect_more:
                    raise DataError("premature EOF on framed DBRPC stream after has_more=True")
                raise StopAsyncIteration
            self._ensure_active()
            try:
                return self._decode_chunk(cast("DBRPCResponse | bytes | str", chunk))
            except Exception:
                self._exhausted = True
                raise

        pool_id = self._engine_pool_id
        if pool_id is None:
            self._exhausted = True
            raise StopAsyncIteration

        try:
            resp = await SyncPool.default().submit_async(self._execute_next_dbrpc_guarded, pool_id)
        except asyncio.CancelledError:
            await self._handle_inflight_cancellation()
            raise
        except Exception:
            self._exhausted = True
            raise
        return self._claim_response(resp)

    async def _handle_inflight_cancellation(self) -> None:
        with self._state_lock:
            if self._cancelled:
                return
            self._cancelled = True
            self._closed = True
            self._exhausted = True
            chunk_iter = self._chunk_iter
            self._chunk_iter = None
            late_resp = self._pending_late_resp
            self._pending_late_resp = None
        await self._close_detached_chunk_iter_async(chunk_iter)
        try:
            self._quarantine_lease_if_needed()
        except Exception:
            logger.debug("Broker stream lease quarantine during cancellation failed", exc_info=True)
        try:
            await SyncPool.default().submit_async(self._cancel_impl)
        except Exception:
            logger.debug("Broker stream CANCEL dispatch during cancellation failed", exc_info=True)
        if late_resp is not None:
            try:
                await SyncPool.default().submit_async(self._cleanup_late_response, late_resp)
            except Exception:
                logger.debug("Broker stream late cursor cleanup during cancellation failed", exc_info=True)

    async def cancel(self) -> None:
        """Abort the active stream asynchronously and quarantine the backing connection lease."""
        with self._state_lock:
            if self._cancelled:
                return
            self._cancelled = True
            self._closed = True
            self._exhausted = True
            chunk_iter = self._chunk_iter
            self._chunk_iter = None
            late_resp = self._pending_late_resp
            self._pending_late_resp = None
        await self._close_detached_chunk_iter_async(chunk_iter)
        try:
            await SyncPool.default().submit_async(self._cancel_impl)
        finally:
            if late_resp is not None:
                await SyncPool.default().submit_async(self._cleanup_late_response, late_resp)

    async def aclose(self) -> None:
        """Mark the stream exhausted and release chunk resources idempotently."""
        chunk_iter = self._detach_chunk_iter()
        await self._close_detached_chunk_iter_async(chunk_iter)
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

    @staticmethod
    async def _close_detached_chunk_iter_async(
        chunk_iter: "Iterator[DBRPCResponse | bytes | str] | None",
    ) -> None:
        if chunk_iter is None:
            return
        aclose_fn: Callable[[], Awaitable[Any]] | None = getattr(chunk_iter, "aclose", None)
        if callable(aclose_fn):
            try:
                await aclose_fn()
            except Exception:
                logger.debug("Broker stream async chunk iterator aclose failed", exc_info=True)
            return
        close_fn: Callable[[], Any] | None = getattr(chunk_iter, "close", None)
        if callable(close_fn):
            try:
                await SyncPool.default().submit_async(close_fn)
            except Exception:
                logger.debug("Broker stream chunk iterator close failed", exc_info=True)


_STREAM_END = object()
