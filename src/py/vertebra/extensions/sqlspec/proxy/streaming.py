"""Lease-aware row streams over the SQLSpec broker."""

from typing import TYPE_CHECKING, Any, cast

from sqlspec.core import SQL

from vertebra.extensions.sqlspec.provider.rpc import BrokerRPCRequest, BrokerRPCResponse
from vertebra.extensions.sqlspec.proxy._common import _BaseProxyDriverMixin, _raise_for_error

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.proxy._async import ProxyAsyncDriver
    from vertebra.extensions.sqlspec.proxy._sync import ProxySyncDriver

__all__ = ("_BrokerChunkAsyncRowSource", "_BrokerChunkSyncRowSource")


class _BaseBrokerChunkRowSource[DriverT]:
    """Shared state machine for sync and async brokered row streams."""

    __slots__ = (
        "_auto_acquired",
        "_chunk_size",
        "_closed",
        "_driver",
        "_has_more",
        "_initial_chunk",
        "_statement",
        "_stream_id",
    )

    def __init__(self, driver: DriverT, statement: SQL, chunk_size: int) -> None:
        self._driver = driver
        self._statement = statement
        self._chunk_size = chunk_size
        self._stream_id: str = ""
        self._has_more: bool = False
        self._initial_chunk: list[dict[str, Any]] | None = None
        self._closed: bool = False
        self._auto_acquired: bool = False

    def _build_open_request(self) -> BrokerRPCRequest:
        driver: Any = self._driver
        compiled_sql, compiled_params, _ = driver._compile_statement(self._statement)
        return cast(
            "BrokerRPCRequest",
            driver._build_rpc_request(
                "stream_open", sql=compiled_sql, params=compiled_params, chunk_rows=self._chunk_size
            ),
        )

    def _consume_open_response(self, resp: BrokerRPCResponse) -> None:
        _raise_for_error(resp)
        self._has_more = bool(resp.has_more)
        self._stream_id = resp.stream_id if self._has_more else ""
        self._initial_chunk = _BaseProxyDriverMixin._rows_to_dicts(resp.rows, resp.columns)

    def _next_fetch_request(self) -> tuple[list[dict[str, Any]] | None, BrokerRPCRequest | None]:
        if self._closed:
            return [], None
        if self._initial_chunk is not None:
            chunk = self._initial_chunk
            self._initial_chunk = None
            return chunk, None
        if not self._has_more or not self._stream_id:
            return [], None
        driver: Any = self._driver
        return None, driver._build_rpc_request("stream_fetch", stream_id=self._stream_id, chunk_rows=self._chunk_size)

    def _consume_fetch_response(self, resp: BrokerRPCResponse) -> list[dict[str, Any]]:
        _raise_for_error(resp)
        self._has_more = bool(resp.has_more)
        if not self._has_more:
            self._stream_id = ""
        return _BaseProxyDriverMixin._rows_to_dicts(resp.rows, resp.columns)

    def _prepare_close(self) -> str | None:
        if self._closed:
            return None
        self._closed = True
        self._initial_chunk = None
        stream_id = self._stream_id
        self._stream_id = ""
        self._has_more = False
        return stream_id

    def _should_release_auto_lease(self) -> bool:
        driver: Any = self._driver
        if self._auto_acquired and not driver._context_entered and not driver._in_tx:
            self._auto_acquired = False
            return True
        return False


class _BrokerChunkSyncRowSource(_BaseBrokerChunkRowSource[Any]):
    """Chunked sync row source streaming pages via stream_open, stream_fetch, and stream_close RPC ops."""

    __slots__ = ()

    _driver: "ProxySyncDriver"

    def start(self) -> None:
        """Open a paged RPC stream on the provider and capture the first chunk."""
        if not self._driver._leased:
            self._driver.acquire_lease()
            self._auto_acquired = True
        try:
            self._consume_open_response(self._driver._send_rpc(self._build_open_request()))
        except BaseException:
            if self._should_release_auto_lease():
                self._driver.release_lease()
            raise

    def fetch_chunk(self) -> list[dict[str, Any]]:
        """Yield the buffered initial chunk or fetch the next chunk via stream_fetch."""
        ready, request = self._next_fetch_request()
        if ready is not None or request is None:
            return ready or []
        return self._consume_fetch_response(self._driver._send_rpc(request))

    def close(self, error: bool = False) -> None:
        """Close the active provider stream via stream_close and release any auto-acquired lease."""
        stream_id = self._prepare_close()
        if stream_id is None:
            return
        try:
            if stream_id:
                resp = self._driver._send_rpc(
                    self._driver._build_rpc_request("stream_close", stream_id=stream_id),
                    record_last=False,
                )
                _raise_for_error(resp)
        finally:
            if self._should_release_auto_lease():
                self._driver.release_lease()


class _BrokerChunkAsyncRowSource(_BaseBrokerChunkRowSource[Any]):
    """Chunked async row source streaming pages via stream_open, stream_fetch, and stream_close RPC ops."""

    __slots__ = ()

    _driver: "ProxyAsyncDriver"

    async def start(self) -> None:
        """Open a paged async RPC stream on the provider and capture the first chunk."""
        if not self._driver._leased:
            await self._driver.acquire_lease()
            self._auto_acquired = True
        try:
            self._consume_open_response(await self._driver._send_rpc(self._build_open_request()))
        except BaseException:
            if self._should_release_auto_lease():
                await self._driver.release_lease()
            raise

    async def fetch_chunk(self) -> list[dict[str, Any]]:
        """Yield the buffered initial chunk or fetch the next chunk asynchronously via stream_fetch."""
        ready, request = self._next_fetch_request()
        if ready is not None or request is None:
            return ready or []
        return self._consume_fetch_response(await self._driver._send_rpc(request))

    async def close(self, error: bool = False) -> None:
        """Close the active async provider stream via stream_close and release any auto-acquired lease."""
        stream_id = self._prepare_close()
        if stream_id is None:
            return
        try:
            if stream_id:
                resp = await self._driver._send_rpc(
                    self._driver._build_rpc_request("stream_close", stream_id=stream_id),
                    record_last=False,
                )
                _raise_for_error(resp)
        finally:
            if self._should_release_auto_lease():
                await self._driver.release_lease()
