"""Lease-aware row streams over the SQLSpec broker."""

from typing import TYPE_CHECKING, Any

from sqlspec.core import SQL

from vertebra.extensions.sqlspec.proxy.base import _BaseProxyDriverMixin, _raise_for_error

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.proxy.async_driver import ProxyAsyncDriver
    from vertebra.extensions.sqlspec.proxy.sync import ProxySyncDriver

__all__ = ("_BrokerChunkAsyncRowSource", "_BrokerChunkSyncRowSource")


class _BrokerChunkSyncRowSource:
    """Chunked sync row source streaming pages via stream_open, stream_fetch, and stream_close RPC ops."""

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

    def __init__(self, driver: "ProxySyncDriver", statement: SQL, chunk_size: int) -> None:
        self._driver = driver
        self._statement = statement
        self._chunk_size = chunk_size
        self._stream_id: str = ""
        self._has_more: bool = False
        self._initial_chunk: list[dict[str, Any]] | None = None
        self._closed: bool = False
        self._auto_acquired: bool = False

    def start(self) -> None:
        """Open a paged RPC stream on the provider and capture the first chunk."""
        if not self._driver._leased:
            self._driver.acquire_lease()
            self._auto_acquired = True
        compiled_sql, compiled_params, _ = self._driver._compile_statement(self._statement)
        resp = self._driver._send_rpc(
            self._driver._build_rpc_request(
                "stream_open", sql=compiled_sql, params=compiled_params, chunk_rows=self._chunk_size
            )
        )
        _raise_for_error(resp)
        self._has_more = bool(resp.has_more)
        self._stream_id = resp.stream_id if self._has_more else ""
        self._initial_chunk = _BaseProxyDriverMixin._rows_to_dicts(resp.rows, resp.columns)

    def fetch_chunk(self) -> list[dict[str, Any]]:
        """Yield the buffered initial chunk or fetch the next chunk via stream_fetch."""
        if self._closed:
            return []
        if self._initial_chunk is not None:
            chunk = self._initial_chunk
            self._initial_chunk = None
            return chunk
        if not self._has_more or not self._stream_id:
            return []
        resp = self._driver._send_rpc(
            self._driver._build_rpc_request("stream_fetch", stream_id=self._stream_id, chunk_rows=self._chunk_size)
        )
        _raise_for_error(resp)
        self._has_more = bool(resp.has_more)
        if not self._has_more:
            self._stream_id = ""
        return _BaseProxyDriverMixin._rows_to_dicts(resp.rows, resp.columns)

    def close(self, error: bool = False) -> None:
        """Close the active provider stream via stream_close and release any auto-acquired lease."""
        if self._closed:
            return
        self._closed = True
        self._initial_chunk = None
        stream_id = self._stream_id
        self._stream_id = ""
        self._has_more = False
        try:
            if stream_id:
                resp = self._driver._send_rpc(
                    self._driver._build_rpc_request("stream_close", stream_id=stream_id),
                    record_last=False,
                )
                _raise_for_error(resp)
        finally:
            if self._auto_acquired and not self._driver._context_entered and not self._driver._in_tx:
                self._auto_acquired = False
                self._driver.release_lease()


class _BrokerChunkAsyncRowSource:
    """Chunked async row source streaming pages via stream_open, stream_fetch, and stream_close RPC ops."""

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

    def __init__(self, driver: "ProxyAsyncDriver", statement: SQL, chunk_size: int) -> None:
        self._driver = driver
        self._statement = statement
        self._chunk_size = chunk_size
        self._stream_id: str = ""
        self._has_more: bool = False
        self._initial_chunk: list[dict[str, Any]] | None = None
        self._closed: bool = False
        self._auto_acquired: bool = False

    async def start(self) -> None:
        """Open a paged async RPC stream on the provider and capture the first chunk."""
        if not self._driver._leased:
            await self._driver.acquire_lease()
            self._auto_acquired = True
        compiled_sql, compiled_params, _ = self._driver._compile_statement(self._statement)
        resp = await self._driver._send_rpc(
            self._driver._build_rpc_request(
                "stream_open", sql=compiled_sql, params=compiled_params, chunk_rows=self._chunk_size
            )
        )
        _raise_for_error(resp)
        self._has_more = bool(resp.has_more)
        self._stream_id = resp.stream_id if self._has_more else ""
        self._initial_chunk = _BaseProxyDriverMixin._rows_to_dicts(resp.rows, resp.columns)

    async def fetch_chunk(self) -> list[dict[str, Any]]:
        """Yield the buffered initial chunk or fetch the next chunk asynchronously via stream_fetch."""
        if self._closed:
            return []
        if self._initial_chunk is not None:
            chunk = self._initial_chunk
            self._initial_chunk = None
            return chunk
        if not self._has_more or not self._stream_id:
            return []
        resp = await self._driver._send_rpc(
            self._driver._build_rpc_request("stream_fetch", stream_id=self._stream_id, chunk_rows=self._chunk_size)
        )
        _raise_for_error(resp)
        self._has_more = bool(resp.has_more)
        if not self._has_more:
            self._stream_id = ""
        return _BaseProxyDriverMixin._rows_to_dicts(resp.rows, resp.columns)

    async def close(self, error: bool = False) -> None:
        """Close the active async provider stream via stream_close and release any auto-acquired lease."""
        if self._closed:
            return
        self._closed = True
        self._initial_chunk = None
        stream_id = self._stream_id
        self._stream_id = ""
        self._has_more = False
        try:
            if stream_id:
                resp = await self._driver._send_rpc(
                    self._driver._build_rpc_request("stream_close", stream_id=stream_id),
                    record_last=False,
                )
                _raise_for_error(resp)
        finally:
            if self._auto_acquired and not self._driver._context_entered and not self._driver._in_tx:
                self._auto_acquired = False
                await self._driver.release_lease()
