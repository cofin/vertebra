"""RPC request and response wire frames for SQLSpec broker providers."""

from __future__ import annotations

from typing import Any

import msgspec

__all__ = (
    "BrokerRPCRequest",
    "BrokerRPCResponse",
)


class BrokerRPCRequest(msgspec.Struct, frozen=True):
    """RPC request frame dispatched from a worker proxy driver to SQLSpecSyncProvider or SQLSpecAsyncProvider."""

    request_id: int = 0
    op: str = "execute"
    pool_name: str = "default"
    worker_pid: int = 0
    slot_idx: int = 0
    generation: int = 0
    sql: str = ""
    params: list[Any] | dict[str, Any] = msgspec.field(default_factory=list)
    many_params: list[list[Any] | dict[str, Any]] = msgspec.field(default_factory=list)
    in_tx: bool = False
    arrow_shm_name: str = ""
    stream_id: str = ""
    chunk_rows: int = 0


class BrokerRPCResponse(msgspec.Struct, frozen=True):
    """RPC response frame returned from SQLSpecSyncProvider or SQLSpecAsyncProvider to a worker proxy driver."""

    request_id: int = 0
    ok: bool = True
    slot_idx: int = 0
    generation: int = 0
    rows: list[dict[str, Any] | list[Any]] = msgspec.field(default_factory=list)
    columns: list[str] = msgspec.field(default_factory=list)
    rowcount: int = 0
    scalar: Any = None
    in_tx: bool = False
    is_arrow_shm: bool = False
    arrow_shm_name: str = ""
    arrow_byte_len: int = 0
    error_type: str = ""
    error_message: str = ""
    stream_id: str = ""
    has_more: bool = False
