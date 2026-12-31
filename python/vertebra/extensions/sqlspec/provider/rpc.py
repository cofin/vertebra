"""RPC request and response wire frames for SQLSpec broker providers."""

from typing import Any, Literal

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
    json_projection: Literal["raw", "decode"] | None = None


class BrokerRPCResponse(msgspec.Struct, frozen=True):
    """A provider response with positional rows ordered by ``columns``.

    External transports may also supply mapping rows. When the driver supplies
    JSON type information, ``json_positions`` lists the zero-based, row-major
    positions of JSON text cells. An empty list means no JSON values were
    returned. None means the provider lacks type information.
    """

    request_id: int = 0
    ok: bool = True
    slot_idx: int = 0
    generation: int = 0
    columns: list[str] = msgspec.field(default_factory=list)
    rows: list[list[Any] | dict[str, Any]] = msgspec.field(default_factory=list)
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
    json_positions: list[int] | None = None
    arrow_ipc: bytes | None = None
