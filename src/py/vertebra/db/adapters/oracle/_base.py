"""Shared no-I/O base classes for synchronous and asynchronous Oracle pools and drivers."""

from __future__ import annotations

import inspect
from collections.abc import Callable
from contextvars import ContextVar
from operator import attrgetter
from typing import Any, ClassVar, Protocol

from vertebra.db.adapters.oracle.config import OracleConfig, OracleSessionAttrs
from vertebra.db.adapters.oracle.core import ORACLE_DIALECT_TAG, OracleCore
from vertebra.db.driver._common import CommonDriverMixin
from vertebra.db.rls import TenantScopeConfig

__all__ = (
    "_DEFAULT_TENANT_SCOPE",
    "_EXECUTE_DML",
    "_FETCH_DICTS",
    "_FETCH_ROWS",
    "_FETCH_VALUE",
    "_OracleDriverBase",
    "_OraclePoolBase",
)

_DEFAULT_TENANT_SCOPE = TenantScopeConfig()
_FETCH_ROWS = attrgetter("fetch_rows")
_FETCH_DICTS = attrgetter("fetch_dicts")
_FETCH_VALUE = attrgetter("fetch_value")
_EXECUTE_DML = attrgetter("execute_dml")


class _OracleNativePoolShape(Protocol):
    """Minimal native Oracle pool attributes and telemetry methods inspected by `_OraclePoolBase`."""

    @property
    def min_size(self) -> int:
        """Minimum number of pooled physical connections."""
        ...

    @property
    def max_size(self) -> int:
        """Maximum number of pooled physical connections."""
        ...

    @property
    def size(self) -> int:
        """Current total number of open and opening connections in the pool."""
        ...

    @property
    def idle_size(self) -> int:
        """Current number of idle connections available for checkout."""
        ...

    @property
    def borrowed_size(self) -> int:
        """Current number of borrowed connections checked out by callers."""
        ...

    @property
    def closed(self) -> bool:
        """Return `True` when the pool has been closed."""
        ...

    def stats(self) -> dict[str, int]:
        """Return a snapshot dictionary of pool metrics."""
        ...


class _OracleClientShape(Protocol):
    """Minimal native Oracle client attributes and zero-I/O methods inspected by `_OracleDriverBase`."""

    @property
    def closed(self) -> bool:
        """Return whether the native client has been closed."""
        ...

    @property
    def in_transaction(self) -> bool:
        """Return whether an explicit transaction is active on the native client."""
        ...

    @property
    def last_piggyback_frame(self) -> bytes | None:
        """Return the most recently encoded TTC piggyback frame."""
        ...

    def set_session_attrs(
        self,
        *,
        client_identifier: str | None = None,
        module: str | None = None,
        action: str | None = None,
        ecid: str | None = None,
    ) -> None:
        """Stage session tracing attributes for the next SQL round-trip."""
        ...


class _OraclePoolBase[NativePoolT: _OracleNativePoolShape]:
    """Shared configuration, pool sizing properties, and callback inspection for Oracle pools."""

    __slots__ = ("_config", "_pool")

    _config: OracleConfig
    _pool: NativePoolT

    @property
    def config(self) -> OracleConfig:
        """Return the `OracleConfig` governing this connection pool."""
        return self._config

    @property
    def native_pool(self) -> NativePoolT:
        """Return the underlying native Oracle pool instance."""
        return self._pool

    @property
    def min_size(self) -> int:
        """Minimum number of pooled physical connections."""
        return int(self._pool.min_size)

    @property
    def max_size(self) -> int:
        """Maximum number of pooled physical connections."""
        return int(self._pool.max_size)

    @property
    def size(self) -> int:
        """Current total number of open + opening connections in the pool."""
        return int(self._pool.size)

    @property
    def idle_size(self) -> int:
        """Current number of idle connections available for checkout."""
        return int(self._pool.idle_size)

    @property
    def borrowed_size(self) -> int:
        """Current number of borrowed connections checked out by callers."""
        return int(self._pool.borrowed_size)

    @property
    def closed(self) -> bool:
        """Return `True` when the pool has been closed."""
        return bool(self._pool.closed)

    @property
    def is_closed(self) -> bool:
        """Return `True` when the pool has been closed."""
        return bool(self._pool.closed)

    def stats(self) -> dict[str, int]:
        """Return a snapshot dictionary of pool metrics."""
        return dict(self._pool.stats())

    @staticmethod
    def _callback_accepts_requested_tag(callback: Callable[..., Any]) -> bool:
        try:
            sig = inspect.signature(callback)
        except (TypeError, ValueError):
            return True
        positional = 0
        for param in sig.parameters.values():
            if param.kind is inspect.Parameter.VAR_POSITIONAL:
                return True
            if param.kind in (
                inspect.Parameter.POSITIONAL_ONLY,
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
            ):
                positional += 1
        return positional >= 2


class _OracleDriverBase[PoolT: _OraclePoolBase[Any], NativePoolT, ClientT: _OracleClientShape](
    CommonDriverMixin[OracleConfig]
):
    """Shared configuration, state accessors, pinned-lease tracking, and session attribute helpers for Oracle drivers."""

    dialect: ClassVar[str] = "oracle"
    dialect_tag: ClassVar[int] = ORACLE_DIALECT_TAG
    _pinned_tx_var: ClassVar[ContextVar[dict[int, tuple[int, int | None, Any, bool]] | None]]

    __slots__ = ()

    _client: ClientT
    _cursor_opts: dict[str, Any]
    _in_transaction: bool
    _last_out_binds: Any
    _last_piggyback_frame: bytes | None
    _last_pipeline_outcomes: tuple[Any, ...]
    _lease_at_checkout: bool
    _native_pool: NativePoolT | None
    _pending_session_attrs: OracleSessionAttrs | None
    _pipe_savepoint_seq: int
    _pipeline_active: bool
    _pool: PoolT | NativePoolT | None
    _pool_target: NativePoolT | None
    _session_callback_ran: bool
    _session_context: dict[tuple[str, str], str]
    _tx_events: list[str]

    def __init__(
        self,
        config: OracleConfig,
        *,
        broker: Any = None,
        client: ClientT,
        pool: PoolT | NativePoolT | Any | None = None,
    ) -> None:
        """Initialize shared Oracle driver state without performing network I/O."""
        super().__init__(config, broker=broker)
        object.__setattr__(self, "_pool", pool)
        object.__setattr__(self, "_client", client)
        object.__setattr__(self, "_in_transaction", False)
        object.__setattr__(self, "_session_context", {})
        initial_attrs = self.config.session_attrs()
        object.__setattr__(
            self,
            "_pending_session_attrs",
            initial_attrs
            if any((initial_attrs.client_identifier, initial_attrs.module, initial_attrs.action, initial_attrs.ecid))
            else None,
        )
        object.__setattr__(self, "_last_piggyback_frame", None)
        object.__setattr__(self, "_pipe_savepoint_seq", 0)
        object.__setattr__(self, "_pipeline_active", False)
        object.__setattr__(self, "_last_pipeline_outcomes", ())
        object.__setattr__(self, "_last_out_binds", None)
        object.__setattr__(self, "_tx_events", [])
        features = self.config.driver_features
        object.__setattr__(
            self,
            "_cursor_opts",
            {
                "enable_uuid_binary": features.enable_uuid_binary,
                "fetch_decimals": features.fetch_decimals,
                "vector_return_format": features.vector_return_format,
                "enable_lowercase_column_names": features.enable_lowercase_column_names,
            },
        )
        lease_at_checkout = self._broker is not None
        object.__setattr__(self, "_lease_at_checkout", lease_at_checkout)
        native_pool = pool.native_pool if isinstance(pool, _OraclePoolBase) else pool
        object.__setattr__(self, "_native_pool", native_pool)
        object.__setattr__(
            self,
            "_pool_target",
            None if (lease_at_checkout or self.config.session_callback is not None) else native_pool,
        )
        object.__setattr__(self, "_session_callback_ran", False)

    @property
    def out_binds(self) -> Any:
        """Return the coerced `out_binds` payload from the most recent execution."""
        return self._last_out_binds

    @property
    def last_pipeline_outcomes(self) -> tuple[Any, ...]:
        """Return the `OraclePipelineOutcome` items from the most recent pipeline `results()` flush."""
        return self._last_pipeline_outcomes

    @property
    def transaction_events(self) -> tuple[str, ...]:
        """Return the ordered history of transaction lifecycle commands issued on this driver."""
        return tuple(self._tx_events)

    @property
    def pool(self) -> PoolT | NativePoolT | None:
        """Return the optional Oracle connection pool attached to this driver."""
        return self._pool

    @property
    def client(self) -> ClientT:
        """Return the pinned transaction client or the default underlying native client."""
        pinned = self._get_pinned_lease()
        return pinned if pinned is not None else self._client

    @property
    def in_transaction(self) -> bool:
        """Return `True` when an explicit transaction is pinned in the current thread/task."""
        pinned = self._get_pinned_lease()
        if pinned is not None:
            return True
        if self._pool is not None:
            return False
        return bool(self._client.in_transaction)

    @property
    def last_piggyback_frame(self) -> bytes | None:
        """Return the most recently piggybacked TTC `0x11` session attribute frame."""
        active = self._get_pinned_lease() or (self._client if self._pool is None else None)
        if active is not None:
            native_frame = active.last_piggyback_frame
            if native_frame is not None:
                return bytes(native_frame)
        return self._last_piggyback_frame

    def set_session_attrs(
        self,
        *,
        client_identifier: str | None = None,
        module: str | None = None,
        action: str | None = None,
        ecid: str | None = None,
    ) -> None:
        """Queue updated session tracing attributes to be piggybacked onto the next SQL round-trip."""
        prev = self._pending_session_attrs
        merged = OracleSessionAttrs(
            client_identifier=client_identifier
            if client_identifier is not None
            else (prev.client_identifier if prev else None),
            module=module if module is not None else (prev.module if prev else None),
            action=action if action is not None else (prev.action if prev else None),
            ecid=ecid if ecid is not None else (prev.ecid if prev else None),
        )
        object.__setattr__(self, "_pending_session_attrs", merged)
        active = self._get_pinned_lease() or (self._client if self._pool is None else None)
        if active is not None:
            active.set_session_attrs(
                client_identifier=client_identifier,
                module=module,
                action=action,
                ecid=ecid,
            )

    def _cursor_options(self) -> dict[str, Any]:
        return self._cursor_opts

    def _get_pinned_lease(self) -> ClientT | None:
        mapping = self._pinned_tx_var.get()
        if not mapping:
            return None
        entry = mapping.get(id(self))
        if entry is None:
            return None
        stored_thread, stored_task, lease, _ = entry
        curr_thread, curr_task = OracleCore.current_execution_identity()
        if stored_thread != curr_thread or stored_task != curr_task:
            return None
        typed_lease: ClientT = lease
        return typed_lease

    def _set_pinned_lease(self, lease: ClientT, *, from_pool: bool) -> None:
        curr_thread, curr_task = OracleCore.current_execution_identity()
        existing = self._pinned_tx_var.get()
        updated = dict(existing) if existing is not None else {}
        updated[id(self)] = (curr_thread, curr_task, lease, from_pool)
        self._pinned_tx_var.set(updated)

    def _pop_pinned_entry(self) -> tuple[int, int | None, ClientT, bool] | None:
        mapping = self._pinned_tx_var.get()
        if not mapping:
            return None
        entry = mapping.get(id(self))
        if entry is None:
            return None
        stored_thread, stored_task, _, _ = entry
        curr_thread, curr_task = OracleCore.current_execution_identity()
        if stored_thread != curr_thread or stored_task != curr_task:
            return None
        updated = dict(mapping)
        updated.pop(id(self), None)
        self._pinned_tx_var.set(updated or None)
        typed_entry: tuple[int, int | None, ClientT, bool] = entry
        return typed_entry

    def _apply_pending_session_attrs(self, client: ClientT) -> None:
        if self._pending_session_attrs is None:
            return
        attrs = self._pending_session_attrs
        object.__setattr__(self, "_pending_session_attrs", None)
        if any((attrs.client_identifier, attrs.module, attrs.action, attrs.ecid)):
            client.set_session_attrs(
                client_identifier=attrs.client_identifier,
                module=attrs.module,
                action=attrs.action,
                ecid=attrs.ecid,
            )

    def _capture_piggyback(self, client: ClientT) -> None:
        frame = client.last_piggyback_frame
        if frame is not None:
            object.__setattr__(self, "_last_piggyback_frame", bytes(frame))
