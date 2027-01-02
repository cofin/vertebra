"""Synchronous and asynchronous Oracle 26ai Thin drivers and connection pools."""

import inspect
import weakref
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Generator, Iterator, Mapping, Sequence
from contextlib import asynccontextmanager, contextmanager, suppress
from contextvars import ContextVar
from operator import attrgetter
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, Protocol, Self, overload

import msgspec

from vertebra.db.adapters.oracle.change_stream import (
    AsyncOracleChangeStreamSource,
    AsyncOracleCheckpointStore,
    OracleChangeConfig,
    OracleCheckpointStore,
    SyncOracleChangeStreamSource,
)
from vertebra.db.adapters.oracle.config import OracleConfig, OracleSessionAttrs
from vertebra.db.adapters.oracle.core import ORACLE_DIALECT_TAG, OracleCore
from vertebra.db.adapters.oracle.notify import (
    AsyncOracleNotificationSource,
    OracleNotifyConfig,
    SyncOracleNotificationSource,
    validate_oracle_channel_name,
)
from vertebra.db.adapters.oracle.pipeline import AsyncOraclePipeline, SyncOraclePipeline
from vertebra.db.arrow import (
    ARROW_SHM_THRESHOLD_ROWS,
    ArrowCursor,
    hydrate_rows_with_schema,
    is_arrow_bulk_input,
    prepare_arrow_bulk_payload,
    table_to_rows_and_cols,
    validate_arrow_load_target,
)
from vertebra.db.driver import (
    AsyncDatabaseDriver,
    InterfaceError,
    NotFoundError,
    NotificationEvent,
    SyncDatabaseDriver,
)
from vertebra.db.driver._common import CommonDriverMixin
from vertebra.db.rls import TenantScopeConfig
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.concurrency import shield_cleanup
from vertebra.utils.module_loader import import_optional
from vertebra.utils.schema import to_value_type
from vertebra.utils.text import validate_identifier

if TYPE_CHECKING:
    from vertebra.db.adapters.oracle._native import (
        AsyncOracleClient as NativeAsyncOracleClient,
    )
    from vertebra.db.adapters.oracle._native import (
        AsyncOracleCursor,
        OracleColumn,
        SyncOracleCursor,
    )
    from vertebra.db.adapters.oracle._native import (
        AsyncOraclePool as NativeAsyncOraclePool,
    )
    from vertebra.db.adapters.oracle._native import (
        SyncOracleClient as NativeSyncOracleClient,
    )
    from vertebra.db.adapters.oracle._native import (
        SyncOraclePool as NativeSyncOraclePool,
    )
    from vertebra.db.cdc import ChangeFeed
    from vertebra.storage import SyncObjectStore

    ORACLESQL_NATIVE_TTC_PIPELINE_SUPPORTED: bool

__all__ = (
    "ORACLESQL_NATIVE_TTC_PIPELINE_SUPPORTED",
    "AsyncOracleDriver",
    "AsyncOraclePipeline",
    "AsyncOraclePool",
    "SyncOracleDriver",
    "SyncOraclePipeline",
    "SyncOraclePool",
)

_DEFAULT_TENANT_SCOPE = TenantScopeConfig()
_FETCH_ROWS = attrgetter("fetch_rows")
_FETCH_DICTS = attrgetter("fetch_dicts")
_FETCH_VALUE = attrgetter("fetch_value")
_EXECUTE_DML = attrgetter("execute_dml")
_VALID_TXN_PRIORITIES: Final[frozenset[str]] = frozenset({"DEFAULT", "LOW", "MEDIUM", "HIGH"})
_SESSIONLESS_TXID_MAX_BYTES: Final[int] = 64


class _OraclePoolShape(Protocol):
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


class _OraclePoolBase[NativePoolT: _OraclePoolShape]:
    """Shared configuration, pool sizing properties, and callback inspection for Oracle pools."""

    __slots__ = ("_acquire_attr", "_config", "_pool", "_release_attr")

    _acquire_attr: str
    _config: OracleConfig
    _pool: NativePoolT
    _release_attr: str

    def _bind_pool_hooks(self, pool: Any) -> None:
        self._acquire_attr = "acquire_from_pool" if hasattr(pool, "acquire_from_pool") else "acquire"
        self._release_attr = "release_to_pool" if hasattr(pool, "release_to_pool") else "release"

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

    def _will_run_checkout_session_callback(self, client: Any, connection_tag: str | None) -> bool:
        if self._config.session_callback is None:
            return False
        was_created = bool(client.was_created)
        eff_req_tag = connection_tag if connection_tag is not None else client.requested_tag
        tag_matched = bool(client.tag_matched)
        return was_created or (eff_req_tag is not None and not tag_matched)

    def _stage_config_attrs_before_callback(self, client: Any) -> None:
        cfg_attrs = self._config.session_attrs()
        if not any((cfg_attrs.client_identifier, cfg_attrs.module, cfg_attrs.action, cfg_attrs.ecid)):
            return
        pending = getattr(client, "pending_session_attrs", None)
        active = getattr(client, "active_session_attrs", None) or {}
        if pending is None and not any(active.values()):
            client.set_session_attrs(
                client_identifier=cfg_attrs.client_identifier,
                module=cfg_attrs.module,
                action=cfg_attrs.action,
                ecid=cfg_attrs.ecid,
            )

    @staticmethod
    def _split_session_attr_kwargs(kwargs: Mapping[str, Any]) -> tuple[dict[str, Any], dict[str, str]]:
        base_kwargs = dict(kwargs)
        attr_overrides: dict[str, str] = {}
        for key in ("client_identifier", "module", "action", "ecid"):
            val = base_kwargs.pop(key, None)
            if val is not None:
                attr_overrides[key] = str(val)
        return base_kwargs, attr_overrides


class _OracleRequestState(msgspec.Struct, frozen=True):
    """Per-context immutable Oracle request state isolated via a shared weakref-keyed `ContextVar`."""

    last_out_binds: Any = None
    last_piggyback_frame: bytes | None = None
    pending_session_attrs: OracleSessionAttrs | None = None
    query_session_attrs: OracleSessionAttrs | None = None
    pending_txn_priority: str | None = None
    session_context: dict[tuple[str, str], str] | None = None


class _OracleDriverBase[PoolT: _OraclePoolBase[Any], NativePoolT, ClientT: _OracleClientShape](
    CommonDriverMixin[OracleConfig]
):
    """Shared configuration, state accessors, pinned-lease tracking, and session attribute helpers for Oracle drivers."""

    __slots__ = ()

    dialect: ClassVar[str] = "oracle"
    dialect_tag: ClassVar[int] = ORACLE_DIALECT_TAG
    _pinned_tx_var: ClassVar[ContextVar[dict[int, tuple[int, int | None, Any, bool]] | None]]
    _request_state_var: ClassVar[ContextVar[dict[weakref.ref[Any], _OracleRequestState] | None]] = ContextVar(
        "_oracle_request_state",
        default=None,
    )

    _acquire_attr: str | None
    _client: ClientT
    _cursor_opts: dict[str, Any]
    _default_pending_session_attrs: OracleSessionAttrs | None
    _default_request_state: _OracleRequestState
    _in_transaction: bool
    _last_pipeline_outcomes: tuple[Any, ...]
    _lease_at_checkout: bool
    _native_pool: NativePoolT | None
    _pipe_savepoint_seq: int
    _pipeline_active: bool
    _pool: PoolT | NativePoolT | None
    _pool_target: NativePoolT | None
    _release_attr: str | None
    _self_ref: weakref.ref[Any]
    _session_callback_ran: bool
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
        initial_attrs = self.config.session_attrs()
        default_pending = (
            initial_attrs
            if any((initial_attrs.client_identifier, initial_attrs.module, initial_attrs.action, initial_attrs.ecid))
            else None
        )
        object.__setattr__(self, "_default_pending_session_attrs", default_pending)
        object.__setattr__(
            self,
            "_default_request_state",
            _OracleRequestState(pending_session_attrs=default_pending),
        )
        object.__setattr__(self, "_self_ref", weakref.ref(self))
        acquire_attr: str | None = None
        release_attr: str | None = None
        if pool is not None:
            acquire_attr = "acquire_from_pool" if hasattr(pool, "acquire_from_pool") else "acquire"
            release_attr = "release_to_pool" if hasattr(pool, "release_to_pool") else "release"
        object.__setattr__(self, "_acquire_attr", acquire_attr)
        object.__setattr__(self, "_release_attr", release_attr)
        object.__setattr__(self, "_pipe_savepoint_seq", 0)
        object.__setattr__(self, "_pipeline_active", False)
        object.__setattr__(self, "_last_pipeline_outcomes", ())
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

    def _is_default_request_state(self, state: _OracleRequestState) -> bool:
        return (
            state.last_out_binds is None
            and state.last_piggyback_frame is None
            and state.pending_session_attrs == self._default_pending_session_attrs
            and state.query_session_attrs is None
            and state.pending_txn_priority is None
            and not state.session_context
        )

    def _current_request_state(self) -> _OracleRequestState:
        mapping = self._request_state_var.get()
        if mapping:
            state = mapping.get(self._self_ref)
            if state is not None:
                return state
        return self._default_request_state

    def _set_request_state(self, state: _OracleRequestState | None) -> None:
        ref = self._self_ref
        mapping = self._request_state_var.get()
        if state is None or self._is_default_request_state(state):
            if mapping is None:
                return
            if ref not in mapping:
                alive = {k: v for k, v in mapping.items() if k() is not None}
                if len(alive) != len(mapping):
                    self._request_state_var.set(alive or None)
                return
            updated = {k: v for k, v in mapping.items() if k is not ref and k() is not None}
            self._request_state_var.set(updated or None)
            return
        if mapping is None:
            self._request_state_var.set({ref: state})
            return
        updated = {k: v for k, v in mapping.items() if k is not ref and k() is not None}
        updated[ref] = state
        self._request_state_var.set(updated)

    def _update_request_state(self, **changes: Any) -> _OracleRequestState:
        prev = self._current_request_state()
        updated = msgspec.structs.replace(prev, **changes)
        if prev is self._default_request_state and self._is_default_request_state(updated):
            return prev
        self._set_request_state(updated)
        return updated

    @property
    def _last_out_binds(self) -> Any:
        return self._current_request_state().last_out_binds

    @_last_out_binds.setter
    def _last_out_binds(self, value: Any) -> None:
        self._update_request_state(last_out_binds=value)

    @property
    def _last_piggyback_frame(self) -> bytes | None:
        return self._current_request_state().last_piggyback_frame

    @_last_piggyback_frame.setter
    def _last_piggyback_frame(self, value: bytes | None) -> None:
        self._update_request_state(last_piggyback_frame=value)

    @property
    def _pending_session_attrs(self) -> OracleSessionAttrs | None:
        return self._current_request_state().pending_session_attrs

    @_pending_session_attrs.setter
    def _pending_session_attrs(self, value: OracleSessionAttrs | None) -> None:
        self._update_request_state(pending_session_attrs=value)

    @property
    def _query_session_attrs(self) -> OracleSessionAttrs | None:
        return self._current_request_state().query_session_attrs

    @_query_session_attrs.setter
    def _query_session_attrs(self, value: OracleSessionAttrs | None) -> None:
        self._update_request_state(query_session_attrs=value)

    @property
    def _pending_txn_priority(self) -> str | None:
        return self._current_request_state().pending_txn_priority

    @_pending_txn_priority.setter
    def _pending_txn_priority(self, value: str | None) -> None:
        self._update_request_state(pending_txn_priority=value)

    @property
    def _session_context(self) -> dict[tuple[str, str], str]:
        """Return the current context's session context mapping without mutating context state on reads."""
        state = self._current_request_state()
        return state.session_context if state.session_context is not None else {}

    @_session_context.setter
    def _session_context(self, value: dict[tuple[str, str], str]) -> None:
        self._update_request_state(session_context=value)

    def _track_session_context(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None,
    ) -> None:
        current = self._current_request_state().session_context
        updated = dict(current) if current is not None else {}
        OracleCore.track_session_context_sql(updated, sql, parameters)
        self._update_request_state(session_context=updated)

    def _set_session_context_entry(self, key: tuple[str, str], value: str) -> None:
        current = self._current_request_state().session_context
        updated = dict(current) if current is not None else {}
        updated[key] = value
        self._update_request_state(session_context=updated)

    def _pop_session_context_entry(self, key: tuple[str, str]) -> None:
        current = self._current_request_state().session_context
        if current is None or key not in current:
            return
        updated = dict(current)
        updated.pop(key, None)
        self._update_request_state(session_context=updated)

    def _clear_session_context(self) -> None:
        self._update_request_state(session_context={})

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
        state = self._current_request_state()
        prev = state.pending_session_attrs
        merged = OracleSessionAttrs(
            client_identifier=client_identifier
            if client_identifier is not None
            else (prev.client_identifier if prev else None),
            module=module if module is not None else (prev.module if prev else None),
            action=action if action is not None else (prev.action if prev else None),
            ecid=ecid if ecid is not None else (prev.ecid if prev else None),
        )
        prev_query = state.query_session_attrs
        merged_query = OracleSessionAttrs(
            client_identifier=client_identifier
            if client_identifier is not None
            else (prev_query.client_identifier if prev_query else None),
            module=module if module is not None else (prev_query.module if prev_query else None),
            action=action if action is not None else (prev_query.action if prev_query else None),
            ecid=ecid if ecid is not None else (prev_query.ecid if prev_query else None),
        )
        self._update_request_state(pending_session_attrs=merged, query_session_attrs=merged_query)
        active = self._get_pinned_lease() or (self._client if self._pool is None else None)
        if active is not None and (self.config.session_callback is None or self._session_callback_ran):
            active.set_session_attrs(
                client_identifier=client_identifier,
                module=module,
                action=action,
                ecid=ecid,
            )

    def _cursor_options(self) -> dict[str, Any]:
        return self._cursor_opts

    def _get_pinned_entry(self) -> tuple[int, int | None, ClientT, bool] | None:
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
        typed_entry: tuple[int, int | None, ClientT, bool] = entry
        return typed_entry

    def _get_pinned_lease(self) -> ClientT | None:
        entry = self._get_pinned_entry()
        return entry[2] if entry is not None else None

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
        state = self._current_request_state()
        if state.pending_session_attrs is None:
            return
        attrs = state.pending_session_attrs
        self._update_request_state(pending_session_attrs=None, query_session_attrs=None)
        if any((attrs.client_identifier, attrs.module, attrs.action, attrs.ecid)):
            client.set_session_attrs(
                client_identifier=attrs.client_identifier,
                module=attrs.module,
                action=attrs.action,
                ecid=attrs.ecid,
            )

    def _stage_config_session_attrs_for_callback(self) -> None:
        if self._pool is not None or self.config.session_callback is None or self._session_callback_ran:
            return
        cfg_attrs = self.config.session_attrs()
        if any((cfg_attrs.client_identifier, cfg_attrs.module, cfg_attrs.action, cfg_attrs.ecid)):
            self._client.set_session_attrs(
                client_identifier=cfg_attrs.client_identifier,
                module=cfg_attrs.module,
                action=cfg_attrs.action,
                ecid=cfg_attrs.ecid,
            )

    def _finish_non_pooled_session_callback(self) -> None:
        object.__setattr__(self, "_session_callback_ran", True)
        self._update_request_state(
            pending_session_attrs=self._current_request_state().query_session_attrs,
            query_session_attrs=None,
        )

    def _prepare_pool_acquire_attrs(self) -> OracleSessionAttrs | None:
        state = self._current_request_state()
        if self.config.session_callback is not None and isinstance(self._pool, _OraclePoolBase):
            attrs = state.query_session_attrs
        else:
            attrs = state.pending_session_attrs
        self._update_request_state(pending_session_attrs=None, query_session_attrs=None)
        return attrs

    def _capture_piggyback(self, client: ClientT) -> None:
        frame = client.last_piggyback_frame
        if frame is not None:
            self._last_piggyback_frame = bytes(frame)

    def _finalize_suspended_dml(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None,
        result: Any,
    ) -> tuple[int, Any]:
        self._track_session_context(sql, parameters)
        object.__setattr__(self, "_in_transaction", False)
        self._tx_events.append("SUSPEND_SESSIONLESS")
        self._last_out_binds = result.out_binds
        return int(result.rowcount), result.lastrowid

    def _validate_load_from_arrow_args(
        self,
        table_name: str,
        columns: Sequence[str] | None,
        direct_path: bool | None,
    ) -> tuple[list[str] | None, bool]:
        col_list = validate_arrow_load_target(table_name, columns, column_field="column_name")
        use_direct_path = (
            self.config.driver_features.enable_direct_path_load if direct_path is None else bool(direct_path)
        )
        return col_list, use_direct_path

    @staticmethod
    def _prepare_arrow_bulk_payload(data: Any, col_list: list[str] | None) -> tuple[bool, Any]:
        return prepare_arrow_bulk_payload(data, col_list, column_field="column_name", unwrap_cursor=True)

    @staticmethod
    def _build_arrow_insert_plan(
        table_name: str,
        data: Any,
        columns: Sequence[str] | None,
        use_direct_path: bool,
    ) -> tuple[str, list[tuple[Any, ...]]] | None:
        rows, cols = table_to_rows_and_cols(data, columns)
        for col in cols:
            validate_identifier(str(col), "column_name", allow_dots=False)
        if not rows or not cols:
            return None
        hint = "/*+ APPEND_VALUES */ " if use_direct_path else ""
        placeholders = ", ".join(f":{i + 1}" for i in range(len(cols)))
        col_sql = ", ".join(str(col) for col in cols)
        return f"INSERT {hint}INTO {table_name} ({col_sql}) VALUES ({placeholders})", rows


class SyncOraclePool(_OraclePoolBase["NativeSyncOraclePool"]):
    """Synchronous physical Oracle connection pool backed by `vertebra.db.adapters.oracle._native.SyncOraclePool`."""

    _pool: "NativeSyncOraclePool"

    def __init__(
        self,
        config: OracleConfig | None = None,
        *,
        native_pool: Any | None = None,
        **kwargs: Any,
    ) -> None:
        resolved_cfg, pool_kwargs = OracleConfig.resolve_pool_kwargs(config, kwargs)
        self._config = resolved_cfg
        if native_pool is not None:
            self._pool = native_pool
        else:
            mod = OracleCore.require_native_module()
            self._pool = mod.SyncOraclePool(**pool_kwargs)
        self._bind_pool_hooks(self._pool)

    @classmethod
    def invoke_session_callback(
        cls,
        callback: Callable[..., Any] | str | None,
        conn: Any,
        requested_tag: str | None = None,
    ) -> None:
        """Invoke an Oracle `session_callback` callable or PL/SQL procedure synchronously."""
        if callback is None:
            return
        if isinstance(callback, str):
            validate_identifier(callback, "session_callback", allow_dots=True)
            sql = f"BEGIN {callback}(:requested_tag, :actual_tag); END;"
            params = {
                "requested_tag": requested_tag or "",
                "actual_tag": getattr(conn, "connection_tag", None) or "",
            }
            conn.execute(sql, params)
            return
        result = callback(conn, requested_tag) if cls._callback_accepts_requested_tag(callback) else callback(conn)
        if inspect.isawaitable(result):
            close_coro = getattr(result, "close", None)
            if callable(close_coro):
                close_coro()
            raise ImproperConfigurationError(
                "Synchronous Oracle pool or driver cannot execute an async session_callback."
            )

    def acquire(
        self,
        *,
        timeout: float | None = None,
        connection_tag: str | None = None,
        purity: str | None = None,
        client_identifier: str | None = None,
        module: str | None = None,
        action: str | None = None,
        ecid: str | None = None,
    ) -> "NativeSyncOracleClient":
        """Acquire a `SyncOracleClient` lease from the pool."""
        return self.acquire_from_pool(
            timeout=timeout,
            connection_tag=connection_tag,
            purity=purity,
            client_identifier=client_identifier,
            module=module,
            action=action,
            ecid=ecid,
        )

    def acquire_from_pool(self, **kwargs: Any) -> "NativeSyncOracleClient":
        """Acquire a `SyncOracleClient` lease from the pool with DRCP tag and TTC piggyback options."""
        acquire_method = getattr(self._pool, self._acquire_attr)
        if self._config.session_callback is None:
            client: NativeSyncOracleClient = acquire_method(**kwargs)
            self._run_checkout_session_callback(client, kwargs.get("connection_tag"))
            return client
        base_kwargs, attr_overrides = self._split_session_attr_kwargs(kwargs)
        acquired: NativeSyncOracleClient = acquire_method(**base_kwargs)
        connection_tag = base_kwargs.get("connection_tag")
        if self._will_run_checkout_session_callback(acquired, connection_tag):
            self._stage_config_attrs_before_callback(acquired)
        self._run_checkout_session_callback(acquired, connection_tag)
        if attr_overrides:
            acquired.set_session_attrs(**attr_overrides)
        return acquired

    def release(
        self,
        client: "NativeSyncOracleClient",
        *,
        connection_tag: str | None = None,
        discard: bool = False,
    ) -> None:
        """Release a borrowed `SyncOracleClient` lease back to the pool."""
        self._pool.release(client, connection_tag=connection_tag, discard=discard)

    def release_to_pool(self, client: "NativeSyncOracleClient", **kwargs: Any) -> None:
        """Release a borrowed `SyncOracleClient` lease back to the pool with tag or discard flags."""
        getattr(self._pool, self._release_attr)(client, **kwargs)

    def evict(self, client: "NativeSyncOracleClient") -> None:
        """Permanently evict and close a broken or poisoned `SyncOracleClient`."""
        self._pool.evict(client)

    @contextmanager
    def lease(
        self,
        *,
        timeout: float | None = None,
        connection_tag: str | None = None,
        purity: str | None = None,
        client_identifier: str | None = None,
        module: str | None = None,
        action: str | None = None,
        ecid: str | None = None,
    ) -> "Generator[SyncOracleDriver]":
        """Check out a pooled connection wrapped in a `SyncOracleDriver` and release on exit."""
        client = self.acquire_from_pool(
            timeout=timeout,
            connection_tag=connection_tag,
            purity=purity,
            client_identifier=client_identifier,
            module=module,
            action=action,
            ecid=ecid,
        )
        drv = SyncOracleDriver(self._config, client=client)
        drv._session_callback_ran = self._config.session_callback is not None
        if self._config.session_callback is not None or any((client_identifier, module, action, ecid)):
            drv._pending_session_attrs = None
            drv._query_session_attrs = None
        discard = False
        try:
            yield drv
        except BaseException as exc:
            discard = bool(client.closed) or OracleCore.is_fatal_transport_error(exc)
            raise
        finally:
            effective_tag = client.connection_tag or connection_tag
            self.release_to_pool(
                client,
                connection_tag=effective_tag,
                discard=discard or bool(client.closed),
            )

    def close(self) -> None:
        """Close the pool and all idle physical sessions."""
        self._pool.close()

    def __enter__(self) -> Self:
        """Enter the synchronous pool context."""
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """Close the synchronous pool on context exit."""
        self.close()

    def _run_checkout_session_callback(self, client: "NativeSyncOracleClient", connection_tag: str | None) -> None:
        callback = self._config.session_callback
        if callback is None:
            return
        was_created = bool(client.was_created)
        eff_req_tag = connection_tag if connection_tag is not None else client.requested_tag
        tag_matched = bool(client.tag_matched)
        if not was_created and (eff_req_tag is None or tag_matched):
            return
        try:
            self.invoke_session_callback(callback, client, eff_req_tag)
        except BaseException:
            with suppress(Exception):
                self._pool.release(client, discard=True)
            raise


class SyncOracleDriver(
    _OracleDriverBase[SyncOraclePool, "NativeSyncOraclePool", "NativeSyncOracleClient"],
    SyncDatabaseDriver[OracleConfig],
):
    """Synchronous Oracle 26ai Thin driver backed by `vertebra.db.adapters.oracle._native.SyncOracleClient`."""

    _pinned_tx_var: ClassVar[ContextVar[dict[int, tuple[int, int | None, Any, bool]] | None]] = ContextVar(
        "_SYNC_PINNED_TX",
        default=None,
    )

    def __init__(
        self,
        config: OracleConfig | None = None,
        *,
        broker: Any = None,
        client: Any = None,
        pool: SyncOraclePool | Any | None = None,
    ) -> None:
        resolved = config or OracleConfig()
        resolved_client: NativeSyncOracleClient
        if client is not None:
            resolved_client = client
        else:
            mod = OracleCore.require_native_module()
            resolved_client = mod.SyncOracleClient(**resolved.to_client_kwargs())
        super().__init__(resolved, broker=broker, client=resolved_client, pool=pool)

    def cursor(self, *, lazy_begin: bool = False) -> "SyncOracleCursor":
        """Return a native `SyncOracleCursor` on the pinned transaction client or single client."""
        active = self._get_pinned_lease()
        if active is None:
            if self._pool is not None:
                raise InterfaceError(
                    "cursor() needs an open transaction on a pooled Oracle driver; use checkout_cursor()"
                )
            active = self._client
        cur: SyncOracleCursor = active.cursor(**self._cursor_options(), lazy_begin=lazy_begin)
        return cur

    @contextmanager
    def checkout_cursor(self, *, lazy_begin: bool = False) -> "Generator[SyncOracleCursor]":
        """Check out a client, yield a native `SyncOracleCursor`, and close the cursor on exit."""
        with self._checkout_client() as active_client:
            cur: SyncOracleCursor = active_client.cursor(**self._cursor_options(), lazy_begin=lazy_begin)
            try:
                yield cur
            finally:
                cur.close()

    def pipeline(self) -> SyncOraclePipeline:
        """Create a delayed-commit synchronous query pipeline bound to this driver."""
        if self._pipeline_active:
            raise InterfaceError("An Oracle pipeline is already active on this driver")
        return SyncOraclePipeline(self)

    def connect(self) -> Self:
        """Establish or validate the underlying Oracle session."""
        if self._pool is None:
            self._stage_config_session_attrs_for_callback()
            self._client.connect()
            if self._lease_at_checkout:
                try:
                    self._attach_checkout_lease(self._client)
                except BaseException:
                    with suppress(Exception):
                        self._client.close()
                    raise
            if self.config.session_callback is not None and not self._session_callback_ran:
                SyncOraclePool.invoke_session_callback(
                    self.config.session_callback,
                    self._client,
                    self.config.drcp.connection_tag,
                )
                self._finish_non_pooled_session_callback()
        self._closed = False
        return self

    def ping(self) -> None:
        """Verify liveness of the underlying Oracle session."""
        with self._checkout_client() as active_client:
            active_client.ping()

    def set_transaction_priority(self, priority: Any) -> None:
        """Set Oracle 26ai `TXN_PRIORITY` (`DEFAULT`, `LOW`, `MEDIUM`, `HIGH`) on the active or next session."""
        normalized = _normalize_txn_priority(priority)
        pinned = self._get_pinned_lease()
        if pinned is not None:
            self._pending_txn_priority = None
            _call_client_hook(pinned, "set_transaction_priority", normalized)
            return
        if self._pool is None:
            self._pending_txn_priority = None
            self._ensure_non_pooled_session_callback()
            self._apply_pending_session_attrs(self._client)
            _call_client_hook(self._client, "set_transaction_priority", normalized)
            return
        self._pending_txn_priority = normalized

    def begin(self) -> None:
        """Begin an explicit Oracle transaction and pin the connection lease in a guarded `ContextVar`."""
        pinned = self._get_pinned_lease()
        if pinned is not None:
            self._apply_pending_txn_priority(pinned)
            pinned.begin()
            self._in_transaction = True
            self._tx_events.append("BEGIN")
            return

        if self._pool is not None:
            lease = self._acquire_pool_client()
            try:
                self._apply_pending_session_attrs(lease)
                self._apply_pending_txn_priority(lease)
                lease.begin()
            except BaseException as exc:
                self._release_pool_client(
                    lease,
                    discard=bool(lease.closed) or OracleCore.is_fatal_transport_error(exc),
                )
                raise
            self._set_pinned_lease(lease, from_pool=True)
            self._in_transaction = True
            self._tx_events.append("BEGIN")
            return

        self._ensure_non_pooled_session_callback()
        self._apply_pending_session_attrs(self._client)
        self._apply_pending_txn_priority(self._client)
        self._client.begin()
        self._set_pinned_lease(self._client, from_pool=False)
        self._in_transaction = True
        self._tx_events.append("BEGIN")

    def begin_sessionless_transaction(
        self,
        transaction_id: str | bytes | None = None,
        *,
        timeout: int = 60,
        defer_round_trip: bool = True,
    ) -> bytes:
        """Begin an Oracle 26ai sessionless transaction and pin any pooled lease until suspended or ended."""
        return self._start_sessionless_transaction(
            hook_name="begin_sessionless_transaction",
            event_name="BEGIN_SESSIONLESS",
            transaction_id=transaction_id,
            timeout=timeout,
            defer_round_trip=defer_round_trip,
            required=False,
            is_resume=False,
        )

    def resume_sessionless_transaction(
        self,
        transaction_id: str | bytes,
        *,
        timeout: int = 60,
        defer_round_trip: bool = True,
    ) -> bytes:
        """Resume a suspended Oracle 26ai sessionless transaction and pin any pooled lease."""
        return self._start_sessionless_transaction(
            hook_name="resume_sessionless_transaction",
            event_name="RESUME_SESSIONLESS",
            transaction_id=transaction_id,
            timeout=timeout,
            defer_round_trip=defer_round_trip,
            required=True,
            is_resume=True,
        )

    def suspend_sessionless_transaction(self) -> None:
        """Suspend the active Oracle 26ai sessionless transaction and release any pooled lease without rollback."""
        self._finish_transaction(
            "SUSPEND_SESSIONLESS",
            lambda c: _call_client_hook(c, "suspend_sessionless_transaction"),
        )

    def commit(self) -> None:
        """Commit the active Oracle transaction and release any pinned pool lease."""
        self._finish_transaction("COMMIT", lambda c: c.commit())

    def rollback(self) -> None:
        """Roll back the active Oracle transaction and release any pinned pool lease."""
        self._finish_transaction("ROLLBACK", lambda c: c.rollback(), always_discard_on_error=True)

    def savepoint(self, name: str = "sp") -> None:
        """Create a transaction savepoint with identifier validation."""
        validate_identifier(name, "savepoint")
        active_client = self._get_pinned_lease() or self._client
        active_client.savepoint(name)
        self._in_transaction = True
        self._tx_events.append(f"SAVEPOINT {name}")

    def release_savepoint(self, name: str = "sp") -> None:
        """Validate savepoint identifier (`RELEASE SAVEPOINT` is a validated no-op in Oracle SQL)."""
        validate_identifier(name, "savepoint")

    def rollback_to_savepoint(self, name: str = "sp") -> None:
        """Roll back to a previously established savepoint with identifier validation."""
        validate_identifier(name, "savepoint")
        active_client = self._get_pinned_lease() or self._client
        active_client.rollback_to_savepoint(name)
        self._in_transaction = True
        self._tx_events.append(f"ROLLBACK TO SAVEPOINT {name}")

    def cancel(self) -> None:
        """Trigger an out-of-band `break_execution()` on any in-flight command."""
        if not self._closed:
            active_client = self._get_pinned_lease() or self._client
            active_client.cancel()

    def close(self) -> None:
        """Close the underlying native Oracle client and release any pinned lease."""
        was_in_tx = self._in_transaction
        self._closed = True
        self._in_transaction = False
        try:
            entry = self._pop_pinned_entry()
            if entry is not None:
                _, _, active_client, from_pool = entry
                if from_pool and self._pool is not None:
                    discard = False
                    if was_in_tx or getattr(active_client, "in_transaction", False):
                        discard = True
                        with suppress(Exception):
                            active_client.rollback()
                            self._tx_events.append("ROLLBACK")
                            discard = False
                    with suppress(Exception):
                        self._release_pool_client(active_client, discard=discard)
                elif (was_in_tx or getattr(active_client, "in_transaction", False)) and not getattr(
                    active_client, "closed", False
                ):
                    with suppress(Exception):
                        active_client.rollback()
            elif (
                self._pool is None
                and (was_in_tx or getattr(self._client, "in_transaction", False))
                and not getattr(self._client, "closed", False)
            ):
                with suppress(Exception):
                    self._client.rollback()
            if self._pool is None and self._lease_at_checkout:
                with suppress(Exception):
                    self._client.release_lease()
            self._client.close()
        finally:
            self._set_request_state(None)

    def enter_tenant_scope(
        self,
        tenant_value: str,
        config: TenantScopeConfig = _DEFAULT_TENANT_SCOPE,
    ) -> str:
        """Enter a session-level VPD tenant scope using trusted package or `SET_IDENTIFIER`."""
        namespace = self.config.context_namespace
        sql, params = OracleCore.build_session_context_sql(
            str(tenant_value),
            config,
            namespace=namespace,
            context_package_proc=self.config.context_package_proc,
        )
        self.execute(sql, params)
        attribute = config.setting_name.rsplit(".", 1)[-1]
        self._set_session_context_entry((namespace, attribute), str(tenant_value))
        return str(tenant_value)

    def exit_tenant_scope(
        self,
        config: TenantScopeConfig = _DEFAULT_TENANT_SCOPE,
    ) -> None:
        """Reset session-level VPD tenant context using trusted clear procedure or `CLEAR_IDENTIFIER`."""
        namespace = self.config.context_namespace
        sql, params = OracleCore.build_clear_context_sql(
            config,
            namespace=namespace,
            context_clear_proc=self.config.context_clear_proc,
        )
        try:
            if params:
                self.execute(sql, params)
            else:
                self.execute(sql)
        except BaseException:
            self.evict_connection()
            raise
        attribute = config.setting_name.rsplit(".", 1)[-1]
        self._pop_session_context_entry((namespace, attribute))

    def evict_connection(self) -> None:
        """Permanently evict or close the active physical session so tainted tenant state is never reused."""
        self._clear_session_context()
        self._in_transaction = False
        entry = self._pop_pinned_entry()
        if entry is not None:
            _, _, active_client, from_pool = entry
            if from_pool and self._pool is not None:
                with suppress(Exception):
                    self._release_pool_client(active_client, discard=True)
                return
        self._closed = True
        if self._pool is None and self._lease_at_checkout:
            with suppress(Exception):
                self._client.release_lease()
        with suppress(Exception):
            self._client.close()

    def execute_dml(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        suspend_on_success: bool = False,
        **kwargs: Any,
    ) -> tuple[int, Any]:
        """Execute a statement and return its row count and last row id."""
        if not suspend_on_success:
            rowcount, lastrowid, out_values, touches = self._single_call(
                _EXECUTE_DML, sql, parameters, kwargs.get("out_binds")
            )
            self._last_out_binds = out_values
            if touches:
                self._track_session_context(sql, parameters)
            return rowcount, lastrowid

        out_binds = kwargs.get("out_binds")
        entry = self._get_pinned_entry()
        if entry is not None:
            _, _, active_client, from_pool = entry
            self._apply_pending_session_attrs(active_client)
            self._apply_pending_txn_priority(active_client)
            try:
                result = self._call_suspended_execute(active_client, sql, parameters, out_binds)
            finally:
                self._capture_piggyback(active_client)
            self._pop_pinned_entry()
            if from_pool and self._pool is not None:
                self._release_pool_client(active_client, discard=False)
            return self._finalize_suspended_dml(sql, parameters, result)

        if self._pool is None:
            self._ensure_non_pooled_session_callback()
            self._apply_pending_session_attrs(self._client)
            self._apply_pending_txn_priority(self._client)
            try:
                result = self._call_suspended_execute(self._client, sql, parameters, out_binds)
            finally:
                self._capture_piggyback(self._client)
            return self._finalize_suspended_dml(sql, parameters, result)

        lease = self._acquire_pool_client()
        discard = False
        try:
            self._apply_pending_session_attrs(lease)
            self._apply_pending_txn_priority(lease)
            result = self._call_suspended_execute(lease, sql, parameters, out_binds)
        except BaseException as exc:
            discard = bool(lease.closed) or OracleCore.is_fatal_transport_error(exc)
            raise
        finally:
            self._capture_piggyback(lease)
            self._release_pool_client(lease, discard=discard)
        return self._finalize_suspended_dml(sql, parameters, result)

    def execute(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        suspend_on_success: bool = False,
        **kwargs: Any,
    ) -> int:
        """Execute a DML, DDL, or PL/SQL statement and return the affected row count."""
        return self.execute_dml(sql, parameters, suspend_on_success=suspend_on_success, **kwargs)[0]

    def describe(
        self,
        sql: str,
        *,
        enable_lowercase_column_names: bool | None = None,
    ) -> "tuple[OracleColumn, ...]":
        """Parse a read-only `SELECT` or `WITH` query without fetching rows and return column descriptors."""
        lowercase = (
            self.config.driver_features.enable_lowercase_column_names
            if enable_lowercase_column_names is None
            else enable_lowercase_column_names
        )
        with self._checkout_client() as active_client:
            return tuple(active_client.describe(sql, enable_lowercase_column_names=lowercase))

    def execute_many(
        self,
        sql: str,
        parameter_sets: Sequence[Sequence[Any] | Mapping[str, Any]],
        **kwargs: Any,
    ) -> int:
        """Execute a DML statement across a batch of parameter sets and return total affected rows."""
        if not parameter_sets:
            return 0
        with self.checkout_cursor() as cur:
            cur.executemany(sql, parameter_sets)
            return max(cur.rowcount, 0)

    def execute_tuples(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> list[tuple[Any, ...]]:
        """Execute a query or `DML ... RETURNING ... INTO` statement and return positional tuples."""
        out_binds = kwargs.get("out_binds")
        if out_binds is not None or _has_out_bind_vars(parameters):
            return self._execute_query_with_out_binds(sql, parameters, out_binds)[0]
        self._last_out_binds = None
        rows: list[tuple[Any, ...]] = self._single_call(_FETCH_ROWS, sql, parameters, None)[0]
        return rows

    @overload
    def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        list_names: Literal[False] = False,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]: ...

    @overload
    def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        list_names: Literal[True],
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], list[str]]: ...

    @overload
    def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        list_names: bool = False,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...] | list[str]]: ...

    def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        list_names: bool = False,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...] | list[str]]:
        """Execute SQL and return `(rows, column_names)` with configured column-casing and cell coercion."""
        out_binds = kwargs.get("out_binds")
        if out_binds is not None or _has_out_bind_vars(parameters):
            rows, names = self._execute_query_with_out_binds(sql, parameters, out_binds)
            return (rows, list(names)) if list_names else (rows, names)
        self._last_out_binds = None
        result: tuple[list[tuple[Any, ...]], tuple[str, ...] | list[str]] = self._single_call(
            _FETCH_ROWS, sql, parameters, None, list_names=list_names
        )
        return result

    def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> list[Any]:
        """Execute a `SELECT` or `DML ... RETURNING` query and hydrate dictionaries or `schema_type` instances."""
        out_binds = kwargs.get("out_binds")
        if out_binds is not None or _has_out_bind_vars(parameters):
            rows, names = self._execute_query_with_out_binds(sql, parameters, out_binds)
            if schema_type is None:
                return [dict(zip(names, row, strict=False)) for row in rows] if rows and names else []
            return hydrate_rows_with_schema(rows, names, schema_type) if rows else []
        self._last_out_binds = None
        if schema_type is None:
            dicts: list[Any] = self._single_call(_FETCH_DICTS, sql, parameters, None)
            return dicts
        rows, names = self._single_call(_FETCH_ROWS, sql, parameters, None)
        return hydrate_rows_with_schema(rows, names, schema_type) if rows else []

    def select_value(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        value_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a query and return the first scalar column, raising `NotFoundError` when 0 rows match."""
        out_binds = kwargs.get("out_binds")
        if out_binds is not None or _has_out_bind_vars(parameters):
            rows, _ = self._execute_query_with_out_binds(sql, parameters, out_binds)
            if not rows:
                msg = "Query returned no rows"
                raise NotFoundError(msg)
            value = rows[0][0] if rows[0] else None
            if value_type is not None and value is not None:
                return to_value_type(value, value_type)
            return value
        self._last_out_binds = None
        value = self._single_call(_FETCH_VALUE, sql, parameters, None)
        if value_type is not None and value is not None:
            return to_value_type(value, value_type)
        return value

    def select_to_arrow(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        batch_size: int | None = None,
        force_shm: bool | None = None,
        threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        **kwargs: Any,
    ) -> ArrowCursor:
        """Execute a query and materialize the result set as a zero-copy `ArrowCursor`."""
        if force_shm is not None or threshold_rows in (ARROW_SHM_THRESHOLD_ROWS, 0):
            effective_force_shm = True if force_shm is None and threshold_rows == 0 else force_shm
            coerced = OracleCore.coerce_parameters(parameters, features=self.config.driver_features)
            with self._checkout_client() as active_client:
                self._track_session_context(sql, parameters)
                effective_batch = int(batch_size) if batch_size is not None and batch_size > 0 else 8192
                raw_cursor: Any = active_client.query_arrow(
                    sql,
                    coerced,
                    batch_size=effective_batch,
                    force_shm=effective_force_shm,
                    enable_lowercase_column_names=self.config.driver_features.enable_lowercase_column_names,
                )
                if isinstance(raw_cursor, ArrowCursor):
                    return raw_cursor
                return ArrowCursor(raw_cursor, used_shm=True, shm_cursor=raw_cursor)
        rows, raw_cols = self.execute_with_description(sql, parameters, **kwargs)
        cols = [col.lower() if self.config.driver_features.enable_lowercase_column_names else col for col in raw_cols]
        return ArrowCursor.from_rows(rows, cols, threshold_rows=threshold_rows)

    def stream_arrow_batches(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        batch_size: int = 8192,
        **kwargs: Any,
    ) -> Iterator[ArrowCursor]:
        """Stream query results as a sequence of `ArrowCursor` batches of at most `batch_size` rows."""
        chunk = max(1, int(batch_size))
        rows, cols = self.execute_with_description(sql, parameters, **kwargs)
        for idx in range(0, len(rows), chunk):
            yield ArrowCursor.from_rows(rows[idx : idx + chunk], cols)

    def load_from_arrow(
        self,
        table_name: str,
        data: Any,
        *,
        columns: Sequence[str] | None = None,
        direct_path: bool | None = None,
        batch_size: int = 16_384,
        **kwargs: Any,
    ) -> int:
        """Bulk-ingest an Arrow C stream/array, `ArrowCursor`, IPC bytes, or row sequence into `table_name`."""
        col_list, use_direct_path = self._validate_load_from_arrow_args(table_name, columns, direct_path)
        if is_arrow_bulk_input(data):
            is_empty, payload = self._prepare_arrow_bulk_payload(data, col_list)
            if is_empty:
                return 0
            with self._checkout_client() as active_client:
                return int(
                    active_client.load_from_arrow(
                        table_name,
                        payload,
                        columns=col_list,
                        direct_path=use_direct_path,
                        batch_size=max(1, int(batch_size)),
                    )
                )
        plan = self._build_arrow_insert_plan(table_name, data, columns, use_direct_path)
        if plan is None:
            return 0
        sql, rows = plan
        return self.execute_many(sql, rows)

    def publish_notification(
        self,
        channel: str,
        payload: bytes | str,
        *,
        queue_prefix: str = "VTB_AQ_",
        consumer_name: str | None = None,
        correlation_id: str | None = None,
    ) -> str:
        """Enqueue an AQ / TxEventQ notification synchronously and return its message ID."""
        queue_name = validate_oracle_channel_name(channel, queue_prefix=queue_prefix)
        raw_bytes = payload.encode("utf-8") if isinstance(payload, str) else bytes(payload)
        with self._checkout_client() as active_client:
            msg_id_bytes: bytes = active_client.enqueue_notification(
                queue_name=queue_name,
                payload=raw_bytes,
                consumer_name=consumer_name,
                correlation_id=correlation_id,
            )
            return bytes(msg_id_bytes).decode("ascii", errors="replace")

    def notification_source(
        self,
        config: OracleNotifyConfig | None = None,
        *,
        change_feed: "ChangeFeed | None" = None,
    ) -> SyncOracleNotificationSource:
        """Construct a SyncOracleNotificationSource bound to this synchronous driver."""
        return SyncOracleNotificationSource(self, config, change_feed=change_feed)

    def open_change_stream(
        self,
        config: OracleChangeConfig,
        checkpoint_store: OracleCheckpointStore | None = None,
        *,
        feed: "ChangeFeed | None" = None,
        store: "SyncObjectStore | None" = None,
    ) -> SyncOracleChangeStreamSource:
        """Construct a SyncOracleChangeStreamSource bound to this synchronous driver."""
        if self._closed:
            msg = f"{type(self).__name__} is closed"
            raise InterfaceError(msg)
        return SyncOracleChangeStreamSource(
            self,
            config,
            checkpoint_store,
            feed=feed,
            store=store,
        )

    def listen_notifications(
        self,
        channels: Sequence[str],
        *,
        config: OracleNotifyConfig | None = None,
    ) -> Iterator[NotificationEvent]:
        """Subscribe to channels and yield NotificationEvent frames with automatic cleanup."""
        source = SyncOracleNotificationSource(self, config)
        source.subscribe(channels)
        yield from source.listen()

    def _start_sessionless_transaction(
        self,
        *,
        hook_name: str,
        event_name: str,
        transaction_id: str | bytes | None,
        timeout: int,
        defer_round_trip: bool,
        required: bool,
        is_resume: bool,
    ) -> bytes:
        resolved_txid = _normalize_sessionless_txid(transaction_id, required=required)
        resolved_timeout = _validate_sessionless_timeout(timeout, is_resume=is_resume)
        pinned = self._get_pinned_lease()
        if pinned is not None:
            self._apply_pending_txn_priority(pinned)
            txid = bytes(
                _call_client_hook(
                    pinned, hook_name, resolved_txid, timeout=resolved_timeout, defer_round_trip=defer_round_trip
                )
            )
            self._in_transaction = True
            self._tx_events.append(event_name)
            return txid

        if self._pool is not None:
            lease = self._acquire_pool_client()
            try:
                self._apply_pending_session_attrs(lease)
                self._apply_pending_txn_priority(lease)
                txid = bytes(
                    _call_client_hook(
                        lease, hook_name, resolved_txid, timeout=resolved_timeout, defer_round_trip=defer_round_trip
                    )
                )
            except BaseException as exc:
                self._release_pool_client(lease, discard=bool(lease.closed) or OracleCore.is_fatal_transport_error(exc))
                raise
            self._set_pinned_lease(lease, from_pool=True)
            self._in_transaction = True
            self._tx_events.append(event_name)
            return txid

        self._ensure_non_pooled_session_callback()
        self._apply_pending_session_attrs(self._client)
        self._apply_pending_txn_priority(self._client)
        txid = bytes(
            _call_client_hook(
                self._client, hook_name, resolved_txid, timeout=resolved_timeout, defer_round_trip=defer_round_trip
            )
        )
        self._set_pinned_lease(self._client, from_pool=False)
        self._in_transaction = True
        self._tx_events.append(event_name)
        return txid

    def _finish_transaction(
        self,
        event_name: str,
        action: Callable[["NativeSyncOracleClient"], Any],
        *,
        always_discard_on_error: bool = False,
    ) -> None:
        entry = self._pop_pinned_entry()
        self._tx_events.append(event_name)
        if entry is not None:
            _, _, active_client, from_pool = entry
            release_to_pool = from_pool and self._pool is not None
            discard = False
            try:
                action(active_client)
            except BaseException as exc:
                closed_or_fatal = bool(active_client.closed) or OracleCore.is_fatal_transport_error(exc)
                discard = always_discard_on_error or closed_or_fatal or bool(active_client.in_transaction)
                if release_to_pool or closed_or_fatal:
                    self._in_transaction = False
                elif not always_discard_on_error:
                    self._set_pinned_lease(active_client, from_pool=False)
                raise
            else:
                self._in_transaction = False
            finally:
                self._capture_piggyback(active_client)
                if release_to_pool:
                    self._release_pool_client(active_client, discard=discard)
            return
        if self._pool is None:
            try:
                action(self._client)
            except BaseException as exc:
                if bool(self._client.closed) or OracleCore.is_fatal_transport_error(exc):
                    self._in_transaction = False
                raise
            else:
                self._in_transaction = False
            finally:
                self._capture_piggyback(self._client)
            return
        self._in_transaction = False

    def _call_suspended_execute(
        self,
        client: "NativeSyncOracleClient",
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None,
        out_binds: Any,
    ) -> Any:
        return _call_client_hook(
            client,
            "execute",
            sql,
            parameters,
            out_binds=out_binds,
            fetch_decimals=bool(self._cursor_opts["fetch_decimals"]),
            enable_lowercase_column_names=bool(self._cursor_opts["enable_lowercase_column_names"]),
            suspend_on_success=True,
        )

    def _ensure_non_pooled_session_callback(self) -> None:
        if self._pool is not None or self.config.session_callback is None or self._session_callback_ran:
            return
        self._stage_config_session_attrs_for_callback()
        SyncOraclePool.invoke_session_callback(
            self.config.session_callback,
            self._client,
            self.config.drcp.connection_tag,
        )
        self._finish_non_pooled_session_callback()

    def _apply_pending_txn_priority(self, client: "NativeSyncOracleClient") -> None:
        if self._pending_txn_priority is None:
            return
        priority = self._pending_txn_priority
        self._pending_txn_priority = None
        _call_client_hook(client, "set_transaction_priority", priority)

    def _execute_query_with_out_binds(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None,
        out_binds: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Execute a query via cursor so fresh `out_binds` are captured onto `_last_out_binds`."""
        self._last_out_binds = None
        with self.checkout_cursor() as cur:
            cur.execute(sql, parameters, out_binds=out_binds)
            self._last_out_binds = cur.out_binds
            if getattr(cur, "touches_session_context", False):
                self._track_session_context(sql, parameters)
            rows = cur.fetchall()
            names = tuple(str(col[0]) for col in cur.description) if cur.description else ()
            return rows, names

    def _single_call(
        self,
        pick: Callable[[Any], Callable[..., Any]],
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None,
        out_binds: Any,
        *,
        list_names: bool = False,
    ) -> Any:
        """Run one statement through one native single-call method and return its result."""
        if (
            self._pending_session_attrs is None
            and self._pending_txn_priority is None
            and (self._pool is not None or self.config.session_callback is None or self._session_callback_ran)
        ):
            target: Any = self._get_pinned_lease()
            if target is None:
                target = self._client if self._pool is None else self._pool_target
            if target is not None:
                if list_names:
                    return pick(target)(
                        sql, parameters or (), out_binds=out_binds, list_names=True, **self._cursor_opts
                    )
                return pick(target)(sql, parameters or (), out_binds=out_binds, **self._cursor_opts)
        return self._single_call_checked(pick, sql, parameters, out_binds, list_names=list_names)

    def _single_call_checked(
        self,
        pick: Callable[[Any], Callable[..., Any]],
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None,
        out_binds: Any,
        *,
        list_names: bool = False,
    ) -> Any:
        """Run one statement on a client after applying session attributes or checking it out of the pool."""
        active = self._get_pinned_lease()
        if active is None and self._pool is None:
            self._ensure_non_pooled_session_callback()
            active = self._client
        if active is not None:
            self._apply_pending_session_attrs(active)
            self._apply_pending_txn_priority(active)
            try:
                if list_names:
                    return pick(active)(
                        sql, parameters or (), out_binds=out_binds, list_names=True, **self._cursor_opts
                    )
                return pick(active)(sql, parameters or (), out_binds=out_binds, **self._cursor_opts)
            finally:
                self._capture_piggyback(active)
        lease = self._acquire_pool_client()
        discard = False
        try:
            self._apply_pending_txn_priority(lease)
            if list_names:
                return pick(lease)(sql, parameters or (), out_binds=out_binds, list_names=True, **self._cursor_opts)
            return pick(lease)(sql, parameters or (), out_binds=out_binds, **self._cursor_opts)
        except BaseException as exc:
            discard = bool(lease.closed) or OracleCore.is_fatal_transport_error(exc)
            raise
        finally:
            self._release_pool_client(lease, discard=discard)

    def _acquire_pool_client(self) -> "NativeSyncOracleClient":
        if self._pool is None or self._acquire_attr is None:
            raise InterfaceError("Oracle connection pool is not configured")
        attrs = self._prepare_pool_acquire_attrs()
        acquire_kwargs = OracleCore.build_session_attr_acquire_kwargs(attrs)
        client: NativeSyncOracleClient = getattr(self._pool, self._acquire_attr)(**acquire_kwargs)
        if self._lease_at_checkout:
            try:
                self._attach_checkout_lease(client)
            except BaseException:
                self._release_pool_client(client, discard=False)
                raise
        return client

    def _release_pool_client(self, lease: "NativeSyncOracleClient", *, discard: bool = False) -> None:
        if self._pool is None or self._release_attr is None:
            return
        self._capture_piggyback(lease)
        if self._lease_at_checkout:
            with suppress(Exception):
                lease.release_lease()
        effective_tag = lease.connection_tag
        getattr(self._pool, self._release_attr)(lease, connection_tag=effective_tag, discard=discard)

    @contextmanager
    def _checkout_client(self) -> "Generator[NativeSyncOracleClient]":
        pinned = self._get_pinned_lease()
        if pinned is not None:
            self._apply_pending_session_attrs(pinned)
            self._apply_pending_txn_priority(pinned)
            try:
                yield pinned
            finally:
                self._capture_piggyback(pinned)
            return

        if self._pool is None:
            self._ensure_non_pooled_session_callback()
            self._apply_pending_session_attrs(self._client)
            self._apply_pending_txn_priority(self._client)
            try:
                yield self._client
            finally:
                self._capture_piggyback(self._client)
            return

        lease = self._acquire_pool_client()
        discard = False
        try:
            self._apply_pending_txn_priority(lease)
            yield lease
        except BaseException as exc:
            discard = bool(lease.closed) or OracleCore.is_fatal_transport_error(exc)
            raise
        finally:
            self._capture_piggyback(lease)
            self._release_pool_client(lease, discard=discard)


class AsyncOraclePool(_OraclePoolBase["NativeAsyncOraclePool"]):
    """Asynchronous physical Oracle connection pool backed by `vertebra.db.adapters.oracle._native.AsyncOraclePool`."""

    _pool: "NativeAsyncOraclePool"

    def __init__(
        self,
        config: OracleConfig | None = None,
        *,
        native_pool: Any | None = None,
        **kwargs: Any,
    ) -> None:
        resolved_cfg, pool_kwargs = OracleConfig.resolve_pool_kwargs(config, kwargs)
        self._config = resolved_cfg
        if native_pool is not None:
            self._pool = native_pool
        else:
            mod = OracleCore.require_native_module()
            self._pool = mod.AsyncOraclePool(**pool_kwargs)
        self._bind_pool_hooks(self._pool)

    @classmethod
    async def invoke_session_callback(
        cls,
        callback: Callable[..., Any] | str | None,
        conn: Any,
        requested_tag: str | None = None,
    ) -> None:
        """Invoke an Oracle `session_callback` callable or PL/SQL procedure asynchronously."""
        if callback is None:
            return
        if isinstance(callback, str):
            validate_identifier(callback, "session_callback", allow_dots=True)
            sql = f"BEGIN {callback}(:requested_tag, :actual_tag); END;"
            params = {
                "requested_tag": requested_tag or "",
                "actual_tag": getattr(conn, "connection_tag", None) or "",
            }
            res = conn.execute(sql, params)
            if inspect.isawaitable(res):
                await res
            return
        result = callback(conn, requested_tag) if cls._callback_accepts_requested_tag(callback) else callback(conn)
        if inspect.isawaitable(result):
            await result

    async def acquire(
        self,
        *,
        timeout: float | None = None,
        connection_tag: str | None = None,
        purity: str | None = None,
        client_identifier: str | None = None,
        module: str | None = None,
        action: str | None = None,
        ecid: str | None = None,
    ) -> "NativeAsyncOracleClient":
        """Acquire an `AsyncOracleClient` lease from the pool asynchronously."""
        return await self.acquire_from_pool(
            timeout=timeout,
            connection_tag=connection_tag,
            purity=purity,
            client_identifier=client_identifier,
            module=module,
            action=action,
            ecid=ecid,
        )

    async def acquire_from_pool(self, **kwargs: Any) -> "NativeAsyncOracleClient":
        """Acquire an `AsyncOracleClient` lease from the pool with DRCP tag and TTC piggyback options."""
        acquire_method = getattr(self._pool, self._acquire_attr)
        if self._config.session_callback is None:
            client: NativeAsyncOracleClient = await acquire_method(**kwargs)
            await self._run_checkout_session_callback(client, kwargs.get("connection_tag"))
            return client
        base_kwargs, attr_overrides = self._split_session_attr_kwargs(kwargs)
        acquired: NativeAsyncOracleClient = await acquire_method(**base_kwargs)
        connection_tag = base_kwargs.get("connection_tag")
        if self._will_run_checkout_session_callback(acquired, connection_tag):
            self._stage_config_attrs_before_callback(acquired)
        await self._run_checkout_session_callback(acquired, connection_tag)
        if attr_overrides:
            acquired.set_session_attrs(**attr_overrides)
        return acquired

    async def release(
        self,
        client: "NativeAsyncOracleClient",
        *,
        connection_tag: str | None = None,
        discard: bool = False,
    ) -> None:
        """Release a borrowed `AsyncOracleClient` lease back to the pool asynchronously."""
        await self._pool.release(client, connection_tag=connection_tag, discard=discard)

    async def release_to_pool(self, client: "NativeAsyncOracleClient", **kwargs: Any) -> None:
        """Release a borrowed `AsyncOracleClient` lease back to the pool with tag or discard flags."""
        await getattr(self._pool, self._release_attr)(client, **kwargs)

    async def evict(self, client: "NativeAsyncOracleClient") -> None:
        """Permanently evict and close a broken or poisoned `AsyncOracleClient`."""
        await self._pool.evict(client)

    @asynccontextmanager
    async def lease(
        self,
        *,
        timeout: float | None = None,
        connection_tag: str | None = None,
        purity: str | None = None,
        client_identifier: str | None = None,
        module: str | None = None,
        action: str | None = None,
        ecid: str | None = None,
    ) -> "AsyncGenerator[AsyncOracleDriver]":
        """Check out a pooled connection wrapped in an `AsyncOracleDriver` and release on exit."""
        client = await self.acquire_from_pool(
            timeout=timeout,
            connection_tag=connection_tag,
            purity=purity,
            client_identifier=client_identifier,
            module=module,
            action=action,
            ecid=ecid,
        )
        drv = AsyncOracleDriver(self._config, client=client)
        drv._session_callback_ran = self._config.session_callback is not None
        if self._config.session_callback is not None or any((client_identifier, module, action, ecid)):
            drv._pending_session_attrs = None
            drv._query_session_attrs = None
        discard = False
        try:
            yield drv
        except BaseException as exc:
            discard = bool(client.closed) or OracleCore.is_fatal_transport_error(exc)
            raise
        finally:
            effective_tag = client.connection_tag or connection_tag
            await self.release_to_pool(
                client,
                connection_tag=effective_tag,
                discard=discard or bool(client.closed),
            )

    async def close(self) -> None:
        """Close the pool and all idle physical sessions asynchronously."""
        await self._pool.close()

    async def __aenter__(self) -> Self:
        """Enter the asynchronous pool context."""
        return self

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """Close the asynchronous pool on context exit."""
        await self.close()

    async def _run_checkout_session_callback(
        self, client: "NativeAsyncOracleClient", connection_tag: str | None
    ) -> None:
        callback = self._config.session_callback
        if callback is None:
            return
        was_created = bool(client.was_created)
        eff_req_tag = connection_tag if connection_tag is not None else client.requested_tag
        tag_matched = bool(client.tag_matched)
        if not was_created and (eff_req_tag is None or tag_matched):
            return
        try:
            await self.invoke_session_callback(callback, client, eff_req_tag)
        except BaseException:
            with suppress(Exception):
                await shield_cleanup(self._pool.release(client, discard=True))
            raise


class AsyncOracleDriver(
    _OracleDriverBase[AsyncOraclePool, "NativeAsyncOraclePool", "NativeAsyncOracleClient"],
    AsyncDatabaseDriver[OracleConfig],
):
    """Asynchronous Oracle 26ai Thin driver backed by `vertebra.db.adapters.oracle._native.AsyncOracleClient`."""

    _pinned_tx_var: ClassVar[ContextVar[dict[int, tuple[int, int | None, Any, bool]] | None]] = ContextVar(
        "_ASYNC_PINNED_TX",
        default=None,
    )

    def __init__(
        self,
        config: OracleConfig | None = None,
        *,
        broker: Any = None,
        client: Any = None,
        pool: AsyncOraclePool | Any | None = None,
    ) -> None:
        resolved = config or OracleConfig()
        resolved_client: NativeAsyncOracleClient
        if client is not None:
            resolved_client = client
        else:
            mod = OracleCore.require_native_module()
            resolved_client = mod.AsyncOracleClient(**resolved.to_client_kwargs())
        super().__init__(resolved, broker=broker, client=resolved_client, pool=pool)

    def cursor(self, *, lazy_begin: bool = False) -> "AsyncOracleCursor":
        """Return a native `AsyncOracleCursor` on the pinned transaction client or single client."""
        active = self._get_pinned_lease()
        if active is None:
            if self._pool is not None:
                raise InterfaceError(
                    "cursor() needs an open transaction on a pooled Oracle driver; use checkout_cursor()"
                )
            active = self._client
        cur: AsyncOracleCursor = active.cursor(**self._cursor_options(), lazy_begin=lazy_begin)
        return cur

    @asynccontextmanager
    async def checkout_cursor(self, *, lazy_begin: bool = False) -> "AsyncGenerator[AsyncOracleCursor]":
        """Check out a client, yield a native `AsyncOracleCursor`, and close the cursor on exit."""
        async with self._checkout_client() as active_client:
            cur: AsyncOracleCursor = active_client.cursor(**self._cursor_options(), lazy_begin=lazy_begin)
            try:
                yield cur
            finally:
                await cur.close()

    def pipeline(self) -> AsyncOraclePipeline:
        """Create a delayed-commit asynchronous query pipeline bound to this driver."""
        if self._pipeline_active:
            raise InterfaceError("An Oracle pipeline is already active on this driver")
        return AsyncOraclePipeline(self)

    async def connect(self) -> Self:
        """Establish or validate the underlying asynchronous Oracle session."""
        if self._pool is None:
            self._stage_config_session_attrs_for_callback()
            await self._client.connect()
            if self._lease_at_checkout:
                try:
                    await self._attach_checkout_lease_async(self._client)
                except BaseException:
                    with suppress(Exception):
                        await self._client.close()
                    raise
            if self.config.session_callback is not None and not self._session_callback_ran:
                await AsyncOraclePool.invoke_session_callback(
                    self.config.session_callback,
                    self._client,
                    self.config.drcp.connection_tag,
                )
                self._finish_non_pooled_session_callback()
        self._closed = False
        return self

    async def ping(self) -> None:
        """Verify liveness of the underlying asynchronous Oracle session."""
        async with self._checkout_client() as active_client:
            await active_client.ping()

    async def set_transaction_priority(self, priority: Any) -> None:
        """Set Oracle 26ai `TXN_PRIORITY` (`DEFAULT`, `LOW`, `MEDIUM`, `HIGH`) asynchronously."""
        normalized = _normalize_txn_priority(priority)
        pinned = self._get_pinned_lease()
        if pinned is not None:
            self._pending_txn_priority = None
            await _call_client_hook(pinned, "set_transaction_priority", normalized)
            return
        if self._pool is None:
            self._pending_txn_priority = None
            await self._ensure_non_pooled_session_callback()
            self._apply_pending_session_attrs(self._client)
            await _call_client_hook(self._client, "set_transaction_priority", normalized)
            return
        self._pending_txn_priority = normalized

    async def begin(self) -> None:
        """Begin an explicit asynchronous Oracle transaction and pin the connection lease in a guarded `ContextVar`."""
        pinned = self._get_pinned_lease()
        if pinned is not None:
            await self._apply_pending_txn_priority(pinned)
            await pinned.begin()
            self._in_transaction = True
            self._tx_events.append("BEGIN")
            return

        if self._pool is not None:
            lease = await self._acquire_pool_client()
            try:
                self._apply_pending_session_attrs(lease)
                await self._apply_pending_txn_priority(lease)
                await lease.begin()
            except BaseException as exc:
                await self._release_pool_client(
                    lease,
                    discard=bool(lease.closed) or OracleCore.is_fatal_transport_error(exc),
                )
                raise
            self._set_pinned_lease(lease, from_pool=True)
            self._in_transaction = True
            self._tx_events.append("BEGIN")
            return

        await self._ensure_non_pooled_session_callback()
        self._apply_pending_session_attrs(self._client)
        await self._apply_pending_txn_priority(self._client)
        await self._client.begin()
        self._set_pinned_lease(self._client, from_pool=False)
        self._in_transaction = True
        self._tx_events.append("BEGIN")

    async def begin_sessionless_transaction(
        self,
        transaction_id: str | bytes | None = None,
        *,
        timeout: int = 60,
        defer_round_trip: bool = True,
    ) -> bytes:
        """Asynchronously begin an Oracle 26ai sessionless transaction and pin any pooled lease."""
        return await self._start_sessionless_transaction(
            hook_name="begin_sessionless_transaction",
            event_name="BEGIN_SESSIONLESS",
            transaction_id=transaction_id,
            timeout=timeout,
            defer_round_trip=defer_round_trip,
            required=False,
            is_resume=False,
        )

    async def resume_sessionless_transaction(
        self,
        transaction_id: str | bytes,
        *,
        timeout: int = 60,
        defer_round_trip: bool = True,
    ) -> bytes:
        """Asynchronously resume a suspended Oracle 26ai sessionless transaction and pin any pooled lease."""
        return await self._start_sessionless_transaction(
            hook_name="resume_sessionless_transaction",
            event_name="RESUME_SESSIONLESS",
            transaction_id=transaction_id,
            timeout=timeout,
            defer_round_trip=defer_round_trip,
            required=True,
            is_resume=True,
        )

    async def suspend_sessionless_transaction(self) -> None:
        """Asynchronously suspend the active sessionless transaction and release any pooled lease without rollback."""
        await self._finish_transaction(
            "SUSPEND_SESSIONLESS",
            lambda c: _call_client_hook(c, "suspend_sessionless_transaction"),
        )

    async def commit(self) -> None:
        """Commit the active asynchronous Oracle transaction and release any pinned pool lease."""
        await self._finish_transaction("COMMIT", lambda c: c.commit())

    async def rollback(self) -> None:
        """Roll back the active asynchronous Oracle transaction and release any pinned pool lease."""
        await self._finish_transaction("ROLLBACK", lambda c: c.rollback(), always_discard_on_error=True)

    async def savepoint(self, name: str = "sp") -> None:
        """Create a transaction savepoint asynchronously with identifier validation."""
        validate_identifier(name, "savepoint")
        active_client = self._get_pinned_lease() or self._client
        await active_client.savepoint(name)
        self._in_transaction = True
        self._tx_events.append(f"SAVEPOINT {name}")

    async def release_savepoint(self, name: str = "sp") -> None:
        """Validate savepoint identifier asynchronously (`RELEASE SAVEPOINT` is a validated no-op in Oracle SQL)."""
        validate_identifier(name, "savepoint")

    async def rollback_to_savepoint(self, name: str = "sp") -> None:
        """Roll back to a previously established savepoint asynchronously with identifier validation."""
        validate_identifier(name, "savepoint")
        active_client = self._get_pinned_lease() or self._client
        await active_client.rollback_to_savepoint(name)
        self._in_transaction = True
        self._tx_events.append(f"ROLLBACK TO SAVEPOINT {name}")

    async def cancel(self) -> None:
        """Trigger an out-of-band `break_execution()` on any in-flight command."""
        if not self._closed:
            active_client = self._get_pinned_lease() or self._client
            active_client.cancel()

    async def close(self) -> None:
        """Close the underlying native asynchronous Oracle client and release any pinned lease."""
        was_in_tx = self._in_transaction
        self._closed = True
        self._in_transaction = False
        try:
            entry = self._pop_pinned_entry()
            if entry is not None:
                _, _, active_client, from_pool = entry
                if from_pool and self._pool is not None:
                    discard = False
                    if was_in_tx or getattr(active_client, "in_transaction", False):
                        discard = True
                        with suppress(Exception):
                            await active_client.rollback()
                            self._tx_events.append("ROLLBACK")
                            discard = False
                    with suppress(Exception):
                        await self._release_pool_client(active_client, discard=discard)
                elif (was_in_tx or getattr(active_client, "in_transaction", False)) and not getattr(
                    active_client, "closed", False
                ):
                    with suppress(Exception):
                        await active_client.rollback()
            elif (
                self._pool is None
                and (was_in_tx or getattr(self._client, "in_transaction", False))
                and not getattr(self._client, "closed", False)
            ):
                with suppress(Exception):
                    await self._client.rollback()
            if self._pool is None and self._lease_at_checkout:
                with suppress(Exception):
                    self._client.release_lease()
            await self._client.close()
        finally:
            self._set_request_state(None)

    async def enter_tenant_scope(
        self,
        tenant_value: str,
        config: TenantScopeConfig = _DEFAULT_TENANT_SCOPE,
    ) -> str:
        """Enter a session-level VPD tenant scope asynchronously using trusted package or `SET_IDENTIFIER`."""
        namespace = self.config.context_namespace
        sql, params = OracleCore.build_session_context_sql(
            str(tenant_value),
            config,
            namespace=namespace,
            context_package_proc=self.config.context_package_proc,
        )
        await self.execute(sql, params)
        attribute = config.setting_name.rsplit(".", 1)[-1]
        self._set_session_context_entry((namespace, attribute), str(tenant_value))
        return str(tenant_value)

    async def exit_tenant_scope(
        self,
        config: TenantScopeConfig = _DEFAULT_TENANT_SCOPE,
    ) -> None:
        """Reset session-level VPD tenant context asynchronously using trusted clear procedure or `CLEAR_IDENTIFIER`."""
        namespace = self.config.context_namespace
        sql, params = OracleCore.build_clear_context_sql(
            config,
            namespace=namespace,
            context_clear_proc=self.config.context_clear_proc,
        )
        try:
            if params:
                await self.execute(sql, params)
            else:
                await self.execute(sql)
        except BaseException:
            await self.evict_connection()
            raise
        attribute = config.setting_name.rsplit(".", 1)[-1]
        self._pop_session_context_entry((namespace, attribute))

    async def evict_connection(self) -> None:
        """Permanently evict or close the active asynchronous physical session so tainted tenant state is never reused."""
        self._clear_session_context()
        self._in_transaction = False
        entry = self._pop_pinned_entry()
        if entry is not None:
            _, _, active_client, from_pool = entry
            if from_pool and self._pool is not None:
                with suppress(Exception):
                    await self._release_pool_client(active_client, discard=True)
                return
        self._closed = True
        if self._pool is None and self._lease_at_checkout:
            with suppress(Exception):
                self._client.release_lease()
        with suppress(Exception):
            await self._client.close()

    async def execute_dml(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        suspend_on_success: bool = False,
        **kwargs: Any,
    ) -> tuple[int, Any]:
        """Execute a statement and return its row count and last row id."""
        if not suspend_on_success:
            rowcount, lastrowid, out_values, touches = await self._single_call(
                _EXECUTE_DML, sql, parameters, kwargs.get("out_binds")
            )
            self._last_out_binds = out_values
            if touches:
                self._track_session_context(sql, parameters)
            return rowcount, lastrowid

        out_binds = kwargs.get("out_binds")
        entry = self._get_pinned_entry()
        if entry is not None:
            _, _, active_client, from_pool = entry
            self._apply_pending_session_attrs(active_client)
            await self._apply_pending_txn_priority(active_client)
            try:
                result = await self._call_suspended_execute(active_client, sql, parameters, out_binds)
            finally:
                self._capture_piggyback(active_client)
            self._pop_pinned_entry()
            if from_pool and self._pool is not None:
                await self._release_pool_client(active_client, discard=False)
            return self._finalize_suspended_dml(sql, parameters, result)

        if self._pool is None:
            await self._ensure_non_pooled_session_callback()
            self._apply_pending_session_attrs(self._client)
            await self._apply_pending_txn_priority(self._client)
            try:
                result = await self._call_suspended_execute(self._client, sql, parameters, out_binds)
            finally:
                self._capture_piggyback(self._client)
            return self._finalize_suspended_dml(sql, parameters, result)

        lease = await self._acquire_pool_client()
        discard = False
        try:
            self._apply_pending_session_attrs(lease)
            await self._apply_pending_txn_priority(lease)
            result = await self._call_suspended_execute(lease, sql, parameters, out_binds)
        except BaseException as exc:
            discard = bool(lease.closed) or OracleCore.is_fatal_transport_error(exc)
            raise
        finally:
            self._capture_piggyback(lease)
            await self._release_pool_client(lease, discard=discard)
        return self._finalize_suspended_dml(sql, parameters, result)

    async def execute(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        suspend_on_success: bool = False,
        **kwargs: Any,
    ) -> int:
        """Execute a DML, DDL, or PL/SQL statement asynchronously and return affected row count."""
        rowcount, _ = await self.execute_dml(sql, parameters, suspend_on_success=suspend_on_success, **kwargs)
        return rowcount

    async def describe(
        self,
        sql: str,
        *,
        enable_lowercase_column_names: bool | None = None,
    ) -> "tuple[OracleColumn, ...]":
        """Asynchronously parse a read-only `SELECT` or `WITH` query without fetching rows and return column descriptors."""
        lowercase = (
            self.config.driver_features.enable_lowercase_column_names
            if enable_lowercase_column_names is None
            else enable_lowercase_column_names
        )
        async with self._checkout_client() as active_client:
            return tuple(await active_client.describe(sql, enable_lowercase_column_names=lowercase))

    async def execute_many(
        self,
        sql: str,
        parameter_sets: Sequence[Sequence[Any] | Mapping[str, Any]],
        **kwargs: Any,
    ) -> int:
        """Execute a DML statement across a batch of parameter sets asynchronously."""
        if not parameter_sets:
            return 0
        async with self.checkout_cursor() as cur:
            await cur.executemany(sql, parameter_sets)
            return max(cur.rowcount, 0)

    async def execute_tuples(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> list[tuple[Any, ...]]:
        """Execute a query or `DML ... RETURNING ... INTO` statement and return positional tuples."""
        out_binds = kwargs.get("out_binds")
        if out_binds is not None or _has_out_bind_vars(parameters):
            return (await self._execute_query_with_out_binds(sql, parameters, out_binds))[0]
        self._last_out_binds = None
        rows, _ = await self._single_call(_FETCH_ROWS, sql, parameters, None)
        result: list[tuple[Any, ...]] = rows
        return result

    @overload
    async def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        list_names: Literal[False] = False,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]: ...

    @overload
    async def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        list_names: Literal[True],
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], list[str]]: ...

    @overload
    async def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        list_names: bool = False,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...] | list[str]]: ...

    async def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        list_names: bool = False,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...] | list[str]]:
        """Execute SQL asynchronously and return `(rows, column_names)`."""
        out_binds = kwargs.get("out_binds")
        if out_binds is not None or _has_out_bind_vars(parameters):
            rows, names = await self._execute_query_with_out_binds(sql, parameters, out_binds)
            return (rows, list(names)) if list_names else (rows, names)
        self._last_out_binds = None
        result: tuple[list[tuple[Any, ...]], tuple[str, ...] | list[str]] = await self._single_call(
            _FETCH_ROWS, sql, parameters, None, list_names=list_names
        )
        return result

    async def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> list[Any]:
        """Execute a `SELECT` or `DML ... RETURNING` query asynchronously and hydrate rows."""
        out_binds = kwargs.get("out_binds")
        if out_binds is not None or _has_out_bind_vars(parameters):
            rows, names = await self._execute_query_with_out_binds(sql, parameters, out_binds)
            if schema_type is None:
                return [dict(zip(names, row, strict=False)) for row in rows] if rows and names else []
            return hydrate_rows_with_schema(rows, names, schema_type) if rows else []
        self._last_out_binds = None
        if schema_type is None:
            dicts: list[Any] = await self._single_call(_FETCH_DICTS, sql, parameters, None)
            return dicts
        rows, names = await self._single_call(_FETCH_ROWS, sql, parameters, None)
        return hydrate_rows_with_schema(rows, names, schema_type) if rows else []

    async def select_value(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        value_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a query and return the first scalar column, raising `NotFoundError` when 0 rows match."""
        out_binds = kwargs.get("out_binds")
        if out_binds is not None or _has_out_bind_vars(parameters):
            rows, _ = await self._execute_query_with_out_binds(sql, parameters, out_binds)
            if not rows:
                msg = "Query returned no rows"
                raise NotFoundError(msg)
            value = rows[0][0] if rows[0] else None
            if value_type is not None and value is not None:
                return to_value_type(value, value_type)
            return value
        self._last_out_binds = None
        value = await self._single_call(_FETCH_VALUE, sql, parameters, None)
        if value_type is not None and value is not None:
            return to_value_type(value, value_type)
        return value

    async def exec_returning(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> list[Any]:
        """Execute a `DML ... RETURNING ... INTO` statement in one round-trip and return hydrated rows."""
        return await self.select(sql, parameters, schema_type=schema_type, **kwargs)

    async def select_to_arrow(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        batch_size: int | None = None,
        force_shm: bool | None = None,
        threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        **kwargs: Any,
    ) -> ArrowCursor:
        """Execute a query asynchronously and return a zero-copy `ArrowCursor`."""
        if force_shm is not None or threshold_rows in (ARROW_SHM_THRESHOLD_ROWS, 0):
            effective_force_shm = True if force_shm is None and threshold_rows == 0 else force_shm
            coerced = OracleCore.coerce_parameters(parameters, features=self.config.driver_features)
            async with self._checkout_client() as active_client:
                self._track_session_context(sql, parameters)
                effective_batch = int(batch_size) if batch_size is not None and batch_size > 0 else 8192
                raw_cursor: Any = await active_client.query_arrow(
                    sql,
                    coerced,
                    batch_size=effective_batch,
                    force_shm=effective_force_shm,
                    enable_lowercase_column_names=self.config.driver_features.enable_lowercase_column_names,
                )
                if isinstance(raw_cursor, ArrowCursor):
                    return raw_cursor
                return ArrowCursor(raw_cursor, used_shm=True, shm_cursor=raw_cursor)
        rows, raw_cols = await self.execute_with_description(sql, parameters, **kwargs)
        cols = [col.lower() if self.config.driver_features.enable_lowercase_column_names else col for col in raw_cols]
        return ArrowCursor.from_rows(rows, cols, threshold_rows=threshold_rows)

    async def stream_arrow_batches(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        batch_size: int = 8192,
        **kwargs: Any,
    ) -> AsyncIterator[ArrowCursor]:
        """Asynchronously stream query results as a sequence of `ArrowCursor` batches."""
        chunk = max(1, int(batch_size))
        rows, cols = await self.execute_with_description(sql, parameters, **kwargs)
        for idx in range(0, len(rows), chunk):
            yield ArrowCursor.from_rows(rows[idx : idx + chunk], cols)

    async def load_from_arrow(
        self,
        table_name: str,
        data: Any,
        *,
        columns: Sequence[str] | None = None,
        direct_path: bool | None = None,
        batch_size: int = 16_384,
        **kwargs: Any,
    ) -> int:
        """Asynchronously bulk-ingest an Arrow C stream/array, `ArrowCursor`, IPC bytes, or row sequence."""
        col_list, use_direct_path = self._validate_load_from_arrow_args(table_name, columns, direct_path)
        if is_arrow_bulk_input(data):
            is_empty, payload = self._prepare_arrow_bulk_payload(data, col_list)
            if is_empty:
                return 0
            async with self._checkout_client() as active_client:
                return int(
                    await active_client.load_from_arrow(
                        table_name,
                        payload,
                        columns=col_list,
                        direct_path=use_direct_path,
                        batch_size=max(1, int(batch_size)),
                    )
                )
        plan = self._build_arrow_insert_plan(table_name, data, columns, use_direct_path)
        if plan is None:
            return 0
        sql, rows = plan
        return await self.execute_many(sql, rows)

    def notification_source(
        self,
        config: OracleNotifyConfig | None = None,
        *,
        change_feed: "ChangeFeed | None" = None,
    ) -> AsyncOracleNotificationSource:
        """Construct an `AsyncOracleNotificationSource` bound to this asynchronous driver."""
        return AsyncOracleNotificationSource(self, config, change_feed=change_feed)

    def open_change_stream(
        self,
        config: OracleChangeConfig,
        checkpoint_store: OracleCheckpointStore | AsyncOracleCheckpointStore | None = None,
        *,
        feed: "ChangeFeed | None" = None,
        store: "SyncObjectStore | None" = None,
    ) -> AsyncOracleChangeStreamSource:
        """Construct an AsyncOracleChangeStreamSource bound to this asynchronous driver."""
        if self._closed:
            msg = f"{type(self).__name__} is closed"
            raise InterfaceError(msg)
        return AsyncOracleChangeStreamSource(
            self,
            config,
            checkpoint_store,
            feed=feed,
            store=store,
        )

    async def publish_notification(
        self,
        channel: str,
        payload: bytes | str,
        *,
        queue_prefix: str = "VTB_AQ_",
        consumer_name: str | None = None,
        correlation_id: str | None = None,
    ) -> str:
        """Enqueue an AQ / TxEventQ notification asynchronously and return its message ID."""
        queue_name = validate_oracle_channel_name(channel, queue_prefix=queue_prefix)
        raw_bytes = payload.encode("utf-8") if isinstance(payload, str) else bytes(payload)
        async with self._checkout_client() as active_client:
            msg_id_bytes: bytes = await active_client.enqueue_notification(
                queue_name=queue_name,
                payload=raw_bytes,
                consumer_name=consumer_name,
                correlation_id=correlation_id,
            )
            return bytes(msg_id_bytes).decode("ascii", errors="replace")

    async def listen_notifications(
        self,
        channels: Sequence[str],
        *,
        config: OracleNotifyConfig | None = None,
    ) -> AsyncIterator[NotificationEvent]:
        """Subscribe to `channels` and yield `NotificationEvent` frames with automatic cleanup."""
        source = AsyncOracleNotificationSource(self, config)
        await source.subscribe(channels)
        try:
            async for event in source.listen():
                yield event
        finally:
            await source.close()

    async def _start_sessionless_transaction(
        self,
        *,
        hook_name: str,
        event_name: str,
        transaction_id: str | bytes | None,
        timeout: int,
        defer_round_trip: bool,
        required: bool,
        is_resume: bool,
    ) -> bytes:
        resolved_txid = _normalize_sessionless_txid(transaction_id, required=required)
        resolved_timeout = _validate_sessionless_timeout(timeout, is_resume=is_resume)
        pinned = self._get_pinned_lease()
        if pinned is not None:
            await self._apply_pending_txn_priority(pinned)
            txid = bytes(
                await _call_client_hook(
                    pinned, hook_name, resolved_txid, timeout=resolved_timeout, defer_round_trip=defer_round_trip
                )
            )
            self._in_transaction = True
            self._tx_events.append(event_name)
            return txid

        if self._pool is not None:
            lease = await self._acquire_pool_client()
            try:
                self._apply_pending_session_attrs(lease)
                await self._apply_pending_txn_priority(lease)
                txid = bytes(
                    await _call_client_hook(
                        lease, hook_name, resolved_txid, timeout=resolved_timeout, defer_round_trip=defer_round_trip
                    )
                )
            except BaseException as exc:
                await self._release_pool_client(
                    lease, discard=bool(lease.closed) or OracleCore.is_fatal_transport_error(exc)
                )
                raise
            self._set_pinned_lease(lease, from_pool=True)
            self._in_transaction = True
            self._tx_events.append(event_name)
            return txid

        await self._ensure_non_pooled_session_callback()
        self._apply_pending_session_attrs(self._client)
        await self._apply_pending_txn_priority(self._client)
        txid = bytes(
            await _call_client_hook(
                self._client, hook_name, resolved_txid, timeout=resolved_timeout, defer_round_trip=defer_round_trip
            )
        )
        self._set_pinned_lease(self._client, from_pool=False)
        self._in_transaction = True
        self._tx_events.append(event_name)
        return txid

    async def _finish_transaction(
        self,
        event_name: str,
        action: Callable[["NativeAsyncOracleClient"], Any],
        *,
        always_discard_on_error: bool = False,
    ) -> None:
        entry = self._pop_pinned_entry()
        self._tx_events.append(event_name)
        if entry is not None:
            _, _, active_client, from_pool = entry
            release_to_pool = from_pool and self._pool is not None
            discard = False
            try:
                await action(active_client)
            except BaseException as exc:
                closed_or_fatal = bool(active_client.closed) or OracleCore.is_fatal_transport_error(exc)
                discard = always_discard_on_error or closed_or_fatal or bool(active_client.in_transaction)
                if release_to_pool or closed_or_fatal:
                    self._in_transaction = False
                elif not always_discard_on_error:
                    self._set_pinned_lease(active_client, from_pool=False)
                raise
            else:
                self._in_transaction = False
            finally:
                self._capture_piggyback(active_client)
                if release_to_pool:
                    await self._release_pool_client(active_client, discard=discard)
            return
        if self._pool is None:
            try:
                await action(self._client)
            except BaseException as exc:
                if bool(self._client.closed) or OracleCore.is_fatal_transport_error(exc):
                    self._in_transaction = False
                raise
            else:
                self._in_transaction = False
            finally:
                self._capture_piggyback(self._client)
            return
        self._in_transaction = False

    async def _call_suspended_execute(
        self,
        client: "NativeAsyncOracleClient",
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None,
        out_binds: Any,
    ) -> Any:
        return await _call_client_hook(
            client,
            "execute",
            sql,
            parameters,
            out_binds=out_binds,
            fetch_decimals=bool(self._cursor_opts["fetch_decimals"]),
            enable_lowercase_column_names=bool(self._cursor_opts["enable_lowercase_column_names"]),
            suspend_on_success=True,
        )

    async def _ensure_non_pooled_session_callback(self) -> None:
        if self._pool is not None or self.config.session_callback is None or self._session_callback_ran:
            return
        self._stage_config_session_attrs_for_callback()
        await AsyncOraclePool.invoke_session_callback(
            self.config.session_callback,
            self._client,
            self.config.drcp.connection_tag,
        )
        self._finish_non_pooled_session_callback()

    async def _apply_pending_txn_priority(self, client: "NativeAsyncOracleClient") -> None:
        if self._pending_txn_priority is None:
            return
        priority = self._pending_txn_priority
        self._pending_txn_priority = None
        await _call_client_hook(client, "set_transaction_priority", priority)

    async def _execute_query_with_out_binds(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None,
        out_binds: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Execute an async query via cursor so fresh `out_binds` are captured onto `_last_out_binds`."""
        self._last_out_binds = None
        async with self.checkout_cursor() as cur:
            await cur.execute(sql, parameters, out_binds=out_binds)
            self._last_out_binds = cur.out_binds
            if getattr(cur, "touches_session_context", False):
                self._track_session_context(sql, parameters)
            rows = await cur.fetchall()
            names = tuple(str(col[0]) for col in cur.description) if cur.description else ()
            return rows, names

    def _single_call(
        self,
        pick: Callable[[Any], Callable[..., Awaitable[Any]]],
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None,
        out_binds: Any,
        *,
        list_names: bool = False,
    ) -> Awaitable[Any]:
        """Return the awaitable of one native single-call method for one statement."""
        if (
            self._pending_session_attrs is None
            and self._pending_txn_priority is None
            and (self._pool is not None or self.config.session_callback is None or self._session_callback_ran)
        ):
            target: Any = self._get_pinned_lease()
            if target is None:
                target = self._client if self._pool is None else self._pool_target
            if target is not None:
                if list_names:
                    return pick(target)(
                        sql, parameters or (), out_binds=out_binds, list_names=True, **self._cursor_opts
                    )
                return pick(target)(sql, parameters or (), out_binds=out_binds, **self._cursor_opts)
        return self._single_call_checked(pick, sql, parameters, out_binds, list_names=list_names)

    async def _single_call_checked(
        self,
        pick: Callable[[Any], Callable[..., Awaitable[Any]]],
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None,
        out_binds: Any,
        *,
        list_names: bool = False,
    ) -> Any:
        """Run one statement on a client after applying session attributes or checking it out of the pool."""
        active = self._get_pinned_lease()
        if active is None and self._pool is None:
            await self._ensure_non_pooled_session_callback()
            active = self._client
        if active is not None:
            self._apply_pending_session_attrs(active)
            await self._apply_pending_txn_priority(active)
            try:
                if list_names:
                    return await pick(active)(
                        sql, parameters or (), out_binds=out_binds, list_names=True, **self._cursor_opts
                    )
                return await pick(active)(sql, parameters or (), out_binds=out_binds, **self._cursor_opts)
            finally:
                self._capture_piggyback(active)
        lease = await self._acquire_pool_client()
        discard = False
        try:
            await self._apply_pending_txn_priority(lease)
            if list_names:
                return await pick(lease)(
                    sql, parameters or (), out_binds=out_binds, list_names=True, **self._cursor_opts
                )
            return await pick(lease)(sql, parameters or (), out_binds=out_binds, **self._cursor_opts)
        except BaseException as exc:
            discard = bool(lease.closed) or OracleCore.is_fatal_transport_error(exc)
            raise
        finally:
            await self._release_pool_client(lease, discard=discard)

    async def _acquire_pool_client(self) -> "NativeAsyncOracleClient":
        if self._pool is None or self._acquire_attr is None:
            raise InterfaceError("Oracle connection pool is not configured")
        attrs = self._prepare_pool_acquire_attrs()
        acquire_kwargs = OracleCore.build_session_attr_acquire_kwargs(attrs)
        client: NativeAsyncOracleClient = await getattr(self._pool, self._acquire_attr)(**acquire_kwargs)
        if self._lease_at_checkout:
            try:
                await self._attach_checkout_lease_async(client)
            except BaseException:
                await self._release_pool_client(client, discard=False)
                raise
        return client

    async def _release_pool_client(self, lease: "NativeAsyncOracleClient", *, discard: bool = False) -> None:
        if self._pool is None or self._release_attr is None:
            return
        self._capture_piggyback(lease)
        if self._lease_at_checkout:
            with suppress(Exception):
                lease.release_lease()
        effective_tag = lease.connection_tag
        await shield_cleanup(
            getattr(self._pool, self._release_attr)(lease, connection_tag=effective_tag, discard=discard)
        )

    @asynccontextmanager
    async def _checkout_client(self) -> "AsyncGenerator[NativeAsyncOracleClient]":
        pinned = self._get_pinned_lease()
        if pinned is not None:
            self._apply_pending_session_attrs(pinned)
            await self._apply_pending_txn_priority(pinned)
            try:
                yield pinned
            finally:
                self._capture_piggyback(pinned)
            return

        if self._pool is None:
            await self._ensure_non_pooled_session_callback()
            self._apply_pending_session_attrs(self._client)
            await self._apply_pending_txn_priority(self._client)
            try:
                yield self._client
            finally:
                self._capture_piggyback(self._client)
            return

        lease = await self._acquire_pool_client()
        discard = False
        try:
            await self._apply_pending_txn_priority(lease)
            yield lease
        except BaseException as exc:
            discard = bool(lease.closed) or OracleCore.is_fatal_transport_error(exc)
            raise
        finally:
            self._capture_piggyback(lease)
            await self._release_pool_client(lease, discard=discard)


def _normalize_txn_priority(priority: Any) -> str:
    """Validate and normalize an Oracle 26ai transaction priority name."""
    if isinstance(priority, str):
        upper = priority.strip().upper()
    else:
        name = getattr(priority, "name", None)
        if not isinstance(name, str):
            raise InterfaceError("Oracle transaction priority must be DEFAULT, LOW, MEDIUM, or HIGH")
        upper = name.strip().upper()
    if upper not in _VALID_TXN_PRIORITIES:
        raise InterfaceError("Oracle transaction priority must be DEFAULT, LOW, MEDIUM, or HIGH")
    return upper


def _normalize_sessionless_txid(transaction_id: str | bytes | None, *, required: bool) -> bytes | None:
    """Validate and encode a sessionless transaction identifier into 1..64 bytes."""
    if transaction_id is None:
        if required:
            raise InterfaceError("Oracle sessionless transaction_id is required")
        return None
    resolved = transaction_id.encode("utf-8") if isinstance(transaction_id, str) else transaction_id
    if not 1 <= len(resolved) <= _SESSIONLESS_TXID_MAX_BYTES:
        raise InterfaceError("Oracle sessionless transaction_id must contain 1..64 bytes")
    return resolved


def _validate_sessionless_timeout(timeout: int, *, is_resume: bool) -> int:
    """Validate a sessionless transaction timeout value."""
    if isinstance(timeout, bool) or timeout < (0 if is_resume else 1):
        raise InterfaceError("Oracle sessionless timeout must be a positive integer (nonnegative on resume)")
    return timeout


def _call_client_hook(client: Any, method_name: str, *args: Any, **kwargs: Any) -> Any:
    """Invoke a sessionless or priority method on the underlying native or stub Oracle client."""
    method = getattr(client, method_name, None)
    if not callable(method):
        raise InterfaceError(f"Underlying Oracle client does not support {method_name}()")
    return method(*args, **kwargs)


_SCALAR_PARAM_TYPES: Final[frozenset[type[Any]]] = frozenset((int, float, str, bytes, bool, bytearray, type(None)))


def _has_out_bind_vars(parameters: Sequence[Any] | Mapping[str, Any] | None) -> bool:
    """Return True when `parameters` includes at least one `OracleOutBindVar` placeholder."""
    if not parameters or isinstance(parameters, (str, bytes, bytearray)):
        return False
    values = parameters.values() if isinstance(parameters, Mapping) else parameters
    for value in values:
        if type(value) in _SCALAR_PARAM_TYPES:
            continue
        if callable(getattr(value, "setvalue", None)) and hasattr(value, "type_code"):
            return True
    return False


def __getattr__(name: str) -> Any:
    """Resolve optional native extension flags lazily without eager C-extension import."""
    if name == "ORACLESQL_NATIVE_TTC_PIPELINE_SUPPORTED":
        oracle_mod = import_optional("vertebra.db.adapters.oracle._native")
        return bool(getattr(oracle_mod, "ORACLESQL_NATIVE_TTC_PIPELINE_SUPPORTED", False))
    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)
