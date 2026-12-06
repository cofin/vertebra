"""Shared no-I/O base class for synchronous and asynchronous Cloud Spanner v1 drivers."""

from __future__ import annotations

from typing import Any, ClassVar, Literal, Protocol

import msgspec

from vertebra._vertebra import LeaseBroker
from vertebra.db.adapters.spanner.config import (
    SPANNER_GOOGLESQL_DIALECT_TAG,
    SpannerConfig,
)
from vertebra.db.adapters.spanner.core import SpannerCore
from vertebra.db.driver._common import CommonDriverMixin
from vertebra.telemetry.db_propagation import SqlTracePropagator

__all__ = ("_SpannerDriverBase",)


class _SpannerTransactionShape(Protocol):
    """Minimal interactive Spanner transaction attribute inspected by `_SpannerDriverBase`."""

    @property
    def transaction_id(self) -> bytes:
        """Return the active transaction identifier bytes."""
        ...


class _SpannerActiveTxOwner[TxT: _SpannerTransactionShape](Protocol):
    """Structural view exposing `_active_transaction` for typed `active_transaction` access."""

    @property
    def _active_transaction(self) -> TxT | None:
        """Return the stored active transaction slot."""
        ...


class _SpannerDriverBase[ClientT](CommonDriverMixin[SpannerConfig]):
    """Shared configuration, state accessors, and parameter encoding for Spanner drivers."""

    dialect_tag: ClassVar[int] = SPANNER_GOOGLESQL_DIALECT_TAG

    __slots__ = ()

    _active_transaction: Any
    _client: ClientT | None
    _last_commit_stats: dict[str, Any]
    _propagator: SqlTracePropagator
    dialect: Literal["googlesql", "spangres"]

    def __init__(
        self,
        config: SpannerConfig | str | None = None,
        *,
        broker: LeaseBroker | None = None,
        statement_cache: Any | None = None,
        propagator: SqlTracePropagator | None = None,
        client: ClientT | None = None,
        **overrides: Any,
    ) -> None:
        """Initialize a Cloud Spanner driver without performing network I/O."""
        if isinstance(config, str):
            resolved = SpannerConfig.from_dsn(config, **overrides)
        elif isinstance(config, SpannerConfig):
            resolved = msgspec.structs.replace(config, **overrides) if overrides else config
        else:
            dsn = overrides.pop("dsn", None)
            if isinstance(dsn, str) and dsn.startswith(("spanner", "spangres")):
                resolved = SpannerConfig.from_dsn(dsn, **overrides)
            else:
                resolved = SpannerConfig(**overrides)

        resolved_broker = broker or resolved.broker or LeaseBroker(max(1, resolved.pool_size * 4))
        super().__init__(resolved, broker=resolved_broker)
        object.__setattr__(self, "dialect", resolved.dialect)
        object.__setattr__(self, "_propagator", propagator or SqlTracePropagator())
        object.__setattr__(self, "_client", client)
        object.__setattr__(self, "_last_commit_stats", {})
        object.__setattr__(self, "_active_transaction", None)

    @property
    def active_transaction[TxT: _SpannerTransactionShape](
        self: _SpannerActiveTxOwner[TxT],
    ) -> TxT | None:
        """Return the currently active interactive `ReadWrite` transaction, if any."""
        return self._active_transaction

    @property
    def transaction_id(self) -> bytes | None:
        """Return the active interactive transaction identifier bytes, if inside a transaction."""
        tx: _SpannerTransactionShape | None = self._active_transaction
        return tx.transaction_id if tx is not None else None

    @property
    def project_id(self) -> str:
        """Return the effective Google Cloud project ID."""
        return self.config.effective_project_id()

    @property
    def instance_id(self) -> str:
        """Return the effective Cloud Spanner instance ID."""
        return self.config.effective_instance_id()

    @property
    def database_id(self) -> str:
        """Return the effective Cloud Spanner database ID."""
        return self.config.effective_database_id()

    @property
    def database_uri(self) -> str:
        """Return the canonical `projects/{p}/instances/{i}/databases/{d}` resource URI."""
        return self.config.database_uri

    @property
    def last_commit_stats(self) -> dict[str, Any]:
        """Return commit timestamp and mutation count from the last write operation."""
        return dict(self._last_commit_stats)

    def _encode_parameters(self, parameters: Any) -> str | None:
        """Encode SQL parameters to JSON for the configured Spanner dialect."""
        return SpannerCore.encode_parameters_json(parameters, dialect=self.dialect)
