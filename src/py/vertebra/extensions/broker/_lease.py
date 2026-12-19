"""Lease protocols and sync/async connection lease wrappers for the SHM broker."""

from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

from vertebra.extensions.broker.errors import LeaseQuarantinedError

if TYPE_CHECKING:
    from types import TracebackType

    from vertebra.extensions.broker.transport import AsyncBrokerTransport, _BaseBrokerTransport

__all__ = (
    "AsyncBrokerLeaseSource",
    "AsyncConnectionLease",
    "SyncBrokerLeaseSource",
    "SyncConnectionLease",
)


@runtime_checkable
class SyncBrokerLeaseSource(Protocol):
    """Protocol for synchronous shared-memory broker lease acquisition and quarantine."""

    def acquire(
        self,
        *,
        bind_key: str | None = "default",
        worker_id: int | None = None,
    ) -> Any:
        """Acquire a leased connection slot for ``bind_key`` and ``worker_id``."""

    def quarantine(self, lease: Any, /) -> None:
        """Quarantine ``lease`` so its slot stays reserved until explicit disposal."""


@runtime_checkable
class AsyncBrokerLeaseSource(Protocol):
    """Protocol for asynchronous shared-memory broker lease acquisition and quarantine."""

    async def acquire(
        self,
        *,
        bind_key: str | None = "default",
        worker_id: int | None = None,
    ) -> Any:
        """Acquire a leased connection slot asynchronously for ``bind_key`` and ``worker_id``."""

    async def quarantine(self, lease: Any, /) -> Any:
        """Quarantine ``lease`` so its slot stays reserved until explicit disposal."""


class _BaseConnectionLease:
    """Shared base representation for connection leases."""

    __slots__ = (
        "_in_transaction",
        "_pinned_session_id",
        "_quarantined",
        "_released",
        "_transport",
        "acquired_at_ns",
        "bind_key",
        "generation",
        "is_overflow",
        "lease_id",
        "pool_id",
        "pool_name",
        "slot_index",
        "ttl_ns",
        "worker_id",
    )

    def __init__(
        self,
        lease_id: str,
        worker_id: int,
        acquired_at_ns: int,
        ttl_ns: int,
        bind_key: str,
        is_overflow: bool,
        slot_index: int,
        generation: int,
        transport: Any = None,
        pool_id: int = 0,
        pool_name: str = "",
    ) -> None:
        self.lease_id = lease_id
        self.worker_id = worker_id
        self.acquired_at_ns = acquired_at_ns
        self.ttl_ns = ttl_ns
        self.bind_key = bind_key
        self.is_overflow = is_overflow
        self.slot_index = slot_index
        self.generation = generation
        self.pool_id = pool_id
        self.pool_name = pool_name
        self._transport = transport
        self._released: bool = False
        self._quarantined: bool = False
        self._pinned_session_id: str | None = None
        self._in_transaction: bool = False

    @property
    def is_released(self) -> bool:
        """Whether the lease has been released."""
        return self._released

    @property
    def quarantined(self) -> bool:
        """Whether the lease slot has been moved to quarantine."""
        return self._quarantined

    @property
    def pinned_session_id(self) -> str | None:
        """Logical session identifier pinned to this lease, if any."""
        return self._pinned_session_id

    @property
    def in_transaction(self) -> bool:
        """Whether an explicit transaction is currently bound to this lease."""
        return self._in_transaction


class SyncConnectionLease(_BaseConnectionLease):
    """Synchronous connection lease context manager."""

    _transport: "_BaseBrokerTransport | None"

    def renew(self) -> None:
        """Renew the active lease TTL heartbeat for this lease generation."""
        if self._quarantined:
            raise LeaseQuarantinedError(
                self.slot_index,
                self.generation,
                "quarantined lease cannot be renewed",
            )
        if self._released or self._transport is None:
            raise RuntimeError("cannot renew a released or detached lease")
        self._transport._renew_impl(self)

    def release(self) -> None:
        """Release the connection lease."""
        if self._quarantined:
            raise LeaseQuarantinedError(
                self.slot_index,
                self.generation,
                "quarantined lease cannot be released without disposal",
            )
        if not self._released:
            if self._transport is not None:
                self._transport._release_impl(self.lease_id)
            self._released = True

    def __enter__(self) -> "SyncConnectionLease":
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: "TracebackType | None",
    ) -> None:
        if not self._quarantined:
            self.release()


class AsyncConnectionLease(_BaseConnectionLease):
    """Asynchronous connection lease context manager."""

    _transport: "AsyncBrokerTransport | None"

    async def renew(self) -> None:
        """Renew the active lease TTL heartbeat asynchronously for this lease generation."""
        if self._quarantined:
            raise LeaseQuarantinedError(
                self.slot_index,
                self.generation,
                "quarantined lease cannot be renewed",
            )
        if self._released or self._transport is None:
            raise RuntimeError("cannot renew a released or detached lease")
        self._transport._renew_impl(self)

    async def release(self) -> None:
        """Release the connection lease asynchronously."""
        if self._quarantined:
            raise LeaseQuarantinedError(
                self.slot_index,
                self.generation,
                "quarantined lease cannot be released without disposal",
            )
        if not self._released:
            if self._transport is not None:
                await self._transport.release(self.lease_id)
            self._released = True

    def release_sync(self) -> None:
        """Release the connection lease synchronously from non-greenlet teardown paths."""
        if self._quarantined:
            raise LeaseQuarantinedError(
                self.slot_index,
                self.generation,
                "quarantined lease cannot be released without disposal",
            )
        if not self._released:
            if self._transport is not None:
                self._transport._release_impl(self.lease_id)
            self._released = True

    async def __aenter__(self) -> "AsyncConnectionLease":
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: "TracebackType | None",
    ) -> None:
        if not self._quarantined:
            await self.release()
