"""Human-in-the-loop confirmation gates and authorization tickets."""

import dataclasses
import secrets
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from copy import deepcopy
from datetime import UTC, datetime
from functools import partial
from typing import Any, Literal, Protocol, cast

import msgspec
from msgspec.inspect import is_struct

from vertebra.agent.core.validation import require_positive_finite, require_positive_int
from vertebra.cache import SyncCacheStore
from vertebra.typing import VertebraError
from vertebra.utils.concurrency import run_sync
from vertebra.utils.serializers import decode_json, encode_json_bytes, to_json_builtins

__all__ = (
    "AsyncConfirmationGate",
    "CacheConfirmationStore",
    "ConfirmationCapacityError",
    "ConfirmationTicket",
    "ConfirmationTicketStore",
    "SyncConfirmationGate",
)


class ConfirmationCapacityError(VertebraError, RuntimeError):
    """Raised when a confirmation gate reaches max_tickets without prunable entries."""


class ConfirmationTicket(msgspec.Struct, frozen=True, kw_only=True):
    """Pending authorization ticket issued for a mutating tool call."""

    token: str
    """URL-safe cryptographic token identifying the confirmation request."""
    tool_name: str
    """Name of the mutating tool awaiting human approval."""
    call_id: str
    """Tool call correlation identifier within the paused turn."""
    arguments: dict[str, Any]
    """Validated arguments bound to the pending tool invocation."""
    owner_id: str | None = None
    """Caller ownership key restricting who may approve or reject the ticket."""
    reason: str = ""
    """Human-readable explanation for the confirmation prompt or decision."""
    status: Literal["pending", "approved", "rejected", "consumed", "expired"] = "pending"
    """Current authorization state of the ticket."""
    created_at_iso: str = ""
    """ISO-8601 UTC timestamp when the ticket was issued."""
    expires_at_unix_ms: int = 0
    """UTC epoch timestamp in milliseconds after which the ticket expires."""
    agent_name: str | None = None
    """Owning runtime agent when the ticket is scoped to a conversation."""
    session_id: str | None = None
    """Owning conversation when the ticket is issued by an agent runtime."""

    def to_dict(self) -> dict[str, Any]:
        """Convert ticket to standard dictionary."""
        return cast("dict[str, Any]", to_json_builtins(self))


class ConfirmationTicketStore(Protocol):
    """Shared or durable persistence contract for confirmation tickets and single-use consumption."""

    def put(self, token: str, record: bytes, ttl_seconds: float) -> None:
        """Persist a serialized confirmation ticket record for ``ttl_seconds``."""
        ...

    def get(self, token: str) -> bytes | None:
        """Return the serialized confirmation ticket record for ``token``, or None when absent."""
        ...

    def claim_consumed(self, token: str, ttl_seconds: float) -> bool:
        """Atomically claim single-use consumption for ``token``, returning True on the first claim."""
        ...

    def release_consumed(self, token: str) -> bool:
        """Release a previously claimed single-use consumption marker for ``token``."""
        ...

    def delete(self, token: str) -> bool:
        """Delete the stored ticket record for ``token``."""
        ...


class CacheConfirmationStore:
    """ConfirmationTicketStore backed by ``SyncCacheStore`` with atomic ``add`` consumption claims."""

    def __init__(
        self,
        store: SyncCacheStore | None = None,
        *,
        cache_url: str = "memory://",
        key_prefix: str = "vtb:confirm:",
        default_ttl: float | None = None,
    ) -> None:
        self.key_prefix = key_prefix
        self._owns_store = store is None
        self._store: SyncCacheStore = (
            store if store is not None else SyncCacheStore(cache_url, key_prefix=key_prefix, default_ttl=default_ttl)
        )
        store_prefix = self._store.key_prefix
        if self._owns_store or store_prefix == key_prefix:
            self._relative_prefix = ""
        elif store_prefix and key_prefix.startswith(store_prefix):
            self._relative_prefix = key_prefix.removeprefix(store_prefix)
        else:
            self._relative_prefix = key_prefix

    def put(self, token: str, record: bytes, ttl_seconds: float) -> None:
        """Store a serialized confirmation ticket record for ``ttl_seconds``."""
        self._store.set(self._ticket_key(token), record, ttl=ttl_seconds)

    def get(self, token: str) -> bytes | None:
        """Retrieve the serialized confirmation ticket record for ``token``."""
        return self._store.get(self._ticket_key(token))

    def claim_consumed(self, token: str, ttl_seconds: float) -> bool:
        """Atomically claim single-use consumption using ``SyncCacheStore.add``."""
        return self._store.add(self._consumed_key(token), b"1", ttl=ttl_seconds)

    def release_consumed(self, token: str) -> bool:
        """Release a claimed single-use consumption marker for ``token``."""
        return self._store.delete(self._consumed_key(token))

    def delete(self, token: str) -> bool:
        """Delete the stored ticket record for ``token``."""
        return self._store.delete(self._ticket_key(token))

    def close(self) -> None:
        """Release the backing ``SyncCacheStore`` when owned by this store."""
        if self._owns_store:
            self._store.close()

    async def aclose(self) -> None:
        """Close the backing ``SyncCacheStore`` asynchronously when owned by this store."""
        self.close()

    def _ticket_key(self, token: str) -> str:
        return f"{self._relative_prefix}{token}"

    def _consumed_key(self, token: str) -> str:
        return f"{self._relative_prefix}{token}:consumed"


class SyncConfirmationGate:
    """Synchronous human-in-the-loop gate controlling execution of sensitive mutating operations."""

    def __init__(
        self,
        ttl_seconds: float = 600.0,
        max_tickets: int = 10_000,
        clock: Callable[[], float] = time.time,
        store: ConfirmationTicketStore | None = None,
    ) -> None:
        self.ttl_seconds = require_positive_finite(ttl_seconds, "ttl_seconds")
        self.max_tickets = require_positive_int(max_tickets, "max_tickets")
        self._clock = clock
        self._store = store
        self._lock = threading.Lock()
        self._tickets: dict[str, ConfirmationTicket] = {}
        self._wildcard_payload_tokens: set[str] = set()

    @property
    def store(self) -> ConfirmationTicketStore | None:
        """Return the configured backing ``ConfirmationTicketStore``, if any."""
        return self._store

    def request_confirmation(
        self,
        tool_name: str,
        call_id: str,
        arguments: dict[str, Any],
        *,
        owner_id: str | None = None,
        reason: str = "",
        agent_name: str | None = None,
        session_id: str | None = None,
    ) -> ConfirmationTicket:
        """Issue a new confirmation ticket for a pending mutating tool invocation."""
        bound_arguments = deepcopy(dict(arguments))
        token = secrets.token_urlsafe(16)
        with self._lock:
            now_s = float(self._clock())
            now_ms = int(now_s * 1000)
            if self._store is None:
                self._reserve_slot_locked(now_ms)
            ticket = ConfirmationTicket(
                token=token,
                tool_name=tool_name,
                call_id=call_id,
                arguments=bound_arguments,
                owner_id=owner_id,
                agent_name=agent_name,
                session_id=session_id,
                reason=reason,
                status="pending",
                created_at_iso=datetime.fromtimestamp(now_s, tz=UTC).isoformat(),
                expires_at_unix_ms=int((now_s + self.ttl_seconds) * 1000),
            )
            self._save_record_locked(
                token,
                _StoredConfirmationRecord(ticket=ticket, wildcard_payload=False),
                now_ms=now_ms,
            )
            return ticket

    def approve(
        self,
        token: str,
        *,
        owner_id: str | None = None,
        target: str | None = None,
        payload: Mapping[str, Any] | None = None,
    ) -> bool:
        """Approve a pending ticket or register a single-use target/payload approval ticket.

        Returns:
            True when approval succeeds; False on unknown, expired, non-pending, or wrong-owner tokens.
        """
        if target is not None:
            bound_payload = deepcopy(dict(payload)) if payload is not None else {}
            normalized_target = "*" if target == "*" else target.upper()
            wildcard_payload = target == "*" and payload is None
            with self._lock:
                now_s = float(self._clock())
                now_ms = int(now_s * 1000)
                if self._store is None and token not in self._tickets:
                    self._reserve_slot_locked(now_ms)
                ticket = ConfirmationTicket(
                    token=token,
                    tool_name=normalized_target,
                    call_id="direct",
                    arguments=bound_payload,
                    owner_id=owner_id,
                    status="approved",
                    created_at_iso=datetime.fromtimestamp(now_s, tz=UTC).isoformat(),
                    expires_at_unix_ms=int((now_s + self.ttl_seconds) * 1000),
                )
                self._save_record_locked(
                    token,
                    _StoredConfirmationRecord(ticket=ticket, wildcard_payload=wildcard_payload),
                    now_ms=now_ms,
                )
                return True

        with self._lock:
            now_ms = int(self._clock() * 1000)
            record = self._load_record_locked(token, now_ms=now_ms)
            if record is None or record.ticket.status != "pending":
                return False
            if not self._owner_matches(record.ticket, owner_id):
                return False
            approved_ticket = msgspec.structs.replace(record.ticket, status="approved")
            self._save_record_locked(
                token,
                _StoredConfirmationRecord(ticket=approved_ticket, wildcard_payload=record.wildcard_payload),
                now_ms=now_ms,
            )
            return True

    def reject(self, token: str, *, owner_id: str | None = None, reason: str = "") -> bool:
        """Reject a pending, unexpired confirmation ticket.

        Returns:
            True when the ticket is pending, unexpired, and ``owner_id`` matches; False otherwise.
        """
        with self._lock:
            now_ms = int(self._clock() * 1000)
            record = self._load_record_locked(token, now_ms=now_ms)
            if record is None or record.ticket.status != "pending":
                return False
            if not self._owner_matches(record.ticket, owner_id):
                return False
            rejected_ticket = msgspec.structs.replace(
                record.ticket,
                status="rejected",
                reason=reason or record.ticket.reason,
            )
            self._save_record_locked(
                token,
                _StoredConfirmationRecord(ticket=rejected_ticket, wildcard_payload=False),
                now_ms=now_ms,
            )
            return True

    def is_approved(
        self,
        token: str | None,
        *,
        owner_id: str | None = None,
        target: str | None = None,
        payload: Mapping[str, Any] | None = None,
    ) -> bool:
        """Check whether a token is currently approved and unexpired under the specified owner, target, and payload."""
        with self._lock:
            return self._approved_locked(token, owner_id=owner_id, target=target, payload=payload)

    def consume(
        self,
        token: str | None,
        *,
        target: str = "*",
        payload: Mapping[str, Any] | None = None,
        owner_id: str | None = None,
    ) -> bool:
        """Atomically verify and consume a single-use approved confirmation ticket."""
        with self._lock:
            now_ms = int(self._clock() * 1000)
            record = self._approved_record_locked(
                token,
                owner_id=owner_id,
                target=target,
                payload=payload,
                now_ms=now_ms,
            )
            if record is None:
                return False
            assert token is not None
            if self._store is not None and not self._store.claim_consumed(
                token,
                self._remaining_ttl_locked(record.ticket, now_ms),
            ):
                return False
            consumed_ticket = msgspec.structs.replace(record.ticket, status="consumed")
            self._save_record_locked(
                token,
                _StoredConfirmationRecord(ticket=consumed_ticket, wildcard_payload=False),
                now_ms=now_ms,
            )
            return True

    def can_consume_call_approval(
        self,
        token: str | None,
        *,
        tool_name: str,
        arguments: Mapping[str, Any],
        owner_id: str | None = None,
        scope: tuple[str, str, str] | None = None,
    ) -> bool:
        """Check whether ``token`` is an unconsumed approved ticket matching ``tool_name``, ``arguments``, and ``owner_id``."""
        with self._lock:
            return self._call_approval_locked(token, tool_name, arguments, owner_id, scope)

    def consume_call_approval(
        self,
        token: str | None,
        *,
        tool_name: str,
        arguments: Mapping[str, Any],
        owner_id: str | None = None,
        scope: tuple[str, str, str] | None = None,
    ) -> bool:
        """Atomically verify and consume a single-use approved ticket for a specific tool call."""
        with self._lock:
            now_ms = int(self._clock() * 1000)
            record = self._call_approval_record_locked(
                token,
                tool_name,
                arguments,
                owner_id,
                scope,
                now_ms=now_ms,
            )
            if record is None:
                return False
            assert token is not None
            if self._store is not None and not self._store.claim_consumed(
                token,
                self._remaining_ttl_locked(record.ticket, now_ms),
            ):
                return False
            consumed_ticket = msgspec.structs.replace(record.ticket, status="consumed")
            self._save_record_locked(
                token,
                _StoredConfirmationRecord(ticket=consumed_ticket, wildcard_payload=False),
                now_ms=now_ms,
            )
            return True

    def consume_call_approvals(
        self,
        approvals: Sequence[tuple[str, str, Mapping[str, Any], tuple[str, str, str] | None]],
        *,
        owner_id: str | None = None,
    ) -> bool:
        """Atomically verify and consume a batch of single-use approved tickets, all or nothing.

        Args:
            approvals: One ``(token, tool_name, arguments, scope)`` tuple per tool call.
            owner_id: Caller ownership key every ticket must match.

        Returns:
            True when every tuple passes the ``can_consume_call_approval`` rules and all tokens are
            distinct, in which case every ticket is marked consumed. False otherwise, with no ticket
            consumed. An empty batch returns True.
        """
        with self._lock:
            if len({approval[0] for approval in approvals}) != len(approvals):
                return False
            now_ms = int(self._clock() * 1000)
            validated: list[tuple[str, _StoredConfirmationRecord]] = []
            for token, tool_name, arguments, scope in approvals:
                record = self._call_approval_record_locked(
                    token,
                    tool_name,
                    arguments,
                    owner_id,
                    scope,
                    now_ms=now_ms,
                )
                if record is None:
                    return False
                validated.append((token, record))
            if self._store is not None:
                claimed: list[tuple[str, _StoredConfirmationRecord]] = []
                try:
                    for token, record in validated:
                        if not self._store.claim_consumed(token, self._remaining_ttl_locked(record.ticket, now_ms)):
                            for claimed_token, _ in reversed(claimed):
                                self._store.release_consumed(claimed_token)
                            return False
                        claimed.append((token, record))
                except Exception:
                    for claimed_token, _ in reversed(claimed):
                        self._store.release_consumed(claimed_token)
                    raise
                validated = claimed
            for token, record in validated:
                consumed_ticket = msgspec.structs.replace(record.ticket, status="consumed")
                self._save_record_locked(
                    token,
                    _StoredConfirmationRecord(ticket=consumed_ticket, wildcard_payload=False),
                    now_ms=now_ms,
                )
            return True

    def get_ticket(self, token: str) -> ConfirmationTicket | None:
        """Retrieve ticket details by token, transitioning expired tickets."""
        with self._lock:
            record = self._load_record_locked(token)
            return record.ticket if record is not None else None

    @staticmethod
    def arguments_equal(left: Any, right: Any) -> bool:
        """Compare approved values recursively without Python cross-type scalar coercion.

        The gate calls this while holding its ticket lock, so a user-defined ``__eq__`` reached
        through the compared values must not call back into the gate.
        """
        if type(left) is not type(right):
            return False
        if isinstance(left, Mapping):
            if len(left) != len(right):
                return False
            right_keys = {key: key for key in right}
            return all(
                key in right_keys
                and SyncConfirmationGate.arguments_equal(key, right_keys[key])
                and SyncConfirmationGate.arguments_equal(value, right[right_keys[key]])
                for key, value in left.items()
            )
        if isinstance(left, (list, tuple)):
            return len(left) == len(right) and all(
                SyncConfirmationGate.arguments_equal(a, b) for a, b in zip(left, right, strict=True)
            )
        if isinstance(left, (set, frozenset)):
            right_items = {item: item for item in right}
            return len(left) == len(right) and all(
                item in right_items and SyncConfirmationGate.arguments_equal(item, right_items[item]) for item in left
            )
        if is_struct(left):
            return all(
                SyncConfirmationGate.arguments_equal(getattr(left, field.name), getattr(right, field.name))
                for field in msgspec.structs.fields(left)
            )
        if dataclasses.is_dataclass(left) and not isinstance(left, type):
            return all(
                SyncConfirmationGate.arguments_equal(getattr(left, field.name), getattr(right, field.name))
                for field in dataclasses.fields(left)
            )
        return bool(left == right)

    @staticmethod
    def _owner_matches(ticket: ConfirmationTicket, owner_id: str | None) -> bool:
        if ticket.owner_id is not None:
            return ticket.owner_id == owner_id
        return True

    def _approved_locked(
        self,
        token: str | None,
        *,
        owner_id: str | None,
        target: str | None,
        payload: Mapping[str, Any] | None,
    ) -> bool:
        return (
            self._approved_record_locked(
                token,
                owner_id=owner_id,
                target=target,
                payload=payload,
            )
            is not None
        )

    def _approved_record_locked(
        self,
        token: str | None,
        *,
        owner_id: str | None,
        target: str | None,
        payload: Mapping[str, Any] | None,
        now_ms: int | None = None,
    ) -> "_StoredConfirmationRecord | None":
        if not token:
            return None
        record = self._load_record_locked(token, now_ms=now_ms)
        if record is None:
            return None
        ticket = record.ticket
        if ticket.status != "approved":
            return None
        if not self._owner_matches(ticket, owner_id):
            return None
        if ticket.agent_name is not None and (target is not None or payload is not None):
            return None
        if record.wildcard_payload:
            return record
        if target is not None:
            if ticket.tool_name != "*" and ticket.tool_name.upper() != target.upper():
                return None
            expected_payload = dict(payload) if payload is not None else {}
            return record if self.arguments_equal(ticket.arguments, expected_payload) else None
        if payload is not None:
            return record if self.arguments_equal(ticket.arguments, dict(payload)) else None
        return record

    def _call_approval_locked(
        self,
        token: str | None,
        tool_name: str,
        arguments: Mapping[str, Any],
        owner_id: str | None,
        scope: tuple[str, str, str] | None,
    ) -> bool:
        return (
            self._call_approval_record_locked(
                token,
                tool_name,
                arguments,
                owner_id,
                scope,
            )
            is not None
        )

    def _call_approval_record_locked(
        self,
        token: str | None,
        tool_name: str,
        arguments: Mapping[str, Any],
        owner_id: str | None,
        scope: tuple[str, str, str] | None,
        *,
        now_ms: int | None = None,
    ) -> "_StoredConfirmationRecord | None":
        if not token:
            return None
        record = self._load_record_locked(token, now_ms=now_ms)
        if record is None:
            return None
        ticket = record.ticket
        if ticket.status != "approved":
            return None
        if not self._owner_matches(ticket, owner_id):
            return None
        if ticket.agent_name is not None and scope != (ticket.agent_name, ticket.session_id, ticket.call_id):
            return None
        if ticket.tool_name == tool_name and self.arguments_equal(ticket.arguments, dict(arguments)):
            return record
        return None

    def _remaining_ttl_locked(self, ticket: ConfirmationTicket, now_ms: int) -> float:
        if ticket.expires_at_unix_ms > 0:
            return max((ticket.expires_at_unix_ms - now_ms) / 1000.0, 0.001)
        return self.ttl_seconds

    def _load_record_locked(self, token: str, *, now_ms: int | None = None) -> "_StoredConfirmationRecord | None":
        if self._store is None:
            ticket = self._refresh_ticket(token, now_ms=now_ms)
            if ticket is None:
                return None
            return _StoredConfirmationRecord(
                ticket=ticket,
                wildcard_payload=token in self._wildcard_payload_tokens,
            )
        raw = self._store.get(token)
        if raw is None:
            return None
        record = decode_json(raw, type=_StoredConfirmationRecord)
        current_ms = int(self._clock() * 1000) if now_ms is None else now_ms
        ticket = record.ticket
        if (
            ticket.status in ("pending", "approved")
            and ticket.expires_at_unix_ms > 0
            and current_ms >= ticket.expires_at_unix_ms
        ):
            expired_ticket = msgspec.structs.replace(ticket, status="expired")
            expired_record = _StoredConfirmationRecord(ticket=expired_ticket, wildcard_payload=False)
            self._store.put(token, encode_json_bytes(expired_record), self.ttl_seconds)
            return expired_record
        return record

    def _save_record_locked(self, token: str, record: "_StoredConfirmationRecord", *, now_ms: int) -> None:
        if self._store is not None:
            self._store.put(
                token,
                encode_json_bytes(record),
                self._remaining_ttl_locked(record.ticket, now_ms),
            )
            return
        self._tickets[token] = record.ticket
        if record.wildcard_payload:
            self._wildcard_payload_tokens.add(token)
        else:
            self._wildcard_payload_tokens.discard(token)

    def _reserve_slot_locked(self, now_ms: int) -> None:
        if len(self._tickets) < self.max_tickets:
            return
        self._prune_inactive(now_ms)
        if len(self._tickets) >= self.max_tickets:
            msg = f"SyncConfirmationGate capacity of {self.max_tickets} active tickets exceeded"
            raise ConfirmationCapacityError(msg)

    def _refresh_ticket(self, token: str, *, now_ms: int | None = None) -> ConfirmationTicket | None:
        ticket = self._tickets.get(token)
        if ticket is None:
            return None
        current_ms = int(self._clock() * 1000) if now_ms is None else now_ms
        if (
            ticket.status in ("pending", "approved")
            and ticket.expires_at_unix_ms > 0
            and current_ms >= ticket.expires_at_unix_ms
        ):
            ticket = msgspec.structs.replace(ticket, status="expired")
            self._tickets[token] = ticket
            self._wildcard_payload_tokens.discard(token)
        return ticket

    def _prune_inactive(self, now_ms: int) -> None:
        for tok in list(self._tickets.keys()):
            refreshed = self._refresh_ticket(tok, now_ms=now_ms)
            if refreshed is not None and refreshed.status in ("rejected", "consumed", "expired"):
                del self._tickets[tok]
                self._wildcard_payload_tokens.discard(tok)


class AsyncConfirmationGate:
    """Asynchronous human-in-the-loop gate wrapping ``SyncConfirmationGate`` with thread offload."""

    def __init__(
        self,
        ttl_seconds: float = 600.0,
        max_tickets: int = 10_000,
        clock: Callable[[], float] = time.time,
        store: ConfirmationTicketStore | None = None,
    ) -> None:
        self._has_store = store is not None
        self._sync = SyncConfirmationGate(
            ttl_seconds=ttl_seconds,
            max_tickets=max_tickets,
            clock=clock,
            store=store,
        )

    @property
    def ttl_seconds(self) -> float:
        """Configured ticket lifetime in seconds."""
        return self._sync.ttl_seconds

    @property
    def max_tickets(self) -> int:
        """Configured maximum active ticket capacity for in-memory storage."""
        return self._sync.max_tickets

    @property
    def store(self) -> ConfirmationTicketStore | None:
        """Return the configured backing ``ConfirmationTicketStore``, if any."""
        return self._sync.store

    async def request_confirmation(
        self,
        tool_name: str,
        call_id: str,
        arguments: dict[str, Any],
        *,
        owner_id: str | None = None,
        reason: str = "",
        agent_name: str | None = None,
        session_id: str | None = None,
    ) -> ConfirmationTicket:
        """Issue a new confirmation ticket asynchronously for a pending mutating tool invocation."""
        return await self._run_gate_op(
            partial(
                self._sync.request_confirmation,
                tool_name,
                call_id,
                arguments,
                owner_id=owner_id,
                reason=reason,
                agent_name=agent_name,
                session_id=session_id,
            )
        )

    async def approve(
        self,
        token: str,
        *,
        owner_id: str | None = None,
        target: str | None = None,
        payload: Mapping[str, Any] | None = None,
    ) -> bool:
        """Asynchronously approve a pending ticket or register a target/payload approval ticket."""
        return await self._run_gate_op(
            partial(
                self._sync.approve,
                token,
                owner_id=owner_id,
                target=target,
                payload=payload,
            )
        )

    async def reject(self, token: str, *, owner_id: str | None = None, reason: str = "") -> bool:
        """Asynchronously reject a pending, unexpired confirmation ticket."""
        return await self._run_gate_op(
            partial(
                self._sync.reject,
                token,
                owner_id=owner_id,
                reason=reason,
            )
        )

    async def is_approved(
        self,
        token: str | None,
        *,
        owner_id: str | None = None,
        target: str | None = None,
        payload: Mapping[str, Any] | None = None,
    ) -> bool:
        """Asynchronously check whether a token is currently approved and unexpired."""
        return await self._run_gate_op(
            partial(
                self._sync.is_approved,
                token,
                owner_id=owner_id,
                target=target,
                payload=payload,
            )
        )

    async def consume(
        self,
        token: str | None,
        *,
        target: str = "*",
        payload: Mapping[str, Any] | None = None,
        owner_id: str | None = None,
    ) -> bool:
        """Asynchronously verify and consume a single-use approved confirmation ticket."""
        return await self._run_gate_op(
            partial(
                self._sync.consume,
                token,
                target=target,
                payload=payload,
                owner_id=owner_id,
            )
        )

    async def can_consume_call_approval(
        self,
        token: str | None,
        *,
        tool_name: str,
        arguments: Mapping[str, Any],
        owner_id: str | None = None,
        scope: tuple[str, str, str] | None = None,
    ) -> bool:
        """Asynchronously check whether ``token`` is an unconsumed approved ticket for a tool call."""
        return await self._run_gate_op(
            partial(
                self._sync.can_consume_call_approval,
                token,
                tool_name=tool_name,
                arguments=arguments,
                owner_id=owner_id,
                scope=scope,
            )
        )

    async def consume_call_approval(
        self,
        token: str | None,
        *,
        tool_name: str,
        arguments: Mapping[str, Any],
        owner_id: str | None = None,
        scope: tuple[str, str, str] | None = None,
    ) -> bool:
        """Asynchronously verify and consume a single-use approved ticket for a specific tool call."""
        return await self._run_gate_op(
            partial(
                self._sync.consume_call_approval,
                token,
                tool_name=tool_name,
                arguments=arguments,
                owner_id=owner_id,
                scope=scope,
            )
        )

    async def consume_call_approvals(
        self,
        approvals: Sequence[tuple[str, str, Mapping[str, Any], tuple[str, str, str] | None]],
        *,
        owner_id: str | None = None,
    ) -> bool:
        """Asynchronously verify and consume a batch of single-use approved tickets, all or nothing."""
        return await self._run_gate_op(
            partial(
                self._sync.consume_call_approvals,
                approvals,
                owner_id=owner_id,
            )
        )

    async def get_ticket(self, token: str) -> ConfirmationTicket | None:
        """Asynchronously retrieve ticket details by token, transitioning expired tickets."""
        return await self._run_gate_op(partial(self._sync.get_ticket, token))

    @staticmethod
    def arguments_equal(left: Any, right: Any) -> bool:
        """Compare approved values recursively without Python cross-type scalar coercion."""
        return SyncConfirmationGate.arguments_equal(left, right)

    async def _run_gate_op[T](self, call: Callable[[], T]) -> T:
        if not self._has_store:
            return call()
        return await run_sync(call, abandon_on_cancel=False)


class _StoredConfirmationRecord(msgspec.Struct, frozen=True, kw_only=True):
    """Serialized confirmation ticket envelope persisted by a ConfirmationTicketStore."""

    ticket: ConfirmationTicket
    wildcard_payload: bool = False
