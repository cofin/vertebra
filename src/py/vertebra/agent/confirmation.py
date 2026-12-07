"""Human-in-the-loop confirmation gate and authorization tickets."""

from __future__ import annotations

import dataclasses
import secrets
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from copy import deepcopy
from datetime import UTC, datetime
from typing import Any, Literal, cast

import msgspec

from vertebra.agent.core._validation import require_positive_finite, require_positive_int
from vertebra.typing import VertebraError
from vertebra.utils.serializers import decode_json, encode_json_bytes

__all__ = (
    "ConfirmationCapacityError",
    "ConfirmationGate",
    "ConfirmationTicket",
)


class ConfirmationCapacityError(VertebraError, RuntimeError):
    """Raised when ConfirmationGate reaches max_tickets without prunable entries."""


class ConfirmationTicket(msgspec.Struct, frozen=True, gc=False, kw_only=True):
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
        return cast("dict[str, Any]", decode_json(encode_json_bytes(self)))


class ConfirmationGate:
    """Human-in-the-loop gate controlling execution of sensitive mutating operations."""

    def __init__(
        self,
        ttl_seconds: float = 600.0,
        max_tickets: int = 10_000,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.ttl_seconds = require_positive_finite(ttl_seconds, "ttl_seconds")
        self.max_tickets = require_positive_int(max_tickets, "max_tickets")
        self._clock = clock
        self._lock = threading.Lock()
        self._tickets: dict[str, ConfirmationTicket] = {}
        self._wildcard_payload_tokens: set[str] = set()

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
            self._reserve_slot_locked(int(now_s * 1000))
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
            self._tickets[token] = ticket
            self._wildcard_payload_tokens.discard(token)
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
            with self._lock:
                now_s = float(self._clock())
                if token not in self._tickets:
                    self._reserve_slot_locked(int(now_s * 1000))
                self._tickets[token] = ConfirmationTicket(
                    token=token,
                    tool_name=normalized_target,
                    call_id="direct",
                    arguments=bound_payload,
                    owner_id=owner_id,
                    status="approved",
                    created_at_iso=datetime.fromtimestamp(now_s, tz=UTC).isoformat(),
                    expires_at_unix_ms=int((now_s + self.ttl_seconds) * 1000),
                )
                if target == "*" and payload is None:
                    self._wildcard_payload_tokens.add(token)
                else:
                    self._wildcard_payload_tokens.discard(token)
                return True

        with self._lock:
            ticket = self._refresh_ticket(token)
            if ticket is None or ticket.status != "pending":
                return False
            if not self._owner_matches(ticket, owner_id):
                return False
            self._tickets[token] = msgspec.structs.replace(ticket, status="approved")
            return True

    def reject(self, token: str, *, owner_id: str | None = None, reason: str = "") -> bool:
        """Reject a pending, unexpired confirmation ticket.

        Returns:
            True when the ticket is pending, unexpired, and ``owner_id`` matches; False otherwise.
        """
        with self._lock:
            ticket = self._refresh_ticket(token)
            if ticket is None or ticket.status != "pending":
                return False
            if not self._owner_matches(ticket, owner_id):
                return False
            self._tickets[token] = msgspec.structs.replace(
                ticket,
                status="rejected",
                reason=reason or ticket.reason,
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
            if not self._approved_locked(token, owner_id=owner_id, target=target, payload=payload):
                return False
            assert token is not None
            self._tickets[token] = msgspec.structs.replace(self._tickets[token], status="consumed")
            self._wildcard_payload_tokens.discard(token)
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
            if not self._call_approval_locked(token, tool_name, arguments, owner_id, scope):
                return False
            assert token is not None
            self._tickets[token] = msgspec.structs.replace(self._tickets[token], status="consumed")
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
            for token, tool_name, arguments, scope in approvals:
                if not self._call_approval_locked(token, tool_name, arguments, owner_id, scope):
                    return False
            for approval in approvals:
                token = approval[0]
                self._tickets[token] = msgspec.structs.replace(self._tickets[token], status="consumed")
            return True

    def get_ticket(self, token: str) -> ConfirmationTicket | None:
        """Retrieve ticket details by token, transitioning expired tickets."""
        with self._lock:
            return self._refresh_ticket(token)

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
                and ConfirmationGate.arguments_equal(key, right_keys[key])
                and ConfirmationGate.arguments_equal(value, right[right_keys[key]])
                for key, value in left.items()
            )
        if isinstance(left, (list, tuple)):
            return len(left) == len(right) and all(
                ConfirmationGate.arguments_equal(a, b) for a, b in zip(left, right, strict=True)
            )
        if isinstance(left, (set, frozenset)):
            right_items = {item: item for item in right}
            return len(left) == len(right) and all(
                item in right_items and ConfirmationGate.arguments_equal(item, right_items[item]) for item in left
            )
        if isinstance(left, msgspec.Struct):
            return all(
                ConfirmationGate.arguments_equal(getattr(left, field.name), getattr(right, field.name))
                for field in msgspec.structs.fields(left)
            )
        if dataclasses.is_dataclass(left) and not isinstance(left, type):
            return all(
                ConfirmationGate.arguments_equal(getattr(left, field.name), getattr(right, field.name))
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
        if not token or not isinstance(token, str):
            return False
        ticket = self._refresh_ticket(token)
        if ticket is None or ticket.status != "approved":
            return False
        if not self._owner_matches(ticket, owner_id):
            return False
        if ticket.agent_name is not None and (target is not None or payload is not None):
            return False
        if token in self._wildcard_payload_tokens:
            return True
        if target is not None:
            if ticket.tool_name != "*" and ticket.tool_name.upper() != target.upper():
                return False
            expected_payload = dict(payload) if payload is not None else {}
            return self.arguments_equal(ticket.arguments, expected_payload)
        if payload is not None:
            return self.arguments_equal(ticket.arguments, dict(payload))
        return True

    def _call_approval_locked(
        self,
        token: str | None,
        tool_name: str,
        arguments: Mapping[str, Any],
        owner_id: str | None,
        scope: tuple[str, str, str] | None,
    ) -> bool:
        if not token or not isinstance(token, str):
            return False
        ticket = self._refresh_ticket(token)
        if ticket is None or ticket.status != "approved":
            return False
        if not self._owner_matches(ticket, owner_id):
            return False
        if ticket.agent_name is not None and scope != (ticket.agent_name, ticket.session_id, ticket.call_id):
            return False
        return ticket.tool_name == tool_name and self.arguments_equal(ticket.arguments, dict(arguments))

    def _reserve_slot_locked(self, now_ms: int) -> None:
        if len(self._tickets) < self.max_tickets:
            return
        self._prune_inactive(now_ms)
        if len(self._tickets) >= self.max_tickets:
            msg = f"ConfirmationGate capacity of {self.max_tickets} active tickets exceeded"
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
