"""Audit event emission and UTC field normalization shared by auth modules."""

from collections.abc import Mapping
from datetime import datetime
from typing import Any

import msgspec

from vertebra.framework.security.events import SecurityEvent, SecurityEventSink, emit_security_event
from vertebra.framework.security.revocation import _aware_utc
from vertebra.utils.validation import FrozenDict


def set_utc_field(obj: Any, field_name: str, value: datetime | None) -> None:
    """Normalize an optional datetime field on a frozen msgspec struct to UTC."""
    if value is not None:
        utc_val = _aware_utc(value, message="Timestamp must be a timezone-aware datetime")
        if utc_val is not value:
            msgspec.structs.force_setattr(obj, field_name, utc_val)


async def emit_auth_event(
    sink: SecurityEventSink | None,
    *,
    event_id: str,
    occurred_at: datetime,
    operation: str,
    outcome: str,
    mechanism: str,
    account_id: str | None = None,
    session_id: str | None = None,
    correlation: Mapping[str, Any] | None = None,
) -> None:
    """Emit a normalized ``SecurityEvent`` to ``sink``."""
    event = SecurityEvent(
        event_id=event_id,
        occurred_at=occurred_at,
        operation=operation,
        outcome=outcome,
        account_id=account_id,
        session_id=session_id,
        mechanism=mechanism,
        correlation=FrozenDict.from_mapping(correlation) if correlation is not None else FrozenDict(),
    )
    await emit_security_event(sink, event)
