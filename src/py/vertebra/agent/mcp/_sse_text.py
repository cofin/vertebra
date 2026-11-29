"""Buffered ``text/event-stream`` parsing shared by the MCP client, bridge, and stdio relay."""

from __future__ import annotations

__all__ = ("sse_events",)


def sse_events(body: bytes, *, flush_at_end: bool = False) -> list[tuple[str | None, str]]:
    """Split a buffered SSE body into ``(event, data)`` pairs with the WHATWG field rules.

    Args:
        body: Raw ``text/event-stream`` bytes.
        flush_at_end: Emit data still pending when the body ends without a blank-line terminator.

    Returns:
        One ``(event, data)`` pair per dispatched event, in stream order.
    """
    text = body.decode("utf-8", errors="replace").removeprefix("﻿")
    events: list[tuple[str | None, str]] = []
    event: str | None = None
    data: list[str] = []
    for line in text.replace("\r\n", "\n").replace("\r", "\n").split("\n"):
        if not line:
            if data:
                events.append((event, "\n".join(data)))
            event, data = None, []
            continue
        if line.startswith(":"):
            continue
        field, _, value = line.partition(":")
        value = value.removeprefix(" ")
        if field == "event":
            event = value
        elif field == "data":
            data.append(value)
    if flush_at_end and data:
        events.append((event, "\n".join(data)))
    return events
