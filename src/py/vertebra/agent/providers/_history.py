"""Bounded per-message cache of provider wire history fragments."""

import threading
from collections import OrderedDict
from collections.abc import Callable, Hashable
from typing import Any

from vertebra.agent.agents import AgentMessage

__all__ = ("WireHistoryMemo",)


class WireHistoryMemo:
    """Reuse wire fragments for messages that are unchanged between model steps."""

    __slots__ = ("_capacity", "_entries", "_lock")

    def __init__(self, capacity: int = 256) -> None:
        if capacity < 1:
            raise ValueError("Wire history memo capacity must be at least 1")
        self._capacity = capacity
        self._entries: OrderedDict[tuple[int, Hashable], tuple[AgentMessage, Any]] = OrderedDict()
        self._lock = threading.Lock()

    def fragment[T](
        self,
        message: AgentMessage,
        variant: Hashable,
        build: Callable[[AgentMessage], T],
    ) -> T:
        """Return the cached fragment for this message object, building it on a miss.

        Args:
            message: Transcript message. A hit requires this exact object.
            variant: Every other input that shapes the fragment.
            build: Builder called without the lock held. Its result is treated as read-only.

        Returns:
            The fragment shared by every caller that passes the same message and variant.
        """
        key = (id(message), variant)
        with self._lock:
            entry = self._entries.get(key)
            if entry is not None and entry[0] is message:
                self._entries.move_to_end(key)
                cached: T = entry[1]
                return cached
        built = build(message)
        with self._lock:
            self._entries[key] = (message, built)
            self._entries.move_to_end(key)
            while len(self._entries) > self._capacity:
                self._entries.popitem(last=False)
        return built
