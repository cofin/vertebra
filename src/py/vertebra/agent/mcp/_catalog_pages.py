"""Bounded cache of encoded MCP list-result pages keyed by request visibility."""

from __future__ import annotations

import hashlib
import threading
from collections import OrderedDict
from typing import TYPE_CHECKING

import msgspec

if TYPE_CHECKING:
    from collections.abc import Hashable

__all__ = ["CatalogPage", "CatalogPageCache", "page_etag"]


class CatalogPage(msgspec.Struct, frozen=True, gc=False):
    """One encoded JSON-RPC ``result`` object and its SHA-256 digest."""

    body: bytes
    digest: bytes

    @classmethod
    def from_body(cls, body: bytes) -> CatalogPage:
        """Build a page from encoded result bytes, computing the digest once."""
        return cls(body, hashlib.sha256(body).digest())


class CatalogPageCache:
    """Least-recently-used map of catalog pages guarded by a ``threading.Lock``."""

    __slots__ = ("_capacity", "_lock", "_pages")

    def __init__(self, capacity: int = 256) -> None:
        """Create an empty cache.

        Args:
            capacity: Maximum number of pages kept before the least recently used is evicted.

        Raises:
            ValueError: When ``capacity`` is less than 1.
        """
        if capacity < 1:
            msg = f"capacity must be at least 1, got {capacity!r}"
            raise ValueError(msg)
        self._capacity = capacity
        self._lock = threading.Lock()
        self._pages: OrderedDict[Hashable, CatalogPage] = OrderedDict()

    def get(self, key: Hashable) -> CatalogPage | None:
        """Return the page stored under ``key`` and mark it most recently used."""
        with self._lock:
            page = self._pages.get(key)
            if page is not None:
                self._pages.move_to_end(key)
            return page

    def put(self, key: Hashable, body: bytes) -> CatalogPage:
        """Store ``body`` under ``key``, evicting the least recently used page when full."""
        page = CatalogPage.from_body(body)
        with self._lock:
            self._pages[key] = page
            self._pages.move_to_end(key)
            while len(self._pages) > self._capacity:
                self._pages.popitem(last=False)
        return page

    def clear(self) -> None:
        """Drop every stored page."""
        with self._lock:
            self._pages.clear()


def page_etag(page: CatalogPage, owner: str | None) -> str:
    """Return the quoted entity tag of ``page`` as seen by ``owner``.

    Args:
        page: Encoded page.
        owner: Caller ownership key, or ``None`` for an anonymous caller.

    Returns:
        The first 24 hex characters of SHA-256 over the owner key and the page digest, in quotes.
    """
    hasher = hashlib.sha256(page.digest)
    hasher.update(b"\x00" if owner is None else b"\x01" + owner.encode("utf-8"))
    return '"' + hasher.hexdigest()[:24] + '"'
