"""Discovery documents served by the ingress cache and by Python routes."""

import hashlib
from collections.abc import Mapping

import msgspec

__all__ = ("DiscoveryDocument", "etag_matches", "find_document")

_MAX_PATH_BYTES = 180
_METHOD_NOT_ALLOWED_HEADERS = {"Allow": "GET, HEAD"}
_DEFAULT_CACHE_CONTROL = "public, max-age=60, must-revalidate"


class DiscoveryDocument(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """A static document published at one absolute path.

    The ingress `WellKnownDiscoveryCache` and `response` apply the same conditional and preflight
    rules, so both hosts return the same status, ETag, and headers.
    """

    path: str
    """Absolute request path with no query or fragment, at most 180 UTF-8 bytes."""
    body: bytes
    """Response body bytes."""
    content_type: str = "application/json"
    """`Content-Type` header value."""
    etag: str = ""
    """Strong or weak entity tag. Empty means the quoted SHA-256 hex digest of `body`."""
    headers: tuple[tuple[str, str], ...] = ()
    """Extra response headers sent after `Content-Type` and `ETag`."""
    preflight_headers: tuple[tuple[str, str], ...] = ()
    """Headers of the `OPTIONS` reply. Empty disables preflight."""

    def __post_init__(self) -> None:
        """Validate the path and derive the ETag from the body when none is given.

        Raises:
            ValueError: If the path is not absolute, holds `?` or `#`, or exceeds 180 UTF-8 bytes.
        """
        path = self.path
        if not path.startswith("/") or "?" in path or "#" in path or len(path.encode()) > _MAX_PATH_BYTES:
            raise ValueError(f"Invalid discovery document path: {path!r}")
        if not self.etag:
            msgspec.structs.force_setattr(self, "etag", f'"{hashlib.sha256(self.body).hexdigest()}"')

    @property
    def response_headers(self) -> dict[str, str]:
        """Return `Content-Type`, `ETag`, then each extra header in order.

        A document that sets no `Cache-Control` header gets `public, max-age=60, must-revalidate`.
        """
        headers = {"Content-Type": self.content_type, "ETag": self.etag}
        headers.update(self.headers)
        if not any(name.lower() == "cache-control" for name, _value in self.headers):
            headers["Cache-Control"] = _DEFAULT_CACHE_CONTROL
        return headers

    def response(self, method: str, if_none_match: str = "") -> tuple[int, dict[str, str], bytes]:
        """Answer one request for this document.

        Args:
            method: Request method.
            if_none_match: Raw `If-None-Match` header value, or an empty string.

        Returns:
            The status, headers, and body. `OPTIONS` returns 204 with the preflight headers, or 405
            when the document has none. A matching `If-None-Match` returns 304 and `HEAD` returns
            200, both with an empty body.
        """
        if method == "OPTIONS":
            if self.preflight_headers:
                return 204, dict(self.preflight_headers), b""
            return 405, dict(_METHOD_NOT_ALLOWED_HEADERS), b""
        if if_none_match and etag_matches(if_none_match, self.etag):
            return 304, self.response_headers, b""
        if method == "HEAD":
            return 200, self.response_headers, b""
        return 200, self.response_headers, self.body


def _normalize_etag(tag: str) -> str:
    """Strip whitespace, optional weak indicator, and enclosing double quotes from an ETag."""
    cleaned = tag.strip()
    if cleaned.startswith(("W/", "w/")):
        cleaned = cleaned[2:].strip()
    if len(cleaned) >= 2 and cleaned[0] == '"' and cleaned[-1] == '"':
        cleaned = cleaned[1:-1]
    return cleaned


def etag_matches(if_none_match: str, etag: str) -> bool:
    """Compare an ``If-None-Match`` header list against ``etag`` using weak comparison.

    Accepts ``*`` wildcard tokens, strips optional ``W/`` or ``w/`` weak indicators and
    enclosing quotes, and returns ``False`` when ``etag`` normalizes to an empty string.

    Args:
        if_none_match: Comma-separated entity tags, or ``*``.
        etag: The current entity tag.

    Returns:
        Whether any listed tag matches ``etag``, or the list contains ``*``.
    """
    target = _normalize_etag(etag)
    if not target:
        return False
    for candidate in if_none_match.split(","):
        token = candidate.strip()
        if token == "*":
            return True
        if _normalize_etag(token) == target:
            return True
    return False


def find_document(documents: Mapping[str, DiscoveryDocument], path: str) -> DiscoveryDocument | None:
    """Return the document published at ``path``, folding trailing slashes the way routes do.

    A path ending in slashes that names no document tries the path with one trailing slash when it
    ends with several, then the path without them (``/`` when only slashes remain).

    Args:
        documents: Published documents keyed by path.
        path: Request path beginning with ``/``.

    Returns:
        The matching document, or ``None``.
    """
    document = documents.get(path)
    if document is not None or len(path) < 2 or not path.endswith("/"):
        return document
    bare = path.rstrip("/")
    if bare and len(bare) + 1 < len(path):
        document = documents.get(f"{bare}/")
        if document is not None:
            return document
    return documents.get(bare or "/")
