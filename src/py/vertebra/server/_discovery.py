"""Discovery documents served by the ingress cache and by Python routes."""

import hashlib

import msgspec

__all__ = ("DiscoveryDocument",)

_MAX_PATH_BYTES = 180
_METHOD_NOT_ALLOWED_HEADERS = {"Allow": "GET, HEAD"}


class DiscoveryDocument(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """A static document published at one absolute path.

    The ingress `WellKnownDiscoveryCache` and `response` apply the same conditional and preflight
    rules, so both hosts return the same status, ETag, and headers.

    Attributes:
        path: Absolute request path with no query or fragment, at most 180 UTF-8 bytes.
        body: Response body bytes.
        content_type: `Content-Type` header value.
        etag: Strong or weak entity tag. Empty means the quoted SHA-256 hex digest of `body`.
        headers: Extra response headers sent after `Content-Type` and `ETag`.
        preflight_headers: Headers of the `OPTIONS` reply. Empty disables preflight.
    """

    path: str
    body: bytes
    content_type: str = "application/json"
    etag: str = ""
    headers: tuple[tuple[str, str], ...] = ()
    preflight_headers: tuple[tuple[str, str], ...] = ()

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
        """Return `Content-Type`, `ETag`, then each extra header in order."""
        headers = {"Content-Type": self.content_type, "ETag": self.etag}
        headers.update(self.headers)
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
        if if_none_match and _etag_matches(if_none_match, self.etag):
            return 304, self.response_headers, b""
        if method == "HEAD":
            return 200, self.response_headers, b""
        return 200, self.response_headers, self.body


def _etag_matches(if_none_match: str, etag: str) -> bool:
    """Compare an `If-None-Match` list against `etag` with weak comparison.

    Args:
        if_none_match: Comma-separated entity tags, or `*`.
        etag: The current entity tag.

    Returns:
        Whether any listed tag matches `etag`, or the list is `*`.
    """
    opaque = etag.removeprefix("W/")
    return any(
        candidate in {"*", opaque}
        for candidate in (item.strip().removeprefix("W/") for item in if_none_match.split(","))
    )
