"""Immutable HTTP test response wrapper with case-insensitive headers, cookies, and streaming helpers."""

import datetime
import email.utils
from collections.abc import Iterator, Mapping, Sequence
from typing import Any, ClassVar

from vertebra._vertebra import HttpStatusError
from vertebra.utils.serializers import decode_json

__all__ = (
    "ResponseHeaders",
    "TestResponse",
    "apply_set_cookies",
    "parse_set_cookie",
)


class ResponseHeaders(Mapping[str, str]):
    """Case-insensitive immutable view over HTTP response headers preserving multi-value entries."""

    __slots__ = ("_grouped", "_lookup", "_pairs")

    def __init__(self, pairs: Sequence[tuple[str, str]] = ()) -> None:
        """Build a case-insensitive header view from ordered ``(name, value)`` pairs."""
        self._pairs: tuple[tuple[str, str], ...] = tuple((str(name), str(value)) for name, value in pairs)
        grouped: dict[str, list[str]] = {}
        for name, value in self._pairs:
            grouped.setdefault(name.lower(), []).append(value)
        self._grouped: dict[str, tuple[str, ...]] = {name: tuple(values) for name, values in grouped.items()}
        self._lookup: dict[str, str] = {
            name: values[0] if len(values) == 1 else ", ".join(values) for name, values in self._grouped.items()
        }

    def __getitem__(self, key: str) -> str:
        """Return the comma-joined header value for ``key`` (case-insensitive)."""
        return self._lookup[key.lower()]

    def __contains__(self, key: object) -> bool:
        """Return ``True`` when ``key`` is present as a header name (case-insensitive)."""
        return isinstance(key, str) and key.lower() in self._lookup

    def __iter__(self) -> Iterator[str]:
        """Iterate over unique lowercased header names in insertion order."""
        return iter(self._lookup)

    def __len__(self) -> int:
        """Return the number of unique header names."""
        return len(self._lookup)

    def __repr__(self) -> str:
        """Return a developer-readable representation of the header mapping."""
        return f"ResponseHeaders({list(self._pairs)!r})"

    def get_all(self, name: str) -> list[str]:
        """Return every header value matching ``name`` (case-insensitive) in wire order."""
        return list(self._grouped.get(name.lower(), ()))


class TestResponse:
    """Ergonomic immutable response returned by ``SyncTestClient`` and ``AsyncTestClient``."""

    __test__: ClassVar[bool] = False
    __slots__ = ("_chunks", "_content", "_cookies", "_headers", "_raw_headers", "_status_code")

    def __init__(
        self,
        status_code: int,
        *,
        content: bytes = b"",
        headers: Sequence[tuple[str, str]] = (),
        chunks: Sequence[bytes] | None = None,
    ) -> None:
        """Initialize an immutable test response with status, body, headers, and optional stream chunks."""
        self._status_code: int = int(status_code)
        self._raw_headers: tuple[tuple[str, str], ...] = tuple((str(name), str(value)) for name, value in headers)
        self._headers: ResponseHeaders = ResponseHeaders(self._raw_headers)
        if chunks is not None:
            normalized_chunks = tuple(bytes(chunk) for chunk in chunks if chunk)
            self._chunks: tuple[bytes, ...] = normalized_chunks
            self._content: bytes = content or b"".join(normalized_chunks)
        else:
            raw_content = bytes(content)
            self._content = raw_content
            self._chunks = (raw_content,) if raw_content else ()
        self._cookies: dict[str, str] = {}
        apply_set_cookies(self._cookies, self._headers.get_all("set-cookie"))

    @property
    def status_code(self) -> int:
        """HTTP status code returned by the application."""
        return self._status_code

    @property
    def status(self) -> int:
        """Alias for ``status_code`` matching native ``Response.status``."""
        return self._status_code

    @property
    def content(self) -> bytes:
        """Raw response body bytes."""
        return self._content

    @property
    def body(self) -> bytes:
        """Alias for ``content`` matching native ``Response.body``."""
        return self._content

    @property
    def text(self) -> str:
        """UTF-8 decoded response body text."""
        return self._content.decode("utf-8")

    @property
    def headers(self) -> Mapping[str, str]:
        """Case-insensitive mapping of response headers."""
        return self._headers

    @property
    def raw_headers(self) -> tuple[tuple[str, str], ...]:
        """Ordered tuple of raw ``(name, value)`` header pairs as emitted by the application."""
        return self._raw_headers

    @property
    def cookies(self) -> dict[str, str]:
        """Dictionary of cookies parsed from ``Set-Cookie`` response headers."""
        return dict(self._cookies)

    @property
    def is_success(self) -> bool:
        """Return ``True`` when the HTTP status code is in the ``2xx`` range."""
        return 200 <= self._status_code < 300

    def __repr__(self) -> str:
        """Return a concise summary showing status code and body byte length."""
        return f"TestResponse(status_code={self._status_code}, content_length={len(self._content)})"

    def json(self) -> Any:
        """Decode the JSON response body into Python objects via ``vertebra.utils.serializers``."""
        return decode_json(self._content)

    def get_headers(self, name: str) -> list[str]:
        """Return all values for a potentially repeated response header such as ``Set-Cookie``."""
        return self._headers.get_all(name)

    def raise_for_status(self) -> "TestResponse":
        """Raise ``HttpStatusError`` for 4xx/5xx responses, otherwise return ``self``."""
        if self._status_code >= 400:
            msg = f"HTTP error response: status {self._status_code}"
            raise HttpStatusError(msg, self._status_code)
        return self

    def iter_bytes(self, chunk_size: int | None = None) -> Iterator[bytes]:
        """Iterate over response body bytes preserving captured stream chunks when ``chunk_size`` is omitted."""
        if chunk_size is None:
            yield from self._chunks
            return
        if chunk_size <= 0:
            msg = "chunk_size must be a positive integer"
            raise ValueError(msg)
        data = self._content
        for offset in range(0, len(data), chunk_size):
            yield data[offset : offset + chunk_size]

    def iter_lines(self) -> Iterator[str]:
        """Iterate over decoded text lines in the response body."""
        yield from self.text.splitlines()

    def iter_sse(self) -> Iterator[dict[str, Any]]:
        """Parse Server-Sent Events from the response body according to the WHATWG SSE framing rules."""
        event_type: str | None = None
        data_lines: list[str] = []
        event_id: str | None = None
        retry: int | None = None

        for line in self.text.splitlines():
            if line == "":
                emitted = _build_sse_event(event_type, data_lines, event_id, retry)
                if emitted is not None:
                    yield emitted
                event_type = None
                data_lines = []
                event_id = None
                retry = None
                continue
            if line.startswith(":"):
                continue
            field, sep, value = line.partition(":")
            if sep:
                value = value.removeprefix(" ")
            else:
                field = line
                value = ""
            if field == "data":
                data_lines.append(value)
            elif field == "event":
                event_type = value
            elif field == "id":
                if "\x00" not in value:
                    event_id = value
            elif field == "retry" and value.isdigit():
                retry = int(value)

        trailing = _build_sse_event(event_type, data_lines, event_id, retry)
        if trailing is not None:
            yield trailing


def apply_set_cookies(cookies: dict[str, str], set_cookie_headers: Sequence[str]) -> None:
    """Apply ``Set-Cookie`` header mutations in order onto ``cookies``, removing expired entries."""
    for header in set_cookie_headers:
        parsed = parse_set_cookie(header)
        if parsed is None:
            continue
        name, value, expired = parsed
        if expired:
            cookies.pop(name, None)
        else:
            cookies[name] = value


def parse_set_cookie(header_value: str) -> tuple[str, str, bool] | None:
    """Parse a ``Set-Cookie`` header value into ``(name, value, expired)`` or ``None`` if malformed."""
    parts = header_value.split(";")
    raw_name, sep, raw_value = parts[0].partition("=")
    name = raw_name.strip()
    if not sep or not name:
        return None
    value = raw_value.strip()
    if len(value) >= 2 and value[0] == '"' and value[-1] == '"':
        value = value[1:-1]

    max_age_expired: bool | None = None
    expires_expired = False
    for attribute in parts[1:]:
        attr_name, attr_sep, attr_val = attribute.partition("=")
        if not attr_sep:
            continue
        key = attr_name.strip().lower()
        val = attr_val.strip()
        if key == "max-age":
            try:
                max_age_expired = int(val) <= 0
            except ValueError:
                max_age_expired = None
        elif key == "expires":
            parsed_dt = _parse_http_datetime(val)
            if parsed_dt is not None:
                expires_expired = parsed_dt <= datetime.datetime.now(datetime.UTC)

    expired = max_age_expired if max_age_expired is not None else expires_expired
    return name, value, expired


def _parse_http_datetime(value: str) -> datetime.datetime | None:
    """Parse an HTTP-date string into a UTC-aware ``datetime``, returning ``None`` on invalid input."""
    try:
        parsed = email.utils.parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=datetime.UTC)
    return parsed.astimezone(datetime.UTC)


def _build_sse_event(
    event_type: str | None,
    data_lines: list[str],
    event_id: str | None,
    retry: int | None,
) -> dict[str, Any] | None:
    """Assemble one SSE event dictionary when buffered data lines are present."""
    if not data_lines:
        return None
    event: dict[str, Any] = {
        "event": event_type if event_type is not None else "message",
        "data": "\n".join(data_lines),
    }
    if event_id is not None:
        event["id"] = event_id
    if retry is not None:
        event["retry"] = retry
    return event
