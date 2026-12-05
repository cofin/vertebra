"""High-throughput MsgspecJSONResponse for FastAPI applications."""

from __future__ import annotations

import inspect
from http.cookies import SimpleCookie
from typing import TYPE_CHECKING, Any, Literal

from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import encode_json_bytes

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping
    from datetime import datetime

    from starlette.responses import JSONResponse as _BaseJSONResponse
else:
    _starlette_responses = import_optional("starlette.responses")
    _BaseJSONResponse = (
        getattr(_starlette_responses, "JSONResponse", None) if _starlette_responses is not None else None
    )

__all__ = ("MsgspecJSONResponse",)


class _RawHeadersView:
    """Lightweight MutableHeaders-compatible view over ASGI raw_headers tuples."""

    __slots__ = ("raw",)

    def __init__(self, raw: list[tuple[bytes, bytes]]) -> None:
        self.raw = raw

    def get(self, key: str, default: str | None = None) -> str | None:
        """Return the decoded header value for ``key`` when present."""
        target = key.lower().encode("latin-1")
        for raw_key, raw_val in reversed(self.raw):
            if raw_key.lower() == target:
                return raw_val.decode("latin-1")
        return default

    def getlist(self, key: str) -> list[str]:
        """Return all decoded header values matching ``key`` in order."""
        target = key.lower().encode("latin-1")
        return [raw_val.decode("latin-1") for raw_key, raw_val in self.raw if raw_key.lower() == target]

    def append(self, key: str, value: str) -> None:
        """Append a header entry without replacing existing entries for ``key``."""
        self.raw.append((key.lower().encode("latin-1"), value.encode("latin-1")))

    def items(self) -> list[tuple[str, str]]:
        """Return decoded ``(name, value)`` header pairs."""
        return [(k.decode("latin-1"), v.decode("latin-1")) for k, v in self.raw]

    def setdefault(self, key: str, value: str) -> str:
        """Set ``key`` to ``value`` when absent and return the resulting header value."""
        existing = self.get(key)
        if existing is not None:
            return existing
        self.raw.append((key.lower().encode("latin-1"), value.encode("latin-1")))
        return value

    def __getitem__(self, key: str) -> str:
        val = self.get(key)
        if val is None:
            raise KeyError(key)
        return val

    def __setitem__(self, key: str, value: str) -> None:
        target = key.lower().encode("latin-1")
        encoded_val = value.encode("latin-1")
        self.raw[:] = [(k, v) for k, v in self.raw if k.lower() != target]
        self.raw.append((target, encoded_val))

    def __delitem__(self, key: str) -> None:
        target = key.lower().encode("latin-1")
        self.raw[:] = [(k, v) for k, v in self.raw if k.lower() != target]

    def __contains__(self, key: object) -> bool:
        return isinstance(key, str) and self.get(key) is not None

    def __iter__(self) -> Iterator[str]:
        seen: set[str] = set()
        for raw_key, _ in self.raw:
            name = raw_key.decode("latin-1").lower()
            if name not in seen:
                seen.add(name)
                yield name

    def __len__(self) -> int:
        return len(self.raw)


class _FallbackJSONResponse:
    """Standalone ASGI 3.0 JSON response fallback used when ``starlette`` is not installed."""

    media_type: str | None = "application/json"
    charset = "utf-8"

    def __init__(
        self,
        content: Any = None,
        status_code: int = 200,
        headers: Mapping[str, str] | None = None,
        media_type: str | None = None,
        background: Any = None,
    ) -> None:
        self.status_code = int(status_code)
        if media_type is not None:
            self.media_type = media_type
        self.background = background
        self.body = self.render(content)
        self.raw_headers: list[tuple[bytes, bytes]] = []
        self.init_headers(headers)

    def render(self, content: Any) -> bytes:
        """Encode ``content`` directly to UTF-8 JSON bytes via msgspec."""
        if isinstance(content, bytes):
            return content
        if isinstance(content, memoryview):
            return bytes(content)
        return encode_json_bytes(content)

    def init_headers(self, headers: Mapping[str, str] | None = None) -> None:
        """Populate ``raw_headers`` deduplicating ``content-type`` and ``content-length``."""
        raw_hdrs: list[tuple[bytes, bytes]] = []
        has_content_length = False
        has_content_type = False
        if headers:
            for k, v in headers.items():
                key_bytes = str(k).lower().encode("latin-1")
                if key_bytes == b"content-length":
                    has_content_length = True
                elif key_bytes == b"content-type":
                    has_content_type = True
                raw_hdrs.append((key_bytes, str(v).encode("latin-1")))

        body = getattr(self, "body", None)
        if (
            body is not None
            and not has_content_length
            and self.status_code not in (204, 304)
            and self.status_code >= 200
        ):
            raw_hdrs.append((b"content-length", str(len(body)).encode("ascii")))
        if self.media_type is not None and not has_content_type and self.status_code not in (204, 304):
            raw_hdrs.append((b"content-type", self.media_type.encode("latin-1")))
        self.raw_headers = raw_hdrs

    @property
    def headers(self) -> _RawHeadersView:
        """Return a mutable view over ``raw_headers``."""
        return _RawHeadersView(self.raw_headers)

    def set_cookie(
        self,
        key: str,
        value: str = "",
        max_age: int | None = None,
        expires: datetime | str | int | None = None,
        path: str | None = "/",
        domain: str | None = None,
        secure: bool = False,
        httponly: bool = False,
        samesite: Literal["lax", "strict", "none"] | None = "lax",
        partitioned: bool = False,
    ) -> None:
        """Append a ``Set-Cookie`` header while preserving any previously added cookies."""
        cookie: SimpleCookie = SimpleCookie()
        cookie[key] = value
        morsel = cookie[key]
        if max_age is not None:
            morsel["max-age"] = str(max_age)
        if expires is not None:
            morsel["expires"] = expires if isinstance(expires, str) else str(expires)
        if path is not None:
            morsel["path"] = path
        if domain is not None:
            morsel["domain"] = domain
        if secure:
            morsel["secure"] = True
        if httponly:
            morsel["httponly"] = True
        if samesite is not None:
            morsel["samesite"] = samesite
        cookie_val = cookie.output(header="").strip()
        if partitioned:
            cookie_val = f"{cookie_val}; Partitioned"
        self.raw_headers.append((b"set-cookie", cookie_val.encode("latin-1")))

    def delete_cookie(
        self,
        key: str,
        path: str = "/",
        domain: str | None = None,
        secure: bool = False,
        httponly: bool = False,
        samesite: Literal["lax", "strict", "none"] | None = "lax",
    ) -> None:
        """Expire a cookie by appending a ``Set-Cookie`` header with ``max-age=0``."""
        self.set_cookie(
            key,
            value="",
            max_age=0,
            expires="Thu, 01 Jan 1970 00:00:00 GMT",
            path=path,
            domain=domain,
            secure=secure,
            httponly=httponly,
            samesite=samesite,
        )

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        """ASGI 3.0 callable interface for fallback execution."""
        _ = (scope, receive)
        await send(
            {
                "type": "http.response.start",
                "status": self.status_code,
                "headers": self.raw_headers,
            }
        )
        await send(
            {
                "type": "http.response.body",
                "body": self.body,
                "more_body": False,
            }
        )
        if self.background is not None and callable(self.background):
            res = self.background()
            if inspect.isawaitable(res):
                await res


if TYPE_CHECKING:

    class MsgspecJSONResponse(_BaseJSONResponse):
        """FastAPI-compatible JSON response class backed by Vertebra's msgspec serializer."""

        def render(self, content: Any) -> bytes:
            """Encode ``content`` directly to UTF-8 JSON bytes via msgspec."""
            ...

else:
    _ResolvedBase: type[Any] = _BaseJSONResponse if _BaseJSONResponse is not None else _FallbackJSONResponse

    class MsgspecJSONResponse(_ResolvedBase):
        """FastAPI-compatible JSON response class backed by Vertebra's msgspec serializer."""

        media_type = "application/json"

        def render(self, content: Any) -> bytes:
            """Encode ``content`` directly to UTF-8 JSON bytes via msgspec."""
            if isinstance(content, bytes):
                return content
            if isinstance(content, memoryview):
                return bytes(content)
            return encode_json_bytes(content)
