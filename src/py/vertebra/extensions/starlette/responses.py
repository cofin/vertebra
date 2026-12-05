"""High-throughput MsgspecJSONResponse lazily subclassing ``starlette.responses.JSONResponse``."""

from __future__ import annotations

import threading
from typing import TYPE_CHECKING, Any, cast

from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import encode_json_bytes

if TYPE_CHECKING:
    from starlette.responses import JSONResponse as _StarletteJSONResponse

__all__ = ("MsgspecJSONResponse",)

_CACHED_RESPONSE_CLS_LOCK = threading.Lock()
_CACHED_RESPONSE_CLS: type[Any] | None = None


class _MsgspecJSONResponseImpl:
    """Starlette ``JSONResponse`` subclass rendering payloads directly via ``encode_json_bytes``."""

    def render(self, content: Any) -> bytes:
        """Encode ``content`` directly to UTF-8 JSON bytes via msgspec."""
        if isinstance(content, bytes):
            return content
        if isinstance(content, memoryview):
            return bytes(content)
        return encode_json_bytes(content)


if TYPE_CHECKING:

    class MsgspecJSONResponse(_MsgspecJSONResponseImpl, _StarletteJSONResponse):
        """Starlette ``JSONResponse`` subclass rendering payloads directly via ``encode_json_bytes``."""


def _get_response_cls() -> type[MsgspecJSONResponse]:
    global _CACHED_RESPONSE_CLS
    cached = _CACHED_RESPONSE_CLS
    if cached is not None:
        return cast("type[MsgspecJSONResponse]", cached)
    with _CACHED_RESPONSE_CLS_LOCK:
        if _CACHED_RESPONSE_CLS is None:
            resp_mod = ensure_module("starlette.responses", package="starlette")
            base_cls = resp_mod.JSONResponse
            _CACHED_RESPONSE_CLS = type(
                "MsgspecJSONResponse",
                (_MsgspecJSONResponseImpl, base_cls),
                {
                    "__module__": __name__,
                    "__doc__": _MsgspecJSONResponseImpl.__doc__,
                },
            )
        return cast("type[MsgspecJSONResponse]", _CACHED_RESPONSE_CLS)


def __getattr__(name: str) -> Any:
    """Lazily bind ``MsgspecJSONResponse`` to ``starlette.responses.JSONResponse``."""
    if name == "MsgspecJSONResponse":
        return _get_response_cls()
    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)


def __dir__() -> list[str]:
    """Return module attributes including lazily bound ``MsgspecJSONResponse``."""
    return sorted(set(globals()) | set(__all__))
