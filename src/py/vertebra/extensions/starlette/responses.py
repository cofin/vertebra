"""MsgspecJSONResponse lazily subclassing ``starlette.responses.JSONResponse``."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from vertebra.extensions._web.fastpath_base import register_buffered_response_type
from vertebra.extensions._web.host_bind import HostBindingSpec, make_host_binder
from vertebra.utils.serializers import encode_json_bytes

if TYPE_CHECKING:
    from starlette.responses import JSONResponse as _StarletteJSONResponse

__all__ = ("MsgspecJSONResponse",)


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


__getattr__, __dir__ = make_host_binder(
    __name__,
    {
        "MsgspecJSONResponse": HostBindingSpec(
            impl_cls=_MsgspecJSONResponseImpl,
            host_module="starlette.responses",
            host_attr="JSONResponse",
            package="starlette",
            post_bind=register_buffered_response_type,
        ),
    },
    exports=__all__,
)
