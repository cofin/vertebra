"""JSONResponse lazily subclassing ``starlette.responses.JSONResponse``."""

from typing import TYPE_CHECKING

from vertebra.extensions.web.fastpath_base import AsgiJSONResponseImpl, register_buffered_response_type
from vertebra.extensions.web.host_bind import HostBindingSpec, make_host_binder

if TYPE_CHECKING:
    from starlette.responses import JSONResponse as _StarletteJSONResponse

__all__ = ("JSONResponse",)


if TYPE_CHECKING:

    class JSONResponse(AsgiJSONResponseImpl, _StarletteJSONResponse):
        """Starlette ``JSONResponse`` subclass rendering payloads directly via ``encode_json_bytes``."""


__getattr__, __dir__ = make_host_binder(
    __name__,
    {
        "JSONResponse": HostBindingSpec(
            impl_cls=AsgiJSONResponseImpl,
            host_module="starlette.responses",
            host_attr="JSONResponse",
            package="starlette",
            post_bind=register_buffered_response_type,
        ),
    },
    exports=__all__,
)
