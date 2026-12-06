"""Msgspec JSONProvider for Flask applications."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from vertebra.extensions._web.host_bind import HostBindingSpec, make_host_binder
from vertebra.utils.serializers import (
    decode_json,
    encode_json,
    encode_json_bytes,
    encode_json_sorted,
    format_json,
)

if TYPE_CHECKING:
    from flask.json.provider import JSONProvider as _BaseJSONProvider

__all__ = ("MsgspecJSONProvider",)


class _MsgspecJSONProviderMixin:
    """Shared msgspec encoding and decoding implementation for ``MsgspecJSONProvider``."""

    ensure_ascii: bool = False
    sort_keys: bool = False
    compact: bool | None = None
    mimetype: str = "application/json"

    if TYPE_CHECKING:
        _app: Any

        def _prepare_response_obj(self, args: tuple[Any, ...], kwargs: dict[str, Any]) -> Any: ...

    def dumps(self, obj: Any, **kwargs: Any) -> str:
        """Serialize ``obj`` to a JSON string using Vertebra's msgspec encoder."""
        indent = kwargs.get("indent")
        if indent is not None:
            resolved_indent = int(indent) if isinstance(indent, int) else 2
            return format_json(obj, indent=resolved_indent)
        sort_keys = bool(kwargs.get("sort_keys", self.sort_keys))
        if sort_keys:
            return encode_json_sorted(obj).decode("utf-8")
        return encode_json(obj)

    def loads(self, s: str | bytes, **kwargs: Any) -> Any:
        """Deserialize a JSON string or bytes payload using Vertebra's msgspec decoder."""
        _ = kwargs
        return decode_json(s)

    def response(self, *args: Any, **kwargs: Any) -> Any:
        """Serialize response arguments directly to UTF-8 JSON bytes inside Flask's response class."""
        obj = self._prepare_response_obj(args, kwargs)
        app = self._app
        is_compact = self.compact
        if is_compact is None:
            is_compact = not (bool(getattr(app, "debug", False)) or bool(getattr(app, "testing", False)))
        if not is_compact:
            body = format_json(obj, indent=2).encode("utf-8")
        elif self.sort_keys:
            body = encode_json_sorted(obj)
        else:
            body = encode_json_bytes(obj)
        return app.response_class(body, mimetype=self.mimetype)


if TYPE_CHECKING:

    class MsgspecJSONProvider(_MsgspecJSONProviderMixin, _BaseJSONProvider):
        """Flask ``JSONProvider`` backed by Vertebra's centralized msgspec serializer."""


__getattr__, __dir__ = make_host_binder(
    __name__,
    {
        "MsgspecJSONProvider": HostBindingSpec(
            impl_cls=_MsgspecJSONProviderMixin,
            host_module="flask.json.provider",
            host_attr="JSONProvider",
            package="flask",
            doc="Flask ``JSONProvider`` backed by Vertebra's centralized msgspec serializer.",
        ),
    },
    exports=__all__,
)
