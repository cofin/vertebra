"""High-throughput msgspec JSONProvider for Flask applications."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import (
    decode_json,
    encode_json,
    encode_json_bytes,
    encode_json_sorted,
    format_json,
)

if TYPE_CHECKING:
    from flask.json.provider import JSONProvider as _BaseJSONProvider
else:
    _provider_mod = import_optional("flask.json.provider")
    _BaseJSONProvider = getattr(_provider_mod, "JSONProvider", None) if _provider_mod is not None else None

__all__ = ("MsgspecJSONProvider",)


class _FallbackJSONProvider:
    """Standalone JSONProvider base used when ``flask`` is not installed."""

    def __init__(self, app: Any) -> None:
        self._app = app

    def _prepare_response_obj(self, args: tuple[Any, ...], kwargs: dict[str, Any]) -> Any:
        if args and kwargs:
            msg = "app.json.response() may not be called with both positional and keyword arguments."
            raise TypeError(msg)
        if not args:
            return kwargs
        if len(args) == 1:
            return args[0]
        return list(args)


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
            sorted_out: str | bytes = encode_json_sorted(obj)
            return sorted_out.decode("utf-8") if isinstance(sorted_out, bytes) else sorted_out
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
            body: bytes | str = format_json(obj, indent=2).encode("utf-8")
        elif self.sort_keys:
            sorted_bytes: str | bytes = encode_json_sorted(obj)
            body = sorted_bytes if isinstance(sorted_bytes, bytes) else sorted_bytes.encode("utf-8")
        else:
            body = encode_json_bytes(obj)
        return app.response_class(body, mimetype=self.mimetype)


if TYPE_CHECKING:

    class MsgspecJSONProvider(_MsgspecJSONProviderMixin, _BaseJSONProvider):
        """Flask ``JSONProvider`` backed by Vertebra's centralized msgspec serializer."""

else:
    _ResolvedProviderBase: type[Any] = _BaseJSONProvider if _BaseJSONProvider is not None else _FallbackJSONProvider

    class MsgspecJSONProvider(_MsgspecJSONProviderMixin, _ResolvedProviderBase):
        """Flask ``JSONProvider`` backed by Vertebra's centralized msgspec serializer."""
