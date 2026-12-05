"""Optional msgspec JSON renderer and parser for Django REST Framework."""

from __future__ import annotations

import contextlib
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

import msgspec

from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_json, encode_json_bytes, format_json

_drf_renderers = import_optional("rest_framework.renderers")
_drf_parsers = import_optional("rest_framework.parsers")

if TYPE_CHECKING:
    _BaseRenderer = object
    _BaseParser = object
else:
    _BaseRenderer = getattr(_drf_renderers, "BaseRenderer", object) if _drf_renderers is not None else object
    _BaseParser = getattr(_drf_parsers, "BaseParser", object) if _drf_parsers is not None else object

__all__ = (
    "MsgspecJSONParser",
    "MsgspecJSONRenderer",
    "apply_drf_acceleration",
)

_RENDERER_IMPORT_PATH = "vertebra.extensions.django.drf.MsgspecJSONRenderer"
_PARSER_IMPORT_PATH = "vertebra.extensions.django.drf.MsgspecJSONParser"
_DEFAULT_DRF_JSON_RENDERER = "rest_framework.renderers.JSONRenderer"
_DEFAULT_DRF_JSON_PARSER = "rest_framework.parsers.JSONParser"


class MsgspecJSONRenderer(_BaseRenderer):
    """High-throughput Django REST Framework JSON renderer powered by ``msgspec``."""

    media_type: str = "application/json"
    format: str = "json"
    charset: str | None = None
    compact: bool = True

    def render(
        self,
        data: Any,
        accepted_media_type: str | None = None,
        renderer_context: Mapping[str, Any] | None = None,
    ) -> bytes:
        """Encode ``data`` as UTF-8 JSON bytes, honoring optional indent from ``renderer_context``."""
        _ = accepted_media_type
        if data is None:
            return b""
        indent = renderer_context.get("indent") if isinstance(renderer_context, Mapping) else None
        if isinstance(indent, int) and indent > 0:
            return format_json(data, indent=indent).encode("utf-8")
        return encode_json_bytes(data)


class MsgspecJSONParser(_BaseParser):
    """High-throughput Django REST Framework JSON parser powered by ``msgspec``."""

    media_type: str = "application/json"

    def parse(
        self,
        stream: Any,
        media_type: str | None = None,
        parser_context: Mapping[str, Any] | None = None,
    ) -> Any:
        """Decode JSON bytes from ``stream`` using ``msgspec``, raising DRF ``ParseError`` when invalid."""
        _ = (media_type, parser_context)
        raw = stream.read() if hasattr(stream, "read") else stream
        if not raw:
            return {}
        data = raw.encode("utf-8") if isinstance(raw, str) else bytes(raw)
        try:
            return decode_json(data)
        except msgspec.DecodeError as exc:
            drf_exceptions = import_optional("rest_framework.exceptions")
            parse_error = getattr(drf_exceptions, "ParseError", None) if drf_exceptions is not None else None
            msg = f"JSON parse error - {exc}"
            if parse_error is not None:
                raise parse_error(msg) from exc
            raise ValueError(msg) from exc


def apply_drf_acceleration(settings: Any) -> bool:
    """Configure ``settings.REST_FRAMEWORK`` to use ``MsgspecJSONRenderer`` and ``MsgspecJSONParser``."""
    if settings is None or import_optional("rest_framework") is None:
        return False
    raw_cfg = (
        settings.get("REST_FRAMEWORK") if isinstance(settings, Mapping) else getattr(settings, "REST_FRAMEWORK", None)
    )
    if raw_cfg is None:
        drf_cfg: dict[str, Any] = {}
    elif isinstance(raw_cfg, Mapping):
        drf_cfg = dict(raw_cfg)
    else:
        return False

    updated = False
    renderers = list(drf_cfg.get("DEFAULT_RENDERER_CLASSES") or (_DEFAULT_DRF_JSON_RENDERER,))
    if _RENDERER_IMPORT_PATH not in renderers:
        replaced = [_RENDERER_IMPORT_PATH if r == _DEFAULT_DRF_JSON_RENDERER else r for r in renderers]
        if _RENDERER_IMPORT_PATH not in replaced:
            replaced.insert(0, _RENDERER_IMPORT_PATH)
        drf_cfg["DEFAULT_RENDERER_CLASSES"] = (
            tuple(replaced)
            if isinstance(raw_cfg, Mapping) and isinstance(raw_cfg.get("DEFAULT_RENDERER_CLASSES"), tuple)
            else replaced
        )
        updated = True

    parsers = list(drf_cfg.get("DEFAULT_PARSER_CLASSES") or (_DEFAULT_DRF_JSON_PARSER,))
    if _PARSER_IMPORT_PATH not in parsers:
        replaced_p = [_PARSER_IMPORT_PATH if p == _DEFAULT_DRF_JSON_PARSER else p for p in parsers]
        if _PARSER_IMPORT_PATH not in replaced_p:
            replaced_p.insert(0, _PARSER_IMPORT_PATH)
        drf_cfg["DEFAULT_PARSER_CLASSES"] = (
            tuple(replaced_p)
            if isinstance(raw_cfg, Mapping) and isinstance(raw_cfg.get("DEFAULT_PARSER_CLASSES"), tuple)
            else replaced_p
        )
        updated = True

    if not updated:
        return False
    if isinstance(settings, dict):
        settings["REST_FRAMEWORK"] = drf_cfg
        return True
    with contextlib.suppress(AttributeError, TypeError):
        target: Any = settings
        target.REST_FRAMEWORK = drf_cfg
        return True
    return False
