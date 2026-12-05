"""Optional msgspec JSON renderer and parser for django-ninja."""

from __future__ import annotations

import contextlib
from collections.abc import Iterable
from typing import TYPE_CHECKING, Any

import msgspec

from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_json, encode_json_bytes

_ninja_renderers = import_optional("ninja.renderers")
_ninja_parser = import_optional("ninja.parser")

if TYPE_CHECKING:
    _BaseRenderer = object
    _BaseParser = object
else:
    _BaseRenderer = getattr(_ninja_renderers, "BaseRenderer", object) if _ninja_renderers is not None else object
    _BaseParser = getattr(_ninja_parser, "Parser", object) if _ninja_parser is not None else object

__all__ = (
    "NinjaMsgspecParser",
    "NinjaMsgspecRenderer",
    "apply_ninja_acceleration",
)


class NinjaMsgspecRenderer(_BaseRenderer):
    """High-throughput ``django-ninja`` JSON renderer powered by ``msgspec``."""

    media_type: str = "application/json"

    def render(self, request: Any, data: Any, *, response_status: int) -> bytes:
        """Encode ``data`` to UTF-8 JSON bytes."""
        _ = (request, response_status)
        return encode_json_bytes(data)


class NinjaMsgspecParser(_BaseParser):
    """High-throughput ``django-ninja`` JSON body parser powered by ``msgspec``."""

    def parse_body(self, request: Any) -> Any:
        """Decode ``request.body`` with ``msgspec``, raising ``HttpError(400)`` or ``ValueError`` if invalid."""
        raw = getattr(request, "body", b"")
        if not raw:
            return {}
        data = raw.encode("utf-8") if isinstance(raw, str) else bytes(raw)
        try:
            return decode_json(data)
        except msgspec.DecodeError as exc:
            ninja_errors = import_optional("ninja.errors")
            http_error = getattr(ninja_errors, "HttpError", None) if ninja_errors is not None else None
            msg = f"Cannot parse request body: {exc}"
            if http_error is not None:
                raise http_error(400, msg) from exc
            raise ValueError(msg) from exc


def _accelerate_ninja_api(api: Any) -> bool:
    """Attach ``NinjaMsgspecRenderer`` and ``NinjaMsgspecParser`` to a default-configured ``NinjaAPI``."""
    changed = False
    current_renderer = getattr(api, "renderer", None)
    if current_renderer is not None and type(current_renderer).__name__ == "JSONRenderer":
        with contextlib.suppress(AttributeError, TypeError):
            api.renderer = NinjaMsgspecRenderer()
            changed = True
    current_parser = getattr(api, "parser", None)
    if current_parser is not None and type(current_parser).__name__ == "Parser":
        with contextlib.suppress(AttributeError, TypeError):
            api.parser = NinjaMsgspecParser()
            changed = True
    return changed


def _iter_pattern_callbacks(urlpatterns: Iterable[Any]) -> Iterable[Any]:
    """Yield view callbacks recursively from Django URLPattern and URLResolver entries."""
    for item in urlpatterns:
        nested = getattr(item, "url_patterns", None)
        if nested is not None:
            yield from _iter_pattern_callbacks(nested)
            continue
        callback = getattr(item, "callback", None)
        if callback is not None:
            yield callback


def apply_ninja_acceleration(
    *,
    api: Any = None,
    urlpatterns: Iterable[Any] | None = None,
    settings: Any = None,
) -> bool:
    """Swap default ``django-ninja`` JSON renderers and parsers to msgspec implementations."""
    changed = False
    seen_ids: set[int] = set()

    if api is not None and id(api) not in seen_ids:
        seen_ids.add(id(api))
        changed = _accelerate_ninja_api(api) or changed

    if urlpatterns is not None:
        for callback in _iter_pattern_callbacks(urlpatterns):
            owner = getattr(callback, "__self__", None)
            candidate_api = getattr(owner, "api", owner)
            if candidate_api is None or id(candidate_api) in seen_ids:
                continue
            mod_name = getattr(type(candidate_api), "__module__", "") or ""
            if type(candidate_api).__name__ == "NinjaAPI" or mod_name.startswith("ninja."):
                seen_ids.add(id(candidate_api))
                changed = _accelerate_ninja_api(candidate_api) or changed

    if settings is not None and import_optional("ninja") is not None:
        if isinstance(settings, dict):
            if "NINJA_DEFAULT_RENDERER" not in settings:
                settings["NINJA_DEFAULT_RENDERER"] = "vertebra.extensions.django.ninja.NinjaMsgspecRenderer"
                changed = True
        elif not hasattr(settings, "NINJA_DEFAULT_RENDERER"):
            with contextlib.suppress(AttributeError, TypeError):
                settings.NINJA_DEFAULT_RENDERER = "vertebra.extensions.django.ninja.NinjaMsgspecRenderer"
                changed = True

    return changed
