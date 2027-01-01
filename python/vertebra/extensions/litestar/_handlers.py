"""Litestar v2/v3 handler, layer, plugin, and codec introspection helpers."""

import functools
import logging
import threading
from collections.abc import Iterable, Mapping
from typing import Any

from vertebra.extensions.litestar._compat import (
    get_litestar_exception_cls,
    is_empty_sentinel,
    resolve_handler_attr,
    supports_v2_layer_resolution,
)
from vertebra.typing import Empty
from vertebra.utils.module_loader import import_optional

__all__ = (
    "handler_has_custom_response_metadata",
    "handler_has_dependencies_or_dto",
    "has_lifecycle_hook",
    "is_debug_or_pdb_enabled",
    "iter_app_plugins",
    "resolve_max_body_size",
    "resolve_sync_to_thread",
)

_logger = logging.getLogger(__name__)
_DEFAULT_CODECS_LOCK = threading.Lock()
_DEFAULT_LITESTAR_CODECS: tuple[Mapping[Any, Any], tuple[Any, ...]] | None = None


def has_lifecycle_hook(handler: Any, app: Any, attr_name: str, resolve_name: str) -> bool:
    """Return True when the handler, its ownership layers, or the app defines the lifecycle hook."""
    if supports_v2_layer_resolution(handler):
        resolve_fn = getattr(handler, resolve_name, None)
        if callable(resolve_fn):
            val = resolve_fn()
            return not is_empty_sentinel(val) and bool(val)
        for layer in getattr(handler, "ownership_layers", ()) or ():
            layer_val = getattr(layer, attr_name, None)
            if not is_empty_sentinel(layer_val) and bool(layer_val):
                return True
    raw = getattr(handler, attr_name, None)
    if not is_empty_sentinel(raw) and bool(raw):
        return True
    if app is not None:
        app_val = getattr(app, attr_name, None)
        return not is_empty_sentinel(app_val) and bool(app_val)
    return False


def resolve_max_body_size(handler: Any, app: Any) -> int | None:
    """Resolve the effective request_max_body_size from handler layers or app."""
    if hasattr(handler, "request_max_body_size"):
        raw = handler.request_max_body_size
        if raw is None:
            return None
        if not is_empty_sentinel(raw) and isinstance(raw, int):
            return raw
    if supports_v2_layer_resolution(handler):
        resolve_fn = getattr(handler, "resolve_request_max_body_size", None)
        if callable(resolve_fn):
            resolved = resolve_fn()
            if resolved is None:
                return None
            if not is_empty_sentinel(resolved) and isinstance(resolved, int):
                return resolved
    if app is not None and hasattr(app, "request_max_body_size"):
        app_max = app.request_max_body_size
        if app_max is None:
            return None
        if not is_empty_sentinel(app_max) and isinstance(app_max, int):
            return app_max
    return None


def resolve_sync_to_thread(handler: Any) -> bool:
    """Resolve whether a synchronous handler should execute in a worker thread."""
    raw = getattr(handler, "sync_to_thread", Empty)
    if not is_empty_sentinel(raw):
        return bool(raw)
    if supports_v2_layer_resolution(handler):
        resolve_fn = getattr(handler, "resolve_sync_to_thread", None)
        if callable(resolve_fn):
            resolved = resolve_fn()
            if not is_empty_sentinel(resolved):
                return bool(resolved)
    raw_fn = getattr(handler, "fn", None)
    unwrapped_fn = getattr(raw_fn, "value", raw_fn)
    unwrapped_type = type(unwrapped_fn)
    return unwrapped_type.__name__ == "AsyncCallable" and unwrapped_type.__module__.startswith("litestar.")


def is_debug_or_pdb_enabled(app: Any) -> bool:
    """Return True when the Litestar application enables debug or pdb_on_exception."""
    if app is None:
        return False
    return bool(getattr(app, "debug", False) or getattr(app, "pdb_on_exception", False))


def iter_app_plugins(app: Any) -> tuple[Any, ...]:
    """Return a tuple of registered plugins from a Litestar v2 or v3 application."""
    raw_plugins = getattr(app, "plugins", None)
    if raw_plugins is None:
        return ()
    for attr in ("plugins", "_plugins"):
        seq = getattr(raw_plugins, attr, None)
        if seq is not None:
            return tuple(seq)
    if isinstance(raw_plugins, Iterable):
        return tuple(raw_plugins)
    return ()


def handler_has_dependencies_or_dto(handler: Any) -> bool:
    """Return True when the handler declares dependencies or data/return DTOs."""
    setup = getattr(handler, "_injection_setup", None)
    if setup is not None and getattr(setup, "fn_has_dependencies_to_resolve", False):
        return True
    exc_cls = get_litestar_exception_cls()
    try:
        deps = resolve_handler_attr(handler, "dependencies", "resolve_dependencies", default=None)
    except BaseException as exc:
        if exc_cls is None or not isinstance(exc, exc_cls):
            raise
        deps = None
    if not is_empty_sentinel(deps) and bool(deps):
        return True

    for dto_attrs, resolve_attr in (
        (("dto", "data_dto"), "resolve_data_dto"),
        (("return_dto",), "resolve_return_dto"),
    ):
        try:
            dto_val = resolve_handler_attr(handler, dto_attrs, resolve_attr, default=None)
        except BaseException as exc:
            if exc_cls is None or not isinstance(exc, exc_cls):
                raise
            dto_val = None
        if not is_empty_sentinel(dto_val):
            return True
    return False


def handler_has_custom_response_metadata(handler: Any) -> bool:
    """Return True when the handler or its layers define custom headers, cookies, codecs, or response class."""
    v2_layers = supports_v2_layer_resolution(handler)
    for attr_name, resolve_name in (
        ("response_headers", "resolve_response_headers"),
        ("response_cookies", "resolve_response_cookies"),
    ):
        if v2_layers:
            resolve_fn = getattr(handler, resolve_name, None)
            if callable(resolve_fn):
                resolved_val = resolve_fn()
                if not is_empty_sentinel(resolved_val) and bool(resolved_val):
                    return True
                continue
            for layer in getattr(handler, "ownership_layers", ()) or ():
                layer_val = getattr(layer, attr_name, None)
                if not is_empty_sentinel(layer_val) and bool(layer_val):
                    return True
        raw_val = getattr(handler, attr_name, None)
        if not is_empty_sentinel(raw_val) and bool(raw_val):
            return True

    default_encoders, _default_decoders = _get_default_litestar_codecs()
    for codec_attr, resolve_codec in (
        ("type_encoders", "resolve_type_encoders"),
        ("type_decoders", "resolve_type_decoders"),
    ):
        raw_codec = getattr(handler, codec_attr, None)
        if (
            not is_empty_sentinel(raw_codec)
            and bool(raw_codec)
            and not (codec_attr == "type_encoders" and raw_codec is default_encoders)
            and (v2_layers or _has_custom_litestar_app_codecs(handler, codec_attr))
        ):
            return True
        if resolve_codec in getattr(handler, "__dict__", {}):
            return True
        for layer in getattr(handler, "ownership_layers", ()) or ():
            if layer is not handler:
                if type(layer).__name__ == "Litestar":
                    if _has_custom_litestar_app_codecs(layer, codec_attr):
                        return True
                    continue
                layer_val = getattr(layer, codec_attr, None)
                if not is_empty_sentinel(layer_val) and bool(layer_val):
                    return True
                if resolve_codec in getattr(layer, "__dict__", {}):
                    return True

    for direct_attr in ("etag", "cache_control", "background"):
        val = getattr(handler, direct_attr, None)
        if not is_empty_sentinel(val) and bool(val):
            return True
        if v2_layers:
            for layer in getattr(handler, "ownership_layers", ()) or ():
                layer_val = getattr(layer, direct_attr, None)
                if not is_empty_sentinel(layer_val) and bool(layer_val):
                    return True

    resp_cls = getattr(handler, "response_class", None)
    if v2_layers and is_empty_sentinel(resp_cls):
        resolve_resp_cls = getattr(handler, "resolve_response_class", None)
        if callable(resolve_resp_cls):
            resp_cls = resolve_resp_cls()
        else:
            for layer in reversed(tuple(getattr(handler, "ownership_layers", ()) or ())):
                candidate_cls = getattr(layer, "response_class", None)
                if not is_empty_sentinel(candidate_cls):
                    resp_cls = candidate_cls
                    break
    return bool(not is_empty_sentinel(resp_cls) and getattr(resp_cls, "__name__", "Response") != "Response")


def _get_default_litestar_codecs() -> tuple[Mapping[Any, Any], tuple[Any, ...]]:
    """Return baseline Litestar encoders and decoders without instantiating an app when both defaults exist.

    Litestar 2.25 omits ``DEFAULT_TYPE_DECODERS`` and populates ``app.type_encoders`` via
    plugins separately from ``msgspec_hooks.DEFAULT_TYPE_ENCODERS``, so both module constants
    must be present before skipping the cached ``Litestar()`` inspection fallback.
    """
    global _DEFAULT_LITESTAR_CODECS
    cached = _DEFAULT_LITESTAR_CODECS
    if cached is not None:
        return cached
    with _DEFAULT_CODECS_LOCK:
        cached = _DEFAULT_LITESTAR_CODECS
        if cached is not None:
            return cached
        msgspec_hooks_mod = import_optional("litestar.serialization.msgspec_hooks")
        serialization_mod = import_optional("litestar.serialization")
        default_encoders = getattr(msgspec_hooks_mod, "DEFAULT_TYPE_ENCODERS", None)
        if default_encoders is None:
            default_encoders = getattr(serialization_mod, "DEFAULT_TYPE_ENCODERS", None)
        default_decoders = getattr(msgspec_hooks_mod, "DEFAULT_TYPE_DECODERS", None)
        if default_decoders is None:
            default_decoders = getattr(serialization_mod, "DEFAULT_TYPE_DECODERS", None)
        if isinstance(default_encoders, Mapping) and default_decoders is not None:
            _DEFAULT_LITESTAR_CODECS = (default_encoders, tuple(default_decoders))
            return _DEFAULT_LITESTAR_CODECS
        litestar_mod = import_optional("litestar")
        if litestar_mod is None or not hasattr(litestar_mod, "Litestar"):
            _DEFAULT_LITESTAR_CODECS = ({}, ())
            return _DEFAULT_LITESTAR_CODECS
        try:
            baseline = litestar_mod.Litestar()
            raw_encoders = getattr(baseline, "type_encoders", None)
            encoders: Mapping[Any, Any] = raw_encoders if isinstance(raw_encoders, Mapping) else {}
            decoders = tuple(getattr(baseline, "type_decoders", None) or ())
        except Exception:
            _logger.debug("Failed to inspect default Litestar codecs", exc_info=True)
            encoders, decoders = {}, ()
        _DEFAULT_LITESTAR_CODECS = (encoders, decoders)
        return _DEFAULT_LITESTAR_CODECS


def _callable_identity(fn: Any) -> Any:
    """Normalize plain functions, lambdas, and ``functools.partial`` callables for structural comparison."""
    if isinstance(fn, functools.partial):
        return (
            "partial",
            _callable_identity(fn.func),
            fn.args,
            tuple(sorted((fn.keywords or {}).items())),
        )
    code = getattr(fn, "__code__", None)
    if code is not None:
        return ("code", getattr(fn, "__module__", ""), getattr(fn, "__qualname__", ""), code)
    return ("obj", fn)


def _has_custom_litestar_app_codecs(layer: Any, codec_attr: str) -> bool:
    default_encoders, default_decoders = _get_default_litestar_codecs()
    if codec_attr == "type_decoders":
        raw_decoders = getattr(layer, "type_decoders", None)
        if not raw_decoders or raw_decoders is default_decoders:
            return False
        decoders: tuple[Any, ...] = tuple(raw_decoders)
        default_identities = {
            (_callable_identity(item[0]), _callable_identity(item[1]))
            if isinstance(item, tuple) and len(item) == 2
            else _callable_identity(item)
            for item in default_decoders
        }
        for actual in decoders:
            actual_id = (
                (_callable_identity(actual[0]), _callable_identity(actual[1]))
                if isinstance(actual, tuple) and len(actual) == 2
                else _callable_identity(actual)
            )
            if actual_id not in default_identities:
                return True
        return False
    encoders = getattr(layer, "type_encoders", None) or {}
    if not encoders or encoders is default_encoders:
        return False
    if not isinstance(encoders, Mapping):
        return True
    for key, fn in encoders.items():
        if key not in default_encoders:
            return True
        if _callable_identity(fn) != _callable_identity(default_encoders[key]):
            return True
    return False
