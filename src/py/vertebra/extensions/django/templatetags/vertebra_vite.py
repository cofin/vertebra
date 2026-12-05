"""Django template tags (`{% load vertebra_vite %}`) for Vite HMR and asset tags."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from vertebra.extensions.django.vite import get_active_vite_bridge
from vertebra.utils.module_loader import import_optional

__all__ = (
    "register",
    "vite_asset",
    "vite_hmr_client",
)


def _mark_safe(html: str) -> Any:
    """Wrap ``html`` in Django ``mark_safe`` when Django is installed."""
    safestring = import_optional("django.utils.safestring")
    if safestring is not None and hasattr(safestring, "mark_safe"):
        return safestring.mark_safe(html)
    return html


def _extract_csp_nonce(context: Any) -> str | None:
    """Extract Django 6.0 ``request.csp_nonce`` or explicit ``csp_nonce`` from template context."""
    if context is None:
        return None
    request = context.get("request") if isinstance(context, Mapping) or hasattr(context, "get") else None
    if request is not None:
        req_nonce = getattr(request, "csp_nonce", None)
        if req_nonce:
            return str(req_nonce)
    ctx_nonce = context.get("csp_nonce") if isinstance(context, Mapping) or hasattr(context, "get") else None
    return str(ctx_nonce) if ctx_nonce else None


def vite_hmr_client(*, csp_nonce: str | None = None) -> Any:
    """Render the Vite HMR client script tag with an optional CSP nonce."""
    return _mark_safe(get_active_vite_bridge().hmr_client_tag(csp_nonce=csp_nonce))


def vite_asset(entry: str, *, csp_nonce: str | None = None) -> Any:
    """Render Vite module script and CSS tags for ``entry`` with an optional CSP nonce."""
    return _mark_safe(get_active_vite_bridge().asset_tags(entry, csp_nonce=csp_nonce))


def _vite_hmr_client_tag(context: Any) -> Any:
    """Django template tag wrapper forwarding ``request.csp_nonce`` to ``vite_hmr_client``."""
    return vite_hmr_client(csp_nonce=_extract_csp_nonce(context))


def _vite_asset_tag(context: Any, entry: str) -> Any:
    """Django template tag wrapper forwarding ``request.csp_nonce`` to ``vite_asset``."""
    return vite_asset(entry, csp_nonce=_extract_csp_nonce(context))


def _build_template_library() -> Any:
    """Create and populate a Django ``template.Library`` when Django is available."""
    django_template = import_optional("django.template")
    if django_template is not None and hasattr(django_template, "Library"):
        lib = django_template.Library()
        lib.simple_tag(_vite_hmr_client_tag, takes_context=True, name="vite_hmr_client")
        lib.simple_tag(_vite_asset_tag, takes_context=True, name="vite_asset")
        return lib
    return None


register = _build_template_library()
