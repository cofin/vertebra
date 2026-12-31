"""Component fragment rendering engine, island hydration wrappers, and HTML fragment responses."""

import html
import inspect
import logging
import re
import sys
from collections.abc import Mapping
from typing import Any, Literal

import msgspec
from msgspec.inspect import is_struct

from vertebra._vertebra import Response
from vertebra.framework.frontend.assets import AssetManifest, escape_html_json
from vertebra.framework.frontend.ssr import (
    AsyncSSRClient,
    CircuitBreakerOpenError,
    SSRCircuitBreaker,
    SSRResult,
    SyncSSRClient,
)
from vertebra.utils.serializers import encode_json

__all__ = (
    "ComponentResponse",
    "FragmentEngine",
    "FragmentMode",
    "vite_fragment",
)

type FragmentMode = Literal["static", "island"]

logger = logging.getLogger("vertebra.fragments")


class ComponentResponse(msgspec.Struct, frozen=True, kw_only=True):
    """Buffered HTML fragment HTTP response produced by a component or island route handler."""

    html: str
    """Rendered HTML markup returned in the response body."""
    status_code: int = 200
    """HTTP status code emitted for the fragment response."""
    headers: dict[str, str] = msgspec.field(default_factory=dict)
    """Additional HTTP headers merged onto the fragment response."""
    component: str = ""
    """Optional frontend component identifier associated with this fragment."""
    mode: FragmentMode = "static"
    """Rendering mode used to produce the fragment (``static`` or ``island``)."""

    def to_headers(self) -> dict[str, str]:
        """Build the final HTTP response headers ensuring a UTF-8 HTML Content-Type."""
        merged: dict[str, tuple[str, str]] = {"content-type": ("Content-Type", "text/html; charset=utf-8")}
        for name, value in self.headers.items():
            merged[name.lower()] = (name, value)
        return dict(merged.values())

    def to_fastpath_tuple(self) -> tuple[int, list[tuple[bytes, bytes]], bytes | memoryview]:
        """Serialize into the ``(status, headers, body)`` tuple submitted on Vertebra's fast path."""
        header_pairs = [(k.encode("latin-1"), v.encode("latin-1")) for k, v in self.to_headers().items()]
        return (self.status_code, header_pairs, self.html.encode("utf-8"))

    def to_response(self) -> Response:
        """Materialize a native ``Response`` object carrying the rendered HTML fragment."""
        return Response(
            status=self.status_code,
            body=self.html.encode("utf-8"),
            headers=self.to_headers(),
        )


class FragmentEngine:
    """Renders Vite-backed HTML fragments and interactive ``<vertebra-island>`` hydration islands."""

    __slots__ = (
        "_asset_url",
        "_circuit_breaker",
        "_dev_mode",
        "_dev_server_url",
        "_fallback_to_csr",
        "_manifest",
        "_ssr_client",
    )

    def __init__(
        self,
        *,
        manifest: AssetManifest | None = None,
        asset_url: str = "/static/build/",
        dev_mode: bool = False,
        dev_server_url: str = "http://localhost:5173",
        ssr_client: AsyncSSRClient | SyncSSRClient | None = None,
        circuit_breaker: SSRCircuitBreaker | None = None,
        fallback_to_csr: bool = True,
    ) -> None:
        """Initialize the fragment engine with optional manifest, SSR client, and circuit breaker."""
        self._manifest: AssetManifest | None = manifest
        self._asset_url: str = asset_url
        self._dev_mode: bool = dev_mode
        self._dev_server_url: str = dev_server_url
        self._ssr_client: AsyncSSRClient | SyncSSRClient | None = ssr_client
        self._circuit_breaker: SSRCircuitBreaker | None = circuit_breaker
        self._fallback_to_csr: bool = fallback_to_csr

    @property
    def manifest(self) -> AssetManifest | None:
        """Loaded ``AssetManifest`` used for transitive CSS resolution, or None."""
        return self._manifest

    @property
    def ssr_client(self) -> AsyncSSRClient | SyncSSRClient | None:
        """Configured SSR client used to pre-render fragment HTML, or None."""
        return self._ssr_client

    @property
    def circuit_breaker(self) -> SSRCircuitBreaker | None:
        """Optional ``SSRCircuitBreaker`` guarding fragment SSR calls."""
        return self._circuit_breaker

    def get_component_css_urls(self, component: str) -> tuple[str, ...]:
        """Return deduplicated transitive CSS asset URLs for ``component`` using cycle-safe DFS."""
        if self._dev_mode or self._manifest is None or not self._manifest.entries:
            return ()

        stripped = component.strip()
        clean = stripped.lstrip("/")
        if not clean:
            return ()

        entries = self._manifest.entries
        root_key = stripped if stripped in entries else clean
        if root_key not in entries:
            return ()

        prefix = self._asset_url.rstrip("/")
        visited: set[str] = set()
        css_seen: dict[str, None] = {}

        def _dfs(entry_key: str) -> None:
            if entry_key in visited:
                return
            visited.add(entry_key)
            entry = entries.get(entry_key)
            if entry is None:
                return
            for css_file in entry.css:
                css_seen.setdefault(f"{prefix}/{css_file.lstrip('/')}", None)
            for imported_key in entry.imports:
                _dfs(imported_key)

        _dfs(root_key)
        return tuple(css_seen)

    def generate_component_css_tags(
        self,
        component: str,
        *,
        csp_nonce: str | None = None,
        crossorigin: str | None = None,
    ) -> str:
        """Return ``<link rel="stylesheet">`` tags for ``component`` and its transitive imports."""
        urls = self.get_component_css_urls(component)
        if not urls:
            return ""
        prefix = self._asset_url.rstrip("/")
        entries = self._manifest.entries if self._manifest is not None else {}
        entries_by_file = {entry.file: entry for entry in entries.values()}
        nonce_attr = f' nonce="{html.escape(csp_nonce, quote=True)}"' if csp_nonce else ""
        tags: list[str] = []
        for url in urls:
            rel_file = url[len(prefix) + 1 :] if prefix and url.startswith(f"{prefix}/") else url.lstrip("/")
            css_entry = entries.get(rel_file) or entries_by_file.get(rel_file)
            sri = css_entry.integrity if css_entry is not None else None
            raw_cors = (
                css_entry.crossorigin if (css_entry is not None and css_entry.crossorigin is not None) else crossorigin
            )
            effective_cors = (
                (raw_cors.strip() or "anonymous") if raw_cors is not None else ("anonymous" if sri else None)
            )
            extra = ""
            if sri:
                extra += f' integrity="{html.escape(sri, quote=True)}"'
            if effective_cors:
                extra += f' crossorigin="{html.escape(effective_cors, quote=True)}"'
            tags.append(f'<link rel="stylesheet" href="{html.escape(url, quote=True)}"{extra}{nonce_attr}>')
        return "\n".join(tags)

    async def render_fragment(
        self,
        component: str,
        props: Mapping[str, Any] | msgspec.Struct | None = None,
        *,
        mode: FragmentMode = "static",
        include_css: bool = True,
        csp_nonce: str | None = None,
        element_id: str | None = None,
        extra_attrs: Mapping[str, str] | None = None,
    ) -> str:
        """Render a component fragment asynchronously in ``static`` or ``island`` mode."""
        _validate_fragment_mode(mode)
        _validate_extra_attrs(extra_attrs)
        normalized_props = _normalize_fragment_props(props)
        inner_html = await self._render_ssr_async(component, normalized_props)
        return self._format_fragment_output(
            component=component,
            props=normalized_props,
            inner_html=inner_html,
            mode=mode,
            include_css=include_css,
            csp_nonce=csp_nonce,
            element_id=element_id,
            extra_attrs=extra_attrs,
        )

    def render_fragment_sync(
        self,
        component: str,
        props: Mapping[str, Any] | msgspec.Struct | None = None,
        *,
        mode: FragmentMode = "static",
        include_css: bool = True,
        csp_nonce: str | None = None,
        element_id: str | None = None,
        extra_attrs: Mapping[str, str] | None = None,
    ) -> str:
        """Render a component fragment synchronously in ``static`` or ``island`` mode."""
        _validate_fragment_mode(mode)
        _validate_extra_attrs(extra_attrs)
        normalized_props = _normalize_fragment_props(props)
        inner_html = self._render_ssr_sync(component, normalized_props)
        return self._format_fragment_output(
            component=component,
            props=normalized_props,
            inner_html=inner_html,
            mode=mode,
            include_css=include_css,
            csp_nonce=csp_nonce,
            element_id=element_id,
            extra_attrs=extra_attrs,
        )

    async def _render_ssr_async(self, component: str, props: dict[str, Any]) -> str:
        if self._ssr_client is None:
            return ""
        breaker = self._circuit_breaker
        if breaker is not None and not breaker.allow_request():
            if self._fallback_to_csr:
                logger.warning("Fragment SSR circuit breaker is open for %s; falling back to empty markup", component)
                return ""
            raise CircuitBreakerOpenError(f"Fragment SSR circuit breaker is open for {component}")
        payload = {"component": component, "props": props}
        recorded = False
        try:
            render_fn = self._ssr_client.render
            if inspect.iscoroutinefunction(render_fn):
                res = await render_fn(payload)
            else:
                raw = render_fn(payload)
                res = await raw if inspect.isawaitable(raw) else raw
            if breaker is not None:
                breaker.record_success()
                recorded = True
            return _extract_ssr_html(res)
        except Exception:
            if breaker is not None:
                breaker.record_failure()
                recorded = True
            if self._fallback_to_csr:
                logger.warning(
                    "Fragment SSR render failed for %s; falling back to empty markup", component, exc_info=True
                )
                return ""
            raise
        finally:
            if breaker is not None and not recorded:
                breaker.record_failure()

    def _render_ssr_sync(self, component: str, props: dict[str, Any]) -> str:
        if self._ssr_client is None:
            return ""
        render_fn = self._ssr_client.render
        if inspect.iscoroutinefunction(render_fn):
            if self._fallback_to_csr:
                logger.warning("Async SSR client cannot run in render_fragment_sync(%s); falling back", component)
                return ""
            msg = "Async SSR client cannot be invoked from render_fragment_sync(); use await render_fragment()"
            raise TypeError(msg)
        breaker = self._circuit_breaker
        if breaker is not None and not breaker.allow_request():
            if self._fallback_to_csr:
                logger.warning("Fragment SSR circuit breaker is open for %s; falling back to empty markup", component)
                return ""
            raise CircuitBreakerOpenError(f"Fragment SSR circuit breaker is open for {component}")
        payload = {"component": component, "props": props}
        recorded = False
        try:
            res = render_fn(payload)
            if breaker is not None:
                breaker.record_success()
                recorded = True
            return _extract_ssr_html(res)
        except Exception:
            if breaker is not None:
                breaker.record_failure()
                recorded = True
            if self._fallback_to_csr:
                logger.warning(
                    "Fragment SSR render failed for %s; falling back to empty markup", component, exc_info=True
                )
                return ""
            raise
        finally:
            if breaker is not None and not recorded:
                breaker.record_failure()

    def _format_fragment_output(
        self,
        *,
        component: str,
        props: dict[str, Any],
        inner_html: str,
        mode: FragmentMode,
        include_css: bool,
        csp_nonce: str | None,
        element_id: str | None,
        extra_attrs: Mapping[str, str] | None,
    ) -> str:
        css_html = self.generate_component_css_tags(component, csp_nonce=csp_nonce) if include_css else ""
        if mode == "static":
            body_html = inner_html
        else:
            attrs: list[str] = [f'data-component="{html.escape(component, quote=True)}"']
            if element_id:
                attrs.append(f'id="{html.escape(element_id, quote=True)}"')
            if extra_attrs:
                for attr_name, attr_val in extra_attrs.items():
                    safe_val = html.escape(attr_val, quote=True)
                    attrs.append(f'{attr_name}="{safe_val}"')
            nonce_attr = f' nonce="{html.escape(csp_nonce, quote=True)}"' if csp_nonce else ""
            escaped_props = escape_html_json(encode_json(props))
            attr_str = " ".join(attrs)
            body_html = (
                f"<vertebra-island {attr_str}>"
                f"{inner_html}"
                f'<script type="application/json" data-island-props{nonce_attr}>{escaped_props}</script>'
                "</vertebra-island>"
            )

        if css_html and body_html:
            return f"{css_html}\n{body_html}"
        return css_html or body_html


def vite_fragment(
    component: str,
    props: Mapping[str, Any] | msgspec.Struct | None = None,
    *,
    mode: FragmentMode = "static",
    include_css: bool = True,
    csp_nonce: str | None = None,
    name: str = "default",
    element_id: str | None = None,
    extra_attrs: Mapping[str, str] | None = None,
) -> str:
    """Render a component fragment synchronously through the active ``ViteBridge``."""
    engine = _resolve_fragment_engine(name)
    return engine.render_fragment_sync(
        component,
        props,
        mode=mode,
        include_css=include_css,
        csp_nonce=csp_nonce,
        element_id=element_id,
        extra_attrs=extra_attrs,
    )


_DEFAULT_FRAGMENT_ENGINE = FragmentEngine()


def _resolve_fragment_engine(name: str) -> FragmentEngine:
    """Resolve the active ``FragmentEngine`` for a named Vite bridge."""
    vite_mod = sys.modules.get("vertebra.framework.frontend.vite")
    getter = getattr(vite_mod, "get_active_vite_bridge", None) if vite_mod is not None else None
    if callable(getter):
        bridge = getter(name)
        engine = getattr(bridge, "fragment_engine", None)
        if isinstance(engine, FragmentEngine):
            return engine
    return _DEFAULT_FRAGMENT_ENGINE


_HTML_ATTR_NAME_RE = re.compile(r"^[A-Za-z_:][A-Za-z0-9_.:-]*$")


def _validate_fragment_mode(mode: str) -> None:
    """Ensure fragment rendering mode is ``static`` or ``island``."""
    if mode not in ("static", "island"):
        msg = f"Unsupported fragment mode {mode!r}; expected 'static' or 'island'"
        raise ValueError(msg)


def _validate_extra_attrs(extra_attrs: Mapping[str, str] | None) -> None:
    """Ensure every custom HTML attribute name matches the valid HTML attribute name grammar."""
    if not extra_attrs:
        return
    for attr_name in extra_attrs:
        if _HTML_ATTR_NAME_RE.fullmatch(attr_name) is None:
            msg = f"Invalid HTML attribute name in extra_attrs: {attr_name!r}"
            raise ValueError(msg)


def _normalize_fragment_props(props: Mapping[str, Any] | msgspec.Struct | None) -> dict[str, Any]:
    """Convert mapping or ``msgspec.Struct`` props into a plain dictionary preserving ``rename=`` aliases."""
    if props is None:
        return {}
    if is_struct(props):
        converted = msgspec.to_builtins(props)
        if not isinstance(converted, dict):
            msg = f"Fragment props struct must serialize to a mapping, got {type(converted).__name__}"
            raise TypeError(msg)
        return converted
    return dict(props)


def _extract_ssr_html(result: Any) -> str:
    """Extract rendered body/HTML string from an ``SSRResult`` or compatible return value."""
    if isinstance(result, SSRResult):
        return result.body or result.html
    if isinstance(result, str):
        return result
    return ""
