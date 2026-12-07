"""Tests for FragmentEngine, ComponentResponse, cycle-safe CSS DFS, island XSS escaping, and vite_fragment."""

from __future__ import annotations

from typing import Any, cast

import msgspec
import pytest

from vertebra.build._assets import AssetManifest, ManifestEntry
from vertebra.framework import Vertebra
from vertebra.framework.fragments import ComponentResponse, FragmentEngine, vite_fragment
from vertebra.framework.ssr import CircuitBreakerOpenError, SSRCircuitBreaker, SSRConfig, SSRResult
from vertebra.framework.vite import ViteBridge, ViteConfig, clear_vite_bridges, register_vite_bridge
from vertebra.testing import TestClient


class _CardProps(msgspec.Struct, rename="camel"):
    card_title: str
    is_featured: bool = False


class _SyncStubSSR:
    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail
        self.calls = 0

    def render(self, page: dict[str, Any]) -> SSRResult:
        self.calls += 1
        if self.fail:
            raise RuntimeError("ssr crashed")
        return SSRResult(
            body=f'<section data-ssr="{page["component"]}">{page["props"].get("cardTitle", "ok")}</section>'
        )

    def invalidate(self, paths: list[str] | None = None) -> None:
        _ = paths

    def stop(self) -> None:
        return None

    @classmethod
    def from_config(cls, config: SSRConfig) -> _SyncStubSSR:
        _ = config
        return cls()


class _AsyncStubSSR:
    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail
        self.calls = 0

    async def render(self, page: dict[str, Any]) -> SSRResult:
        self.calls += 1
        if self.fail:
            raise RuntimeError("async ssr crashed")
        return SSRResult(body=f"<article>{page['component']}</article>")

    def invalidate(self, paths: list[str] | None = None) -> None:
        _ = paths

    def stop(self) -> None:
        return None

    @classmethod
    def from_config(cls, config: SSRConfig) -> _AsyncStubSSR:
        _ = config
        return cls()


def _cyclic_manifest() -> AssetManifest:
    return AssetManifest(
        entries={
            "src/Card.tsx": ManifestEntry(
                file="assets/card-aaa11111.js",
                is_entry=True,
                css=("assets/card.css",),
                imports=("src/Button.tsx", "src/Theme.tsx"),
            ),
            "src/Button.tsx": ManifestEntry(
                file="assets/button-bbb22222.js",
                css=("assets/button.css", "assets/shared.css"),
                imports=("src/Card.tsx", "src/Theme.tsx"),
            ),
            "src/Theme.tsx": ManifestEntry(
                file="assets/theme-ccc33333.js",
                css=("assets/shared.css", "assets/theme.css"),
                imports=("src/Button.tsx",),
            ),
        }
    )


def test_fragment_engine_cycle_safe_css_dfs_and_tags() -> None:
    """FragmentEngine resolves transitive CSS URLs in deterministic order without looping on cyclic imports."""
    engine = FragmentEngine(manifest=_cyclic_manifest(), asset_url="/static/build/")
    urls = engine.get_component_css_urls("src/Card.tsx")
    assert urls == (
        "/static/build/assets/card.css",
        "/static/build/assets/button.css",
        "/static/build/assets/shared.css",
        "/static/build/assets/theme.css",
    )

    tags = engine.generate_component_css_tags("src/Card.tsx", csp_nonce='nonce-"1"')
    assert tags.count('<link rel="stylesheet"') == 4
    assert 'nonce="nonce-&quot;1&quot;"' in tags
    assert 'href="/static/build/assets/theme.css"' in tags

    assert engine.get_component_css_urls("src/Missing.tsx") == ()
    assert engine.generate_component_css_tags("src/Missing.tsx") == ""

    dev_engine = FragmentEngine(manifest=_cyclic_manifest(), dev_mode=True)
    assert dev_engine.get_component_css_urls("src/Card.tsx") == ()


def test_fragment_engine_render_sync_static_and_island_with_xss_escaping_and_struct_aliases() -> None:
    """render_fragment_sync preserves msgspec rename= aliases and XSS-escapes embedded JSON in <vertebra-island>."""
    engine = FragmentEngine(
        manifest=_cyclic_manifest(),
        asset_url="/assets/",
        ssr_client=_SyncStubSSR(),
    )
    static_html = engine.render_fragment_sync(
        "src/Card.tsx",
        _CardProps(card_title="Hello", is_featured=True),
        mode="static",
    )
    assert '<link rel="stylesheet" href="/assets/assets/card.css">' in static_html
    assert '<section data-ssr="src/Card.tsx">Hello</section>' in static_html
    assert "<vertebra-island" not in static_html

    island_html = engine.render_fragment_sync(
        "src/Card.tsx",
        {"payload": "</script><script>alert(1)</script>", "amp": "a&b"},
        mode="island",
        include_css=False,
        csp_nonce="abc123",
        element_id="card-1",
        extra_attrs={"data-hydrate": "visible"},
    )
    assert '<link rel="stylesheet"' not in island_html
    assert '<vertebra-island data-component="src/Card.tsx" id="card-1" data-hydrate="visible">' in island_html
    assert "</script><script>alert(1)</script>" not in island_html
    assert "\\u003c/script\\u003e\\u003cscript\\u003ealert(1)\\u003c/script\\u003e" in island_html
    assert "\\u0026" in island_html
    assert '<script type="application/json" data-island-props nonce="abc123">' in island_html

    with pytest.raises(ValueError, match="Unsupported fragment mode"):
        engine.render_fragment_sync("src/Card.tsx", mode=cast("Any", "invalid"))


@pytest.mark.anyio
async def test_fragment_engine_async_render_and_circuit_breaker_fallback_policies() -> None:
    """FragmentEngine consults SSRCircuitBreaker and honors fallback_to_csr in async renders."""
    breaker = SSRCircuitBreaker(failure_threshold=2, reset_timeout=60.0)
    failing_ssr = _AsyncStubSSR(fail=True)
    fallback_engine = FragmentEngine(ssr_client=failing_ssr, circuit_breaker=breaker, fallback_to_csr=True)

    first = await fallback_engine.render_fragment("Widget", {"a": 1}, mode="island", include_css=False)
    second = await fallback_engine.render_fragment("Widget", {"a": 1}, mode="island", include_css=False)
    third = await fallback_engine.render_fragment("Widget", {"a": 1}, mode="island", include_css=False)
    assert failing_ssr.calls == 2
    assert '<vertebra-island data-component="Widget">' in first
    assert '<vertebra-island data-component="Widget">' in second
    assert '<vertebra-island data-component="Widget">' in third

    strict_engine = FragmentEngine(ssr_client=failing_ssr, circuit_breaker=breaker, fallback_to_csr=False)
    with pytest.raises(CircuitBreakerOpenError):
        await strict_engine.render_fragment("Widget", mode="static", include_css=False)

    ok_ssr = _AsyncStubSSR(fail=False)
    breaker.reset()
    ok_engine = FragmentEngine(ssr_client=ok_ssr, circuit_breaker=breaker, fallback_to_csr=False)
    rendered = await ok_engine.render_fragment("Widget", mode="static", include_css=False)
    assert rendered == "<article>Widget</article>"


def test_component_response_fastpath_and_live_test_client() -> None:
    """ComponentResponse serializes HTML responses natively on Vertebra routes."""
    app = Vertebra()

    @app.get("/fragments/card")
    def card_fragment() -> ComponentResponse:
        return ComponentResponse(
            html="<vertebra-island data-component='Card'></vertebra-island>",
            status_code=201,
            headers={"X-Fragment": "card"},
            component="Card",
            mode="island",
        )

    with TestClient(app) as client:
        resp = client.get("/fragments/card")
        assert resp.status_code == 201
        assert resp.headers["content-type"] == "text/html; charset=utf-8"
        assert resp.headers["x-fragment"] == "card"
        assert "<vertebra-island" in resp.text


def test_vite_fragment_uses_active_vite_bridge() -> None:
    """vite_fragment delegates to the registered ViteBridge's FragmentEngine."""
    clear_vite_bridges()
    try:
        bridge = ViteBridge(
            ViteConfig(asset_url="/dist/", dev_mode=False),
            manifest=_cyclic_manifest(),
        )
        register_vite_bridge(bridge, name="shop")
        rendered = vite_fragment("src/Card.tsx", {"price": 99}, mode="island", name="shop")
        assert '<link rel="stylesheet" href="/dist/assets/card.css">' in rendered
        assert '<vertebra-island data-component="src/Card.tsx">' in rendered
        assert '{"price":99}' in rendered
    finally:
        clear_vite_bridges()
