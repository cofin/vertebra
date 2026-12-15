"""Tests for FragmentEngine, ComponentResponse, cycle-safe CSS DFS, island XSS escaping, and vite_fragment."""

import asyncio
from typing import Any, cast

import msgspec
import pytest

from vertebra.build._assets import AssetManifest, ManifestEntry
from vertebra.framework import Vertebra
from vertebra.framework.frontend.fragments import ComponentResponse, FragmentEngine, vite_fragment
from vertebra.framework.frontend.ssr import (
    CircuitBreakerOpenError,
    CircuitState,
    SSRCircuitBreaker,
    SSRConfig,
    SSRResult,
)
from vertebra.framework.frontend.vite import ViteBridge, ViteConfig, clear_vite_bridges, register_vite_bridge
from vertebra.testing import SyncTestClient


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
    def from_config(cls, config: SSRConfig) -> "_SyncStubSSR":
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
    def from_config(cls, config: SSRConfig) -> "_AsyncStubSSR":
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

    with SyncTestClient(app) as client:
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


@pytest.mark.parametrize(
    "bad_attr",
    [
        "",
        "data x",
        "a=b",
        "a>b",
        "a/b",
        'a"b',
        "a'b",
        "1invalid",
        "data-ok\n",
    ],
    ids=[
        "empty",
        "space",
        "equals",
        "gt",
        "slash",
        "double-quote",
        "single-quote",
        "leading-digit",
        "trailing-newline",
    ],
)
@pytest.mark.anyio
async def test_fragment_engine_rejects_invalid_extra_attr_names(bad_attr: str) -> None:
    """FragmentEngine rejects malformed HTML attribute names in extra_attrs for sync and async renders."""
    engine = FragmentEngine()
    with pytest.raises(ValueError, match="Invalid HTML attribute name"):
        engine.render_fragment_sync("Widget", mode="island", include_css=False, extra_attrs={bad_attr: "1"})
    with pytest.raises(ValueError, match="Invalid HTML attribute name"):
        await engine.render_fragment("Widget", mode="island", include_css=False, extra_attrs={bad_attr: "1"})


@pytest.mark.anyio
async def test_fragment_engine_cancelled_half_open_probe_does_not_wedge_breaker() -> None:
    """Cancelling an in-flight HALF_OPEN fragment SSR render releases the probe slot in both async and sync paths."""
    now = [10.0]
    probe_started = asyncio.Event()
    release_probe = asyncio.Event()

    class _CancellableFragmentSSR:
        def __init__(self) -> None:
            self.calls = 0

        async def render(self, page: dict[str, Any]) -> SSRResult:
            self.calls += 1
            if self.calls == 1:
                raise RuntimeError("initial fragment failure")
            if self.calls == 2:
                probe_started.set()
                await release_probe.wait()
            return SSRResult(body=f"<article>ok:{page['component']}</article>")

        def invalidate(self, paths: list[str] | None = None) -> None:
            _ = paths

        def stop(self) -> None:
            return None

        @classmethod
        def from_config(cls, config: SSRConfig) -> "_CancellableFragmentSSR":
            _ = config
            return cls()

    def _state(cb: SSRCircuitBreaker) -> CircuitState:
        return cb.state

    def _can_execute(cb: SSRCircuitBreaker) -> bool:
        return cb.can_execute

    breaker = SSRCircuitBreaker(failure_threshold=1, reset_timeout=5.0, clock=lambda: now[0])
    engine = FragmentEngine(ssr_client=_CancellableFragmentSSR(), circuit_breaker=breaker, fallback_to_csr=True)

    first = await engine.render_fragment("Widget", mode="static", include_css=False)
    assert first == ""
    assert _state(breaker) is CircuitState.OPEN

    now[0] = 20.0
    assert _state(breaker) is CircuitState.HALF_OPEN
    probe_task = asyncio.create_task(engine.render_fragment("Widget", mode="static", include_css=False))
    await probe_started.wait()
    probe_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await probe_task

    assert _state(breaker) is CircuitState.OPEN
    assert breaker._half_open_probe_in_flight is False

    now[0] = 30.0
    assert _can_execute(breaker) is True
    recovered = await engine.render_fragment("Widget", mode="static", include_css=False)
    assert recovered == "<article>ok:Widget</article>"
    assert _state(breaker) is CircuitState.CLOSED

    class _BaseExcError(BaseException):
        pass

    class _BaseExcSyncFragmentSSR(_SyncStubSSR):
        def render(self, page: dict[str, Any]) -> SSRResult:
            _ = page
            raise _BaseExcError("sync interrupted")

    sync_breaker = SSRCircuitBreaker(failure_threshold=1, reset_timeout=5.0, clock=lambda: now[0])
    sync_breaker.record_failure()
    now[0] = 40.0
    assert _state(sync_breaker) is CircuitState.HALF_OPEN
    sync_engine = FragmentEngine(
        ssr_client=_BaseExcSyncFragmentSSR(),
        circuit_breaker=sync_breaker,
        fallback_to_csr=True,
    )
    with pytest.raises(_BaseExcError, match="sync interrupted"):
        sync_engine.render_fragment_sync("Widget", mode="static", include_css=False)

    assert _state(sync_breaker) is CircuitState.OPEN
    assert sync_breaker._half_open_probe_in_flight is False
    now[0] = 50.0
    assert _can_execute(sync_breaker) is True
