"""Tests for the Inertia.js v3 protocol middleware."""

import asyncio
import hashlib
import inspect
import threading
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from typing import Annotated, Any, cast

import msgspec
import pytest

from vertebra._vertebra import Request
from vertebra.framework import Vertebra
from vertebra.framework.di import TypeDependency
from vertebra.framework.frontend.inertia import (
    AsyncInertiaMiddleware,
    DeepMergeProp,
    DeferredProp,
    InertiaConfig,
    InertiaHttpResponse,
    InertiaPlugin,
    InertiaResponse,
    InertiaTypeGenConfig,
    MergeProp,
    OnceProp,
    OptionalProp,
    ScrollProp,
    SyncInertiaMiddleware,
    inertia,
)
from vertebra.framework.frontend.ssr import (
    AsyncSSRClient,
    CircuitBreakerOpenError,
    CircuitState,
    SSRCircuitBreaker,
    SSRConfig,
    SSRPlugin,
    SSRResult,
    SyncSSRClient,
)
from vertebra.server.dispatch.batch import shutdown_worker_executor
from vertebra.server.dispatch.handlers import HandlerSpec, compile_handler_spec
from vertebra.server.responses import _materialize_response
from vertebra.utils.serializers import decode_json


class _TestRequest:
    def __init__(
        self,
        method: str = "GET",
        path: str = "/dashboard",
        headers: dict[str, str] | None = None,
        query_string: str = "",
    ) -> None:
        self.method = method
        self.path = path
        self.headers = headers or {}
        self.query_string = query_string


def _make_request(
    method: str = "GET",
    path: str = "/dashboard",
    headers: dict[str, str] | None = None,
    query_string: str = "",
) -> _TestRequest:
    """Build a Request with the given headers and query string."""
    return _TestRequest(method=method, path=path, headers=headers, query_string=query_string)


class _MockSSRClient:
    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail
        self.last_page: dict[str, Any] | None = None

    def render(self, page: dict[str, Any]) -> SSRResult:
        self.last_page = page
        if self.fail:
            raise ConnectionError("SSR server down")
        return SSRResult(
            head=["<title>SSR Page</title>"],
            body='<div id="app">SSR Content</div>',
        )

    def invalidate(self, paths: list[str] | None = None) -> None:
        _ = paths

    def stop(self) -> None:
        return None

    @staticmethod
    def from_config(config: SSRConfig) -> SyncSSRClient | None:
        _ = config
        return None


def _make_mock_ssr_client(*, fail: bool = False) -> _MockSSRClient:
    """Build a fake SSR client for testing."""
    return _MockSSRClient(fail=fail)


def test_inertia_config_defaults() -> None:
    cfg = InertiaConfig()
    assert cfg.enabled is False
    assert cfg.root_template == "index.html"
    assert cfg.version is None
    assert cfg.ssr is None
    assert cfg.ssr_enabled is False
    assert cfg.shared_data == {}


def test_inertia_config_custom_values() -> None:
    cfg = InertiaConfig(
        enabled=True,
        version="abc123",
        ssr=SSRConfig(),
        shared_data={"app_name": "Test"},
    )
    assert cfg.enabled is True
    assert cfg.version == "abc123"
    assert cfg.ssr_enabled is True
    assert cfg.shared_data == {"app_name": "Test"}


def test_prop_type_helpers_defer_creates_deferred_prop() -> None:
    prop = DeferredProp(lambda: [1, 2, 3], group="stats")
    assert isinstance(prop, DeferredProp)
    assert prop.group == "stats"
    assert prop.once is False
    assert prop.resolver() == [1, 2, 3]


def test_prop_type_helpers_defer_default_group() -> None:
    prop = DeferredProp(lambda: None)
    assert prop.group == "default"


def test_prop_type_helpers_merge_creates_merge_prop() -> None:
    prop = MergeProp(lambda: [1], prepend=True)
    assert isinstance(prop, MergeProp)
    assert prop.prepend is True
    assert prop.resolver() == [1]


def test_prop_type_helpers_deep_merge_creates_deep_merge_prop() -> None:
    prop = DeepMergeProp(lambda: {"a": 1})
    assert isinstance(prop, DeepMergeProp)
    assert prop.resolver() == {"a": 1}


def test_prop_type_helpers_once_creates_once_prop() -> None:
    prop = OnceProp(lambda: "token", expires_in=3600)
    assert isinstance(prop, OnceProp)
    assert prop.expires_in == 3600
    assert prop.resolver() == "token"


def test_prop_type_helpers_scroll_creates_scroll_prop() -> None:
    prop = ScrollProp(list, page_name="page", current_page=2, next_page=3)
    assert isinstance(prop, ScrollProp)
    assert prop.page_name == "page"
    assert prop.current_page == 2
    assert prop.next_page == 3
    assert prop.previous_page is None


def test_prop_type_helpers_optional_creates_optional_prop() -> None:
    prop = OptionalProp(lambda: "lazy")
    assert isinstance(prop, OptionalProp)
    assert prop.resolver() == "lazy"


def test_prop_type_helpers_inertia_convenience() -> None:
    resp = inertia("Pages/Home", {"title": "Home"}, clear_history=True)
    assert isinstance(resp, InertiaResponse)
    assert resp.component == "Pages/Home"
    assert resp.props == {"title": "Home"}
    assert resp.clear_history is True
    assert resp.encrypt_history is False


@pytest.mark.parametrize(
    ("headers", "expected"),
    [
        ({"X-Inertia": "true"}, True),
        ({}, False),
        ({"X-Inertia": "True"}, True),
    ],
    ids=["header-present", "header-absent", "case-insensitive-value"],
)
def test_is_inertia_request(headers: "dict[str, str]", expected: bool) -> None:
    mw = SyncInertiaMiddleware()
    req = _make_request(headers=headers)
    assert mw.is_inertia_request(req) is expected


def test_build_page_object_basic() -> None:
    mw = SyncInertiaMiddleware(InertiaConfig(version="v1"))
    req = _make_request()
    resp = InertiaResponse(component="Pages/Dashboard", props={"count": 42})
    page = mw.build_page_object(req, resp)
    assert page["component"] == "Pages/Dashboard"
    assert page["props"] == {"count": 42}
    assert page["url"] == "/dashboard"
    assert page["version"] == "v1"


def test_build_page_object_encrypt_history_included_when_true() -> None:
    mw = SyncInertiaMiddleware(InertiaConfig(version="v1"))
    req = _make_request()
    resp = InertiaResponse(component="Pages/Secret", encrypt_history=True)
    page = mw.build_page_object(req, resp)
    assert page["encryptHistory"] is True


def test_build_page_object_clear_history_included_when_true() -> None:
    mw = SyncInertiaMiddleware(InertiaConfig(version="v1"))
    req = _make_request()
    resp = InertiaResponse(component="Pages/Logout", clear_history=True)
    page = mw.build_page_object(req, resp)
    assert page["clearHistory"] is True


def test_build_page_object_optional_fields_omitted_when_false() -> None:
    mw = SyncInertiaMiddleware(InertiaConfig(version="v1"))
    req = _make_request()
    resp = InertiaResponse(component="Pages/Home")
    page = mw.build_page_object(req, resp)
    assert "encryptHistory" not in page
    assert "clearHistory" not in page


def test_build_page_object_shared_data_merged_into_props() -> None:
    cfg = InertiaConfig(version="v1", shared_data={"app_name": "Vertebra", "locale": "en"})
    mw = SyncInertiaMiddleware(cfg)
    req = _make_request()
    resp = InertiaResponse(component="Pages/Home", props={"title": "Home"})
    page = mw.build_page_object(req, resp)
    assert page["props"]["app_name"] == "Vertebra"
    assert page["props"]["locale"] == "en"
    assert page["props"]["title"] == "Home"


def test_build_page_object_request_props_override_shared_data() -> None:
    cfg = InertiaConfig(version="v1", shared_data={"locale": "en"})
    mw = SyncInertiaMiddleware(cfg)
    req = _make_request()
    resp = InertiaResponse(component="Pages/Home", props={"locale": "fr"})
    page = mw.build_page_object(req, resp)
    assert page["props"]["locale"] == "fr"


def test_partial_reloads_includes_only_requested_props() -> None:
    mw = SyncInertiaMiddleware(InertiaConfig(version="v1"))
    req = _make_request(
        headers={
            "X-Inertia": "true",
            "X-Inertia-Partial-Component": "Pages/Dashboard",
            "X-Inertia-Partial-Data": "count",
        }
    )
    resp = InertiaResponse(
        component="Pages/Dashboard",
        props={"count": 42, "users": ["alice", "bob"]},
    )
    page = mw.build_page_object(req, resp)
    assert "count" in page["props"]
    assert "users" not in page["props"]


def test_partial_reloads_exclude_removes_props() -> None:
    mw = SyncInertiaMiddleware(InertiaConfig(version="v1"))
    req = _make_request(
        headers={
            "X-Inertia": "true",
            "X-Inertia-Partial-Component": "Pages/Dashboard",
            "X-Inertia-Partial-Except": "users",
        }
    )
    resp = InertiaResponse(
        component="Pages/Dashboard",
        props={"count": 42, "users": ["alice"]},
    )
    page = mw.build_page_object(req, resp)
    assert "count" in page["props"]
    assert "users" not in page["props"]


def test_partial_reloads_wrong_component_includes_all() -> None:
    mw = SyncInertiaMiddleware(InertiaConfig(version="v1"))
    req = _make_request(
        headers={
            "X-Inertia": "true",
            "X-Inertia-Partial-Component": "Pages/Other",
            "X-Inertia-Partial-Data": "count",
        }
    )
    resp = InertiaResponse(
        component="Pages/Dashboard",
        props={"count": 42, "users": ["alice"]},
    )
    page = mw.build_page_object(req, resp)
    assert "count" in page["props"]
    assert "users" in page["props"]


def test_deferred_props_excluded_from_initial_response() -> None:
    mw = SyncInertiaMiddleware(InertiaConfig(version="v1"))
    req = _make_request()
    resp = InertiaResponse(
        component="Pages/Dashboard",
        props={
            "count": 42,
            "stats": DeferredProp(lambda: {"visits": 100}, group="analytics"),
        },
    )
    page = mw.build_page_object(req, resp)
    assert "stats" not in page["props"]
    assert page["deferredProps"] == {"analytics": ["stats"]}


def test_deferred_props_resolved_during_partial_reload() -> None:
    mw = SyncInertiaMiddleware(InertiaConfig(version="v1"))
    req = _make_request(
        headers={
            "X-Inertia": "true",
            "X-Inertia-Partial-Component": "Pages/Dashboard",
            "X-Inertia-Partial-Data": "stats",
        }
    )
    resp = InertiaResponse(
        component="Pages/Dashboard",
        props={
            "count": 42,
            "stats": DeferredProp(lambda: {"visits": 100}),
        },
    )
    page = mw.build_page_object(req, resp)
    assert page["props"]["stats"] == {"visits": 100}


def test_merge_props_metadata_in_page_object() -> None:
    mw = SyncInertiaMiddleware(InertiaConfig(version="v1"))
    req = _make_request()
    resp = InertiaResponse(
        component="Pages/Feed",
        props={"posts": MergeProp(lambda: [{"id": 1}])},
    )
    page = mw.build_page_object(req, resp)
    assert page["props"]["posts"] == [{"id": 1}]
    assert page["mergeProps"] == ["posts"]


def test_merge_props_prepend_metadata() -> None:
    mw = SyncInertiaMiddleware(InertiaConfig(version="v1"))
    req = _make_request()
    resp = InertiaResponse(
        component="Pages/Feed",
        props={"notifications": MergeProp(lambda: [{"id": 1}], prepend=True)},
    )
    page = mw.build_page_object(req, resp)
    assert page["prependProps"] == ["notifications"]


def test_merge_props_deep_merge_metadata() -> None:
    mw = SyncInertiaMiddleware(InertiaConfig(version="v1"))
    req = _make_request()
    resp = InertiaResponse(
        component="Pages/Settings",
        props={"preferences": DeepMergeProp(lambda: {"theme": "dark"})},
    )
    page = mw.build_page_object(req, resp)
    assert page["props"]["preferences"] == {"theme": "dark"}
    assert page["deepMergeProps"] == ["preferences"]


def test_once_props_included_initially() -> None:
    mw = SyncInertiaMiddleware(InertiaConfig(version="v1"))
    req = _make_request()
    resp = InertiaResponse(
        component="Pages/Home",
        props={"token": OnceProp(lambda: "abc123", expires_in=3600)},
    )
    page = mw.build_page_object(req, resp)
    assert page["props"]["token"] == "abc123"
    assert "token" in page["onceProps"]
    assert page["onceProps"]["token"]["expiresAt"] == 3600


def test_once_props_skipped_when_cached() -> None:
    mw = SyncInertiaMiddleware(InertiaConfig(version="v1"))
    req = _make_request(
        headers={
            "X-Inertia-Except-Once-Props": "token",
        }
    )
    resp = InertiaResponse(
        component="Pages/Home",
        props={"token": OnceProp(lambda: "abc123"), "name": "Test"},
    )
    page = mw.build_page_object(req, resp)
    assert "token" not in page["props"]
    assert page["props"]["name"] == "Test"


def test_scroll_props_in_page_object() -> None:
    mw = SyncInertiaMiddleware(InertiaConfig(version="v1"))
    req = _make_request()
    resp = InertiaResponse(
        component="Pages/Feed",
        props={
            "items": ScrollProp(
                lambda: [1, 2, 3],
                current_page=1,
                next_page=2,
            ),
        },
    )
    page = mw.build_page_object(req, resp)
    assert page["props"]["items"] == [1, 2, 3]
    assert page["scrollProps"]["items"]["currentPage"] == 1
    assert page["scrollProps"]["items"]["nextPage"] == 2
    assert page["scrollProps"]["items"]["previousPage"] is None


def test_optional_props_excluded_on_initial_load() -> None:
    mw = SyncInertiaMiddleware(InertiaConfig(version="v1"))
    req = _make_request()
    resp = InertiaResponse(
        component="Pages/Home",
        props={"heavy": OptionalProp(lambda: "expensive"), "name": "Test"},
    )
    page = mw.build_page_object(req, resp)
    assert "heavy" not in page["props"]
    assert page["props"]["name"] == "Test"


def test_optional_props_resolved_during_partial_reload() -> None:
    mw = SyncInertiaMiddleware(InertiaConfig(version="v1"))
    req = _make_request(
        headers={
            "X-Inertia": "true",
            "X-Inertia-Partial-Component": "Pages/Home",
            "X-Inertia-Partial-Data": "heavy",
        }
    )
    resp = InertiaResponse(
        component="Pages/Home",
        props={"heavy": OptionalProp(lambda: "expensive"), "name": "Test"},
    )
    page = mw.build_page_object(req, resp)
    assert page["props"]["heavy"] == "expensive"


def test_version_conflict_mismatch_returns_409() -> None:
    mw = SyncInertiaMiddleware(InertiaConfig(version="v2"))
    req = _make_request(
        headers={
            "X-Inertia": "true",
            "X-Inertia-Version": "v1",
        }
    )
    resp = InertiaResponse(component="Pages/Home")
    result = mw.process(req, resp)
    assert result.status == 409
    assert result.headers.get("X-Inertia-Location") == "/dashboard"


def test_version_conflict_match_no_conflict() -> None:
    mw = SyncInertiaMiddleware(InertiaConfig(version="v1"))
    req = _make_request(
        headers={
            "X-Inertia": "true",
            "X-Inertia-Version": "v1",
        }
    )
    resp = InertiaResponse(component="Pages/Home")
    result = mw.process(req, resp)
    assert result.status == 200


def test_version_conflict_only_on_get() -> None:
    mw = SyncInertiaMiddleware(InertiaConfig(version="v2"))
    req = _make_request(
        method="POST",
        headers={
            "X-Inertia": "true",
            "X-Inertia-Version": "v1",
        },
    )
    resp = InertiaResponse(component="Pages/Home")
    result = mw.process(req, resp)
    assert result.status == 200


def test_json_response_inertia_request_returns_json() -> None:
    mw = SyncInertiaMiddleware(InertiaConfig(version="v1"))
    req = _make_request(headers={"X-Inertia": "true", "X-Inertia-Version": "v1"})
    resp = InertiaResponse(component="Pages/Home", props={"title": "Home"})
    result = mw.process(req, resp)
    assert result.status == 200
    assert result.headers.get("Content-Type") == "application/json"
    assert result.headers.get("X-Inertia") == "true"
    assert result.headers.get("Vary") == "X-Inertia"
    page = decode_json(result.body)
    assert page["component"] == "Pages/Home"
    assert page["props"]["title"] == "Home"
    assert page["version"] == "v1"


def test_html_response_initial_load_returns_html() -> None:
    mw = SyncInertiaMiddleware(InertiaConfig(version="v1"))
    req = _make_request()
    resp = InertiaResponse(component="Pages/Home", props={"title": "Home"})
    result = mw.process(req, resp)
    assert result.status == 200
    assert "text/html" in (result.headers.get("Content-Type") or "")
    html = result.body.decode("utf-8")
    assert '<script data-page="app" type="application/json">' in html
    assert '"component":"Pages/Home"' in html or '"component": "Pages/Home"' in html


def test_html_response_contains_v3_script_tag() -> None:
    mw = SyncInertiaMiddleware(InertiaConfig(version="v1"))
    req = _make_request()
    resp = InertiaResponse(component="Pages/Home")
    result = mw.process(req, resp)
    html = result.body.decode("utf-8")
    assert 'data-page="app"' in html
    assert 'type="application/json"' in html


def test_ssr_integration_renders_head_and_body() -> None:
    client = _make_mock_ssr_client()
    cfg = InertiaConfig(version="v1", ssr=SSRConfig())
    mw = SyncInertiaMiddleware(cfg, ssr_client=client)
    req = _make_request()
    resp = InertiaResponse(component="Pages/Home")
    result = mw.process(req, resp)
    html = result.body.decode("utf-8")
    assert "<title>SSR Page</title>" in html
    assert "SSR Content" in html
    assert client.last_page is not None


def test_ssr_integration_csr_fallback_on_failure() -> None:
    client = _make_mock_ssr_client(fail=True)
    cfg = InertiaConfig(version="v1", ssr=SSRConfig())
    mw = SyncInertiaMiddleware(cfg, ssr_client=client)
    req = _make_request()
    resp = InertiaResponse(component="Pages/Home")
    result = mw.process(req, resp)
    assert result.status == 200
    html = result.body.decode("utf-8")
    assert '<script data-page="app" type="application/json">' in html
    assert "<title>SSR Page</title>" not in html


def test_ssr_integration_not_used_for_inertia_xhr() -> None:
    client = _make_mock_ssr_client()
    cfg = InertiaConfig(version="v1", ssr=SSRConfig())
    mw = SyncInertiaMiddleware(cfg, ssr_client=client)
    req = _make_request(headers={"X-Inertia": "true", "X-Inertia-Version": "v1"})
    resp = InertiaResponse(component="Pages/Home")
    result = mw.process(req, resp)
    assert result.headers.get("Content-Type") == "application/json"
    assert client.last_page is None


def test_error_bag_header_passed_through() -> None:
    """The error bag header is read by resolve_props (via request headers)."""
    mw = SyncInertiaMiddleware(InertiaConfig(version="v1"))
    req = _make_request(headers={"X-Inertia-Error-Bag": "login"})
    resp = InertiaResponse(
        component="Pages/Login",
        props={"errors": {"login": {"email": "required"}}},
    )
    page = mw.build_page_object(req, resp)
    assert page["props"]["errors"]["login"]["email"] == "required"


def test_version_auto_detect_dev_version_when_no_manifest() -> None:
    mw = SyncInertiaMiddleware(InertiaConfig(manifest_path="/nonexistent/manifest.json"))
    assert mw.get_version() == "dev"


def test_version_auto_detect_explicit_version_takes_precedence() -> None:
    mw = SyncInertiaMiddleware(InertiaConfig(version="abc123"))
    assert mw.get_version() == "abc123"


def test_callable_props_resolved() -> None:
    mw = SyncInertiaMiddleware(InertiaConfig(version="v1"))
    req = _make_request()
    resp = InertiaResponse(
        component="Pages/Home",
        props={"timestamp": lambda: 1234567890},
    )
    page = mw.build_page_object(req, resp)
    assert page["props"]["timestamp"] == 1234567890


async def test_async_inertia_middleware_process() -> None:
    class _AsyncMockSSRClient:
        def __init__(self, *, fail: bool = False) -> None:
            self.fail = fail
            self.last_page: dict[str, Any] | None = None

        async def render(self, page: dict[str, Any]) -> SSRResult:
            self.last_page = page
            if self.fail:
                raise ConnectionError("Async SSR server down")
            return SSRResult(
                head=["<title>Async SSR Page</title>"],
                body='<div id="app">Async SSR Content</div>',
            )

        def invalidate(self, paths: list[str] | None = None) -> None:
            _ = paths

        def stop(self) -> None:
            return None

        @staticmethod
        def from_config(config: SSRConfig) -> AsyncSSRClient | None:
            _ = config
            return None

    client = _AsyncMockSSRClient()
    cfg = InertiaConfig(version="v1", ssr=SSRConfig())
    mw = AsyncInertiaMiddleware(cfg, ssr_client=client)

    conflict_req = _make_request(headers={"X-Inertia": "true", "X-Inertia-Version": "v0"})
    conflict_res = await mw.process(conflict_req, InertiaResponse(component="Pages/Home"))
    assert conflict_res.status == 409

    json_req = _make_request(headers={"X-Inertia": "true", "X-Inertia-Version": "v1"})
    json_res = await mw.process(json_req, InertiaResponse(component="Pages/Home", props={"title": "Async"}))
    assert json_res.status == 200
    assert decode_json(json_res.body)["props"]["title"] == "Async"
    page_before_html = client.last_page
    assert page_before_html is None

    html_res = await mw.process(_make_request(), InertiaResponse(component="Pages/Home"))
    html_text = html_res.body.decode("utf-8")
    assert "<title>Async SSR Page</title>" in html_text
    assert "Async SSR Content" in html_text
    assert client.last_page is not None

    fail_mw = AsyncInertiaMiddleware(cfg, ssr_client=_AsyncMockSSRClient(fail=True))
    fallback_res = await fail_mw.process(_make_request(), InertiaResponse(component="Pages/Home"))
    assert fallback_res.status == 200
    assert "<title>Async SSR Page</title>" not in fallback_res.body.decode("utf-8")


async def test_async_inertia_v3_protocol_props_headers_and_resets() -> None:
    """AsyncInertiaMiddleware resolves async callables/iterables, onceProps, reset headers, query strings, and shared_data."""

    async def load_user() -> dict[str, str]:
        return {"name": "Ada"}

    async def stream_events() -> AsyncIterator[str]:
        for item in ("boot", "ready"):
            yield item

    async def load_stats() -> dict[str, int]:
        return {"visits": 42}

    async def direct_coro() -> str:
        return "awaited"

    cfg = InertiaConfig(
        version="v1",
        shared_data={"app_name": "Vertebra", "viewer": lambda: "shared-user"},
    )
    mw = AsyncInertiaMiddleware(cfg)

    initial_req = _make_request(
        path="/dashboard",
        query_string="tab=overview&page=2",
        headers={"x-inertia": "true", "x-inertia-version": "v1"},
    )
    resp = InertiaResponse(
        component="Pages/Dashboard",
        props={
            "user": load_user,
            "events": stream_events,
            "coro": direct_coro(),
            "sync_val": lambda: 7,
            "stats": DeferredProp(load_stats, group="analytics", once=True),
            "token": OnceProp(lambda: "secret-once", expires_in=600),
            "feed": MergeProp(lambda: [1, 2]),
            "alerts": MergeProp(lambda: ["a"], prepend=True),
            "prefs": DeepMergeProp(lambda: {"theme": "dark"}),
        },
    )
    initial_http = await mw.process(initial_req, resp)
    assert initial_http.status == 200
    initial_page = decode_json(initial_http.body)
    assert initial_page["url"] == "/dashboard?tab=overview&page=2"
    assert initial_page["props"]["user"] == {"name": "Ada"}
    assert initial_page["props"]["events"] == ["boot", "ready"]
    assert initial_page["props"]["coro"] == "awaited"
    assert initial_page["props"]["sync_val"] == 7
    assert initial_page["props"]["app_name"] == "Vertebra"
    assert initial_page["props"]["viewer"] == "shared-user"
    assert "stats" not in initial_page["props"]
    assert initial_page["deferredProps"] == {"analytics": ["stats"]}
    assert initial_page["onceProps"] == {
        "stats": {"prop": "stats"},
        "token": {"prop": "token", "expiresAt": 600},
    }
    assert initial_page["mergeProps"] == ["feed"]
    assert initial_page["prependProps"] == ["alerts"]
    assert initial_page["deepMergeProps"] == ["prefs"]
    assert "resetProps" not in initial_page

    partial_req = _make_request(
        path="/dashboard",
        query_string="tab=analytics",
        headers={
            "X-INERTIA": "true",
            "x-inertia-version": "v1",
            "X-INERTIA-PARTIAL-COMPONENT": "Pages/Dashboard",
            "x-inertia-partial-data": "stats,feed,alerts,prefs",
            "X-INERTIA-EXCEPT-ONCE-PROPS": "token",
            "x-inertia-reset": "feed,alerts,prefs,stats",
        },
    )
    partial_resp = InertiaResponse(
        component="Pages/Dashboard",
        props={
            "user": load_user,
            "stats": DeferredProp(load_stats, group="analytics", once=True),
            "token": OnceProp(lambda: "secret-once", expires_in=600),
            "feed": MergeProp(lambda: [3]),
            "alerts": MergeProp(lambda: ["b"], prepend=True),
            "prefs": DeepMergeProp(lambda: {"theme": "light"}),
        },
    )
    partial_http = await mw.process(partial_req, partial_resp)
    partial_page = decode_json(partial_http.body)
    assert partial_page["url"] == "/dashboard?tab=analytics"
    assert partial_page["props"]["stats"] == {"visits": 42}
    assert partial_page["props"]["app_name"] == "Vertebra"
    assert partial_page["props"]["viewer"] == "shared-user"
    assert "user" not in partial_page["props"]
    assert "token" not in partial_page["props"]
    assert "mergeProps" not in partial_page
    assert "prependProps" not in partial_page
    assert "deepMergeProps" not in partial_page
    assert "onceProps" not in partial_page
    assert "resetProps" not in partial_page

    except_deferred_req = _make_request(
        headers={
            "x-inertia": "true",
            "X-INERTIA-PARTIAL-COMPONENT": "Pages/Dashboard",
            "X-INERTIA-PARTIAL-DATA": "stats",
            "X-INERTIA-EXCEPT-ONCE-PROPS": "stats",
        },
    )
    except_http = await mw.process(
        except_deferred_req,
        InertiaResponse(
            component="Pages/Dashboard",
            props={"stats": DeferredProp(load_stats, group="analytics", once=True)},
        ),
    )
    except_page = decode_json(except_http.body)
    assert "stats" not in except_page["props"]
    assert "deferredProps" not in except_page
    assert "onceProps" not in except_page


async def test_inertia_plugin_negotiates_html_json_and_version_conflict_on_vertebra_routes() -> None:
    """InertiaPlugin automatically negotiates InertiaResponse returns from sync and async Vertebra route handlers."""
    plugin = InertiaPlugin(InertiaConfig(version="v2", shared_data={"app": "Vertebra"}))
    app = Vertebra(plugins=[plugin])

    @app.get("/dashboard")
    def dashboard() -> InertiaResponse:
        return inertia("Pages/Dashboard", {"count": 3})

    @app.get("/async-dashboard")
    async def async_dashboard(mw: TypeDependency[AsyncInertiaMiddleware]) -> InertiaResponse:
        assert mw is plugin.async_middleware
        return inertia("Pages/AsyncDashboard", {"ready": True})

    assert app.plugins.get(InertiaPlugin) is plugin
    assert app.dependency_context is not None
    assert app.dependency_context.solve_sync(InertiaConfig).version == "v2"
    assert app.dependency_context.solve_sync(SyncInertiaMiddleware) is plugin.sync_middleware
    assert app.dependency_context.solve_sync(AsyncInertiaMiddleware) is plugin.async_middleware

    dash_id = next(info.handler_id for info in app.handler_index.values() if info.path == "/dashboard")
    dash_spec = compile_handler_spec(app._handlers[dash_id])

    html_resp = _materialize_response(
        dash_spec.invoker(Request.from_parts("GET", "/dashboard", b"")),
        1,
        dash_spec.status_code,
    )
    html_header_map = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in html_resp.headers}
    assert html_resp.status == 200
    assert html_header_map["content-type"] == "text/html; charset=utf-8"
    assert b'data-page="app"' in bytes(html_resp.body)
    assert b"Pages/Dashboard" in bytes(html_resp.body)

    json_resp = _materialize_response(
        dash_spec.invoker(
            Request.from_parts(
                "GET",
                "/dashboard",
                b"",
                headers=[("x-inertia", "true"), ("x-inertia-version", "v2")],
            )
        ),
        2,
        dash_spec.status_code,
    )
    json_header_map = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in json_resp.headers}
    assert json_resp.status == 200
    assert json_header_map["x-inertia"] == "true"
    page_doc = decode_json(bytes(json_resp.body))
    assert page_doc["component"] == "Pages/Dashboard"
    assert page_doc["props"] == {"app": "Vertebra", "count": 3}

    conflict_resp = _materialize_response(
        dash_spec.invoker(
            Request.from_parts(
                "GET",
                "/dashboard",
                b"",
                headers=[("x-inertia", "true"), ("x-inertia-version", "v1")],
            )
        ),
        3,
        dash_spec.status_code,
    )
    conflict_header_map = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in conflict_resp.headers}
    assert conflict_resp.status == 409
    assert conflict_header_map["x-inertia-location"] == "/dashboard"

    async_id = next(info.handler_id for info in app.handler_index.values() if info.path == "/async-dashboard")
    async_spec = compile_handler_spec(app._handlers[async_id])
    async_raw = await async_spec.invoker(
        Request.from_parts(
            "GET",
            "/async-dashboard",
            b"",
            headers=[("x-inertia", "true"), ("x-inertia-version", "v2")],
        )
    )
    async_resp = _materialize_response(async_raw, 4, async_spec.status_code)
    assert async_resp.status == 200
    assert decode_json(bytes(async_resp.body))["component"] == "Pages/AsyncDashboard"


_NO_RETURN_ANNOTATION = object()


class _ThreadRecordingAsyncSSRClient:
    """Asynchronous SSR client double recording the thread that runs each render."""

    def __init__(self) -> None:
        self.render_threads: list[threading.Thread] = []

    async def render(self, page: dict[str, Any]) -> SSRResult:
        self.render_threads.append(threading.current_thread())
        return SSRResult(body=f"<main>async-ssr:{page['component']}</main>")

    def invalidate(self, paths: list[str] | None = None) -> None:
        _ = paths

    def stop(self) -> None:
        return None

    @staticmethod
    def from_config(config: SSRConfig) -> AsyncSSRClient | None:
        _ = config
        return None


def _route_spec(app: Vertebra, path: str) -> HandlerSpec:
    handler_id = next(info.handler_id for info in app.handler_index.values() if info.path == path)
    return compile_handler_spec(app._handlers[handler_id])


def _first_visit_html(app: Vertebra, path: str) -> str:
    """Dispatch a first-visit GET through a synchronous compiled route and return the HTML document."""
    spec = _route_spec(app, path)
    response = _materialize_response(
        spec.invoker(Request.from_parts("GET", path, b"")),
        1,
        spec.status_code,
    )
    assert response.status == 200
    return bytes(response.body).decode("utf-8")


def _page_handler(return_annotation: object) -> Callable[[], Any]:
    """Build a page handler whose return annotation is replaced, or removed for the no-annotation sentinel."""

    def page() -> Any:
        return inertia("Pages/Annotated", {"ok": True})

    if return_annotation is _NO_RETURN_ANNOTATION:
        del page.__annotations__["return"]
    else:
        page.__annotations__["return"] = return_annotation
    return page


@pytest.mark.parametrize("state_key", ["ssr_client", "page_renderer"], ids=["default-state-key", "custom-state-key"])
@pytest.mark.parametrize("ssr_first", [True, False], ids=["ssr-then-inertia", "inertia-then-ssr"])
def test_inertia_plugin_renders_first_visit_through_ssr_plugin_client_in_either_order(
    ssr_first: bool, state_key: str
) -> None:
    """InertiaPlugin adopts the SSRPlugin client for first-visit HTML in either order and under any state key."""
    client = _make_mock_ssr_client()
    inertia_plugin = InertiaPlugin(InertiaConfig(version="v2", ssr=SSRConfig()))
    ssr_plugin = SSRPlugin(client=client, async_mode=False, state_key=state_key)
    app = Vertebra(plugins=[ssr_plugin, inertia_plugin] if ssr_first else [inertia_plugin, ssr_plugin])

    @app.get("/dashboard")
    def dashboard() -> InertiaResponse:
        return inertia("Pages/Dashboard", {"count": 3})

    html = _first_visit_html(app, "/dashboard")
    assert "<title>SSR Page</title>" in html
    assert "SSR Content" in html
    assert client.last_page is not None
    assert client.last_page["component"] == "Pages/Dashboard"


def test_inertia_plugin_keeps_its_own_ssr_client_beside_an_ssr_plugin() -> None:
    """An SSR client passed to InertiaPlugin renders pages even when SSRPlugin registers another client."""
    own_client = _make_mock_ssr_client()
    ssr_plugin_client = _make_mock_ssr_client()
    app = Vertebra(
        plugins=[
            InertiaPlugin(InertiaConfig(version="v2", ssr=SSRConfig()), ssr_client=own_client),
            SSRPlugin(client=ssr_plugin_client, async_mode=False),
        ]
    )

    @app.get("/dashboard")
    def dashboard() -> InertiaResponse:
        return inertia("Pages/Dashboard", {"count": 3})

    assert "SSR Content" in _first_visit_html(app, "/dashboard")
    assert own_client.last_page is not None
    assert ssr_plugin_client.last_page is None


@pytest.mark.parametrize("second_app_has_ssr", [True, False], ids=["second-app-with-ssr", "second-app-without-ssr"])
def test_inertia_plugin_reused_on_second_app_follows_that_apps_ssr_plugin(second_app_has_ssr: bool) -> None:
    """A reused InertiaPlugin renders through the second app's SSR client, or client-side when it has none."""
    plugin = InertiaPlugin(InertiaConfig(version="v2", ssr=SSRConfig()))
    first_client = _make_mock_ssr_client()
    second_client = _make_mock_ssr_client()
    Vertebra(plugins=[plugin, SSRPlugin(client=first_client, async_mode=False)])
    second_app = Vertebra(
        plugins=[plugin, SSRPlugin(client=second_client, async_mode=False)] if second_app_has_ssr else [plugin]
    )

    @second_app.get("/dashboard")
    def dashboard() -> InertiaResponse:
        return inertia("Pages/Dashboard", {"count": 3})

    html = _first_visit_html(second_app, "/dashboard")
    assert ("SSR Content" in html) is second_app_has_ssr
    assert 'data-page="app"' in html
    assert (second_client.last_page is not None) is second_app_has_ssr
    assert first_client.last_page is None


@pytest.mark.parametrize(
    ("sync_to_thread", "handler_on_loop_thread"),
    [pytest.param(True, False, id="sync-to-thread"), pytest.param(False, True, id="inline")],
)
async def test_inertia_plugin_keeps_sync_handler_thread_placement_under_async_ssr(
    sync_to_thread: bool, handler_on_loop_thread: bool
) -> None:
    """With an async SSR client a sync_to_thread handler runs off the event loop and only the render is awaited."""
    client = _ThreadRecordingAsyncSSRClient()
    app = Vertebra(plugins=[InertiaPlugin(InertiaConfig(version="v2", ssr=SSRConfig()), ssr_client=client)])
    handler_threads: list[threading.Thread] = []

    @app.get("/report", sync_to_thread=sync_to_thread)
    def report() -> InertiaResponse:
        handler_threads.append(threading.current_thread())
        return inertia("Pages/Report", {"rows": 2})

    spec = _route_spec(app, "/report")
    loop_thread = threading.current_thread()
    try:
        page = await spec.invoker(Request.from_parts("GET", "/report", b""))
    finally:
        shutdown_worker_executor(wait=True)

    assert spec.is_async is True
    assert [thread is loop_thread for thread in handler_threads] == [handler_on_loop_thread]
    assert client.render_threads == [loop_thread]
    assert isinstance(page, InertiaHttpResponse)
    assert b"<main>async-ssr:Pages/Report</main>" in page.body


def test_inertia_plugin_leaves_json_handler_spec_unwrapped_under_async_ssr() -> None:
    """A handler annotated with a JSON return type keeps its own invoker and thread placement."""
    app = Vertebra(
        plugins=[
            InertiaPlugin(InertiaConfig(version="v2", ssr=SSRConfig()), ssr_client=_ThreadRecordingAsyncSSRClient())
        ]
    )

    @app.get("/health", sync_to_thread=True)
    def health(request: Request) -> dict[str, str]:
        return {"path": request.path}

    spec = _route_spec(app, "/health")
    assert spec.invoker is health
    assert (spec.is_async, spec.sync_to_thread) == (False, True)
    assert spec.invoker(Request.from_parts("GET", "/health", b"")) == {"path": "/health"}


@pytest.mark.parametrize(
    ("return_annotation", "negotiated"),
    [
        pytest.param(_NO_RETURN_ANNOTATION, True, id="no-annotation"),
        pytest.param(Any, True, id="any"),
        pytest.param("PageTypeDefinedNowhere", True, id="unresolvable"),
        pytest.param(InertiaResponse, True, id="page-type"),
        pytest.param(InertiaResponse | dict[str, str], True, id="union-with-page-type"),
        pytest.param(Annotated[InertiaResponse, "page"], True, id="annotated-page-type"),
        pytest.param(dict[str, str], False, id="json-dict"),
        pytest.param(dict[str, Any] | None, False, id="union-without-page-type"),
    ],
)
def test_inertia_plugin_negotiates_handlers_whose_return_annotation_allows_a_page(
    return_annotation: object, negotiated: bool
) -> None:
    """Handlers are negotiated unless their return annotation rules out InertiaResponse."""
    app = Vertebra(plugins=[InertiaPlugin(InertiaConfig(version="v2"))])
    app.get("/page")(_page_handler(return_annotation))

    spec = _route_spec(app, "/page")
    raw = spec.invoker(
        Request.from_parts("GET", "/page", b"", headers=[("x-inertia", "true"), ("x-inertia-version", "v2")])
    )

    assert isinstance(raw, InertiaHttpResponse) is negotiated
    assert isinstance(raw, InertiaResponse) is not negotiated
    if negotiated:
        assert raw.headers["X-Inertia"] == "true"
        assert decode_json(raw.body)["component"] == "Pages/Annotated"


def test_inertia_plugin_has_async_ssr_reflects_bound_client() -> None:
    """InertiaPlugin.has_async_ssr reflects whether the active SSR client renders asynchronously."""
    assert InertiaPlugin(InertiaConfig(version="v1")).has_async_ssr is False
    assert (
        InertiaPlugin(InertiaConfig(version="v1", ssr=SSRConfig()), ssr_client=_make_mock_ssr_client()).has_async_ssr
        is False
    )
    assert (
        InertiaPlugin(
            InertiaConfig(version="v1", ssr=SSRConfig()), ssr_client=_ThreadRecordingAsyncSSRClient()
        ).has_async_ssr
        is True
    )


class _CamelProfileProps(msgspec.Struct, rename="camel"):
    user_id: int
    display_name: str
    is_verified: bool = False


def test_inertia_config_validation_redaction_and_type_gen() -> None:
    """InertiaConfig validates sessionless flash_secret, rejects wrappers in static_props, and redacts flash_secret."""
    with pytest.raises(ValueError, match="flash_secret"):
        InertiaConfig(sessionless=True)

    with pytest.raises(ValueError, match="flash_secret"):
        InertiaConfig(sessionless=True, flash_secret="   ")

    for wrapper in (
        DeferredProp(lambda: 1),
        MergeProp(lambda: [1]),
        DeepMergeProp(lambda: {"a": 1}),
        OnceProp(lambda: "x"),
        ScrollProp(list),
        OptionalProp(lambda: "opt"),
    ):
        with pytest.raises(ValueError, match="static_props"):
            InertiaConfig(static_props={"bad": wrapper})

    secret_val = "top-secret-flash-key-999"
    cfg = InertiaConfig(
        enabled=True,
        encrypt_history=True,
        extra_session_page_props=("org_id",),
        shared_page_prop_types={"org_id": str},
        type_gen=InertiaTypeGenConfig(output_path="resources/js/inertia.d.ts"),
        sessionless=True,
        flash_secret=secret_val,
    )
    rendered_repr = repr(cfg)
    assert secret_val not in rendered_repr
    assert "flash_secret=<redacted>" in rendered_repr
    assert cfg.type_gen is not None
    assert cfg.type_gen.output_path == "resources/js/inertia.d.ts"


def test_inertia_response_preserves_msgspec_struct_rename_aliases() -> None:
    """InertiaResponse and inertia() preserve rename= aliases on top-level msgspec.Struct props."""
    props_struct = _CamelProfileProps(user_id=7, display_name="Ada", is_verified=True)
    resp = inertia("Pages/Profile", props_struct)
    assert resp.props == {"userId": 7, "displayName": "Ada", "isVerified": True}

    mw = SyncInertiaMiddleware(InertiaConfig(version="v1"))
    partial_req = _make_request(
        headers={
            "X-Inertia": "true",
            "X-Inertia-Partial-Component": "Pages/Profile",
            "X-Inertia-Partial-Data": "displayName",
        }
    )
    page = mw.build_page_object(partial_req, resp)
    assert page["props"] == {"displayName": "Ada"}


def test_inertia_sync_middleware_consults_ssr_circuit_breaker_and_fallback_to_csr() -> None:
    """SyncInertiaMiddleware opens the SSR circuit breaker on repeated failures and honors fallback_to_csr."""

    class _CountingFailSSR(_MockSSRClient):
        def __init__(self) -> None:
            super().__init__(fail=True)
            self.calls = 0

        def render(self, page: dict[str, Any]) -> SSRResult:
            self.calls += 1
            return super().render(page)

    client = _CountingFailSSR()
    breaker = SSRCircuitBreaker(failure_threshold=2, reset_timeout=60.0)
    cfg = InertiaConfig(version="v1", ssr=SSRConfig(fallback_to_csr=True))
    mw = SyncInertiaMiddleware(cfg, ssr_client=client, circuit_breaker=breaker)

    for _ in range(3):
        result = mw.process(_make_request(), InertiaResponse(component="Pages/Home"))
        assert result.status == 200
    assert client.calls == 2
    assert breaker.state is CircuitState.OPEN

    strict_cfg = InertiaConfig(version="v1", ssr=SSRConfig(fallback_to_csr=False))
    strict_mw = SyncInertiaMiddleware(strict_cfg, ssr_client=client, circuit_breaker=breaker)
    with pytest.raises(CircuitBreakerOpenError):
        strict_mw.process(_make_request(), InertiaResponse(component="Pages/Home"))


async def test_inertia_async_middleware_consults_ssr_circuit_breaker_and_fallback_to_csr() -> None:
    """AsyncInertiaMiddleware consults SSRCircuitBreaker and raises CircuitBreakerOpenError when fallback_to_csr=False."""

    class _AsyncFailingSSR:
        def __init__(self) -> None:
            self.calls = 0

        async def render(self, page: dict[str, Any]) -> SSRResult:
            _ = page
            self.calls += 1
            raise ConnectionError("ssr offline")

        def invalidate(self, paths: list[str] | None = None) -> None:
            _ = paths

        def stop(self) -> None:
            return None

        @staticmethod
        def from_config(config: SSRConfig) -> AsyncSSRClient | None:
            _ = config
            return None

    client = _AsyncFailingSSR()
    breaker = SSRCircuitBreaker(failure_threshold=1, reset_timeout=60.0)
    fallback_mw = AsyncInertiaMiddleware(
        InertiaConfig(version="v1", ssr=SSRConfig(fallback_to_csr=True)),
        ssr_client=client,
        circuit_breaker=breaker,
    )
    res1 = await fallback_mw.process(_make_request(), InertiaResponse(component="Pages/Home"))
    res2 = await fallback_mw.process(_make_request(), InertiaResponse(component="Pages/Home"))
    assert res1.status == 200
    assert res2.status == 200
    assert client.calls == 1
    assert breaker.state is CircuitState.OPEN

    strict_mw = AsyncInertiaMiddleware(
        InertiaConfig(version="v1", ssr=SSRConfig(fallback_to_csr=False)),
        ssr_client=client,
        circuit_breaker=breaker,
    )
    with pytest.raises(CircuitBreakerOpenError):
        await strict_mw.process(_make_request(), InertiaResponse(component="Pages/Home"))


async def test_inertia_async_middleware_cancelled_half_open_probe_does_not_wedge_breaker() -> None:
    """Cancelling an in-flight HALF_OPEN SSR render releases the probe slot instead of wedging the breaker."""
    now = [100.0]
    probe_started = asyncio.Event()
    release_probe = asyncio.Event()

    class _CancellableAsyncSSR:
        def __init__(self) -> None:
            self.calls = 0

        async def render(self, page: dict[str, Any]) -> SSRResult:
            self.calls += 1
            if self.calls == 1:
                raise ConnectionError("initial failure")
            if self.calls == 2:
                probe_started.set()
                await release_probe.wait()
            return SSRResult(body=f"<main>recovered:{page['component']}</main>")

        def invalidate(self, paths: list[str] | None = None) -> None:
            _ = paths

        def stop(self) -> None:
            return None

        @staticmethod
        def from_config(config: SSRConfig) -> AsyncSSRClient | None:
            _ = config
            return None

    client = _CancellableAsyncSSR()
    breaker = SSRCircuitBreaker(failure_threshold=1, reset_timeout=10.0, clock=lambda: now[0])
    mw = AsyncInertiaMiddleware(
        InertiaConfig(version="v1", ssr=SSRConfig(fallback_to_csr=True)),
        ssr_client=client,
        circuit_breaker=breaker,
    )

    def _state(cb: SSRCircuitBreaker) -> CircuitState:
        return cb.state

    def _can_execute(cb: SSRCircuitBreaker) -> bool:
        return cb.can_execute

    first = await mw.process(_make_request(), InertiaResponse(component="Pages/Home"))
    assert first.status == 200
    assert _state(breaker) is CircuitState.OPEN

    now[0] = 115.0
    assert _state(breaker) is CircuitState.HALF_OPEN
    probe_task = asyncio.create_task(mw.process(_make_request(), InertiaResponse(component="Pages/Home")))
    await probe_started.wait()
    probe_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await probe_task

    assert _state(breaker) is CircuitState.OPEN
    assert breaker._half_open_probe_in_flight is False

    now[0] = 130.0
    assert _state(breaker) is CircuitState.HALF_OPEN
    assert _can_execute(breaker) is True
    recovered = await mw.process(_make_request(), InertiaResponse(component="Pages/Home"))
    assert recovered.status == 200
    assert b"<main>recovered:Pages/Home</main>" in recovered.body
    assert _state(breaker) is CircuitState.CLOSED


def test_inertia_sync_middleware_async_client_and_base_exception_do_not_wedge_half_open_breaker() -> None:
    """SyncInertiaMiddleware checks coroutine render before acquiring HALF_OPEN and releases probe on BaseException."""
    now = [50.0]

    def _state(cb: SSRCircuitBreaker) -> CircuitState:
        return cb.state

    def _can_execute(cb: SSRCircuitBreaker) -> bool:
        return cb.can_execute

    breaker = SSRCircuitBreaker(failure_threshold=1, reset_timeout=10.0, clock=lambda: now[0])
    breaker.record_failure()
    assert _state(breaker) is CircuitState.OPEN

    now[0] = 65.0
    assert _state(breaker) is CircuitState.HALF_OPEN
    async_mw = SyncInertiaMiddleware(
        InertiaConfig(version="v1", ssr=SSRConfig(fallback_to_csr=True)),
        ssr_client=cast("SyncSSRClient", _ThreadRecordingAsyncSSRClient()),
        circuit_breaker=breaker,
    )
    fallback_resp = async_mw.process(_make_request(), InertiaResponse(component="Pages/Home"))
    assert fallback_resp.status == 200
    assert _state(breaker) is CircuitState.HALF_OPEN
    assert _can_execute(breaker) is True

    class _BaseExcError(BaseException):
        pass

    class _BaseExcSyncSSR(_MockSSRClient):
        def render(self, page: dict[str, Any]) -> SSRResult:
            _ = page
            raise _BaseExcError("interrupted")

    base_exc_mw = SyncInertiaMiddleware(
        InertiaConfig(version="v1", ssr=SSRConfig(fallback_to_csr=True)),
        ssr_client=_BaseExcSyncSSR(),
        circuit_breaker=breaker,
    )
    with pytest.raises(_BaseExcError, match="interrupted"):
        base_exc_mw.process(_make_request(), InertiaResponse(component="Pages/Home"))

    assert _state(breaker) is CircuitState.OPEN
    assert breaker._half_open_probe_in_flight is False

    now[0] = 80.0
    assert _can_execute(breaker) is True
    ok_mw = SyncInertiaMiddleware(
        InertiaConfig(version="v1", ssr=SSRConfig(fallback_to_csr=True)),
        ssr_client=_make_mock_ssr_client(),
        circuit_breaker=breaker,
    )
    ok_resp = ok_mw.process(_make_request(), InertiaResponse(component="Pages/Home"))
    assert ok_resp.status == 200
    assert b"SSR Content" in ok_resp.body
    assert _state(breaker) is CircuitState.CLOSED


def test_inertia_manifest_version_caches_by_mtime_and_size_and_invalidates_on_edit(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """get_version() hashes the disk manifest once per (mtime_ns, size) and recomputes on modification."""
    manifest = tmp_path / "manifest.json"
    manifest.write_text('{"src/app.ts": {"file": "assets/app-1.js"}}', encoding="utf-8")

    hash_count = 0
    real_blake2b = hashlib.blake2b

    def _counting_blake2b(*args: Any, **kwargs: Any) -> Any:
        nonlocal hash_count
        hash_count += 1
        return real_blake2b(*args, **kwargs)

    monkeypatch.setattr(hashlib, "blake2b", _counting_blake2b)

    mw = SyncInertiaMiddleware(InertiaConfig(manifest_path=str(manifest)))
    v1 = mw.get_version()
    v2 = mw.get_version()
    assert v1 == v2
    assert v1 != "dev"
    assert hash_count == 1

    manifest.write_text('{"src/app.ts": {"file": "assets/app-222222.js"}}', encoding="utf-8")
    v3 = mw.get_version()
    assert v3 != v1
    assert hash_count == 2


async def test_inertia_aresolve_props_resolves_sequentially_and_closes_remaining_coroutines() -> None:
    """aresolve_props resolves awaitable props sequentially, preserves order, and closes remaining coroutines on error."""
    mw = AsyncInertiaMiddleware(InertiaConfig(version="v1"))
    loop = asyncio.get_running_loop()
    events: list[str] = []

    async def _step(label: str) -> str:
        events.append(f"start:{label}")
        tick: asyncio.Future[None] = loop.create_future()
        loop.call_soon(tick.set_result, None)
        await tick
        events.append(f"end:{label}")
        return label

    resolved, _ = await mw.aresolve_props(
        _make_request(),
        {
            "static_first": 1,
            "a": lambda: _step("A"),
            "b": lambda: _step("B"),
            "c": lambda: _step("C"),
            "static_last": 2,
        },
        "Pages/Home",
    )
    assert list(resolved.keys()) == ["static_first", "a", "b", "c", "static_last"]
    assert resolved == {"static_first": 1, "a": "A", "b": "B", "c": "C", "static_last": 2}
    assert events == ["start:A", "end:A", "start:B", "end:B", "start:C", "end:C"]

    async def _failing() -> str:
        raise ValueError("prop boom")

    trailing_coro = _step("trailing")
    uncalled = False

    def _never_called() -> str:
        nonlocal uncalled
        uncalled = True
        return "nope"

    with pytest.raises(ValueError, match="prop boom"):
        await mw.aresolve_props(
            _make_request(),
            {"ok": lambda: _step("ok"), "bad": _failing, "trailing": trailing_coro, "after": _never_called},
            "Pages/Home",
        )
    assert inspect.getcoroutinestate(trailing_coro) == inspect.CORO_CLOSED
    assert uncalled is False


def test_inertia_compute_manifest_version_skips_open_on_hit_and_refreshes_on_change_or_symlink_swap(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_compute_manifest_version avoids Path.open on stat cache hit and refreshes on file edit or symlink swap."""
    target_a = tmp_path / "manifest-a.json"
    target_b = tmp_path / "manifest-b.json"
    target_a.write_bytes(b'{"app.js":"a-1.js"}')
    target_b.write_bytes(b'{"app.js":"b-2.js"}')
    link = tmp_path / "manifest.json"
    link.symlink_to(target_a)

    open_calls = 0
    orig_open = Path.open
    link_str = str(link.absolute())

    def _counting_open(self: Path, *args: Any, **kwargs: Any) -> Any:
        nonlocal open_calls
        if str(self) == link_str:
            open_calls += 1
        return orig_open(self, *args, **kwargs)

    monkeypatch.setattr(Path, "open", _counting_open)
    mw = SyncInertiaMiddleware(InertiaConfig(manifest_path=str(link)))

    v1 = mw._compute_manifest_version()
    assert v1 == hashlib.blake2b(b'{"app.js":"a-1.js"}', digest_size=4).hexdigest()
    assert open_calls == 1

    assert mw._compute_manifest_version() == v1
    assert open_calls == 1

    target_a.write_bytes(b'{"app.js":"a-updated-longer.js"}')
    v2 = mw._compute_manifest_version()
    assert v2 == hashlib.blake2b(b'{"app.js":"a-updated-longer.js"}', digest_size=4).hexdigest()
    assert v2 != v1
    assert open_calls == 2

    assert mw._compute_manifest_version() == v2
    assert open_calls == 2

    link.unlink()
    link.symlink_to(target_b)
    v3 = mw._compute_manifest_version()
    assert v3 == hashlib.blake2b(b'{"app.js":"b-2.js"}', digest_size=4).hexdigest()
    assert v3 != v2
    assert open_calls == 3
