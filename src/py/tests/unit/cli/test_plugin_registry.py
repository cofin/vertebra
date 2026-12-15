"""Verify the server lifespan hands every mounted LiveState ticket mount to the ingress."""

import contextlib
import time
from collections.abc import Mapping
from typing import Any

import pytest
from django.apps import apps as django_apps
from django.conf import settings as django_settings
from django.core.handlers.wsgi import WSGIHandler

from vertebra import Vertebra
from vertebra.cli.plugin_registry import (
    _extract_offload_config_json,
    ensure_vertebra_integration,
    enter_app_server_lifespan,
)
from vertebra.framework.realtime.auth import (
    LIVE_STATE_PROTOCOL,
    LiveStateTicketMount,
    RealtimeSession,
    WebViewOriginPolicy,
)
from vertebra.framework.realtime.live import LiveState, LiveStateRoom
from vertebra.framework.security import Principal, SecurityContext
from vertebra.utils.serializers import decode_json, encode_json

REALTIME_MOUNT_FIELDS = {
    "path_prefix",
    "audience",
    "origins",
    "protocols",
    "socket_credentials",
    "cookie_credentials",
    "recheck_ms",
    "max_pending",
    "allow_insecure_loopback",
}


class _Doc(LiveState):
    """A room state for the root-mount ticket grant."""

    title: str = "Draft"


async def _authenticate(_headers: Mapping[str, str]) -> RealtimeSession | None:
    return RealtimeSession(Principal(subject="editor"), time.time() + 60)


async def _resolve(_context: SecurityContext, _topic: str) -> LiveStateRoom | None:
    return None


def _mount(**options: Any) -> LiveStateTicketMount:
    return LiveStateTicketMount(
        audience="it",
        origins=WebViewOriginPolicy(dev_origins=("http://localhost:5173",), allow_credentials=True),
        authenticate=_authenticate,
        resolve_room=_resolve,
        **options,
    )


def test_lifespan_adds_realtime_mounts(monkeypatch: pytest.MonkeyPatch) -> None:
    """The offload JSON carries one entry with exactly the fields the Rust parser reads."""
    monkeypatch.delenv("VERTEBRA_OFFLOAD_CONFIG", raising=False)
    app = Vertebra()
    app.mount(
        "/live",
        _mount(
            socket_authenticate=_authenticate,
            protocols=("app.v2",),
            recheck_seconds=0.2,
            max_pending=128,
            allow_insecure_loopback=True,
        ),
    )
    with enter_app_server_lifespan(app) as offload:
        assert offload is not None
        (entry,) = decode_json(offload)["realtime_mounts"]
    assert set(entry) == REALTIME_MOUNT_FIELDS
    assert entry == {
        "path_prefix": "/live",
        "audience": "it",
        "origins": ["http://localhost:5173"],
        "protocols": ["app.v2", LIVE_STATE_PROTOCOL],
        "socket_credentials": True,
        "cookie_credentials": True,
        "recheck_ms": 200,
        "max_pending": 128,
        "allow_insecure_loopback": True,
    }


def test_lifespan_preserves_existing_offload_keys(monkeypatch: pytest.MonkeyPatch) -> None:
    """Existing offload keys survive next to the realtime mounts."""
    inherited = {"cors": {"allow_origins": ["https://app.test"]}}
    monkeypatch.setenv("VERTEBRA_OFFLOAD_CONFIG", encode_json(inherited))
    app = Vertebra(cross_origin_isolation="require-corp")
    app.mount("/live", _mount())
    with enter_app_server_lifespan(app) as offload:
        assert offload is not None
        config = decode_json(offload)
    assert config["cors"] == inherited["cors"]
    assert config["cross_origin_isolation"]["mode"] == "require-corp"
    assert [entry["path_prefix"] for entry in config["realtime_mounts"]] == ["/live"]


def test_app_without_realtime_mount_leaves_offload_untouched(monkeypatch: pytest.MonkeyPatch) -> None:
    """An app with no realtime mount passes the inherited JSON through byte for byte."""
    raw = '{"cors":{"allow_origins":[]},  "static_mounts":[]}'
    monkeypatch.setenv("VERTEBRA_OFFLOAD_CONFIG", raw)
    with enter_app_server_lifespan(Vertebra()) as offload:
        assert offload == raw


def test_nested_app_mount_prefix_is_joined(monkeypatch: pytest.MonkeyPatch) -> None:
    """A mount inside a nested app is offloaded under the joined prefix."""
    monkeypatch.delenv("VERTEBRA_OFFLOAD_CONFIG", raising=False)
    inner = Vertebra()
    inner.mount("/live", _mount())
    app = Vertebra()
    app.mount("/api", inner)
    with enter_app_server_lifespan(app) as offload:
        assert offload is not None
        assert [entry["path_prefix"] for entry in decode_json(offload)["realtime_mounts"]] == ["/api/live"]


def test_ensure_vertebra_integration_excludes_quart_from_flask() -> None:
    """Quart ASGI apps with url_map and view_functions are never treated as Flask apps."""

    class Quart:
        __module__ = "quart.app"

        def __init__(self) -> None:
            self.url_map: dict[str, Any] = {}
            self.view_functions: dict[str, Any] = {}
            self.extensions: dict[str, Any] = {}

        async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
            _ = (scope, receive, send)

    quart_app = Quart()
    ensure_vertebra_integration(quart_app, native=True)
    assert "vertebra" not in quart_app.extensions


def test_ensure_vertebra_integration_excludes_async_duck_typed_flask() -> None:
    """An async ASGI app duck-typing url_map and view_functions is excluded from Flask integration."""

    class _AsyncFlaskLike:
        def __init__(self) -> None:
            self.url_map: dict[str, Any] = {}
            self.view_functions: dict[str, Any] = {}
            self.extensions: dict[str, Any] = {}

        async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
            _ = (scope, receive, send)

    app = _AsyncFlaskLike()
    ensure_vertebra_integration(app, native=True)
    assert "vertebra" not in app.extensions


def test_django_handler_integration_exports_offload_config(
    tmp_path: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Django WSGIHandler/ASGIHandler wires VertebraPlugin and exports OffloadPlan JSON."""
    static_dir = tmp_path / "static"
    static_dir.mkdir()
    monkeypatch.delenv("VERTEBRA_OFFLOAD_CONFIG", raising=False)
    if not django_settings.configured:
        django_settings.configure(
            MIDDLEWARE=["django.middleware.gzip.GZipMiddleware"],
            CORS_ALLOWED_ORIGINS=["https://django.example.test"],
            STATIC_URL="/static/",
            STATIC_ROOT=str(static_dir),
        )
    else:
        monkeypatch.setattr(
            django_settings,
            "MIDDLEWARE",
            ["django.middleware.gzip.GZipMiddleware"],
            raising=False,
        )
        monkeypatch.setattr(django_settings, "CORS_ALLOWED_ORIGINS", ["https://django.example.test"], raising=False)
        monkeypatch.setattr(django_settings, "STATIC_URL", "/static/", raising=False)
        monkeypatch.setattr(django_settings, "STATIC_ROOT", str(static_dir), raising=False)
        monkeypatch.delattr(django_settings, "_vertebra_plugin", raising=False)
        monkeypatch.delattr(django_settings, "_vertebra_offload_config_json", raising=False)
        if django_apps.ready:
            with contextlib.suppress(LookupError):
                monkeypatch.setattr(django_apps.get_app_config("vertebra_django"), "plugin", None, raising=False)

    handler = WSGIHandler()
    with enter_app_server_lifespan(handler) as offload:
        assert offload is not None
        parsed = decode_json(offload)
        assert parsed["compression"]["backend"] == "gzip"
        assert parsed["cors"]["allow_origins"] == ["https://django.example.test"]
        assert parsed["static_mounts"][0]["path_prefix"] == "/static"
        assert _extract_offload_config_json(handler) == offload


def test_duplicate_prefix_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    """Two mounts that resolve to the same prefix are a configuration error."""
    monkeypatch.delenv("VERTEBRA_OFFLOAD_CONFIG", raising=False)
    inner = Vertebra()
    inner.mount("/live", _mount())
    app = Vertebra()
    app.mount("/api/live", _mount())
    app.mount("/api", inner)
    with pytest.raises(ValueError, match="/api/live"), enter_app_server_lifespan(app):
        pass


@pytest.mark.anyio
async def test_root_mount_stays_on_asgi(monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    """A LiveState mount at ``/`` does not abort startup; it skips the ingress and grants tickets over ASGI."""
    import httpx2

    from vertebra.framework.realtime.auth import MemoryRealtimeTicketStore

    monkeypatch.delenv("VERTEBRA_OFFLOAD_CONFIG", raising=False)
    store = MemoryRealtimeTicketStore()
    room = LiveStateRoom("root:doc", _Doc())

    async def resolve(_context: SecurityContext, topic: str) -> LiveStateRoom | None:
        return room if topic == "doc" else None

    root_mount = LiveStateTicketMount(
        audience="it",
        origins=WebViewOriginPolicy(tauri=True),
        store=store,
        authenticate=_authenticate,
        resolve_room=resolve,
    )
    app = Vertebra()
    app.mount("/", root_mount)
    app.mount("/live", _mount())
    with caplog.at_level("INFO", logger="vertebra"), enter_app_server_lifespan(app) as offload:
        assert offload is not None
        assert [entry["path_prefix"] for entry in decode_json(offload)["realtime_mounts"]] == ["/live"]
    assert any("root" in record.getMessage() and "ASGI" in record.getMessage() for record in caplog.records)

    async with httpx2.AsyncClient(transport=httpx2.ASGITransport(app=root_mount), base_url="https://api.test") as http:
        response = await http.post(
            "/ticket", headers={"Origin": "tauri://localhost", "Authorization": "Bearer x"}, json={"topic": "doc"}
        )
    assert response.status_code == 200
    assert response.json()["ticket"]
